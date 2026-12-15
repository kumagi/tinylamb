/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_COMMON_PLATFORM_SYNCED_STREAM_HPP
#define TINYLAMB_COMMON_PLATFORM_SYNCED_STREAM_HPP

#include <version>

#ifdef __cpp_lib_syncbuf
#include <syncstream>
#else
#include <mutex>
#include <ostream>
#include <sstream>
#endif

namespace tinylamb::platform {

#ifdef __cpp_lib_syncbuf
using SyncedOStream = std::osyncstream;
#else
// Fallback for stdlibs without <syncstream> (e.g. Apple libc++).
class SyncedOStream : public std::ostream {
 public:
  explicit SyncedOStream(std::ostream& target)
      : std::ostream(nullptr), target_(target) {
    rdbuf(&buffer_);
  }
  SyncedOStream(const SyncedOStream&) = delete;
  SyncedOStream& operator=(const SyncedOStream&) = delete;
  ~SyncedOStream() override {
    try {
      emit();
    } catch (...) {
    }
  }

  void emit() {
    const std::string pending = buffer_.str();
    if (pending.empty()) {
      return;
    }
    std::scoped_lock lock(Mutex());
    target_ << pending;
    target_.flush();
    buffer_.str({});
    if (!target_) {
      setstate(std::ios::badbit);
    }
  }

 private:
  static std::mutex& Mutex() {
    static std::mutex mu;
    return mu;
  }
  std::ostream& target_;
  std::stringbuf buffer_;
};
#endif

}  // namespace tinylamb::platform

#endif  // TINYLAMB_COMMON_PLATFORM_SYNCED_STREAM_HPP
