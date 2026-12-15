/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_LOG_MESSAGE_HPP
#define TINYLAMB_LOG_MESSAGE_HPP

#include <array>
#include <cstdint>
#include <sstream>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#define LOG(level)                                       \
  LogMessage(level, __FILE__, __LINE__, __func__,        \
             ::tinylamb::detail::LogLevelEnabled(level)) \
      .stream()
#define STATUS(s, message)                    \
  do {                                        \
    if ((s) != Status::kSuccess) {            \
      LOG(FATAL) << (message) << ": " << (s); \
      abort();                                \
    }                                         \
  } while (0)

#define CHECK(condition)                            \
  do {                                              \
    if (!(condition)) {                             \
      LOG(FATAL) << "CHECK failed: " << #condition; \
      ::tinylamb::detail::LogFatalAbort();          \
    }                                               \
  } while (0)

#define CHECK_MSG(condition, message)              \
  do {                                             \
    if (!(condition)) {                            \
      LOG(FATAL) << "CHECK failed: " << (message); \
      ::tinylamb::detail::LogFatalAbort();         \
    }                                              \
  } while (0)

namespace tinylamb::detail {
[[noreturn]] void LogFatalAbort();
}  // namespace tinylamb::detail

#ifndef ERROR_CODES_DEFINE
#define ERROR_CODES_DEFINE

enum class LogLevel : uint16_t {
  kTrace = 0,
  kDebug = 1000,
  kUser = 1500,
  kInfo = 2000,
  kNotice = 2500,
  kWarn = 3000,
  kError = 4000,
  kAlert = 5000,
  kFatal = 9000,
};

#define FATAL LogLevel::kFatal
#define ERROR LogLevel::kError
#define ALERT LogLevel::kAlert
#define WARN LogLevel::kWarn
#define NOTICE LogLevel::kNotice
#define INFO LogLevel::kInfo
#define USER LogLevel::kUser
#define DEBUG LogLevel::kDebug
#define TRACE LogLevel::kTrace
#endif  // ERROR_CODES_DEFINE

namespace tinylamb::detail {
void SetMinLogLevel(LogLevel level) noexcept;
[[nodiscard]] LogLevel MinLogLevel() noexcept;
[[nodiscard]] bool LogLevelEnabled(LogLevel level) noexcept;
[[nodiscard]] LogLevel ParseLogLevel(std::string_view text) noexcept;
}  // namespace tinylamb::detail

class LogMessage;
class LogStream {
  friend class LogMessage;
  LogStream() = default;

 public:
  LogStream(const LogStream&) = delete;
  LogStream(LogStream&&) = delete;
  LogStream& operator=(const LogStream&) = delete;
  LogStream& operator=(LogStream&&) = delete;

  template <size_t N>
  LogStream& operator<<(const std::array<char, N>& rhs) {
    if (enabled_) {
      message_ << std::string_view(rhs.data(), N);
    }
    return *this;
  }

  template <typename T>
  LogStream& operator<<(const std::unordered_set<T>& rhs) {
    return StreamRange(rhs, '{', '}', [&](const T& v) { message_ << v; });
  }

  template <typename K, typename V>
  LogStream& operator<<(const std::unordered_map<K, V>& rhs) {
    return StreamRange(rhs, '{', '}', [&](const auto& kv) {
      message_ << kv.first << " => " << kv.second;
    });
  }

  template <typename T>
  LogStream& operator<<(const std::vector<T>& rhs) {
    return StreamRange(rhs, '[', ']', [&](const T& v) { message_ << v; });
  }

  template <typename T>
  LogStream& operator<<(const T& rhs) {
    if (enabled_) {
      message_ << rhs;
    }
    return *this;
  }

  ~LogStream() noexcept;

 private:
  template <typename Range, typename Emit>
  LogStream& StreamRange(const Range& rhs, char open, char close, Emit&& emit) {
    if (!enabled_) {
      return *this;
    }
    message_ << open;
    bool first = true;
    for (const auto& elem : rhs) {
      if (!first) {
        message_ << ", ";
      }
      emit(elem);
      first = false;
    }
    message_ << close;
    return *this;
  }

  std::stringstream message_;
  bool fatal_{false};
  bool enabled_{true};
};

class LogMessage {
 public:
  LogMessage(LogLevel log_level, const char* filename, int lineno,
             const char* func_name, bool enabled);
  LogStream& stream() { return ls; }

 private:
  LogStream ls;
};

#endif  // TINYLAMB_LOG_MESSAGE_HPP
