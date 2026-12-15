/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "log_message.hpp"

#include <array>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <ctime>
#include <iostream>
#include <mutex>
#include <string_view>

#include "common/platform/process.hpp"
#include "common/platform/synced_stream.hpp"
#include "common/platform/time_format.hpp"
#include "common/string_util.hpp"

#ifndef _WIN32
#include <unistd.h>
#endif

namespace tinylamb::detail {
namespace {

struct LevelSpec {
  constexpr LevelSpec(LogLevel l, std::string_view n, const char* c,
                      const char* lbl)
      : level(l), name(n), color(c), label(lbl) {}
  LogLevel level;
  std::string_view name;
  const char* color;
  const char* label;
};

constexpr std::array<LevelSpec, 9> kLevelSpecs = {{
    {LogLevel::kFatal, "FATAL", "\033[1;31m", " FATAL  "},
    {LogLevel::kError, "ERROR", "\033[4;31m", " ERROR  "},
    {LogLevel::kAlert, "ALERT", "\033[1;5;95m", " ALERT  "},
    {LogLevel::kWarn, "WARN", "\033[33m", " WARN   "},
    {LogLevel::kNotice, "NOTICE", "\033[1;36m", " NOTICE "},
    {LogLevel::kInfo, "INFO", "", " INFO   "},
    {LogLevel::kUser, "USER", "\033[7;32m", " USER   "},
    {LogLevel::kDebug, "DEBUG", "\033[1;34m", " DEBUG  "},
    {LogLevel::kTrace, "TRACE", "\033[4;36m", " TRACE  "},
}};

std::atomic<int> g_min_log_level{static_cast<int>(LogLevel::kTrace)};
std::once_flag g_log_level_env_once;

void EnsureLogLevelInitialized() noexcept {
  std::call_once(g_log_level_env_once, [] {
    const char* env = platform::GetEnv("TINYLAMB_LOG_LEVEL");
    const LogLevel lvl = (env != nullptr && *env != '\0') ? ParseLogLevel(env)
                                                          : LogLevel::kTrace;
    g_min_log_level.store(static_cast<int>(lvl), std::memory_order_relaxed);
  });
}

}  // namespace

[[noreturn]] void LogFatalAbort() { std::abort(); }

LogLevel ParseLogLevel(std::string_view text) noexcept {
  if (text.empty() || text.size() > 16) {
    return LogLevel::kTrace;
  }
  std::array<char, 16> buf{};
  for (size_t i = 0; i < text.size(); ++i) {
    buf[i] = ::tinylamb::AsciiToUpper(text[i]);
  }
  const std::string_view value(buf.data(), text.size());
  if (value == "WARNING") {
    return LogLevel::kWarn;
  }
  for (const auto& spec : kLevelSpecs) {
    if (value == spec.name) {
      return spec.level;
    }
  }
  return LogLevel::kTrace;
}

void SetMinLogLevel(LogLevel level) noexcept {
  EnsureLogLevelInitialized();
  g_min_log_level.store(static_cast<int>(level), std::memory_order_relaxed);
}

LogLevel MinLogLevel() noexcept {
  EnsureLogLevelInitialized();
  return static_cast<LogLevel>(g_min_log_level.load(std::memory_order_relaxed));
}

bool LogLevelEnabled(LogLevel level) noexcept {
  EnsureLogLevelInitialized();
  return level == LogLevel::kFatal ||
         static_cast<int>(level) >=
             g_min_log_level.load(std::memory_order_relaxed);
}

}  // namespace tinylamb::detail

namespace {
bool LogUsesColor() {
  static const bool kUseColor = [] {
    if (tinylamb::platform::GetEnv("NO_COLOR") != nullptr) {
      return false;
    }
    if (tinylamb::platform::EnvTruthy("TINYLAMB_FORCE_COLOR")) {
      return true;
    }
#ifndef _WIN32
    return isatty(2) != 0;
#else
    return false;
#endif
  }();
  return kUseColor;
}
}  // namespace

LogStream::~LogStream() noexcept {
  if (enabled_) {
    try {
      tinylamb::platform::SyncedOStream(std::cerr)
          << message_.view() << (LogUsesColor() ? "\033[0;39;49m" : "") << "\n";
    } catch (...) {
      if (!fatal_) {
        return;
      }
    }
  }
  if (fatal_) {
    std::abort();
  }
}

LogMessage::LogMessage(LogLevel log_level, const char* filename, int lineno,
                       const char* func_name, bool enabled) {
  ls.enabled_ = enabled;
  if (!enabled) {
    return;
  }
  ls.fatal_ = (log_level == LogLevel::kFatal);

  std::array<char, 70> buff{};
  const std::time_t now_time =
      std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());
  std::tm now_tm{};
  const size_t formatted = tinylamb::platform::LocalTime(now_time, &now_tm)
                               ? std::strftime(buff.data(), buff.size(),
                                               "%Y-%m-%d %H:%M:%S ", &now_tm)
                               : 0;
  const std::string_view timestamp =
      formatted == 0 ? std::string_view("<time?> ")
                     : std::string_view(buff.data(), formatted);

  const tinylamb::detail::LevelSpec* spec = nullptr;
  for (const auto& s : tinylamb::detail::kLevelSpecs) {
    if (s.level == log_level) {
      spec = &s;
      break;
    }
  }
  if (spec != nullptr && spec->color[0] != '\0' && LogUsesColor()) {
    ls << spec->color;
  }
  ls << timestamp << filename << ":" << lineno << " " << func_name
     << (spec != nullptr ? spec->label : "UNKNOWN LOG LEVEL ") << " - ";
}
