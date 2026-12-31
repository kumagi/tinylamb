/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_COMMON_PLATFORM_PROCESS_HPP
#define TINYLAMB_COMMON_PLATFORM_PROCESS_HPP

#include <cerrno>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace tinylamb::platform {

std::filesystem::path CurrentExecutablePath();
char** Environment();
int GetPid();

// Mutates env and bumps EnvGeneration() on success.
int SetEnv(const char* name, const char* value, int overwrite = 1);
int UnsetEnv(const char* name);
uint64_t EnvGeneration() noexcept;

// Thread-local generation-cached env lookup (pointer valid until next GetEnv).
const char* GetEnv(const char* name);
std::optional<std::string> GetEnvString(const char* name);

// True iff set and not case-insensitively "0", "false", "off", or "no".
inline bool EnvTruthy(const char* name) noexcept {
  try {
    const char* raw = GetEnv(name);
    if (raw == nullptr || raw[0] == '\0') {
      return false;
    }
    const std::string_view sv(raw);
    auto ieq = [](std::string_view a, std::string_view b) noexcept {
      if (a.size() != b.size()) {
        return false;
      }
      for (size_t i = 0; i < a.size(); ++i) {
        const auto lo = [](char c) {
          return (c >= 'A' && c <= 'Z') ? static_cast<char>(c + 32) : c;
        };
        if (lo(a[i]) != lo(b[i])) {
          return false;
        }
      }
      return true;
    };
    return !ieq(sv, "0") && !ieq(sv, "false") && !ieq(sv, "off") &&
           !ieq(sv, "no");
  } catch (...) {
    return false;
  }
}

inline std::optional<size_t> ParseUnsignedSizeEnv(const char* raw) noexcept {
  if (raw == nullptr || raw[0] == '\0') {
    return std::nullopt;
  }
  const char* p = raw;
  while (*p == ' ' || *p == '\t' || *p == '\n' || *p == '\r' || *p == '\f' ||
         *p == '\v') {
    ++p;
  }
  if (*p == '-' || *p == '+') {
    return std::nullopt;
  }
  char* end = nullptr;
  errno = 0;
  const unsigned long long parsed = std::strtoull(raw, &end, 10);
  if (errno != 0 || end == raw || *end != '\0' ||
      parsed > std::numeric_limits<size_t>::max()) {
    return std::nullopt;
  }
  return static_cast<size_t>(parsed);
}

inline size_t ReadEnvUnsignedSize(const char* name, size_t fallback) noexcept {
  return ParseUnsignedSizeEnv(GetEnv(name)).value_or(fallback);
}

std::string StrError(int error);
int RunProcess(
    const std::filesystem::path& executable,
    const std::vector<std::string>& args,
    const std::vector<std::pair<std::string, std::string>>& env_overrides = {},
    std::string* error_out = nullptr);

// Descriptor whose writes always fail (ENOSPC on Linux / EBADF elsewhere).
int OpenWriteFailingDescriptor();
#ifdef __linux__
inline constexpr int kWriteFailingErrno = ENOSPC;
#else
inline constexpr int kWriteFailingErrno = EBADF;
#endif

uint64_t CurrentProcessRssBytes() noexcept;
// Anonymous resident bytes (heap, stacks, anonymous maps): statm resident
// minus shared (file-backed) pages on Linux, total RSS elsewhere.
uint64_t CurrentProcessAnonRssBytes() noexcept;
uint64_t PeakProcessRssBytes() noexcept;
bool ReleaseFreeHeapToOs() noexcept;
// min(host RAM, cgroup limit) on Linux; host RAM on macOS/Windows.
uint64_t PhysicalMemoryBytes() noexcept;

}  // namespace tinylamb::platform

#endif  // TINYLAMB_COMMON_PLATFORM_PROCESS_HPP
