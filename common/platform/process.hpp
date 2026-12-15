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

// Absolute path of the running executable (/proc/self/exe on Linux,
// _NSGetExecutablePath on macOS, GetModuleFileNameW on Windows), or an empty
// path if it cannot be found.
std::filesystem::path CurrentExecutablePath();

// The current process environment (`environ`), for posix_spawn/execve.
// macOS does not declare `environ` for code linked into shared objects and
// executables alike, so it is fetched through _NSGetEnviron() there.
char** Environment();

// Current process ID (getpid / _getpid).
int GetPid();

// Portable environment mutation (setenv/unsetenv on POSIX, _putenv_s +
// SetEnvironmentVariableA on Windows). Each successful mutation bumps
// EnvGeneration() so per-thread env caches stay consistent.
int SetEnv(const char* name, const char* value, int overwrite = 1);
int UnsetEnv(const char* name);

// Monotonic counter incremented on every SetEnv/UnsetEnv call (starts at 1).
// Callers may cache parsed environment flags alongside the observed generation
// and re-read only when EnvGeneration() changes.
uint64_t EnvGeneration() noexcept;

// Reads the current process environment (using a generation-stamped
// thread-local cache that avoids ProcessEnvironmentMutex and environ scans
// when EnvGeneration() has not changed) and returns a thread-local copy so
// concurrent SetEnv/UnsetEnv calls on other threads cannot invalidate the
// returned pointer. Calling GetEnv again for the same `name` on the same
// thread overwrites that thread's cached copy.
const char* GetEnv(const char* name);

// Owned-string variant of GetEnv, safe across all subsequent env reads/writes.
std::optional<std::string> GetEnvString(const char* name);

// Reads `name` from the process environment and returns true iff set to a
// non-empty value not case-insensitively equal to "0", "false", "off", or "no".
inline bool EnvTruthy(const char* name) noexcept {
  try {
    const char* raw = GetEnv(name);
    if (raw == nullptr || raw[0] == '\0') {
      return false;
    }
    const std::string_view sv(raw);
    auto iequals = [](std::string_view a, std::string_view b) noexcept {
      if (a.size() != b.size()) {
        return false;
      }
      for (size_t i = 0; i < a.size(); ++i) {
        const auto ca = static_cast<unsigned char>(a[i]);
        const auto cb = static_cast<unsigned char>(b[i]);
        const auto la =
            (ca >= 'A' && ca <= 'Z') ? static_cast<unsigned char>(ca + 32) : ca;
        const auto lb =
            (cb >= 'A' && cb <= 'Z') ? static_cast<unsigned char>(cb + 32) : cb;
        if (la != lb) {
          return false;
        }
      }
      return true;
    };
    return !iequals(sv, "0") && !iequals(sv, "false") && !iequals(sv, "off") &&
           !iequals(sv, "no");
  } catch (...) {
    return false;
  }
}

// Parses a non-negative decimal integer string (leading ASCII whitespace
// permitted, signs/trailing junk/overflow rejected).
inline std::optional<size_t> ParseUnsignedSizeEnv(const char* raw) noexcept {
  if (raw == nullptr || raw[0] == '\0') {
    return std::nullopt;
  }
  const char* first = raw;
  while (*first == ' ' || *first == '\t' || *first == '\n' || *first == '\r' ||
         *first == '\f' || *first == '\v') {
    ++first;
  }
  if (*first == '-' || *first == '+') {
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

// Returns an owned, thread-safe message for an errno value.
std::string StrError(int error);

// Spawns `executable` with `args` (excluding argv[0]) and `env_overrides`
// merged into the current environment, waits for completion, and returns the
// child's exit code (0 on success, non-zero exit code, or -1 if spawning
// failed).
int RunProcess(
    const std::filesystem::path& executable,
    const std::vector<std::string>& args,
    const std::vector<std::pair<std::string, std::string>>& env_overrides = {},
    std::string* error_out = nullptr);

// Opens a descriptor that stays valid but on which every write(2)/pwrite(2)
// fails (/dev/full -> ENOSPC on Linux; a read-only descriptor -> EBADF
// elsewhere). For fault-injection tests that dup2 it over a live file.
// Returns -1 with errno set on failure.
int OpenWriteFailingDescriptor();

// errno reported by writes to OpenWriteFailingDescriptor().
#ifdef __linux__
inline constexpr int kWriteFailingErrno = ENOSPC;
#else
inline constexpr int kWriteFailingErrno = EBADF;
#endif

// Returns the current resident set size (RSS) of this process in bytes, or 0
// if unavailable on the host OS.
uint64_t CurrentProcessRssBytes() noexcept;

// Returns the peak resident set size (high-water mark) of this process in
// bytes, or 0 if unavailable.
uint64_t PeakProcessRssBytes() noexcept;

// Asks the global allocator to return freed-but-retained heap pages to the OS
// (mi_collect(true) under mimalloc, malloc_trim(0) under glibc).  Resident
// memory that the allocator keeps after free() still counts toward RSS, so a
// budget that gates on RSS must be able to reclaim it before refusing a
// reservation.  Rate-limited (at most once per ~20 ms process-wide); returns
// true when a purge actually ran.  No-op on platforms without a hook.
bool ReleaseFreeHeapToOs() noexcept;

// Total physical memory available to this process in bytes, or 0 if
// unavailable.  On Linux this is min(host RAM, cgroup memory limit): a
// container must not size its budgets off the host's RAM (T2630).
uint64_t PhysicalMemoryBytes() noexcept;

}  // namespace tinylamb::platform

#endif  // TINYLAMB_COMMON_PLATFORM_PROCESS_HPP
