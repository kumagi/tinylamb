/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "common/platform/process.hpp"

#include <fcntl.h>

#include <limits>
#if defined(__linux__) && defined(__GLIBC__)
#include <malloc.h>
#endif
#if __has_include(<mimalloc.h>)
#include <mimalloc.h>
#define TINYLAMB_HAVE_MIMALLOC_COLLECT 1
#endif

#include <array>
#include <atomic>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/platform/os.hpp"
#include "common/platform/socket.hpp"

#ifdef TINYLAMB_OS_WINDOWS
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <io.h>
#include <process.h>
#include <psapi.h>
#include <windows.h>
#else
#include <spawn.h>
#include <sys/resource.h>
#include <sys/wait.h>
#include <unistd.h>
#ifdef __APPLE__
#include <crt_externs.h>
#include <mach-o/dyld.h>
#include <mach/mach.h>
#else
extern "C" {
extern char** environ;  // NOLINT(readability-redundant-declaration)
}
#endif
#endif

namespace tinylamb::platform {
namespace {

std::mutex& ProcessEnvironmentMutex() {
  static std::mutex mutex;
  return mutex;
}

alignas(64) std::atomic<uint64_t> g_env_generation{1};

struct TransparentStringHash {
  using is_transparent = void;
  size_t operator()(std::string_view sv) const noexcept {
    return std::hash<std::string_view>{}(sv);
  }
};

struct CachedEnvEntry {
  uint64_t generation{0};
  std::optional<std::string> value;
};

using ThreadEnvCache =
    std::unordered_map<std::string, CachedEnvEntry, TransparentStringHash,
                       std::equal_to<>>;

const std::optional<std::string>* LookupEnvCached(const char* name) {
  if (name == nullptr) {
    return nullptr;
  }
  // Per-thread node-stable cache avoids ProcessEnvironmentMutex() on hits.
  thread_local ThreadEnvCache tl_env_cache;
  const uint64_t cur_gen = g_env_generation.load(std::memory_order_acquire);
  const std::string_view key(name);
  auto it = tl_env_cache.find(key);
  if (it != tl_env_cache.end() && it->second.generation == cur_gen) {
    return &it->second.value;
  }
  uint64_t snap_gen = 0;
  std::optional<std::string> fetched;
  {
    std::scoped_lock lock(ProcessEnvironmentMutex());
    snap_gen = g_env_generation.load(std::memory_order_relaxed);
    if (const char* raw = std::getenv(name)) {  // NOLINT(concurrency-mt-unsafe)
      fetched.emplace(raw);
    }
  }
  if (it == tl_env_cache.end()) {
    it = tl_env_cache
             .emplace(std::string(key),
                      CachedEnvEntry{.generation = snap_gen,
                                     .value = std::move(fetched)})
             .first;
  } else {
    it->second = {.generation = snap_gen, .value = std::move(fetched)};
  }
  return &it->second.value;
}

int FailProcess(std::string* error_out, std::string_view msg) {
  if (error_out != nullptr) {
    *error_out = msg;
  }
  return -1;
}

#if defined(TINYLAMB_HAVE_MIMALLOC_COLLECT) || defined(__linux__)
int64_t NowNs() noexcept {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
             std::chrono::steady_clock::now().time_since_epoch())
      .count();
}
#endif

#ifdef TINYLAMB_OS_WINDOWS
int WinMutateEnv(const char* name, const char* putenv_val,
                 const char* win_val) {
  if (name == nullptr || *name == '\0' || std::strchr(name, '=') != nullptr) {
    errno = EINVAL;
    return -1;
  }
  const errno_t err = ::_putenv_s(name, putenv_val);
  if (err != 0) {
    errno = err;
    return -1;
  }
  ::SetEnvironmentVariableA(name, win_val);
  g_env_generation.fetch_add(1, std::memory_order_release);
  return 0;
}
#else
int FinishEnvMutation(int rc) {
  if (rc == 0) {
    g_env_generation.fetch_add(1, std::memory_order_release);
  }
  return rc;
}
#endif

}  // namespace

std::filesystem::path CurrentExecutablePath() {
#ifdef TINYLAMB_OS_WINDOWS
  std::array<wchar_t, 4096> buf{};
  const DWORD len =
      ::GetModuleFileNameW(nullptr, buf.data(), static_cast<DWORD>(buf.size()));
  if (len == 0 || len >= buf.size()) {
    return {};
  }
  return std::filesystem::path(std::wstring(buf.data(), len));
#elif defined(__APPLE__)
  uint32_t size = 0;
  (void)::_NSGetExecutablePath(nullptr, &size);
  std::string buffer(size, '\0');
  if (size == 0 || ::_NSGetExecutablePath(buffer.data(), &size) != 0) {
    return {};
  }
  buffer.resize(std::char_traits<char>::length(buffer.c_str()));
  std::error_code ec;
  std::filesystem::path resolved = std::filesystem::canonical(buffer, ec);
  return ec ? std::filesystem::path(buffer) : resolved;
#else
  // Grow buffer until readlink(2) does not truncate (T625).
  std::vector<char> self(512);
  for (;;) {
    const ssize_t len = ::readlink("/proc/self/exe", self.data(), self.size());
    if (len <= 0) {
      return {};
    }
    if (static_cast<size_t>(len) < self.size()) {
      return {std::string(self.data(), static_cast<size_t>(len))};
    }
    self.resize(self.size() * 2);
  }
#endif
}

char** Environment() {
#ifdef TINYLAMB_OS_WINDOWS
  return _environ;
#elif defined(__APPLE__)
  return *::_NSGetEnviron();
#else
  return environ;
#endif
}

int GetPid() {
#ifdef TINYLAMB_OS_WINDOWS
  return ::_getpid();
#else
  return static_cast<int>(::getpid());
#endif
}

uint64_t EnvGeneration() noexcept {
  return g_env_generation.load(std::memory_order_acquire);
}

std::optional<std::string> GetEnvString(const char* name) {
  const auto* entry = LookupEnvCached(name);
  return entry != nullptr ? *entry : std::nullopt;
}

const char* GetEnv(const char* name) {
  const auto* entry = LookupEnvCached(name);
  return (entry != nullptr && entry->has_value()) ? (*entry)->c_str() : nullptr;
}

std::string StrError(int error) {
  return std::error_code(error, std::generic_category()).message();
}

int SetEnv(const char* name, const char* value, int overwrite) {
  std::scoped_lock lock(ProcessEnvironmentMutex());
#ifdef TINYLAMB_OS_WINDOWS
  if (value == nullptr) {
    errno = EINVAL;
    return -1;
  }
  if (overwrite == 0 && name != nullptr && *name != '\0' &&
      std::strchr(name, '=') == nullptr &&
      std::getenv(name) != nullptr) {  // NOLINT(concurrency-mt-unsafe)
    return 0;
  }
  return WinMutateEnv(name, value, value);
#else
  return FinishEnvMutation(
      ::setenv(name, value, overwrite));  // NOLINT(concurrency-mt-unsafe)
#endif
}

int UnsetEnv(const char* name) {
  std::scoped_lock lock(ProcessEnvironmentMutex());
#ifdef TINYLAMB_OS_WINDOWS
  // Empty string removes the variable without invoking invalid-parameter
  // handler.
  return WinMutateEnv(name, "", nullptr);
#else
  return FinishEnvMutation(::unsetenv(name));  // NOLINT(concurrency-mt-unsafe)
#endif
}

int RunProcess(
    const std::filesystem::path& executable,
    const std::vector<std::string>& args,
    const std::vector<std::pair<std::string, std::string>>& env_overrides,
    std::string* error_out) {
  for (const auto& [key, value] : env_overrides) {
    if (key.empty() || key.find('=') != std::string::npos ||
        key.find('\0') != std::string::npos ||
        value.find('\0') != std::string::npos) {
      return FailProcess(error_out, "invalid environment override");
    }
  }
  if (executable.native().find(std::filesystem::path::value_type{0}) !=
      std::filesystem::path::string_type::npos) {
    return FailProcess(error_out, "executable path contains embedded NUL");
  }
  for (const std::string& arg : args) {
    if (arg.find('\0') != std::string::npos) {
      return FailProcess(error_out, "argument contains embedded NUL");
    }
  }
#ifdef TINYLAMB_OS_WINDOWS
  auto quote_arg = [](std::wstring_view arg) -> std::wstring {
    if (!arg.empty() &&
        arg.find_first_of(L" \t\n\v\"") == std::wstring_view::npos) {
      return std::wstring(arg);
    }
    std::wstring out = L"\"";
    for (size_t i = 0; i < arg.size(); ++i) {
      size_t backslashes = 0;
      while (i < arg.size() && arg[i] == L'\\') {
        ++i;
        ++backslashes;
      }
      if (i == arg.size()) {
        out.append(backslashes * 2, L'\\');
        break;
      }
      out.append(arg[i] == L'"' ? (backslashes * 2) + 1 : backslashes, L'\\');
      out.push_back(arg[i]);
    }
    out.push_back(L'"');
    return out;
  };

  std::wstring cmd = quote_arg(executable.wstring());
  for (const std::string& a : args) {
    cmd.push_back(L' ');
    cmd.append(quote_arg(std::filesystem::path(a).wstring()));
  }

  std::vector<wchar_t> child_environment;
  if (!env_overrides.empty()) {
    const std::unique_ptr<wchar_t, decltype(&::FreeEnvironmentStringsW)> parent(
        ::GetEnvironmentStringsW(), ::FreeEnvironmentStringsW);
    if (!parent) {
      return FailProcess(error_out, "GetEnvironmentStringsW failed");
    }
    const auto name_less = [](const std::wstring& a, const std::wstring& b) {
      return ::CompareStringOrdinal(a.c_str(), -1, b.c_str(), -1, TRUE) ==
             CSTR_LESS_THAN;
    };
    std::map<std::wstring, std::wstring, decltype(name_less)> variables(
        name_less);
    for (const wchar_t* entry = parent.get(); *entry != L'\0';) {
      const std::wstring_view pair(entry);
      const size_t split = pair.find(L'=', pair.starts_with(L'=') ? 1 : 0);
      if (split != std::wstring_view::npos) {
        variables.emplace(std::wstring(pair.substr(0, split)),
                          std::wstring(pair.substr(split + 1)));
      }
      entry += pair.size() + 1;
    }
    const auto widen =
        [](std::string_view text) -> std::optional<std::wstring> {
      if (text.empty()) {
        return std::wstring{};
      }
      if (text.size() > std::numeric_limits<int>::max()) {
        return std::nullopt;
      }
      const auto length = static_cast<int>(text.size());
      const int size = ::MultiByteToWideChar(CP_ACP, MB_ERR_INVALID_CHARS,
                                             text.data(), length, nullptr, 0);
      if (size <= 0) {
        return std::nullopt;
      }
      std::wstring result(static_cast<size_t>(size), L'\0');
      if (::MultiByteToWideChar(CP_ACP, MB_ERR_INVALID_CHARS, text.data(),
                                length, result.data(), size) != size) {
        return std::nullopt;
      }
      return result;
    };
    for (const auto& [name, value] : env_overrides) {
      auto wide_name = widen(name);
      auto wide_value = widen(value);
      if (!wide_name || !wide_value) {
        return FailProcess(error_out,
                           "cannot convert environment override to UTF-16");
      }
      variables.insert_or_assign(std::move(*wide_name), std::move(*wide_value));
    }
    for (const auto& [name, value] : variables) {
      child_environment.insert(child_environment.end(), name.begin(),
                               name.end());
      child_environment.push_back(L'=');
      child_environment.insert(child_environment.end(), value.begin(),
                               value.end());
      child_environment.push_back(L'\0');
    }
    child_environment.push_back(L'\0');
  }

  STARTUPINFOW si{};
  si.cb = sizeof(si);
  si.dwFlags |= STARTF_USESTDHANDLES;
  si.hStdInput = ::GetStdHandle(STD_INPUT_HANDLE);
  si.hStdOutput = ::GetStdHandle(STD_OUTPUT_HANDLE);
  si.hStdError = ::GetStdHandle(STD_ERROR_HANDLE);
  PROCESS_INFORMATION pi{};
  const bool inherit_environment = child_environment.empty();
  const BOOL ok =
      ::CreateProcessW(executable.c_str(), cmd.data(), nullptr, nullptr, TRUE,
                       inherit_environment ? 0 : CREATE_UNICODE_ENVIRONMENT,
                       inherit_environment ? nullptr : child_environment.data(),
                       nullptr, &si, &pi);
  if (!ok) {
    return FailProcess(error_out,
                       "CreateProcessW failed for " + executable.string());
  }
  ::WaitForSingleObject(pi.hProcess, INFINITE);
  DWORD exit_code = 1;
  const BOOL got_exit_code = ::GetExitCodeProcess(pi.hProcess, &exit_code);
  ::CloseHandle(pi.hThread);
  ::CloseHandle(pi.hProcess);
  if (!got_exit_code) {
    return FailProcess(error_out, "GetExitCodeProcess failed (Windows error " +
                                      std::to_string(::GetLastError()) + ")");
  }
  // -1 is reserved for "spawn failed"; clamp to the POSIX 0..255 range.
  return static_cast<int>(exit_code & 0xffU);
#else
  std::string exe_str = executable.string();
  std::vector<std::string> owned = args;
  std::vector<char*> argv;
  argv.reserve(owned.size() + 2);
  argv.push_back(exe_str.data());
  for (std::string& arg : owned) {
    argv.push_back(arg.data());
  }
  argv.push_back(nullptr);

  std::vector<std::string> environment;
  {
    std::scoped_lock lk(ProcessEnvironmentMutex());
    for (char** entry = Environment(); entry != nullptr && *entry != nullptr;
         ++entry) {
      environment.emplace_back(*entry);
    }
  }
  for (const auto& [key, value] : env_overrides) {
    const std::string prefix = key + "=";
    std::erase_if(environment, [&](const std::string& entry) {
      return entry.starts_with(prefix);
    });
    environment.push_back(prefix + value);
  }
  std::vector<char*> envp;
  envp.reserve(environment.size() + 1);
  for (std::string& entry : environment) {
    envp.push_back(entry.data());
  }
  envp.push_back(nullptr);
  pid_t child = 0;
#if defined(__APPLE__) && defined(POSIX_SPAWN_CLOEXEC_DEFAULT)
  const int spawned = [&] {
    posix_spawnattr_t attributes{};
    int rc = InitSpawnAttributes(&attributes);
    if (rc != 0) {
      return rc;
    }
    posix_spawn_file_actions_t actions{};
    rc = ::posix_spawn_file_actions_init(&actions);
    if (rc == 0) {
      for (int fd : {STDIN_FILENO, STDOUT_FILENO, STDERR_FILENO}) {
        const int flags = ::fcntl(fd, F_GETFD);
        if (flags >= 0 && (flags & FD_CLOEXEC) == 0) {
          rc = ::posix_spawn_file_actions_addinherit_np(&actions, fd);
          if (rc != 0) {
            break;
          }
        }
      }
      if (rc == 0) {
        rc = ::posix_spawn(&child, exe_str.c_str(), &actions, &attributes,
                           argv.data(), envp.data());
      }
      (void)::posix_spawn_file_actions_destroy(&actions);
    }
    (void)::posix_spawnattr_destroy(&attributes);
    return rc;
  }();
#else
  const int spawned = ::posix_spawn(&child, exe_str.c_str(), nullptr, nullptr,
                                    argv.data(), envp.data());
#endif
  if (spawned != 0) {
    return FailProcess(error_out, "posix_spawn failed: " + StrError(spawned));
  }
  int status = 0;
  while (::waitpid(child, &status, 0) < 0) {
    if (errno != EINTR) {
      return FailProcess(error_out, "waitpid failed");
    }
  }
  if (WIFEXITED(status)) {
    return WEXITSTATUS(status);
  }
  if (WIFSIGNALED(status)) {
    std::string msg =
        "process terminated by signal " + std::to_string(WTERMSIG(status));
#ifdef WCOREDUMP
    if (WCOREDUMP(status)) {
      msg += " (core dumped)";
    }
#endif
    return FailProcess(error_out, msg);
  }
  if (WIFSTOPPED(status)) {
    return FailProcess(error_out, "process unexpectedly stopped (signal " +
                                      std::to_string(WSTOPSIG(status)) + ")");
  }
  return FailProcess(error_out, "process terminated abnormally");
#endif
}

int OpenWriteFailingDescriptor() {
#ifdef TINYLAMB_OS_WINDOWS
  std::array<wchar_t, MAX_PATH + 1> temp_dir{};
  std::array<wchar_t, MAX_PATH + 1> temp_file{};
  const DWORD dir_len =
      ::GetTempPathW(static_cast<DWORD>(temp_dir.size()), temp_dir.data());
  if (dir_len == 0 || dir_len >= temp_dir.size() ||
      ::GetTempFileNameW(temp_dir.data(), L"tlw", 0, temp_file.data()) == 0) {
    errno = EIO;
    return -1;
  }
  SECURITY_ATTRIBUTES sa{};
  sa.nLength = sizeof(sa);
  sa.bInheritHandle = FALSE;
  HANDLE h = ::CreateFileW(
      temp_file.data(), GENERIC_READ,
      FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE, &sa,
      OPEN_EXISTING, FILE_ATTRIBUTE_TEMPORARY | FILE_FLAG_DELETE_ON_CLOSE,
      nullptr);
  if (h == INVALID_HANDLE_VALUE) {
    ::DeleteFileW(temp_file.data());
    errno = EIO;
    return -1;
  }
  const int fd = ::_open_osfhandle(reinterpret_cast<intptr_t>(h),
                                   _O_RDONLY | _O_BINARY | _O_NOINHERIT);
  if (fd < 0) {
    ::CloseHandle(h);
    errno = EMFILE;
    return -1;
  }
  return fd;
#elif defined(__linux__)
  return ::open("/dev/full", O_WRONLY | O_CLOEXEC);
#else
  // No /dev/full: a read-only descriptor on a scratch file rejects every
  // write with EBADF while staying open (and fsync-able).
  std::string pattern =
      (std::filesystem::temp_directory_path() / "tinylamb_wfail_XXXXXX")
          .string();
  const int scratch = ::mkstemp(pattern.data());
  if (scratch < 0) {
    return -1;
  }
  ::close(scratch);
  const int fd = ::open(pattern.c_str(), O_RDONLY | O_CLOEXEC);
  const int open_errno = fd < 0 ? errno : 0;
  ::unlink(pattern.c_str());
  if (fd < 0) {
    errno = open_errno;
  }
  return fd;
#endif
}

namespace {
#if defined(__linux__) || defined(__APPLE__)
uint64_t SaturatingMulU64(uint64_t a, uint64_t b) noexcept {
  constexpr uint64_t kMax = std::numeric_limits<uint64_t>::max();
  return (a != 0 && b > kMax / a) ? kMax : (a * b);
}
#endif

#ifdef __linux__
ssize_t ReadSmallProcFile(const char* path, char* buf, size_t cap) noexcept {
  const int fd = ::open(path, O_RDONLY | O_CLOEXEC);
  if (fd < 0) {
    return -1;
  }
  const ssize_t n = ::read(fd, buf, cap);
  ::close(fd);
  return n;
}

bool ParseNextU64(const char*& p, const char* end, uint64_t& out) noexcept {
  while (p < end && (*p == ' ' || *p == '\t')) {
    ++p;
  }
  const auto res = std::from_chars(p, end, out);
  if (res.ec != std::errc{} || res.ptr == p) {
    return false;
  }
  p = res.ptr;
  return true;
}

uint64_t ReadCgroupMemoryLimit(const char* path) noexcept {
  std::array<char, 64> buf{};
  const ssize_t n = ReadSmallProcFile(path, buf.data(), buf.size() - 1);
  if (n <= 0) {
    return 0;
  }
  std::string_view text(buf.data(), static_cast<size_t>(n));
  text = text.substr(0, text.find('\n'));
  while (!text.empty() && (text.back() == '\r' || text.back() == ' ')) {
    text.remove_suffix(1);
  }
  if (text.empty() || text == "max") {
    return 0;
  }
  uint64_t value = 0;
  const auto res =
      std::from_chars(text.data(), text.data() + text.size(), value);
  if (res.ec != std::errc{} || res.ptr != text.data() + text.size() ||
      value >= (1ULL << 60)) {
    return 0;
  }
  return value;
}
#endif
}  // namespace

uint64_t CurrentProcessRssBytes() noexcept {
#ifdef TINYLAMB_OS_WINDOWS
  PROCESS_MEMORY_COUNTERS pmc{};
  return ::GetProcessMemoryInfo(::GetCurrentProcess(), &pmc, sizeof(pmc))
             ? static_cast<uint64_t>(pmc.WorkingSetSize)
             : 0;
#elif defined(__APPLE__)
  mach_task_basic_info info{};
  mach_msg_type_number_t count = MACH_TASK_BASIC_INFO_COUNT;
  return ::task_info(::mach_task_self(), MACH_TASK_BASIC_INFO,
                     reinterpret_cast<task_info_t>(&info),
                     &count) == KERN_SUCCESS
             ? static_cast<uint64_t>(info.resident_size)
             : 0;
#elif defined(__linux__)
  std::array<char, 512> buf{};
  const ssize_t n =
      ReadSmallProcFile("/proc/self/statm", buf.data(), buf.size() - 1);
  if (n <= 0) {
    return 0;
  }
  const char* p = buf.data();
  const char* const buf_end = buf.data() + static_cast<size_t>(n);
  uint64_t size_pages = 0;
  uint64_t resident_pages = 0;
  if (!ParseNextU64(p, buf_end, size_pages) || p >= buf_end ||
      (*p != ' ' && *p != '\t') || !ParseNextU64(p, buf_end, resident_pages)) {
    return 0;
  }
  static const long page_size = ::sysconf(_SC_PAGESIZE);
  return page_size > 0 ? SaturatingMulU64(resident_pages,
                                          static_cast<uint64_t>(page_size))
                       : 0;
#else
  return 0;
#endif
}

uint64_t CurrentProcessAnonRssBytes() noexcept {
#ifdef __linux__
  std::array<char, 512> buf{};
  const ssize_t n =
      ReadSmallProcFile("/proc/self/statm", buf.data(), buf.size() - 1);
  if (n <= 0) {
    return 0;
  }
  const char* p = buf.data();
  const char* const buf_end = buf.data() + static_cast<size_t>(n);
  const auto next_field = [&](uint64_t& out) noexcept {
    return p < buf_end && (*p == ' ' || *p == '\t') &&
           ParseNextU64(p, buf_end, out);
  };
  uint64_t size_pages = 0;
  uint64_t resident_pages = 0;
  uint64_t shared_pages = 0;
  if (!ParseNextU64(p, buf_end, size_pages) || !next_field(resident_pages) ||
      !next_field(shared_pages)) {
    return 0;
  }
  static const long page_size = ::sysconf(_SC_PAGESIZE);
  const uint64_t anon_pages =
      resident_pages > shared_pages ? resident_pages - shared_pages : 0;
  return page_size > 0
             ? SaturatingMulU64(anon_pages, static_cast<uint64_t>(page_size))
             : 0;
#else
  return CurrentProcessRssBytes();
#endif
}

uint64_t PeakProcessRssBytes() noexcept {
#ifdef TINYLAMB_OS_WINDOWS
  PROCESS_MEMORY_COUNTERS pmc{};
  return ::GetProcessMemoryInfo(::GetCurrentProcess(), &pmc, sizeof(pmc))
             ? static_cast<uint64_t>(pmc.PeakWorkingSetSize)
             : 0;
#elif defined(__APPLE__) || defined(__linux__)
  struct rusage ru{};
  if (::getrusage(RUSAGE_SELF, &ru) != 0 || ru.ru_maxrss <= 0) {
    return 0;
  }
#ifdef __APPLE__
  return static_cast<uint64_t>(ru.ru_maxrss);
#else
  return static_cast<uint64_t>(ru.ru_maxrss) * 1024ULL;
#endif
#else
  return 0;
#endif
}

bool ReleaseFreeHeapToOs() noexcept {
#if defined(TINYLAMB_HAVE_MIMALLOC_COLLECT) || \
    (defined(__linux__) && defined(__GLIBC__))
  static std::atomic<int64_t> last_purge_ns{0};
  static std::atomic<bool> purge_in_flight{false};
  const int64_t now_ns = NowNs();
  if (now_ns - last_purge_ns.load(std::memory_order_relaxed) < 20'000'000LL) {
    return false;
  }
  bool expected = false;
  if (!purge_in_flight.compare_exchange_strong(expected, true,
                                               std::memory_order_acq_rel)) {
    return false;
  }
#ifdef TINYLAMB_HAVE_MIMALLOC_COLLECT
  mi_collect(/*force=*/true);
#endif
#if defined(__linux__) && defined(__GLIBC__)
  (void)::malloc_trim(0);
#endif
  last_purge_ns.store(NowNs(), std::memory_order_relaxed);
  purge_in_flight.store(false, std::memory_order_release);
  return true;
#else
  return false;
#endif
}

uint64_t PhysicalMemoryBytes() noexcept {
#if defined(__linux__) || defined(__APPLE__)
  static const uint64_t host_bytes = []() noexcept -> uint64_t {
    const long pages = ::sysconf(_SC_PHYS_PAGES);
    const long page_size = ::sysconf(_SC_PAGESIZE);
    return (pages > 0 && page_size > 0)
               ? SaturatingMulU64(static_cast<uint64_t>(pages),
                                  static_cast<uint64_t>(page_size))
               : 0;
  }();
#ifdef __linux__
  constexpr int64_t kPhysicalMemoryTtlNs = 5'000'000'000LL;
  static std::atomic<uint64_t> cached_bytes{0};
  static std::atomic<int64_t> cached_at_ns{0};
  static std::atomic<bool> has_cached{false};
  const int64_t now_ns = NowNs();
  if (has_cached.load(std::memory_order_acquire)) {
    const int64_t last_ns = cached_at_ns.load(std::memory_order_relaxed);
    if (now_ns >= last_ns && now_ns - last_ns < kPhysicalMemoryTtlNs) {
      return cached_bytes.load(std::memory_order_relaxed);
    }
  }
  uint64_t total = host_bytes;
  for (const char* path : {"/sys/fs/cgroup/memory.max",
                           "/sys/fs/cgroup/memory/memory.limit_in_bytes"}) {
    const uint64_t limit = ReadCgroupMemoryLimit(path);
    if (limit > 0 && (total == 0 || limit < total)) {
      total = limit;
    }
  }
  cached_bytes.store(total, std::memory_order_relaxed);
  cached_at_ns.store(now_ns, std::memory_order_relaxed);
  has_cached.store(true, std::memory_order_release);
  return total;
#else
  return host_bytes;
#endif
#elif defined(TINYLAMB_OS_WINDOWS)
  static const uint64_t host_bytes = []() noexcept -> uint64_t {
    MEMORYSTATUSEX st{};
    st.dwLength = sizeof(st);
    return ::GlobalMemoryStatusEx(&st) ? static_cast<uint64_t>(st.ullTotalPhys)
                                       : 0;
  }();
  return host_bytes;
#else
  return 0;
#endif
}

}  // namespace tinylamb::platform
