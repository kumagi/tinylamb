/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "query/googlesql_frontend.hpp"

#include "common/platform/os.hpp"
#include "common/platform/process.hpp"
#include "common/platform/socket.hpp"

#ifdef TINYLAMB_OS_POSIX
#include <fcntl.h>
// NOLINTNEXTLINE(modernize-deprecated-headers) POSIX sigset_t APIs
#include <signal.h>
#include <sys/stat.h>
#include <sys/uio.h>
#include <sys/un.h>
#include <sys/wait.h>
#include <unistd.h>
#elif defined(TINYLAMB_OS_WINDOWS)
#include <windows.h>
#endif

#include <algorithm>
#include <array>
#include <atomic>
#include <cctype>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <initializer_list>
#include <limits>
#include <list>
#include <mutex>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/hash.hpp"
#include "common/memory_budget.hpp"
#include "common/string_util.hpp"
#include "common/unwind_guard.hpp"
#include "transaction/transaction.hpp"

#if defined(TINYLAMB_GOOGLESQL_EXECUTABLE) && \
    (defined(TINYLAMB_OS_POSIX) || defined(TINYLAMB_OS_WINDOWS))
#define GOOGLESQL_FRONTEND_ENABLED 1
#else
#define GOOGLESQL_FRONTEND_ENABLED 0
#endif

namespace tinylamb {
namespace {

using std::string;
using std::string_view;
constexpr size_t kNpos = string_view::npos;

template <typename Fn>
void ForEachLine(string_view text, Fn&& fn) {
  for (size_t start = 0; start < text.size();) {
    const size_t nl = text.find('\n', start);
    const size_t end = nl == kNpos ? text.size() : nl;
    if (!fn(text.substr(start, end - start), start, end) || nl == kNpos) {
      return;
    }
    start = nl + 1;
  }
}

size_t LineIndentAt(string_view text, size_t pos) noexcept {
  const size_t nl = text.rfind('\n', pos);
  const size_t start = nl == kNpos ? 0 : nl + 1;
  return std::min(text.find_first_not_of(' ', start), text.size()) - start;
}

#if GOOGLESQL_FRONTEND_ENABLED

namespace fs = std::filesystem;
using Clock = std::chrono::steady_clock;
using TimePoint = Clock::time_point;
using std::chrono::milliseconds;
using std::chrono::seconds;
using Result = GoogleSqlParseResult;

constexpr string_view kAsciiWs = " \t\n\r\f\v";
constexpr string_view kSqlWs = " \t\n\r";
constexpr size_t kParseCacheShards = 16;
constexpr size_t kMaxCachedStatementsPerShard = 1024 / kParseCacheShards;
constexpr size_t kMaxParseCacheBytesPerShard = 4ULL << 20;
constexpr size_t kMaxParseCacheKeyBytesPerShard = 4ULL << 20;
constexpr seconds kNegativeCacheTtl{1};
constexpr seconds kParseTimeout{5};
constexpr size_t kMaxChildOutputBytes = 64U << 20;
constexpr size_t kChildReadBufferBytes = size_t{64} * 1024;
constexpr size_t kMaxDistinctOnDepth = 32;

Result Fail(string error, bool retryable = false, bool not_impl = false) {
  Result r;
  r.error = std::move(error);
  r.retryable = retryable;
  r.not_implemented = not_impl;
  return r;
}
Result RetryableFail(string error) { return Fail(std::move(error), true); }

size_t SkipChars(string_view s, size_t p, string_view chars = kAsciiWs,
                 size_t limit = kNpos) noexcept {
  const size_t end = std::min(s.size(), limit);
  return p >= end ? end : std::min(s.find_first_not_of(chars, p), end);
}
size_t SkipCharsBack(string_view s, size_t p,
                     string_view chars = kAsciiWs) noexcept {
  const size_t r = s.substr(0, p).find_last_not_of(chars);
  return r == kNpos ? 0 : r + 1;
}
string_view TrimLeftLine(string_view line) noexcept {
  return line.substr(SkipChars(line, 0, " \t\r"));
}

// Stdout and stderr share one pipe; return the first non-empty line that is
// not WARNING:/INFO: (either an error line or the AST root, so multi-line
// literals containing "ERROR:" are never misclassified as parse failures).
string_view FirstNonInfoLine(string_view output) {
  string_view found;
  ForEachLine(output, [&](string_view raw, size_t, size_t) {
    const string_view l = TrimLeftLine(raw);
    if (!l.empty() && !l.starts_with("WARNING:") && !l.starts_with("INFO:")) {
      found = l;
      return false;
    }
    return true;
  });
  return found;
}
string_view ParserErrorLine(string_view output) {
  const string_view l = FirstNonInfoLine(output);
  return (l.starts_with("ERROR:") || l.starts_with("Syntax error:"))
             ? l
             : string_view{};
}

// Strip execute_query CLI usage banners so diagnostics never leak tool flags.
string SanitizeParserError(string_view output) {
  string out;
  const bool has_err = !ParserErrorLine(output).empty();
  ForEachLine(output, [&](string_view raw, size_t, size_t) {
    const string_view line =
        has_err ? TrimLeftLine(raw) : TrimAsciiWhitespace(raw);
    if (line.starts_with("Usage:") || line.starts_with("Pass --help")) {
      return true;
    }
    if (has_err) {
      out.append(out.empty() ? "" : "\n").append(raw);
      return true;
    }
    if (!line.empty()) {
      out.assign(line);
      return false;
    }
    return true;
  });
  return (!has_err && out.empty()) ? "GoogleSQL parser failed" : out;
}

// T1811: only whitespace-only SQL may legitimately exit 0 with no AST output.
Result FinalizeParserOutput(string_view sql, string output, bool truncated,
                            bool nonzero_exit, bool check_exit_first = false) {
  if ((check_exit_first && nonzero_exit) ||
      (!truncated && (nonzero_exit || !ParserErrorLine(output).empty()))) {
    return Fail(SanitizeParserError(output));
  }
  if (truncated) {
    return Fail("GoogleSQL parser output exceeds the size limit");
  }
  if (FirstNonInfoLine(output).empty() &&
      sql.find_first_not_of(kAsciiWs) != kNpos) {
    return Fail("GoogleSQL parser exited 0 without output for non-empty SQL");
  }
  return {.ok = true, .ast = std::move(output), .source_sql = {}, .error = {}};
}

const char* NonEmptyEnv(const char* name) {
  const char* env = platform::GetEnv(name);
  return (env != nullptr && *env != '\0') ? env : nullptr;
}
size_t ParseMaxCachedStatementsPerShard(const char* env) noexcept {
  if (env == nullptr || env[0] < '0' || env[0] > '9') {
    return kMaxCachedStatementsPerShard;
  }
  const auto val = platform::ParseUnsignedSizeEnv(env);
  return (val && *val >= kParseCacheShards) ? *val / kParseCacheShards
                                            : kMaxCachedStatementsPerShard;
}
seconds ParsePositiveSecondsEnv(
    const char* name, seconds fallback,
    long max_val = std::numeric_limits<long>::max()) {
  if (const char* env = platform::GetEnv(name)) {
    char* end = nullptr;
    errno = 0;
    const long val = std::strtol(env, &end, 10);
    if (errno == 0 && val > 0 && val <= max_val && end != env && *end == '\0') {
      return seconds(val);
    }
  }
  return fallback;
}
// Re-read per parse so tests can raise it; cap at 30d to avoid ns overflow.
seconds ParseTimeoutSeconds() {
  return ParsePositiveSecondsEnv("TINYLAMB_PARSE_TIMEOUT_SEC", kParseTimeout,
                                 30L * 24 * 3600);
}
std::optional<TimePoint> ThreadStatementDeadline() noexcept {
  const int64_t ns = Transaction::ThreadStatementDeadlineNs();
  return ns > 0 ? std::optional(TimePoint(std::chrono::nanoseconds(ns)))
                : std::nullopt;
}
TimePoint EffectiveParseDeadline(TimePoint base) noexcept {
  const auto stmt = ThreadStatementDeadline();
  return stmt ? std::min(base, *stmt) : base;
}
bool IsStatementTimedOut(TimePoint now) noexcept {
  const auto stmt = ThreadStatementDeadline();
  return stmt.has_value() && now >= *stmt;
}
Result TimeoutFailure(TimePoint now) {
  return IsStatementTimedOut(now) ? Fail("statement timeout exceeded")
                                  : RetryableFail("GoogleSQL parser timed out");
}

template <typename Pred>
bool WaitWithDeadline(std::condition_variable& cv,
                      std::unique_lock<std::mutex>& lock,
                      std::optional<TimePoint> deadline, Pred&& pred) {
  if (deadline) {
    return cv.wait_until(lock, *deadline, std::forward<Pred>(pred));
  }
  cv.wait(lock, std::forward<Pred>(pred));
  return true;
}

template <typename S>
struct CacheKey {
  S bin_id;
  S sql;
  [[nodiscard]] size_t ByteSize() const noexcept {
    return bin_id.size() + 1U + sql.size();
  }
};
using ParseCacheKey = CacheKey<string>;
using ParseCacheKeyView = CacheKey<string_view>;

struct ParseCacheKeyHash {
  using is_transparent = void;
  size_t operator()(const auto& k) const noexcept {
    return static_cast<size_t>(HashCombine64(std::hash<string_view>{}(k.bin_id),
                                             std::hash<string_view>{}(k.sql)));
  }
};
struct ParseCacheKeyEqual {
  using is_transparent = void;
  bool operator()(const auto& a, const auto& b) const noexcept {
    return a.bin_id == b.bin_id && a.sql == b.sql;
  }
};
struct PositiveCacheEntry {
  ParseCacheKey key;
  string ast;
  string source_sql;
  size_t charged_bytes{0};
};
struct NegativeCacheEntry {
  TimePoint failed_at;
  size_t charged_bytes{0};
};

using NegativeCacheMap =
    std::unordered_map<ParseCacheKey, NegativeCacheEntry, ParseCacheKeyHash,
                       ParseCacheKeyEqual>;

struct alignas(64) ParseShard {
  std::mutex mutex;
  std::condition_variable parse_finished;
  std::unordered_set<ParseCacheKey, ParseCacheKeyHash, ParseCacheKeyEqual>
      pending;
  // Front = MRU. Erase from `positive_index` before `positive_lru`.
  std::list<PositiveCacheEntry> positive_lru;
  std::unordered_map<ParseCacheKeyView, std::list<PositiveCacheEntry>::iterator,
                     ParseCacheKeyHash, ParseCacheKeyEqual>
      positive_index;
  size_t cached_bytes{0};
  NegativeCacheMap negative_cache;
  size_t negative_key_bytes{0};
};

size_t ReleaseBudget(size_t& counter, size_t bytes) noexcept {
  counter -= std::min(counter, bytes);
  ProcessMemoryBudget::Global().Release(MemoryPoolKind::kColumnar, bytes);
  return bytes;
}

class ParseCacheState {
 public:
  static ParseCacheState& Instance() {
    static ParseCacheState state;
    return state;
  }
  ParseCacheState(const ParseCacheState&) = delete;
  ParseCacheState& operator=(const ParseCacheState&) = delete;
  ParseCacheState(ParseCacheState&&) = delete;
  ParseCacheState& operator=(ParseCacheState&&) = delete;

  ParseShard& ShardFor(const ParseCacheKeyView& key) {
    return shards_[ParseCacheKeyHash{}(key) % kParseCacheShards];
  }

  static size_t EvictPositiveLocked(
      ParseShard& s, std::list<PositiveCacheEntry>::iterator it) noexcept {
    s.positive_index.erase({it->key.bin_id, it->key.sql});
    const size_t bytes = it->charged_bytes;
    s.positive_lru.erase(it);
    return ReleaseBudget(s.cached_bytes, bytes);
  }

  static size_t EvictNegativeLocked(ParseShard& s,
                                    NegativeCacheMap::iterator it) noexcept {
    const size_t bytes = it->second.charged_bytes;
    s.negative_cache.erase(it);
    return ReleaseBudget(s.negative_key_bytes, bytes);
  }

  size_t Reclaim(size_t target) noexcept {
    size_t freed = 0;
    const size_t start =
        target == 0 ? 0
                    : reclaim_cursor_.fetch_add(1, std::memory_order_relaxed) %
                          kParseCacheShards;
    for (size_t i = 0; i < kParseCacheShards && freed < target; ++i) {
      ParseShard& s = shards_[(start + i) % kParseCacheShards];
      std::unique_lock lock(s.mutex, std::try_to_lock);
      if (!lock.owns_lock()) {
        continue;
      }
      while (!s.positive_lru.empty() && freed < target) {
        freed += EvictPositiveLocked(s, std::prev(s.positive_lru.end()));
      }
      while (!s.negative_cache.empty() && freed < target) {
        freed += EvictNegativeLocked(s, s.negative_cache.begin());
      }
    }
    return freed;
  }

  void Clear() {
    for (ParseShard& s : shards_) {
      std::scoped_lock lock(s.mutex);
      const size_t total = s.cached_bytes + s.negative_key_bytes;
      s.positive_index.clear();
      s.positive_lru.clear();
      s.negative_cache.clear();
      s.cached_bytes = s.negative_key_bytes = 0;
      ProcessMemoryBudget::Global().Release(MemoryPoolKind::kColumnar, total);
    }
  }

  template <typename Fn>
  [[nodiscard]] size_t SumShards(Fn&& fn) {
    size_t total = 0;
    for (ParseShard& s : shards_) {
      std::scoped_lock lock(s.mutex);
      total += fn(s);
    }
    return total;
  }

 private:
  ParseCacheState()
      : reclaim_hook_(ReclaimStage::kQueryMetadataCache,
                      [this](size_t n) { return Reclaim(n); }) {}
  ~ParseCacheState() {
    reclaim_hook_.Reset();
    Clear();
  }
  std::array<ParseShard, kParseCacheShards> shards_{};
  std::atomic<size_t> reclaim_cursor_{0};
  ScopedReclaimHook reclaim_hook_;
};

// Bounds child concurrency independently of cache shard hashing.
struct ParseProcessSlots {
  std::mutex mutex;
  std::condition_variable ready;
  size_t running{0};

  [[nodiscard]] bool TryAcquire(std::optional<TimePoint> dl) {
    std::unique_lock lk(mutex);
    if (!WaitWithDeadline(ready, lk, dl,
                          [this] { return running < kParseCacheShards; })) {
      return false;
    }
    ++running;
    return true;
  }
  void Release() {
    {
      std::scoped_lock lk(mutex);
      --running;
    }
    ready.notify_one();
  }
} parse_process_slots;

fs::path ResolveGoogleSqlExecutable(bool use_env = true) {
  if (use_env) {
    if (const char* env = NonEmptyEnv("TINYLAMB_GOOGLESQL_BIN")) {
      return {env};
    }
  }
  fs::path configured(TINYLAMB_GOOGLESQL_EXECUTABLE);
  std::error_code ec;
  if (fs::exists(configured, ec)) {
    return configured;
  }
  const fs::path exe_dir = platform::CurrentExecutablePath().parent_path();
#ifdef TINYLAMB_OS_WINDOWS
  constexpr const char* kSibling = "execute_query.exe";
#else
  constexpr const char* kSibling = "execute_query";
#endif
  return (!exe_dir.empty() && fs::exists(exe_dir / kSibling, ec))
             ? exe_dir / kSibling
             : configured;
}

string BuildParserBinaryIdentity(const fs::path& exe_path) {
  string id = exe_path.string();
  auto append = [&](char sep, auto v) {
    id.push_back(sep);
    AppendInteger(id, v);
  };
#ifdef TINYLAMB_OS_POSIX
  struct stat st{};
  if (::stat(id.c_str(), &st) == 0) {
    append('\0', static_cast<uint64_t>(st.st_dev));
    append(':', static_cast<uint64_t>(st.st_ino));
    append(':', static_cast<uint64_t>(st.st_size));
    append(':', static_cast<int64_t>(st.st_mtime));
#ifdef __linux__
    append('.', static_cast<int64_t>(st.st_mtim.tv_nsec));
#endif
  }
#elif defined(TINYLAMB_OS_WINDOWS)
  std::error_code ec;
  if (const auto sz = fs::file_size(exe_path, ec); !ec) {
    append('\0', sz);
  }
  ec.clear();
  if (const auto mt = fs::last_write_time(exe_path, ec); !ec) {
    append(':', mt.time_since_epoch().count());
  }
#endif
  return id;
}

// Stable view of the active parser binary identity without stat() on cache
// hits.
string_view CachedParserBinaryIdentityView() {
  const char* env = NonEmptyEnv("TINYLAMB_GOOGLESQL_BIN");
  if (env == nullptr) {
    static const string kDefault =
        BuildParserBinaryIdentity(ResolveGoogleSqlExecutable(false));
    return kDefault;
  }
  thread_local string tl_path, tl_id;
  if (tl_path != env || tl_id.empty()) {
    tl_path.assign(env);
    tl_id = BuildParserBinaryIdentity(fs::path(tl_path));
  }
  return tl_id;
}

#ifdef TINYLAMB_OS_WINDOWS

Result ParseRawSubprocess(string_view sql) {
  struct ScopedHandle {
    HANDLE h = INVALID_HANDLE_VALUE;
    ~ScopedHandle() { Reset(); }
    void Reset() {
      if (h != INVALID_HANDLE_VALUE && h != nullptr) {
        ::CloseHandle(std::exchange(h, INVALID_HANDLE_VALUE));
      }
    }
    HANDLE Release() { return std::exchange(h, INVALID_HANDLE_VALUE); }
  };
  const fs::path exe_path = ResolveGoogleSqlExecutable();
  std::wstring cmdline = L"\"" + exe_path.wstring() + L"\" --mode=parse -";
  SECURITY_ATTRIBUTES sa{sizeof(sa), nullptr, TRUE};
  ScopedHandle in_r, in_w, out_r, out_w;
  if (!::CreatePipe(&in_r.h, &in_w.h, &sa, 0) ||
      !::CreatePipe(&out_r.h, &out_w.h, &sa, 0)) {
    return RetryableFail("cannot create GoogleSQL pipe");
  }
  (void)::SetHandleInformation(in_w.h, HANDLE_FLAG_INHERIT, 0);
  if (!::SetHandleInformation(out_r.h, HANDLE_FLAG_INHERIT, 0)) {
    return RetryableFail("cannot clear inherit flag on GoogleSQL stdout pipe");
  }
  STARTUPINFOW si{};
  si.cb = sizeof(si);
  si.dwFlags = STARTF_USESTDHANDLES;
  si.hStdInput = in_r.h;
  si.hStdOutput = si.hStdError = out_w.h;
  PROCESS_INFORMATION pi{};
  const BOOL started =
      ::CreateProcessW(exe_path.c_str(), cmdline.data(), nullptr, nullptr, TRUE,
                       CREATE_NO_WINDOW, nullptr, nullptr, &si, &pi);
  in_r.Reset();
  out_w.Reset();
  if (!started) {
    return RetryableFail("cannot start GoogleSQL");
  }
  const UnwindGuard close_proc([&] {
    ::CloseHandle(pi.hThread);
    ::CloseHandle(pi.hProcess);
  });
  auto terminate = [&] {
    (void)::TerminateProcess(pi.hProcess, 1);
    (void)::WaitForSingleObject(pi.hProcess, INFINITE);
  };
  string output;
  bool truncated = false;
  std::thread writer;
  std::thread reader;
  try {
    const HANDLE in_raw = in_w.h;
    writer = std::thread([in_raw, sql] {
      for (size_t off = 0; off < sql.size();) {
        const auto chunk = static_cast<DWORD>(
            std::min<size_t>(sql.size() - off, kChildReadBufferBytes));
        DWORD n = 0;
        if (!::WriteFile(in_raw, sql.data() + off, chunk, &n, nullptr)) {
          break;
        }
        off += n;
      }
      ::CloseHandle(in_raw);
    });
    (void)in_w.Release();
    const HANDLE out_raw = out_r.h;
    reader = std::thread([out_raw, &output, &truncated] {
      std::array<char, kChildReadBufferBytes> buf{};
      DWORD n = 0;
      while (::ReadFile(out_raw, buf.data(), static_cast<DWORD>(buf.size()), &n,
                        nullptr) &&
             n != 0) {
        output.append(buf.data(), n);
        if (output.size() > kMaxChildOutputBytes) {
          truncated = true;
          break;
        }
      }
      ::CloseHandle(out_raw);
    });
    (void)out_r.Release();
  } catch (...) {
    terminate();
    if (writer.joinable()) {
      writer.join();
    }
    return RetryableFail("cannot start parser pipe workers");
  }
  const auto now = Clock::now();
  const auto deadline = EffectiveParseDeadline(now + ParseTimeoutSeconds());
  const auto rem_ms =
      deadline <= now
          ? 0LL
          : std::chrono::duration_cast<milliseconds>(deadline - now).count();
  const bool timed_out =
      ::WaitForSingleObject(pi.hProcess, static_cast<DWORD>(rem_ms)) ==
      WAIT_TIMEOUT;
  if (timed_out) {
    terminate();
  }
  writer.join();
  reader.join();
  DWORD exit_code = 1;
  (void)::GetExitCodeProcess(pi.hProcess, &exit_code);
  return timed_out ? TimeoutFailure(Clock::now())
                   : FinalizeParserOutput(sql, std::move(output), truncated,
                                          exit_code != 0);
}

#else  // TINYLAMB_OS_POSIX

constexpr seconds kZygoteRetryDelay{5};
std::atomic<TimePoint> zygote_retry_after{TimePoint::min()};

bool IsZygoteInCooldown() noexcept {
  const auto t = zygote_retry_after.load(std::memory_order_relaxed);
  return t != TimePoint::min() && Clock::now() < t;
}
void RecordZygoteCooldown(TimePoint now = Clock::now()) noexcept {
  zygote_retry_after.store(now + kZygoteRetryDelay, std::memory_order_relaxed);
}
bool IsWouldBlock(int e) noexcept { return e == EAGAIN || e == EWOULDBLOCK; }
bool IsTransient(int e) noexcept { return e == EINTR || IsWouldBlock(e); }
void CloseFd(int& fd) noexcept {
  if (fd >= 0) {
    ::close(std::exchange(fd, -1));
  }
}
void SetNonBlocking(int fd) noexcept {
  if (const int flags = ::fcntl(fd, F_GETFL, 0); flags >= 0) {
    (void)::fcntl(fd, F_SETFL, flags | O_NONBLOCK);
  }
}
int PollTimeoutMs(TimePoint deadline, int cap_ms = 100) noexcept {
  const auto rem = deadline - Clock::now();
  const int64_t ms =
      rem <= Clock::duration::zero()
          ? 1
          : std::chrono::duration_cast<milliseconds>(rem).count();
  return std::max(1, static_cast<int>(std::min<int64_t>(ms, cap_ms)));
}
bool WaitForPoll(int fd, short events, TimePoint deadline, int cap_ms = 100) {
  while (Clock::now() < deadline) {
    pollfd pfd{.fd = fd, .events = events, .revents = 0};
    const int r = ::poll(&pfd, 1, PollTimeoutMs(deadline, cap_ms));
    if (r != 0 && (r > 0 || errno != EINTR)) {
      return r > 0;
    }
  }
  return false;
}
// Returns 1 if reaped, -1 if ECHILD (already reaped), 0 if still running.
int WaitPidNoHang(pid_t child, int* st) noexcept {
  for (;;) {
    const pid_t w = ::waitpid(child, st, WNOHANG);
    if (w == child) {
      return 1;
    }
    if (w < 0) {
      if (errno == EINTR) {
        continue;
      }
      return errno == ECHILD ? -1 : 0;
    }
    return 0;
  }
}
void KillAndReap(pid_t child) noexcept {
  ::kill(child, SIGKILL);
  int st = 0;
  while (::waitpid(child, &st, 0) < 0 && errno == EINTR) {
  }
}
void TerminateAndReap(pid_t child) {
  ::kill(child, SIGTERM);
  int st = 0;
  for (int i = 0; i < 25; ++i) {
    if (WaitPidNoHang(child, &st) != 0) {
      return;
    }
    std::this_thread::sleep_for(milliseconds(2));
  }
  KillAndReap(child);
}
void RemoveSockAndDir(const string& sock, const string& dir) noexcept {
  if (!sock.empty()) {
    ::unlink(sock.c_str());
  }
  if (!dir.empty()) {
    ::rmdir(dir.c_str());
  }
}
bool FillUnixAddr(const char* path, sockaddr_un* addr) noexcept {
  if (std::strlen(path) >= sizeof(addr->sun_path)) {
    return false;
  }
  addr->sun_family = AF_UNIX;
  std::strncpy(addr->sun_path, path, sizeof(addr->sun_path) - 1);
  return true;
}

int ConnectUnixAddr(const sockaddr_un& addr, TimePoint deadline, int cap_ms,
                    bool retry, bool* open_failed = nullptr) {
  const int sock =
      platform::OpenSocket(AF_UNIX, SOCK_STREAM, 0, {.nonblocking = true});
  if (sock < 0) {
    if (open_failed != nullptr) {
      *open_failed = true;
    }
    return -1;
  }
  bool ok = ::connect(sock, reinterpret_cast<const sockaddr*>(&addr),
                      sizeof(addr)) == 0;
  if (!ok && (errno == EINPROGRESS || IsWouldBlock(errno))) {
    pollfd pfd{.fd = sock, .events = POLLOUT, .revents = 0};
    const bool ready =
        retry ? WaitForPoll(sock, POLLOUT, deadline, cap_ms)
              : (::poll(&pfd, 1, PollTimeoutMs(deadline, cap_ms)) > 0 &&
                 (pfd.revents & POLLOUT) != 0);
    int so_err = 0;
    socklen_t len = sizeof(so_err);
    ok = ready &&
         ::getsockopt(sock, SOL_SOCKET, SO_ERROR, &so_err, &len) == 0 &&
         so_err == 0;
  }
  if (!ok) {
    ::close(sock);
    return -1;
  }
  return sock;
}

// Spawns via posix_spawn (never multithreaded fork). Redirects stdio to
// /dev/null when `in_fd < 0`, otherwise dup2s `in_fd` -> 0 and `out_fd` -> 1,2.
int SpawnProcess(const char* exe, char* const* argv, int in_fd, int out_fd,
                 pid_t* child) {
  posix_spawn_file_actions_t act{};
  if (const int err = posix_spawn_file_actions_init(&act); err != 0) {
    return err;
  }
  const UnwindGuard free_act([&] { posix_spawn_file_actions_destroy(&act); });
  for (const int dst : {STDIN_FILENO, STDOUT_FILENO, STDERR_FILENO}) {
    const bool is_in = dst == STDIN_FILENO;
    const int err =
        in_fd < 0 ? posix_spawn_file_actions_addopen(
                        &act, dst, "/dev/null", is_in ? O_RDONLY : O_WRONLY, 0)
                  : posix_spawn_file_actions_adddup2(
                        &act, is_in ? in_fd : out_fd, dst);
    if (err != 0) {
      return err;
    }
  }
  posix_spawnattr_t attr{};
  if (const int err = platform::InitSpawnAttributes(&attr); err != 0) {
    return err;
  }
  const UnwindGuard free_attr([&] { posix_spawnattr_destroy(&attr); });
  return posix_spawn(child, exe, &act, &attr, argv, platform::Environment());
}

// Blocks SIGPIPE for the scope and drains any newly queued SIGPIPE on exit.
class BlockedSigPipe {
 public:
  BlockedSigPipe() {
    sigemptyset(&set_);
    sigaddset(&set_, SIGPIPE);
    sigset_t before{};
    had_pending_ =
        ::sigpending(&before) == 0 && sigismember(&before, SIGPIPE) > 0;
    pthread_sigmask(SIG_BLOCK, &set_, &old_);
  }
  ~BlockedSigPipe() {
    sigset_t pending{};
    if (!had_pending_ && sigismember(&old_, SIGPIPE) == 0 &&
        ::sigpending(&pending) == 0 && sigismember(&pending, SIGPIPE) > 0) {
      int sig = 0;
      (void)::sigwait(&set_, &sig);
    }
    pthread_sigmask(SIG_SETMASK, &old_, nullptr);
  }
  BlockedSigPipe(const BlockedSigPipe&) = delete;
  BlockedSigPipe& operator=(const BlockedSigPipe&) = delete;
  BlockedSigPipe(BlockedSigPipe&&) = delete;
  BlockedSigPipe& operator=(BlockedSigPipe&&) = delete;

 private:
  sigset_t set_{};
  sigset_t old_{};
  bool had_pending_{false};
};

// Fork-safe per-process persistent GoogleSQL parser daemon (`--zygote_sock=`).
// Falls back to per-query posix_spawn for stock `execute_query`.
// NOLINTNEXTLINE(cppcoreguidelines-special-member-functions)
class AutoZygoteManager {
 public:
  static AutoZygoteManager& Instance() {
    static AutoZygoteManager instance;
    return instance;
  }
  ~AutoZygoteManager() { Shutdown(true); }

  string EnsureSocketPath(TimePoint deadline) {
    const char* disable = platform::GetEnv("TINYLAMB_DISABLE_AUTO_ZYGOTE");
    if (IsZygoteInCooldown() ||
        NonEmptyEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK") != nullptr ||
        NonEmptyEnv("TINYLAMB_GOOGLESQL_BIN") != nullptr ||
        (disable != nullptr && std::strcmp(disable, "1") == 0)) {
      return {};
    }
    std::scoped_lock lk(mu_);
    const pid_t self = ::getpid();
    if (owner_pid_ != 0 && owner_pid_ != self) {
      ResetLocked(/*remove_files=*/false, /*clear_disabled=*/true);
    }
    if (disabled_ || (pid_ > 0 && !sock_path_.empty())) {
      return disabled_ ? string{} : sock_path_;
    }
    const string exe = ResolveGoogleSqlExecutable().string();
    std::error_code ec;
    if (exe.empty() || !fs::exists(exe, ec)) {
      disabled_ = true;
      return {};
    }
    // Transient mkdtemp failure must not permanently disable auto-zygote.
    string dir = frontend_detail::CreateAutoZygoteTempDir();
    if (dir.empty()) {
      return {};
    }
    string sock = dir + "/z.sock";
    UnwindGuard cleanup_tmp([&] { RemoveSockAndDir(sock, dir); });
    sockaddr_un addr{};
    if (!FillUnixAddr(sock.c_str(), &addr)) {
      disabled_ = true;
      return {};
    }
    pid_t child = -1;
    string arg0 = exe;
    string arg1 = "--zygote_sock=" + sock;
    std::array<char*, 3> argv = {arg0.data(), arg1.data(), nullptr};
    const int err = SpawnProcess(exe.c_str(), argv.data(), -1, -1, &child);
    if (err != 0 || child <= 0) {
      disabled_ =
          err == ENOENT || err == EACCES || err == ENOEXEC || err == ENOTDIR;
      return {};
    }
    bool timed_out = false;
    for (int iter = 0; iter < 100; ++iter) {
      if (Clock::now() >= deadline) {
        timed_out = true;
        break;
      }
      int st = 0;
      if (const int wr = WaitPidNoHang(child, &st); wr != 0) {
        // Disable permanently only on non-zero exit (unsupported flag).
        disabled_ = wr > 0 && WIFEXITED(st) && WEXITSTATUS(st) != 0;
        return {};
      }
      if (const int fd = ConnectUnixAddr(addr, deadline, 10, false); fd >= 0) {
        ::close(fd);
        cleanup_tmp.Disarm();
        pid_ = child;
        owner_pid_ = self;
        sock_path_ = std::move(sock);
        dir_path_ = std::move(dir);
        failures_.store(0, std::memory_order_relaxed);
        static std::once_flag once;
        std::call_once(once, [] {
          // NOLINTNEXTLINE(cert-err33-c)
          std::atexit([] { AutoZygoteManager::Instance().Shutdown(true); });
        });
        return sock_path_;
      }
      const auto rem = deadline - Clock::now();
      if (rem <= Clock::duration::zero()) {
        timed_out = true;
        break;
      }
      std::this_thread::sleep_for(
          std::min<Clock::duration>(milliseconds(2), rem));
    }
    TerminateAndReap(child);
    disabled_ = !timed_out;
    return {};
  }

  void Shutdown(bool permanent = true) {
    std::scoped_lock lk(mu_);
    ShutdownLocked(permanent);
  }
  void OnConnectSuccess() noexcept {
    if (failures_.load(std::memory_order_relaxed) != 0) {
      failures_.store(0, std::memory_order_relaxed);
    }
  }
  void OnConnectFailure() {
    std::scoped_lock lk(mu_);
    if (owner_pid_ != ::getpid() || pid_ <= 0) {
      return;
    }
    int st = 0;
    if (WaitPidNoHang(pid_, &st) != 0) {
      RecordZygoteCooldown();
      ResetLocked(/*remove_files=*/true, /*clear_disabled=*/true);
    } else if (failures_.fetch_add(1, std::memory_order_relaxed) + 1 >= 3) {
      RecordZygoteCooldown();
      ShutdownLocked(false);
    }
  }

 private:
  void ResetLocked(bool remove_files, bool clear_disabled) {
    pid_ = -1;
    owner_pid_ = 0;
    disabled_ = disabled_ && !clear_disabled;
    failures_.store(0, std::memory_order_relaxed);
    if (remove_files) {
      RemoveSockAndDir(sock_path_, dir_path_);
    }
    sock_path_.clear();
    dir_path_.clear();
  }
  void ShutdownLocked(bool permanent) {
    disabled_ = disabled_ || permanent;
    if (owner_pid_ == ::getpid() && pid_ > 0) {
      TerminateAndReap(pid_);
      ResetLocked(/*remove_files=*/true, /*clear_disabled=*/false);
    }
  }

  std::mutex mu_;
  pid_t pid_{-1};
  pid_t owner_pid_{0};
  string sock_path_;
  string dir_path_;
  bool disabled_{false};
  std::atomic<uint32_t> failures_{0};
};

// Hands (stdin_fd, stdout_fd) to a zygote via SCM_RIGHTS; returns socket fd
// (which yields a 1-byte exit status) or -1 to fall back to posix_spawn.
int TryConnectZygote(int stdin_fd, int stdout_fd, TimePoint deadline) {
  if (IsZygoteInCooldown()) {
    return -1;
  }
  const char* sock_path = NonEmptyEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK");
  string auto_sock;
  const bool using_auto = sock_path == nullptr;
  if (using_auto) {
    auto_sock = AutoZygoteManager::Instance().EnsureSocketPath(deadline);
    if (auto_sock.empty()) {
      return -1;
    }
    sock_path = auto_sock.c_str();
  }
  sockaddr_un addr{};
  if (!FillUnixAddr(sock_path, &addr)) {
    return -1;
  }
  bool open_failed = false;
  const int sock = ConnectUnixAddr(addr, deadline, 100, true, &open_failed);
  if (sock < 0) {
    if (using_auto && !open_failed) {
      AutoZygoteManager::Instance().OnConnectFailure();
    }
    return -1;
  }
  std::array<int, 2> pass_fds = {stdin_fd, stdout_fd};
  char payload = 'x';
  iovec iov{.iov_base = &payload, .iov_len = 1};
  alignas(cmsghdr) std::array<char, CMSG_SPACE(sizeof(pass_fds))> cmsg_buf{};
  msghdr msg{};
  msg.msg_iov = &iov;
  msg.msg_iovlen = 1;
  msg.msg_control = cmsg_buf.data();
  msg.msg_controllen = cmsg_buf.size();
  cmsghdr* cmsg = CMSG_FIRSTHDR(&msg);
  cmsg->cmsg_level = SOL_SOCKET;
  cmsg->cmsg_type = SCM_RIGHTS;
  cmsg->cmsg_len = CMSG_LEN(sizeof(pass_fds));
  std::memcpy(CMSG_DATA(cmsg), pass_fds.data(), sizeof(pass_fds));

  ssize_t sent = -1;
  while (Clock::now() < deadline) {
    sent = platform::SendMsgNoSignal(sock, &msg);
    if (sent >= 0 || !IsTransient(errno) ||
        (errno != EINTR && !WaitForPoll(sock, POLLOUT, deadline))) {
      break;
    }
  }
  if (sent <= 0) {
    ::close(sock);
    if (using_auto) {
      AutoZygoteManager::Instance().OnConnectFailure();
    }
    return -1;
  }
  if (using_auto) {
    AutoZygoteManager::Instance().OnConnectSuccess();
  }
  return sock;
}

Result ParseRawSubprocess(string_view sql, bool allow_zygote = true,
                          TimePoint deadline = Clock::now() +
                                               ParseTimeoutSeconds()) {
  deadline = EffectiveParseDeadline(deadline);
  if (const auto now = Clock::now(); now >= deadline) {
    return TimeoutFailure(now);
  }
  std::array<int, 2> in_pipe{-1, -1};
  std::array<int, 2> out_pipe{-1, -1};
  const UnwindGuard close_pipes([&] {
    CloseFd(in_pipe[0]);
    CloseFd(in_pipe[1]);
    CloseFd(out_pipe[0]);
    CloseFd(out_pipe[1]);
  });
  if (platform::OpenPipe(in_pipe, {}) != 0) {
    return RetryableFail("cannot create GoogleSQL pipe: " +
                         platform::StrError(errno));
  }
  if (platform::OpenPipe(out_pipe, {}) != 0) {
    const string reason = (errno == EMFILE || errno == ENFILE)
                              ? "too many open files"
                              : platform::StrError(errno);
    return RetryableFail("cannot create GoogleSQL pipe: " + reason);
  }

  BlockedSigPipe blocked_sigpipe;
  const int zygote_sock =
      allow_zygote ? TryConnectZygote(in_pipe[0], out_pipe[1], deadline) : -1;
  pid_t child = -1;
  if (zygote_sock < 0) {
    // Keep child pipe ends above STDERR_FILENO so adddup2 never aliases 0/1/2
    // or leaves FD_CLOEXEC set on an identity dup2.
    int err = 0;
    for (int* fd : {in_pipe.data(), &out_pipe[1]}) {
      if (*fd <= STDERR_FILENO) {
        const int moved = ::fcntl(*fd, F_DUPFD_CLOEXEC, STDERR_FILENO + 1);
        if (moved < 0) {
          err = errno;
          break;
        }
        ::close(std::exchange(*fd, moved));
      }
    }
    if (err == 0) {
      string arg0 = ResolveGoogleSqlExecutable().string();
      string arg1("--mode=parse");
      string arg2("-");
      std::array<char*, 4> argv = {arg0.data(), arg1.data(), arg2.data(),
                                   nullptr};
      err = SpawnProcess(arg0.c_str(), argv.data(), in_pipe[0], out_pipe[1],
                         &child);
    }
    if (err != 0) {
      return RetryableFail("cannot start GoogleSQL: " +
                           platform::StrError(err));
    }
  }

  CloseFd(in_pipe[0]);
  CloseFd(out_pipe[1]);
  int &in_fd = in_pipe[1], &out_fd = out_pipe[0];
  SetNonBlocking(in_fd);
  SetNonBlocking(out_fd);

  // Interleave non-blocking writes and reads via poll to avoid pipe deadlocks.
  size_t written = 0;
  string output;
  bool truncated = false;
  std::array<char, kChildReadBufferBytes> buf{};
  auto ev = [](int fd, short e) { return static_cast<short>(fd >= 0 ? e : 0); };
  while ((in_fd >= 0 || out_fd >= 0) && Clock::now() < deadline) {
    if (in_fd >= 0 && written >= sql.size()) {
      CloseFd(in_fd);
      if (out_fd < 0) {
        break;
      }
    }
    std::array<pollfd, 2> fds = {{
        {.fd = out_fd, .events = ev(out_fd, POLLIN), .revents = 0},
        {.fd = in_fd, .events = ev(in_fd, POLLOUT), .revents = 0},
    }};
    const int ready = ::poll(fds.data(), 2, PollTimeoutMs(deadline));
    if (ready == 0 || (ready < 0 && errno == EINTR)) {
      continue;
    }
    if (ready < 0) {
      break;
    }
    constexpr short kErrMask = POLLHUP | POLLERR | POLLNVAL;
    if (out_fd >= 0 && (fds[0].revents & (POLLIN | kErrMask)) != 0) {
      if ((fds[0].revents & POLLNVAL) != 0) {
        out_fd = -1;
      } else {
        // out_fd is O_NONBLOCK and poll() reported readiness.
        // NOLINTNEXTLINE(clang-analyzer-unix.BlockInCriticalSection)
        const ssize_t n = ::read(out_fd, buf.data(), buf.size());
        if (n > 0) {
          output.append(buf.data(), static_cast<size_t>(n));
          if (output.size() > kMaxChildOutputBytes) {
            truncated = true;
            CloseFd(out_fd);
          }
        } else if (n == 0 || !IsTransient(errno)) {
          CloseFd(out_fd);
        }
      }
    }
    if (in_fd >= 0 && written < sql.size() &&
        (fds[1].revents & (POLLOUT | kErrMask)) != 0) {
      const bool bad = (fds[1].revents & (POLLHUP | POLLERR)) != 0;
      if ((fds[1].revents & POLLNVAL) != 0) {
        in_fd = -1;
      } else if (const ssize_t n = bad ? -1
                                       : ::write(in_fd, sql.data() + written,
                                                 sql.size() - written);
                 n >= 0) {
        written += static_cast<size_t>(n);
      } else if (bad || !IsTransient(errno)) {
        CloseFd(in_fd);
      }
    }
  }
  CloseFd(out_fd);
  CloseFd(in_fd);

  if (zygote_sock >= 0) {
    uint8_t exit_code = 1;
    bool got_status = false;
    while (WaitForPoll(zygote_sock, POLLIN, deadline)) {
      // NOLINTNEXTLINE(clang-analyzer-unix.BlockInCriticalSection)
      const ssize_t n = ::read(zygote_sock, &exit_code, 1);
      if (n >= 0 || errno != EINTR) {
        got_status = n == 1;
        break;
      }
    }
    ::close(zygote_sock);
    if (got_status) {
      return FinalizeParserOutput(sql, std::move(output), truncated,
                                  exit_code != 0);
    }
    const auto now = Clock::now();
    if (IsStatementTimedOut(now)) {
      return TimeoutFailure(now);
    }
    RecordZygoteCooldown(now);
    AutoZygoteManager::Instance().Shutdown(false);
    const auto retry_dl = EffectiveParseDeadline(deadline);
    const auto after = Clock::now();
    return after >= retry_dl ? TimeoutFailure(after)
                             : ParseRawSubprocess(sql, false, retry_dl);
  }

  // Reap with deadline; ECHILD means an external reaper / SIG_IGN already
  // reaped the child, so never SIGKILL a potentially recycled PID.
  int status = 0;
  int wr = 0;
  for (std::chrono::microseconds backoff{50}; Clock::now() < deadline;) {
    wr = WaitPidNoHang(child, &status);
    if (wr != 0) {
      break;
    }
    std::this_thread::sleep_for(backoff);
    backoff = std::min(backoff * 2, std::chrono::microseconds(2000));
  }
  if (wr == 0) {
    wr = WaitPidNoHang(child, &status);
  }
  if (wr == 0) {
    KillAndReap(child);
    return TimeoutFailure(Clock::now());
  }
  const bool exit_failed =
      wr > 0 && (!WIFEXITED(status) || WEXITSTATUS(status) != 0);
  return FinalizeParserOutput(sql, std::move(output), truncated, exit_failed,
                              /*check_exit_first=*/true);
}

#endif  // TINYLAMB_OS_WINDOWS

// --- Shared SQL lexing, masking, and token-scanning helpers -----------------

bool IsIdent(char c, bool dollar = true) noexcept {
  return std::isalnum(static_cast<unsigned char>(c)) != 0 || c == '_' ||
         (dollar && c == '$');
}
bool IsR(char c) noexcept { return c == 'r' || c == 'R'; }
bool IsB(char c) noexcept { return c == 'b' || c == 'B'; }
bool IsRbPair(char a, char b) noexcept {
  return (IsR(a) && IsB(b)) || (IsB(a) && IsR(b));
}
bool IsQuote(char c) noexcept { return c == '\'' || c == '"'; }
bool IsTriple(string_view s, size_t p, char q) noexcept {
  return p + 2 < s.size() && s[p] == q && s[p + 1] == q && s[p + 2] == q;
}

size_t LiteralPrefixLenBefore(string_view sql, size_t pos, bool require_raw,
                              bool dollar) noexcept {
  if (pos >= 2 && IsRbPair(sql[pos - 2], sql[pos - 1]) &&
      (pos == 2 || !IsIdent(sql[pos - 3], dollar))) {
    return 2;
  }
  if (pos >= 1 && (IsR(sql[pos - 1]) || (!require_raw && IsB(sql[pos - 1]))) &&
      (pos == 1 || !IsIdent(sql[pos - 2], dollar))) {
    return 1;
  }
  return 0;
}

// Returns one-past-the-closing-quote of a literal starting at `pos`, or kNpos.
size_t ScanQuotedEnd(string_view s, size_t pos, bool raw,
                     bool allow_triple) noexcept {
  const char q = s[pos];
  const bool triple = allow_triple && IsTriple(s, pos, q);
  const size_t qlen = triple ? 3 : 1;
  for (size_t i = pos + qlen; i < s.size(); ++i) {
    if (triple ? IsTriple(s, i, q) : s[i] == q) {
      return i + qlen;
    }
    if (!raw && s[i] == '\\') {
      ++i;
    }
  }
  return kNpos;
}

size_t ScanIdentEnd(string_view s, size_t p, bool dollar = true) noexcept {
  while (p < s.size() && IsIdent(s[p], dollar)) {
    ++p;
  }
  return p;
}
string_view ReadWordBack(string_view s, size_t end,
                         size_t* out_begin = nullptr) noexcept {
  size_t begin = end;
  while (begin > 0 && IsIdent(s[begin - 1])) {
    --begin;
  }
  if (out_begin != nullptr) {
    *out_begin = begin;
  }
  return s.substr(begin, end - begin);
}
size_t ReadWord(string_view s, size_t p, string_view* out) noexcept {
  p = SkipChars(s, p, kSqlWs);
  if (p >= s.size() || !IsIdent(s[p])) {
    return kNpos;
  }
  const size_t end = ScanIdentEnd(s, p);
  *out = s.substr(p, end - p);
  return end;
}
bool MatchWordAt(string_view s, size_t pos, string_view word,
                 bool dollar = true, bool no_dq = false) noexcept {
  const size_t end = pos + word.size();
  return end <= s.size() && s.compare(pos, word.size(), word) == 0 &&
         (pos == 0 ||
          (!IsIdent(s[pos - 1], dollar) && (!no_dq || s[pos - 1] != '"'))) &&
         (end >= s.size() || !IsIdent(s[end], dollar));
}

// Matches whitespace-separated lowercase `words` in `lower` starting at `pos`,
// skipping whitespace in `ws_src` (use `comment_mask` to reject literals).
size_t MatchPhrase(string_view lower, string_view ws_src, size_t pos,
                   std::initializer_list<string_view> words,
                   string_view ws = kAsciiWs, bool dollar = true,
                   bool no_dq = false) noexcept {
  size_t cur = pos;
  for (const string_view w : words) {
    if (w.empty()) {
      continue;
    }
    const size_t next = cur == pos ? cur : SkipChars(ws_src, cur, ws);
    if ((cur != pos && next == cur) ||
        !MatchWordAt(lower, next, w, dollar, no_dq)) {
      return kNpos;
    }
    cur = next + w.size();
  }
  return cur == pos ? kNpos : cur;
}

bool InWordList(string_view word, std::span<const string_view> list) noexcept {
  return std::any_of(list.begin(), list.end(), [word](string_view kw) {
    return IdentifierEquals(word, kw);
  });
}

// `mask` blanks literal/comment bytes to ' ', so matching non-space delimiters
// on `mask` ignores delimiters inside literals and comments.
size_t ScanBalanced(string_view mask, size_t start, char open, char close,
                    bool forward = true) noexcept {
  size_t depth = 0;
  for (size_t k = start; k < mask.size(); forward ? ++k : --k) {
    if (mask[k] == (forward ? open : close)) {
      ++depth;
    } else if (mask[k] == (forward ? close : open) && --depth == 0) {
      return forward ? k + 1 : k;
    }
    if (!forward && k == 0) {
      break;
    }
  }
  return kNpos;
}

size_t ScanMatchingCaseEnd(string_view sql, string_view mask, size_t pos,
                           bool forward) noexcept {
  size_t depth = 1;
  while (forward ? pos < mask.size() : pos > 0) {
    if (!IsIdent(mask[forward ? pos : pos - 1])) {
      pos = forward ? pos + 1 : pos - 1;
      continue;
    }
    size_t wb = pos;
    size_t we = pos;
    if (forward) {
      pos = we = ScanIdentEnd(mask, pos);
    } else {
      (void)ReadWordBack(mask, pos, &wb);
      pos = wb;
    }
    const string_view kw = sql.substr(wb, we - wb);
    if (IdentifierEquals(kw, forward ? "CASE" : "END")) {
      ++depth;
    } else if (IdentifierEquals(kw, forward ? "END" : "CASE") && --depth == 0) {
      return pos;
    }
  }
  return kNpos;
}

// Same-length copy of `sql` with comments (and, if `mask_literals`, string /
// bytes / dollar-quoted literals and backtick idents) blanked to spaces.
string MaskLiteralsAndComments(string_view sql, bool mask_literals = true) {
  string masked(sql);
  for (size_t i = 0; i < sql.size();) {
    const char c = sql[i];
    size_t end = i + 1;
    bool do_blank = false;
    if (c == '#' || (c == '-' && i + 1 < sql.size() && sql[i + 1] == '-')) {
      end = std::min(sql.find('\n', i), sql.size());
      do_blank = true;
    } else if (c == '/' && i + 1 < sql.size() && sql[i + 1] == '*') {
      const size_t close = sql.find("*/", i + 2);
      end = close == kNpos ? sql.size() : close + 2;
      do_blank = true;
    } else if (IsQuote(c) || c == '`') {
      const bool triple = c != '`' && IsTriple(sql, i, c);
      const bool raw =
          triple && LiteralPrefixLenBefore(sql, i, true, false) > 0;
      end = std::min(ScanQuotedEnd(sql, i, raw, triple), sql.size());
      do_blank = mask_literals;
    } else if (c == '$') {
      if (const size_t j = ScanIdentEnd(sql, i + 1, false);
          j < sql.size() && sql[j] == '$') {
        const string_view tag = sql.substr(i, j - i + 1);
        const size_t close = sql.find(tag, j + 1);
        end = close == kNpos ? sql.size() : close + tag.size();
        do_blank = mask_literals;
      }
    }
    if (do_blank) {
      std::fill_n(masked.data() + i, end - i, ' ');
    }
    i = end;
  }
  return masked;
}

struct SqlMasks {
  string mask;
  string comment_mask;
  string lower_mask;
  explicit SqlMasks(string_view sql) { Rebuild(sql); }
  void Rebuild(string_view sql) {
    mask = MaskLiteralsAndComments(sql, true);
    comment_mask = MaskLiteralsAndComments(sql, false);
    lower_mask = AsciiToLower(mask);
  }
};

// --- SQL syntax prepasses ---------------------------------------------------

bool ExtractDistinctOn(string_view sql, size_t* out_start, size_t* out_end,
                       string* out_exprs) {
  const string mask = AsciiToLower(MaskLiteralsAndComments(sql));
  for (size_t pos = 0; (pos = mask.find("distinct", pos)) != kNpos; pos += 8) {
    const size_t after_on = MatchPhrase(mask, mask, pos, {"distinct", "on"});
    const size_t open = after_on == kNpos ? kNpos : SkipChars(mask, after_on);
    if (open < mask.size() && mask[open] == '(') {
      if (const size_t close = ScanBalanced(mask, open, '(', ')');
          close != kNpos) {
        *out_start = pos;
        *out_end = close;
        *out_exprs = string(sql.substr(open + 1, close - open - 2));
        return true;
      }
    }
  }
  return false;
}

std::pair<size_t, size_t> FindOuterPhrase(
    string_view mask, std::initializer_list<string_view> words,
    size_t from = 0) noexcept {
  size_t depth = 0;
  for (size_t i = 0; i < mask.size(); ++i) {
    if (mask[i] == '(') {
      ++depth;
    } else if (mask[i] == ')') {
      depth -= depth > 0 ? 1 : 0;
    } else if (depth == 0 && i >= from) {
      if (const size_t end = MatchPhrase(mask, mask, i, words); end != kNpos) {
        return {i, end - i};
      }
    }
  }
  return {kNpos, 0};
}

size_t MatchRowOrRows(string_view mask, size_t pos) noexcept {
  return MatchWordAt(mask, pos, "rows")
             ? pos + 4
             : (MatchWordAt(mask, pos, "row") ? pos + 3 : kNpos);
}

bool ExtractFetchWithTies(string_view sql, string* out_rewritten,
                          bool* out_with_ties) {
  const string mask = AsciiToLower(MaskLiteralsAndComments(sql));
  const string cmask = MaskLiteralsAndComments(sql, false);
  const size_t limit_pos = FindOuterPhrase(mask, {"limit"}).first;
  auto [fetch_pos, fetch_len] = FindOuterPhrase(mask, {"fetch", "first"});
  if (fetch_pos == kNpos) {
    std::tie(fetch_pos, fetch_len) = FindOuterPhrase(mask, {"fetch", "next"});
  }
  // `WITH ties AS (...)` is a CTE; require WITH TIES after FETCH or LIMIT.
  const size_t bound = fetch_pos != kNpos ? fetch_pos : limit_pos;
  const auto [ties_pos, ties_len] =
      bound == kNpos ? std::pair<size_t, size_t>{kNpos, 0}
                     : FindOuterPhrase(mask, {"with", "ties"}, bound);
  *out_with_ties = ties_pos != kNpos;

  if (fetch_pos == kNpos) {
    if (*out_with_ties) {
      out_rewritten->assign(sql).erase(ties_pos, ties_len);
    }
    return *out_with_ties;
  }

  auto arg_end = [&](size_t cur, size_t end) {
    while (cur < end && sql[cur] != ';' && MatchRowOrRows(mask, cur) == kNpos) {
      ++cur;
    }
    return cur;
  };
  auto trim_arg = [&](size_t from, size_t end) {
    from = SkipChars(sql, from, kAsciiWs, end);
    const size_t back = SkipCharsBack(sql.substr(0, end), end);
    return back > from ? string(sql.substr(from, back - from)) : string{};
  };
  auto parse_offset = [&](size_t pos) -> std::optional<string> {
    if (const size_t prev = SkipCharsBack(mask, pos); prev > 0) {
      static constexpr std::array<string_view, 14> kBadPrev = {
          "select", "distinct", "all", "as",     "from",    "join", "on",
          "using",  "where",    "by",  "having", "qualify", "and",  "or"};
      const char ch = mask[prev - 1];
      if (string_view(".,(=<>+-*/").find(ch) != kNpos ||
          (IsIdent(ch) && InWordList(ReadWordBack(mask, prev), kBadPrev))) {
        return std::nullopt;
      }
    }
    const size_t cur = SkipChars(cmask, pos + 6, kAsciiWs, fetch_pos);
    const size_t end = arg_end(cur, fetch_pos);
    string cand = trim_arg(cur, end);
    if (cand.empty()) {
      return std::nullopt;
    }
    if (end < fetch_pos) {
      const size_t after = MatchRowOrRows(mask, end);
      return (after != kNpos &&
              SkipChars(cmask, after, kAsciiWs, fetch_pos) == fetch_pos)
                 ? std::optional(std::move(cand))
                 : std::nullopt;
    }
    static constexpr std::array<string_view, 15> kClauses = {
        "from",    "where",     "group",  "having", "order",
        "qualify", "window",    "asc",    "desc",   "nulls",
        "union",   "intersect", "except", "as",     "join"};
    const string_view span = string_view(mask).substr(cur, fetch_pos - cur);
    if ((cur < mask.size() && string_view("=!<>,").find(mask[cur]) != kNpos) ||
        std::any_of(kClauses.begin(), kClauses.end(), [span](string_view kw) {
          return FindOuterPhrase(span, {kw}).first != kNpos;
        })) {
      return std::nullopt;
    }
    return cand;
  };

  size_t offset_pos = kNpos;
  string offset_val;
  for (size_t from = 0; from < fetch_pos;) {
    const size_t cand = FindOuterPhrase(mask, {"offset"}, from).first;
    if (cand >= fetch_pos) {
      break;
    }
    if (auto val = parse_offset(cand)) {
      offset_pos = cand;
      offset_val = std::move(*val);
    }
    from = cand + 6;
  }

  const size_t cnt_start = SkipChars(cmask, fetch_pos + fetch_len);
  const size_t cnt_end = arg_end(cnt_start, sql.size());
  const string cnt_val = trim_arg(cnt_start, cnt_end);
  size_t tail = cnt_end;
  if (tail < mask.size()) {
    if (const size_t r = MatchRowOrRows(mask, tail); r != kNpos) {
      tail = r;
    }
    if (const size_t after = SkipChars(cmask, tail);
        MatchWordAt(mask, after, "only")) {
      tail = after + 4;
    } else if (*out_with_ties && ties_pos >= tail) {
      tail = ties_pos + ties_len;
    }
  }
  string base(sql.substr(0, offset_pos != kNpos ? offset_pos : fetch_pos));
  base += "LIMIT " + (cnt_val.empty() ? string("1") : cnt_val);
  if (!offset_val.empty()) {
    base += " OFFSET " + offset_val;
  }
  *out_rewritten = base + string(sql.substr(std::min(tail, sql.size())));
  return true;
}

string NormalizeGroupByDistinct(string_view sql) {
  const string lower = AsciiToLower(sql);
  const string mask = AsciiToLower(MaskLiteralsAndComments(sql));
  string out;
  size_t copied = 0;
  for (size_t pos = mask.find("group"); pos != kNpos;) {
    const size_t dist_end =
        MatchPhrase(mask, mask, pos, {"group", "by", "distinct"});
    if (dist_end == kNpos ||
        (dist_end < lower.size() && IsIdent(lower[dist_end]))) {
      pos = mask.find("group", pos + 1);
      continue;
    }
    if (copied == 0) {
      out.reserve(sql.size());
    }
    out.append(sql.substr(copied, pos - copied));
    const size_t after = SkipChars(lower, dist_end);
    const bool has_all = MatchWordAt(lower, after, "all");
    out += has_all ? "GROUP BY ALL" : "GROUP BY";
    copied = has_all ? after + 3 : dist_end;
    pos = mask.find("group", copied);
  }
  return copied == 0 ? string(sql) : out.append(sql.substr(copied));
}

bool BoundaryKeywordBeforeOperand(string_view word) noexcept {
  static constexpr std::array<string_view, 16> kKeywords = {
      "SELECT", "WHERE", "AND",     "OR",   "NOT",  "HAVING",   "BY",  "WHEN",
      "THEN",   "ON",    "QUALIFY", "CASE", "ELSE", "DISTINCT", "ALL", "ANY"};
  return InWordList(word, kKeywords);
}

bool HasValidLeftBoundary(string_view sql, string_view cmask, size_t pos,
                          string_view ops,
                          std::span<const string_view> extra = {}) noexcept {
  const size_t before = SkipCharsBack(cmask, pos, kSqlWs);
  if (before == 0 || ops.find(sql[before - 1]) != kNpos) {
    return true;
  }
  const string_view word = ReadWordBack(sql, before);
  return !word.empty() &&
         (BoundaryKeywordBeforeOperand(word) || InWordList(word, extra));
}

// Scans backward from `pos` (exclusive) over a comparison operand atom.
size_t LikeOperandBegin(string_view sql, const SqlMasks& m, size_t pos) {
  size_t j = SkipCharsBack(m.comment_mask, pos, kSqlWs);
  bool compound = false;
  auto consume_dot = [&](size_t start) {
    const size_t dot = SkipCharsBack(m.comment_mask, start, kSqlWs);
    if (dot > 0 && m.mask[dot - 1] == '.') {
      compound = true;
      j = SkipCharsBack(m.comment_mask, dot - 1, kSqlWs);
      return true;
    }
    return false;
  };
  while (j > 0) {
    const char ch = sql[j - 1];
    if (m.mask[j - 1] == ']') {
      const size_t open = ScanBalanced(m.mask, j - 1, '[', ']', false);
      if (open == kNpos) {
        return kNpos;
      }
      compound = true;
      j = SkipCharsBack(m.comment_mask, open, kSqlWs);
      continue;
    }
    if (IsQuote(ch) || ch == '`') {
      // Scan raw text directly: `mask` also blanks spaces inside literals.
      const bool triple = ch != '`' && j >= 3 && IsTriple(sql, j - 3, ch);
      size_t found = kNpos;
      for (size_t k = triple ? j - 3 : j - 1; k-- > 0;) {
        const bool hit =
            triple
                ? (k >= 2 && IsTriple(sql, k - 2, ch))
                : (sql[k] == ch &&
                   (ch == '`' || (k - SkipCharsBack(sql, k, "\\")) % 2 == 0));
        if (hit) {
          found = triple ? k - 2 : k;
          break;
        }
      }
      if (found == kNpos) {
        return kNpos;
      }
      if (ch != '`') {
        return found - LiteralPrefixLenBefore(sql, found, false, true);
      }
      if (!consume_dot(found)) {
        return found;
      }
      continue;
    }
    if (m.mask[j - 1] == ')') {
      size_t ab = ScanBalanced(m.mask, j - 1, '(', ')', false);
      if (ab == kNpos) {
        return kNpos;
      }
      compound = true;
      while (ab > 0 && (IsIdent(sql[ab - 1]) || sql[ab - 1] == '.')) {
        --ab;
      }
      if (!consume_dot(ab)) {
        return ab;
      }
      continue;
    }
    size_t ab = 0;
    const string_view word = ReadWordBack(sql, j, &ab);
    if (word.empty()) {
      return kNpos;
    }
    if (consume_dot(ab)) {
      continue;
    }
    return IdentifierEquals(word, "END")
               ? ScanMatchingCaseEnd(sql, m.mask, ab, false)
               : ((!compound && BoundaryKeywordBeforeOperand(word)) ? kNpos
                                                                    : ab);
  }
  return kNpos;
}

// Scans forward from `pos` (inclusive) over a comparison operand atom.
size_t LikeOperandEnd(string_view sql, const SqlMasks& m, size_t pos) {
  const size_t n = sql.size();
  const size_t j = SkipChars(m.comment_mask, pos, kSqlWs);
  if (j >= n) {
    return kNpos;
  }
  size_t lit = j;
  bool raw = false;
  if (j + 2 < n && IsRbPair(sql[j], sql[j + 1]) && IsQuote(sql[j + 2])) {
    lit = j + 2;
    raw = true;
  } else if (j + 1 < n && (IsR(sql[j]) || IsB(sql[j])) && IsQuote(sql[j + 1])) {
    lit = j + 1;
    raw = IsR(sql[j]);
  }
  auto postfix = [&](size_t end) -> size_t {
    while (end < n) {
      const size_t next = SkipChars(m.comment_mask, end, kSqlWs);
      if (next < n && m.mask[next] == '[') {
        end = ScanBalanced(m.mask, next, '[', ']');
      } else if (next < n && m.mask[next] == '.') {
        const size_t f = SkipChars(m.comment_mask, next + 1, kSqlWs);
        if (f < n && IsIdent(sql[f])) {
          end = ScanIdentEnd(sql, f + 1);
        } else if (f < n && sql[f] == '`') {
          const size_t close = sql.find('`', f + 1);
          end = close == kNpos ? kNpos : close + 1;
        } else {
          break;
        }
      } else if (m.mask[end] == '(') {
        end = ScanBalanced(m.mask, end, '(', ')');
      } else {
        break;
      }
    }
    return end;
  };
  const char c = sql[lit];
  if (IsQuote(c) || (lit == j && c == '`')) {
    const size_t end = ScanQuotedEnd(sql, lit, raw, c != '`');
    return c == '`' ? postfix(end) : end;
  }
  if (c == '(') {
    return postfix(ScanBalanced(m.mask, j, '(', ')'));
  }
  if (!IsIdent(c)) {
    return kNpos;
  }
  size_t end = ScanIdentEnd(sql, j);
  if (IdentifierEquals(sql.substr(j, end - j), "CASE")) {
    end = ScanMatchingCaseEnd(sql, m.mask, end, true);
  }
  return postfix(end);
}

// Rewrites `x [NOT] ILIKE y` -> `LOWER(x) [NOT] LIKE LOWER(y)` conservatively.
string NormalizeCaseInsensitiveLike(string_view sql) {
  string res(sql);
  SqlMasks m(res);
  static constexpr std::array<string_view, 18> kFollowers = {
      "AND",   "OR",     "NOT",     "GROUP",     "ORDER",  "HAVING",
      "LIMIT", "OFFSET", "QUALIFY", "WINDOW",    "THEN",   "ELSE",
      "END",   "WHEN",   "UNION",   "INTERSECT", "EXCEPT", "AS"};
  auto scan_concat = [&](size_t cur, bool forward) {
    while (cur != kNpos) {
      const size_t p = forward ? SkipChars(m.comment_mask, cur, kSqlWs)
                               : SkipCharsBack(m.comment_mask, cur, kSqlWs);
      const size_t i = forward ? p : p - 2;
      if ((forward ? p + 1 >= res.size() : p < 2) || m.mask[i] != '|' ||
          m.mask[i + 1] != '|') {
        break;
      }
      cur = forward ? LikeOperandEnd(res, m, p + 2)
                    : LikeOperandBegin(res, m, p - 2);
    }
    return cur;
  };
  for (size_t limit = res.size();;) {
    size_t pos = kNpos;
    for (size_t p = m.lower_mask.find("ilike"); p < limit;
         p = m.lower_mask.find("ilike", p + 1)) {
      if (MatchWordAt(m.lower_mask, p, "ilike", true, true)) {
        pos = p;
      }
    }
    if (pos == kNpos) {
      return res;
    }
    limit = pos;
    const size_t k = SkipCharsBack(m.comment_mask, pos, kSqlWs);
    const bool neg =
        k >= 3 && IdentifierEquals(string_view(res).substr(k - 3, 3), "NOT") &&
        (k == 3 || (!IsIdent(res[k - 4]) && !IsQuote(res[k - 4])));
    const size_t op_end = neg ? k - 3 : pos;
    // `||` binds tighter than LIKE/ILIKE; absorb concatenation chains.
    const size_t lb = scan_concat(LikeOperandBegin(res, m, op_end), false);
    if (lb == kNpos ||
        !HasValidLeftBoundary(res, m.comment_mask, lb, "(,=<>!+-*/")) {
      continue;
    }
    const size_t rb = pos + 5;
    const size_t re = scan_concat(LikeOperandEnd(res, m, rb), true);
    if (re == kNpos) {
      continue;
    }
    if (const size_t after = SkipChars(m.comment_mask, re, kSqlWs);
        after < res.size()) {
      const char a = res[after];
      const bool ok = string_view(";,)]").find(a) != kNpos ||
                      (IsIdent(a) &&
                       InWordList(string_view(res).substr(
                                      after, ScanIdentEnd(res, after) - after),
                                  kFollowers));
      if (!ok) {
        continue;
      }
    }
    constexpr string_view kPrefix = "LOWER(";
    string repl(kPrefix);
    repl.append(res, lb, op_end - lb)
        .append(neg ? ") NOT LIKE LOWER(" : ") LIKE LOWER(")
        .append(res, rb, re - rb)
        .push_back(')');
    res.replace(lb, re - lb, repl);
    limit = op_end + kPrefix.size();
    m.Rebuild(res);
  }
}

// Rewrites standalone `<expr> AT TIME ZONE <zone>` (outside native EXTRACT /
// CAST / SAFE_CAST) into `EXTRACT(DATETIME FROM (<expr>) AT TIME ZONE
// (<zone>))`.
string NormalizeAtTimeZone(string_view sql) {
  string res(sql);
  SqlMasks m(res);
  static constexpr std::array<string_view, 3> kNative = {"EXTRACT", "CAST",
                                                         "SAFE_CAST"};
  static constexpr std::array<string_view, 4> kTemporal = {
      "TIMESTAMP", "DATETIME", "DATE", "TIME"};
  static constexpr std::array<string_view, 3> kExtraLeft = {"SET", "VALUES",
                                                            "RETURN"};
  auto inside_native = [&](size_t at_pos) {
    size_t depth = 0;
    for (size_t k = at_pos; k-- > 0;) {
      if (m.mask[k] == ')') {
        ++depth;
      } else if (m.mask[k] == '(' && depth-- == 0) {
        return InWordList(
            ReadWordBack(res, SkipCharsBack(m.comment_mask, k, kSqlWs)),
            kNative);
      }
    }
    return false;
  };
  for (size_t from = 0; from < res.size();) {
    size_t at = kNpos, zend = kNpos;
    for (size_t p = m.lower_mask.find("at", from); p != kNpos;
         p = m.lower_mask.find("at", p + 1)) {
      if (const size_t e =
              MatchPhrase(m.lower_mask, m.comment_mask, p,
                          {"at", "time", "zone"}, kSqlWs, true, true);
          e != kNpos) {
        at = p;
        zend = e;
        break;
      }
    }
    if (at == kNpos) {
      break;
    }
    from = zend;
    if (inside_native(at)) {
      continue;
    }
    size_t lb = LikeOperandBegin(res, m, at);
    if (lb == kNpos) {
      continue;
    }
    if (IsQuote(res[lb]) || ((IsR(res[lb]) || IsB(res[lb])) &&
                             lb + 1 < res.size() && IsQuote(res[lb + 1]))) {
      size_t kb = 0;
      const string_view kw =
          ReadWordBack(res, SkipCharsBack(m.comment_mask, lb, kSqlWs), &kb);
      if (!kw.empty() && InWordList(kw, kTemporal)) {
        lb = kb;
      }
    }
    if (!HasValidLeftBoundary(res, m.comment_mask, lb, "(,=<>!+-*/[|",
                              kExtraLeft)) {
      continue;
    }
    const size_t re = LikeOperandEnd(res, m, zend);
    if (re == kNpos) {
      continue;
    }
    string repl = "EXTRACT(DATETIME FROM (";
    repl.append(res, lb, at - lb)
        .append(") AT TIME ZONE (")
        .append(res, zend, re - zend)
        .append("))");
    res.replace(lb, re - lb, repl);
    from = lb + repl.size();
    m.Rebuild(res);
  }
  return res;
}

string NormalizeCreateTableEngine(string_view sql) {
  const SqlMasks m(sql);
  const string_view lm = m.lower_mask;
  const size_t n = lm.size();
  string_view word;
  size_t pos = ReadWord(lm, 0, &word);
  if (pos == kNpos || word != "create") {
    return string(sql);
  }
  do {
    pos = ReadWord(lm, pos, &word);
    if (pos == kNpos) {
      return string(sql);
    }
  } while (word == "or" || word == "replace" || word == "temp" ||
           word == "temporary");
  pos = SkipChars(lm, pos, kSqlWs);
  if (word != "table" || MatchWordAt(lm, pos, "function")) {
    return string(sql);
  }
  if (const size_t ine =
          MatchPhrase(lm, lm, pos, {"if", "not", "exists"}, kSqlWs);
      ine != kNpos) {
    pos = ine;
  }
  for (pos = SkipChars(lm, pos, kSqlWs); pos < n;) {
    if (sql[pos] == '`') {
      const size_t close = sql.find('`', pos + 1);
      pos = close == kNpos ? n : close + 1;
    } else if (IsIdent(lm[pos])) {
      pos = ScanIdentEnd(lm, pos);
    } else {
      break;
    }
    pos = SkipChars(lm, pos, kSqlWs);
    if (pos >= n || lm[pos] != '.') {
      break;
    }
    pos = SkipChars(lm, pos + 1, kSqlWs);
  }
  if (pos < n && lm[pos] == '(') {
    pos = std::min(ScanBalanced(lm, pos, '(', ')'), n);
  }
  pos = SkipChars(lm, pos, kSqlWs);
  string_view kw;
  const size_t after_kw = ReadWord(lm, pos, &kw);
  if (after_kw == kNpos) {
    return string(sql);
  }
  auto extract_val = [&](size_t p, string_view* val) -> size_t {
    p = SkipChars(m.comment_mask, p, kSqlWs);
    if (p < n && IsQuote(sql[p])) {
      const size_t end = ScanQuotedEnd(sql, p, false, false);
      if (end != kNpos) {
        *val = sql.substr(p + 1, end - p - 2);
      }
      return end;
    }
    if (p < n && IsIdent(sql[p])) {
      const size_t end = ScanIdentEnd(sql, p);
      *val = sql.substr(p, end - p);
      return end;
    }
    return kNpos;
  };
  auto is_engine_kw = [](string_view w) {
    return w == "engine" || w == "storage_engine";
  };
  string_view val;
  size_t tail = kNpos;
  if (kw == "using" || is_engine_kw(kw)) {
    size_t p = kw == "using" ? after_kw : SkipChars(lm, after_kw, kSqlWs);
    p += (kw != "using" && p < n && lm[p] == '=') ? 1 : 0;
    tail = extract_val(p, &val);
  } else if (kw == "with" || kw == "options") {
    const size_t open = SkipChars(lm, after_kw, kSqlWs);
    string_view key;
    const size_t ak =
        (open < n && lm[open] == '(') ? ReadWord(lm, open + 1, &key) : kNpos;
    const size_t eq =
        (ak != kNpos && is_engine_kw(key)) ? SkipChars(lm, ak, kSqlWs) : kNpos;
    const size_t ve =
        (eq < n && lm[eq] == '=') ? extract_val(eq + 1, &val) : kNpos;
    // Use comment_mask so adjacent/doubled literals are not dropped.
    const size_t close =
        ve == kNpos ? kNpos : SkipChars(m.comment_mask, ve, kSqlWs);
    tail = (close < n && lm[close] == ')') ? close + 1 : kNpos;
  }
  if (tail == kNpos) {
    return string(sql);
  }
  return string(sql.substr(0, pos))
      .append("OPTIONS (engine = '")
      .append(val)
      .append("')")
      .append(sql.substr(tail));
}

bool ContainsJsonTableCall(string_view sql) {
  constexpr string_view kNeedle = "json_table";
  if (std::search(sql.begin(), sql.end(), kNeedle.begin(), kNeedle.end(),
                  [](char a, char b) { return AsciiToLower(a) == b; }) ==
      sql.end()) {
    return false;
  }
  const string mask = AsciiToLower(MaskLiteralsAndComments(sql));
  for (size_t p = 0; (p = mask.find(kNeedle, p)) != kNpos;
       p += kNeedle.size()) {
    if ((p == 0 || mask[p - 1] != '.') &&
        MatchWordAt(mask, p, kNeedle, false)) {
      const size_t after = SkipChars(mask, p + kNeedle.size());
      if (after < mask.size() && mask[after] == '(') {
        return true;
      }
    }
  }
  return false;
}

struct WindowFrameExcludeSite {
  size_t start{0};
  size_t end{0};
  string_view mode;
};

bool ExtractWindowFrameExclusions(string_view sql, string* out_rewritten,
                                  string* out_mask,
                                  std::vector<WindowFrameExcludeSite>* sites) {
  static constexpr std::array<std::array<string_view, 3>, 4> kModes = {{
      {"current", "row", "CURRENT ROW"},
      {"group", "", "GROUP"},
      {"ties", "", "TIES"},
      {"no", "others", "NO OTHERS"},
  }};
  const string mask = AsciiToLower(MaskLiteralsAndComments(sql));
  sites->clear();
  for (size_t pos = 0; (pos = mask.find("exclude", pos)) != kNpos;) {
    const size_t after = pos + 7;
    if (!MatchWordAt(mask, pos, "exclude", false)) {
      pos = after;
      continue;
    }
    const size_t ms = SkipChars(mask, after);
    size_t me = kNpos;
    string_view mode;
    for (const auto& [w1, w2, canon] : kModes) {
      if (const size_t e =
              MatchPhrase(mask, mask, ms, {w1, w2}, kAsciiWs, false);
          e != kNpos) {
        me = e;
        mode = canon;
        break;
      }
    }
    if (me != kNpos) {
      if (const size_t rp = SkipChars(mask, me);
          rp < mask.size() && mask[rp] == ')') {
        sites->push_back({.start = pos, .end = me, .mode = mode});
      }
    }
    pos = me == kNpos ? after : me;
  }
  if (sites->empty()) {
    return false;
  }
  out_rewritten->assign(sql);
  for (const auto& s : *sites) {
    std::fill_n(out_rewritten->data() + s.start, s.end - s.start, ' ');
  }
  *out_mask = mask;
  return true;
}

bool InjectWindowFrameExclusions(
    string& ast, string_view mask,
    const std::vector<WindowFrameExcludeSite>& sites) {
  struct FrameNode {
    size_t line_end{0};
    size_t indent{0};
    size_t f_end{0};
    bool used{false};
  };
  std::vector<FrameNode> frames;
  ForEachLine(ast, [&](string_view raw, size_t, size_t end) {
    const size_t indent = raw.find_first_not_of(' ');
    if (indent == kNpos) {
      return true;
    }
    const string_view line = raw.substr(indent);
    const size_t open = line.rfind(" [");
    if (!line.starts_with("WindowFrame") ||
        (line.size() != 11 && line[11] != '(' && line[11] != ' ') ||
        open == kNpos || line.back() != ']') {
      return true;
    }
    const size_t dash = line.rfind('-', line.size() - 2);
    size_t f_end = 0;
    const char* last = line.data() + line.size() - 1;
    if (dash != kNpos && dash > open + 2) {
      const auto r = std::from_chars(line.data() + dash + 1, last, f_end);
      if (r.ec == std::errc() && r.ptr == last) {
        frames.push_back({end, indent, f_end, false});
      }
    }
    return true;
  });

  std::vector<std::pair<size_t, string>> ins;
  ins.reserve(sites.size());
  for (const auto& site : sites) {
    auto it =
        std::find_if(frames.begin(), frames.end(), [&](const FrameNode& f) {
          return !f.used && f.f_end <= site.start &&
                 SkipChars(mask, f.f_end, kAsciiWs, site.start) == site.start;
        });
    if (it == frames.end()) {
      return false;
    }
    it->used = true;
    string node(it->indent + 2, ' ');
    node.append("WindowFrameExclusion(").append(site.mode).append(")\n");
    ins.emplace_back(it->line_end, std::move(node));
  }
  std::sort(ins.begin(), ins.end(),
            [](const auto& a, const auto& b) { return a.first > b.first; });
  for (const auto& [pos, text] : ins) {
    ast.insert(pos == ast.size() ? ast.size() : pos + 1,
               pos == ast.size() ? "\n" + text : text);
  }
  return true;
}

Result ParseRawWithWindowExclude(string_view sql) {
  string rewritten;
  string mask;
  std::vector<WindowFrameExcludeSite> sites;
  if (!ExtractWindowFrameExclusions(sql, &rewritten, &mask, &sites)) {
    return ParseRawSubprocess(sql);
  }
  Result res = ParseRawSubprocess(rewritten);
  if (res.ok && !InjectWindowFrameExclusions(res.ast, mask, sites)) {
    return Fail(
        "ERROR: Syntax error: Window frame EXCLUDE requires a window frame");
  }
  return res;
}

// Attaches `WithTies` to the shallowest real `LimitOffset` node, skipping
// continuation lines of multiline string/bytes literals.
void InjectWithTies(string& ast) {
  auto next_line = [&](size_t from) {
    const size_t nl = ast.find('\n', from);
    return nl == kNpos ? ast.size() : nl + 1;
  };
  auto skip_literal = [&](size_t start, size_t end) -> size_t {
    const size_t first = SkipChars(ast, start, " ", end);
    const string_view label(ast.data() + first, end - first);
    if (!label.starts_with("StringLiteral(") &&
        !label.starts_with("StringLiteralComponent(") &&
        !label.starts_with("BytesLiteral(") &&
        !label.starts_with("BytesLiteralComponent(")) {
      return kNpos;
    }
    size_t cur = first + label.find('(') + 1;
    bool raw = false;
    while (cur < end && (IsR(ast[cur]) || IsB(ast[cur]))) {
      raw = raw || IsR(ast[cur]);
      ++cur;
    }
    if (cur == end) {
      return end >= ast.size() ? ast.size() : next_line(end + 1);
    }
    if (!IsQuote(ast[cur])) {
      return kNpos;
    }
    const size_t close = ScanQuotedEnd(ast, cur, raw, true);
    return close == kNpos ? ast.size()
                          : (close <= end ? kNpos : next_line(close));
  };
  size_t limit_pos = kNpos;
  size_t limit_indent = std::numeric_limits<size_t>::max();
  for (size_t start = 0; start < ast.size();) {
    const size_t nl = ast.find('\n', start);
    const size_t end = nl == kNpos ? ast.size() : nl;
    if (const size_t next = skip_literal(start, end); next != kNpos) {
      start = next;
      continue;
    }
    const size_t ind = SkipChars(ast, start, " ", end);
    if (ind < end && ind > start && ast.compare(ind, 11, "LimitOffset") == 0 &&
        (ind + 11 == end || ast[ind + 11] == ' ') &&
        ind - start < limit_indent) {
      limit_pos = ind;
      limit_indent = ind - start;
    }
    start = nl == kNpos ? ast.size() : nl + 1;
  }
  if (const size_t nl = limit_pos == kNpos ? kNpos : ast.find('\n', limit_pos);
      nl != kNpos) {
    ast.insert(nl + 1, string(limit_indent + 2, ' ') + "WithTies\n");
  }
}

// Rewrites `<lhs> [NOT] LIKE <pat> ESCAPE <esc>` -> `[NOT ]__like_escape(lhs,
// pat, esc)` using literal/comment masks. Called only from StandardSpelling.
string NormalizeLikeEscape(string_view sql) {
  string res(sql);
  SqlMasks m(res);
  static constexpr std::array<string_view, 18> kFollowers = {
      "AND",   "OR",     "NOT",     "GROUP",     "ORDER",  "HAVING",
      "LIMIT", "OFFSET", "QUALIFY", "WINDOW",    "THEN",   "ELSE",
      "END",   "WHEN",   "UNION",   "INTERSECT", "EXCEPT", "AS"};
  auto scan_concat = [&](size_t cur, bool forward) {
    while (cur != kNpos) {
      const size_t p = forward ? SkipChars(m.comment_mask, cur, kSqlWs)
                               : SkipCharsBack(m.comment_mask, cur, kSqlWs);
      const size_t i = forward ? p : p - 2;
      if ((forward ? p + 1 >= res.size() : p < 2) || m.mask[i] != '|' ||
          m.mask[i + 1] != '|') {
        break;
      }
      cur = forward ? LikeOperandEnd(res, m, p + 2)
                    : LikeOperandBegin(res, m, p - 2);
    }
    return cur;
  };
  for (size_t limit = res.size();;) {
    size_t pos = kNpos;
    for (size_t p = m.lower_mask.find("escape"); p < limit;
         p = m.lower_mask.find("escape", p + 1)) {
      if (MatchWordAt(m.lower_mask, p, "escape", true, true)) {
        pos = p;
      }
    }
    if (pos == kNpos) {
      return res;
    }
    limit = pos;
    const size_t esc_begin = pos + 6;
    const size_t esc_end = scan_concat(LikeOperandEnd(res, m, esc_begin), true);
    if (esc_end == kNpos) {
      continue;
    }
    if (const size_t after = SkipChars(m.comment_mask, esc_end, kSqlWs);
        after < res.size()) {
      const char a = res[after];
      const bool ok = string_view(";,)]").find(a) != kNpos ||
                      (IsIdent(a) &&
                       InWordList(string_view(res).substr(
                                      after, ScanIdentEnd(res, after) - after),
                                  kFollowers));
      if (!ok) {
        continue;
      }
    }
    const size_t pat_begin = scan_concat(LikeOperandBegin(res, m, pos), false);
    if (pat_begin == kNpos) {
      continue;
    }
    const size_t like_end = SkipCharsBack(m.comment_mask, pat_begin, kSqlWs);
    if (like_end < 4 ||
        !IdentifierEquals(string_view(res).substr(like_end - 4, 4), "LIKE") ||
        (like_end > 4 &&
         (IsIdent(res[like_end - 5]) || IsQuote(res[like_end - 5])))) {
      continue;
    }
    const size_t like_pos = like_end - 4;
    const size_t k = SkipCharsBack(m.comment_mask, like_pos, kSqlWs);
    const bool neg =
        k >= 3 && IdentifierEquals(string_view(res).substr(k - 3, 3), "NOT") &&
        (k == 3 || (!IsIdent(res[k - 4]) && !IsQuote(res[k - 4])));
    const size_t op_end = neg ? k - 3 : like_pos;
    const size_t lhs_begin =
        scan_concat(LikeOperandBegin(res, m, op_end), false);
    if (lhs_begin == kNpos ||
        !HasValidLeftBoundary(res, m.comment_mask, lhs_begin, "(,=<>!+-*/")) {
      continue;
    }
    string repl = neg ? "(NOT __like_escape(" : "__like_escape(";
    repl.append(res, lhs_begin, op_end - lhs_begin)
        .append(", ")
        .append(res, pat_begin, pos - pat_begin)
        .append(", ")
        .append(res, esc_begin, esc_end - esc_begin)
        .append(neg ? "))" : ")");
    res.replace(lhs_begin, esc_end - lhs_begin, repl);
    limit = lhs_begin;
    m.Rebuild(res);
  }
}

// Rewrites `<lhs> [NOT] BETWEEN SYMMETRIC <lo> AND <hi>` into the ISO SQL
// disjunction `((lhs BETWEEN lo AND hi) OR (lhs BETWEEN hi AND lo))`.
string NormalizeBetweenSymmetric(string_view sql) {
  string res(sql);
  SqlMasks m(res);
  static constexpr std::array<string_view, 17> kLeftStop = {
      "SELECT", "WHERE", "HAVING", "ON",   "AND",     "OR",
      "NOT",    "WHEN",  "THEN",   "ELSE", "QUALIFY", "AS",
      "CASE",   "IS",    "IN",     "LIKE", "BETWEEN"};
  static constexpr std::array<string_view, 22> kRightStop = {
      "AND",   "OR",     "NOT",     "GROUP",     "ORDER",  "HAVING",
      "LIMIT", "OFFSET", "QUALIFY", "WINDOW",    "THEN",   "ELSE",
      "END",   "WHEN",   "UNION",   "INTERSECT", "EXCEPT", "AS",
      "FROM",  "WHERE",  "INTO",    "FOR"};
  for (size_t limit = res.size();;) {
    size_t pos = kNpos;
    size_t sym_end = kNpos;
    for (size_t p = m.lower_mask.find("between"); p < limit;
         p = m.lower_mask.find("between", p + 1)) {
      if (!MatchWordAt(m.lower_mask, p, "between", true, true)) {
        continue;
      }
      const size_t s = SkipChars(m.comment_mask, p + 7, kSqlWs);
      if (MatchWordAt(m.lower_mask, s, "symmetric", true, true)) {
        pos = p;
        sym_end = s + 9;
      }
    }
    if (pos == kNpos) {
      return res;
    }
    limit = pos;
    const size_t k = SkipCharsBack(m.comment_mask, pos, kSqlWs);
    const bool neg =
        k >= 3 && IdentifierEquals(string_view(res).substr(k - 3, 3), "NOT") &&
        (k == 3 || (!IsIdent(res[k - 4]) && !IsQuote(res[k - 4])));
    const size_t op_end = neg ? k - 3 : pos;

    // Scan left boundary of `<lhs>` respecting balanced delimiters & CASE.
    size_t lhs_begin = op_end;
    for (size_t j = SkipCharsBack(m.comment_mask, op_end, kSqlWs); j > 0;) {
      const char mc = m.mask[j - 1];
      if (mc == '(' || mc == '[' || mc == ',' || mc == ';' || mc == '=' ||
          mc == '<' || mc == '>' || mc == '!') {
        break;
      }
      if (mc == ')' || mc == ']') {
        const size_t open =
            ScanBalanced(m.mask, j - 1, mc == ')' ? '(' : '[', mc, false);
        if (open == kNpos) {
          lhs_begin = kNpos;
          break;
        }
        lhs_begin = open;
        j = SkipCharsBack(m.comment_mask, open, kSqlWs);
        continue;
      }
      if (IsIdent(mc, false)) {
        size_t wb = j;
        while (wb > 0 && IsIdent(m.mask[wb - 1], false)) {
          --wb;
        }
        const string_view w = string_view(res).substr(wb, j - wb);
        if (IdentifierEquals(w, "END")) {
          const size_t cb = ScanMatchingCaseEnd(res, m.mask, wb, false);
          if (cb == kNpos) {
            lhs_begin = kNpos;
            break;
          }
          lhs_begin = cb;
          j = SkipCharsBack(m.comment_mask, cb, kSqlWs);
          continue;
        }
        if (InWordList(w, kLeftStop)) {
          break;
        }
        lhs_begin = wb;
        j = SkipCharsBack(m.comment_mask, wb, kSqlWs);
        continue;
      }
      lhs_begin = j - 1;
      j = SkipCharsBack(m.comment_mask, j - 1, kSqlWs);
    }
    if (lhs_begin == kNpos || lhs_begin >= op_end) {
      continue;
    }

    // Scan `<lo>` until top-level `AND`.
    size_t and_pos = kNpos;
    for (size_t j = SkipChars(m.comment_mask, sym_end, kSqlWs);
         j < res.size();) {
      const char mc = m.mask[j];
      if (mc == '(' || mc == '[') {
        const size_t close = ScanBalanced(m.mask, j, mc, mc == '(' ? ')' : ']');
        if (close == kNpos) break;
        j = close;
      } else if (IsIdent(mc)) {
        if (MatchWordAt(m.lower_mask, j, "case")) {
          const size_t ce = ScanMatchingCaseEnd(res, m.mask, j + 4, true);
          if (ce == kNpos) break;
          j = ce;
        } else if (MatchWordAt(m.lower_mask, j, "and")) {
          and_pos = j;
          break;
        } else {
          j = ScanIdentEnd(m.mask, j);
        }
      } else if (mc == ';' || mc == ')' || mc == ']' || mc == ',') {
        break;
      } else {
        ++j;
      }
    }
    if (and_pos == kNpos) {
      continue;
    }

    // Scan `<hi>` until top-level boundary.
    const size_t hi_begin = SkipChars(m.comment_mask, and_pos + 3, kSqlWs);
    size_t hi_end = hi_begin;
    for (size_t j = hi_begin; j < res.size();) {
      const char mc = m.mask[j];
      if (mc == ';' || mc == ')' || mc == ']' || mc == ',') {
        break;
      }
      if (mc == '(' || mc == '[') {
        const size_t close = ScanBalanced(m.mask, j, mc, mc == '(' ? ')' : ']');
        if (close == kNpos) {
          hi_end = kNpos;
          break;
        }
        hi_end = j = close;
        continue;
      }
      if (IsIdent(mc)) {
        if (MatchWordAt(m.lower_mask, j, "case")) {
          const size_t ce = ScanMatchingCaseEnd(res, m.mask, j + 4, true);
          if (ce == kNpos) {
            hi_end = kNpos;
            break;
          }
          hi_end = j = ce;
          continue;
        }
        const size_t we = ScanIdentEnd(m.mask, j);
        if (InWordList(string_view(res).substr(j, we - j), kRightStop)) {
          break;
        }
        hi_end = j = we;
        continue;
      }
      if (mc != ' ' && mc != '\t' && mc != '\n' && mc != '\r') {
        hi_end = j + 1;
      }
      ++j;
    }
    if (hi_end == kNpos || hi_end <= hi_begin) {
      continue;
    }
    const string_view lhs =
        string_view(res).substr(lhs_begin, op_end - lhs_begin);
    const string_view lo = string_view(res).substr(sym_end, and_pos - sym_end);
    const string_view hi = string_view(res).substr(hi_begin, hi_end - hi_begin);
    string repl = neg ? "(NOT ((" : "((";
    repl.append(lhs)
        .append(" BETWEEN ")
        .append(lo)
        .append(" AND ")
        .append(hi)
        .append(") OR (")
        .append(lhs)
        .append(" BETWEEN ")
        .append(hi)
        .append(" AND ")
        .append(lo)
        .append(neg ? ")))" : "))");
    res.replace(lhs_begin, hi_end - lhs_begin, repl);
    limit = lhs_begin;
    m.Rebuild(res);
  }
}

// Standard spellings accepted by the RelProgram frontend. Reuse the SQL
// masks and balanced-delimiter scanner, and never re-evaluate an argument.
// Only used on a syntax failure, so native calls, UDF names and * EXCEPT
// keep the GoogleSQL parser's interpretation.
string StandardSpelling(string_view sql) {
  static constexpr std::array<string_view, 18> kAllQuantifierAggs = {
      "avg",     "count",  "sum",        "min",         "max",      "every",
      "any",     "some",   "array_agg",  "string_agg",  "bit_and",  "bit_or",
      "bit_xor", "stddev", "stddev_pop", "stddev_samp", "variance", "var_pop"};
  const SqlMasks m(sql);
  const auto& mask = m.lower_mask;
  const auto next = [&](size_t pos) {
    return SkipChars(m.comment_mask, pos, kSqlWs);
  };
  const auto prev = [&](size_t pos) {
    return SkipCharsBack(m.comment_mask, pos, kSqlWs);
  };
  auto top = [&](size_t start, size_t end, string_view word) {
    for (size_t j = start; j < end;) {
      if (word == "," && mask[j] == ',') return j;
      if (mask[j] == '(' || mask[j] == '[') {
        j = ScanBalanced(mask, j, mask[j], mask[j] == '(' ? ')' : ']');
      } else if (IsIdent(mask[j])) {
        if (MatchWordAt(mask, j, word)) return j;
        j = ScanIdentEnd(mask, j);
      } else
        ++j;
    }
    return end;
  };
  string out;
  size_t copied = 0;
  auto replace = [&](size_t b, size_t e, string_view text) {
    out.append(sql.substr(copied, b - copied));
    out.append(text);
    copied = e;
  };
  for (size_t i = 0; i < mask.size();) {
    if (!IsIdent(mask[i])) {
      ++i;
      continue;
    }
    const size_t b = i;
    i = ScanIdentEnd(mask, b);
    const auto w = string_view(mask).substr(b, i - b);
    const size_t p = prev(b), open = next(i);
    if (p && mask[p - 1] == '.') continue;
    if (w == "alter" && MatchWordAt(mask, open, "table")) {
      size_t q = next(open + 5);
      // Skip optional IF EXISTS and table path (ident / backtick / dots).
      if (const size_t ie =
              MatchPhrase(mask, m.comment_mask, q, {"if", "exists"});
          ie != kNpos) {
        q = next(ie);
      }
      while (q < mask.size()) {
        if (IsIdent(mask[q])) {
          q = next(ScanIdentEnd(mask, q));
        } else if (sql[q] == '`') {
          const size_t cl = sql.find('`', q + 1);
          if (cl == kNpos) break;
          q = next(cl + 1);
        } else {
          break;
        }
        if (q < mask.size() && mask[q] == '.') {
          q = next(q + 1);
        } else {
          break;
        }
      }
      if (MatchWordAt(mask, q, "add")) {
        const size_t after_add = next(q + 3);
        if (after_add < mask.size() &&
            (IsIdent(mask[after_add]) || sql[after_add] == '`')) {
          const size_t wend = IsIdent(mask[after_add])
                                  ? ScanIdentEnd(mask, after_add)
                                  : after_add;
          const string_view nw =
              string_view(mask).substr(after_add, wend - after_add);
          if (nw != "column" && nw != "constraint" && nw != "primary" &&
              nw != "foreign" && nw != "unique" && nw != "check" &&
              nw != "if") {
            replace(after_add, after_add, "COLUMN ");
            i = after_add;
            continue;
          }
        }
      }
    }
    if (w == "double" && MatchWordAt(mask, open, "precision")) {
      replace(b, open + 9, "DOUBLE");
      i = open + 9;
      continue;
    }
    if (w == "character" || w == "char" || w == "varchar") {
      size_t type_end = i;
      const bool is_varying = (w == "character" || w == "char") &&
                              MatchWordAt(mask, open, "varying");
      if (is_varying) {
        type_end = open + 7;
      }
      const size_t lp = next(type_end);
      size_t unit_start = kNpos;
      size_t unit_end = kNpos;
      size_t close_paren = kNpos;
      if (lp < mask.size() && mask[lp] == '(') {
        const size_t cl = ScanBalanced(mask, lp, '(', ')');
        if (cl != kNpos) {
          size_t p_len = next(lp + 1);
          if (p_len < cl - 1 &&
              std::isdigit(static_cast<unsigned char>(mask[p_len])) != 0) {
            while (p_len < cl - 1 &&
                   std::isdigit(static_cast<unsigned char>(mask[p_len])) != 0) {
              ++p_len;
            }
            const size_t u = next(p_len);
            if (MatchWordAt(mask, u, "characters") && next(u + 10) == cl - 1) {
              unit_start = p_len;
              unit_end = u + 10;
              close_paren = cl;
            } else if (MatchWordAt(mask, u, "octets") &&
                       next(u + 6) == cl - 1) {
              unit_start = p_len;
              unit_end = u + 6;
              close_paren = cl;
            }
          }
        }
      }
      if (is_varying || unit_start != kNpos) {
        if (is_varying) {
          replace(b, type_end, "VARCHAR");
        }
        if (unit_start != kNpos) {
          replace(unit_start, unit_end, "");
          i = close_paren;
        } else {
          i = type_end;
        }
        continue;
      }
    }
    if (w == "timestamp" || w == "time") {
      size_t tz = open;
      if (tz < mask.size() && mask[tz] == '(') {
        if (const size_t close = ScanBalanced(mask, tz, '(', ')');
            close != kNpos) {
          tz = next(close);
        }
      }
      if (const size_t e = MatchPhrase(mask, m.comment_mask, tz,
                                       {"without", "time", "zone"});
          e != kNpos) {
        replace(b, e, w == "timestamp" ? "DATETIME" : "TIME");
        i = e;
        continue;
      }
      if (const size_t e =
              MatchPhrase(mask, m.comment_mask, tz, {"with", "time", "zone"});
          e != kNpos) {
        replace(b, e, w == "timestamp" ? "TIMESTAMP" : "TIME");
        i = e;
        continue;
      }
    }
    if (w == "between" && MatchWordAt(mask, open, "asymmetric")) {
      const size_t after = next(open + 10);
      replace(open, after, "");
      i = after;
      continue;
    }
    if (w == "union" || w == "intersect" || w == "except") {
      size_t q = open;
      while (q < mask.size() && mask[q] == '(') q = next(q + 1);
      if (MatchWordAt(mask, q, "select") || MatchWordAt(mask, q, "with"))
        replace(i, i, " DISTINCT ");
      continue;
    }
    if (open >= mask.size() || mask[open] != '(') continue;
    if ((InWordList(w, kAllQuantifierAggs) || w == "var_samp")) {
      const size_t arg = next(open + 1);
      if (MatchWordAt(mask, arg, "all")) {
        const size_t after = next(arg + 3);
        if (after < mask.size() && mask[after] != ')' && mask[after] != ',') {
          replace(arg, after, "");
          i = after;
          continue;
        }
      }
    }
    if (w == "filter" && p > copied && mask[p - 1] == ')') {
      const auto start = ScanBalanced(mask, p - 1, '(', ')', false);
      const auto where = next(open + 1);
      const auto end = ScanBalanced(mask, open, '(', ')');
      if (start == kNpos || start < copied || end == kNpos ||
          !MatchWordAt(mask, where, "where"))
        continue;
      // Native aggregate WHERE excludes rows, including from ARRAY_AGG.
      // It belongs before an aggregate-local ORDER BY or LIMIT.
      auto at = top(start + 1, p - 1, "order");
      at = top(start + 1, at, "limit");
      if (top(start + 1, at, "where") != at) continue;
      replace(at, at, " ");
      out.append(sql.substr(open + 1, end - open - 2));
      out.append(" ").append(sql.substr(at, p - at));
      copied = i = end;
      continue;
    }
    if (w == "character_length" || w == "char_length") {
      const size_t end = ScanBalanced(mask, open, '(', ')');
      if (end != kNpos) {
        const size_t u = top(open + 1, end - 1, "using");
        if (u < end - 1) {
          const size_t unit = next(u + 5);
          const bool is_chars = MatchWordAt(mask, unit, "characters") &&
                                next(unit + 10) == end - 1;
          const bool is_octets =
              MatchWordAt(mask, unit, "octets") && next(unit + 6) == end - 1;
          if (is_chars || is_octets) {
            replace(b, end, is_octets ? "OCTET_LENGTH(" : "CHAR_LENGTH(");
            out.append(sql.substr(open + 1, u - open - 1));
            out.push_back(')');
            i = end;
            continue;
          }
        }
      }
    }
    if (w != "substring" && w != "position" && w != "trim" && w != "listagg")
      continue;
    const size_t end = ScanBalanced(mask, open, '(', ')');
    if (end == kNpos) continue;
    if (w == "listagg") {
      const size_t group =
          MatchPhrase(mask, m.comment_mask, next(end), {"within", "group"});
      if (group == kNpos) continue;
      const size_t o = next(group);
      if (o >= mask.size() || mask[o] != '(' ||
          MatchPhrase(mask, m.comment_mask, next(o + 1), {"order", "by"}) ==
              kNpos)
        continue;
      const auto close = ScanBalanced(mask, o, '(', ')');
      if (close == kNpos) continue;
      replace(b, close, "STRING_AGG(");
      out.append(sql.substr(open + 1, end - open - 2));
      if (top(open + 1, end - 1, ",") == end - 1) out.append(", ''");
      out.append(" ").append(sql.substr(o + 1, close - o - 1));
      copied = i = close;
      continue;
    }
    const size_t sep = top(open + 1, end - 1, w == "position" ? "in" : "from");
    if (sep == end - 1) continue;
    if (w == "substring") {
      size_t body_end = end - 1;
      bool use_octets = false;
      if (const size_t u = top(sep + 4, end - 1, "using"); u < end - 1) {
        const size_t unit = next(u + 5);
        if (MatchWordAt(mask, unit, "characters") &&
            next(unit + 10) == end - 1) {
          body_end = u;
        } else if (MatchWordAt(mask, unit, "octets") &&
                   next(unit + 6) == end - 1) {
          body_end = u;
          use_octets = true;
        }
      }
      const size_t count = top(sep + 4, body_end, "for");
      if (use_octets) {
        replace(b, end, "CAST(SUBSTR(CAST(");
        out.append(sql.substr(open + 1, sep - open - 1))
            .append(" AS BYTES),")
            .append(sql.substr(sep + 4, count - sep - 4));
        if (count < body_end)
          out.append(",").append(sql.substr(count + 3, body_end - count - 3));
        out.append(") AS STRING");
      } else {
        replace(b, end, "SUBSTR(");
        out.append(sql.substr(open + 1, sep - open - 1))
            .append(",")
            .append(sql.substr(sep + 4, count - sep - 4));
        if (count < body_end)
          out.append(",").append(sql.substr(count + 3, body_end - count - 3));
      }
    } else if (w == "position") {
      size_t body_end = end - 1;
      bool use_octets = false;
      if (const size_t u = top(sep + 2, end - 1, "using"); u < end - 1) {
        const size_t unit = next(u + 5);
        if (MatchWordAt(mask, unit, "characters") &&
            next(unit + 10) == end - 1) {
          body_end = u;
        } else if (MatchWordAt(mask, unit, "octets") &&
                   next(unit + 6) == end - 1) {
          body_end = u;
          use_octets = true;
        }
      }
      if (use_octets) {
        replace(b, end, "STRPOS(CAST(");
        out.append(sql.substr(sep + 2, body_end - sep - 2))
            .append(" AS BYTES),CAST(")
            .append(sql.substr(open + 1, sep - open - 1))
            .append(" AS BYTES)");
      } else {
        replace(b, end, "STRPOS(");
        out.append(sql.substr(sep + 2, body_end - sep - 2))
            .append(",")
            .append(sql.substr(open + 1, sep - open - 1));
      }
    } else {
      auto first = next(open + 1);
      string_view fn = "TRIM(";
      if (MatchWordAt(mask, first, "leading")) {
        fn = "LTRIM(";
        first = next(first + 7);
      } else if (MatchWordAt(mask, first, "trailing")) {
        fn = "RTRIM(";
        first = next(first + 8);
      } else if (MatchWordAt(mask, first, "both"))
        first = next(first + 4);
      replace(b, end, fn);
      out.append(sql.substr(sep + 4, end - 1 - sep - 4));
      if (first < sep) out.append(",").append(sql.substr(first, sep - first));
    }
    out.push_back(')');
    i = end;
  }
  string cur;
  if (copied != 0) {
    out.append(sql.substr(copied));
    cur = std::move(out);
  }
  const string_view base = cur.empty() ? sql : string_view(cur);
  // Desugars SQL:2011 Simple CASE comma-separated WHEN lists:
  // `CASE x WHEN v1, v2 THEN r ... END` -> `CASE x WHEN v1 THEN r WHEN v2 THEN
  // r ... END`.
  auto normalize_simple_case = [](string_view s) -> string {
    const SqlMasks cm(s);
    const auto& cmask = cm.lower_mask;
    const auto cnext = [&](size_t pos) {
      return SkipChars(cm.comment_mask, pos, kSqlWs);
    };
    string res;
    size_t ccopied = 0;
    for (size_t idx = 0; idx < cmask.size();) {
      if (!IsIdent(cmask[idx])) {
        ++idx;
        continue;
      }
      const size_t wb = idx;
      idx = ScanIdentEnd(cmask, idx);
      if (string_view(cmask).substr(wb, idx - wb) != "case") {
        continue;
      }
      const size_t after_case = cnext(idx);
      if (after_case >= cmask.size() ||
          MatchWordAt(cmask, after_case, "when")) {
        continue;  // Searched CASE: never has comma-separated WHEN lists.
      }
      // Scan top-level WHEN ... THEN ... clauses of this Simple CASE.
      int paren = 0;
      int nested_case = 0;
      size_t p = after_case;
      while (p < cmask.size()) {
        if (cmask[p] == '(') {
          ++paren;
          ++p;
          continue;
        }
        if (cmask[p] == ')') {
          if (paren > 0) --paren;
          ++p;
          continue;
        }
        if (!IsIdent(cmask[p])) {
          ++p;
          continue;
        }
        const size_t tb = p;
        p = ScanIdentEnd(cmask, p);
        const string_view tw(cmask.data() + tb, p - tb);
        if (paren > 0) continue;
        if (tw == "case") {
          ++nested_case;
          continue;
        }
        if (tw == "end") {
          if (nested_case == 0) break;
          --nested_case;
          continue;
        }
        if (nested_case > 0) continue;
        if (tw == "else") break;
        if (tw != "when") continue;
        // Collect top-level commas between WHEN and THEN.
        const size_t vals_start = p;
        std::vector<std::pair<size_t, size_t>> vals;
        size_t seg_start = vals_start;
        size_t then_pos = kNpos;
        size_t then_end = kNpos;
        int wp = 0;
        int wc = 0;
        for (size_t q = vals_start; q < cmask.size();) {
          if (cmask[q] == '(') {
            ++wp;
            ++q;
            continue;
          }
          if (cmask[q] == ')') {
            if (wp > 0) --wp;
            ++q;
            continue;
          }
          if (wp == 0 && wc == 0 && cmask[q] == ',') {
            vals.emplace_back(seg_start, q);
            seg_start = q + 1;
            ++q;
            continue;
          }
          if (!IsIdent(cmask[q])) {
            ++q;
            continue;
          }
          const size_t qb = q;
          q = ScanIdentEnd(cmask, q);
          const string_view qw(cmask.data() + qb, q - qb);
          if (wp > 0) continue;
          if (qw == "case") {
            ++wc;
          } else if (qw == "end") {
            if (wc == 0) break;
            --wc;
          } else if (wc == 0 && qw == "then") {
            vals.emplace_back(seg_start, qb);
            then_pos = qb;
            then_end = q;
            break;
          }
        }
        if (then_pos == kNpos) break;
        if (vals.size() < 2) {
          p = then_end;
          continue;
        }
        // Find end of THEN result expression (next top-level WHEN/ELSE/END).
        size_t res_end = cmask.size();
        int rp = 0;
        int rc = 0;
        for (size_t q = then_end; q < cmask.size();) {
          if (cmask[q] == '(') {
            ++rp;
            ++q;
            continue;
          }
          if (cmask[q] == ')') {
            if (rp > 0) --rp;
            ++q;
            continue;
          }
          if (!IsIdent(cmask[q])) {
            ++q;
            continue;
          }
          const size_t qb = q;
          q = ScanIdentEnd(cmask, q);
          const string_view qw(cmask.data() + qb, q - qb);
          if (rp > 0) continue;
          if (qw == "case") {
            ++rc;
          } else if (qw == "end") {
            if (rc == 0) {
              res_end = qb;
              break;
            }
            --rc;
          } else if (rc == 0 && (qw == "when" || qw == "else")) {
            res_end = qb;
            break;
          }
        }
        const string_view then_body = s.substr(then_end, res_end - then_end);
        res.append(s.substr(ccopied, tb - ccopied));
        for (size_t vi = 0; vi < vals.size(); ++vi) {
          if (vi != 0) res.push_back(' ');
          res.append("WHEN")
              .append(
                  s.substr(vals[vi].first, vals[vi].second - vals[vi].first))
              .append(" THEN")
              .append(then_body);
        }
        ccopied = res_end;
        p = res_end;
      }
    }
    if (ccopied == 0) return string(s);
    res.append(s.substr(ccopied));
    return res;
  };
  string next_sql = normalize_simple_case(
      NormalizeLikeEscape(NormalizeBetweenSymmetric(base)));
  if (next_sql != base) {
    return next_sql;
  }
  return cur;
}

struct ExtractedUniqueConstraint {
  string name;
  std::vector<string> columns;
};

// Normalizes ISO SQL CREATE TABLE constraint spellings not accepted by
// GoogleSQL:
//  - Table-level `[CONSTRAINT name] UNIQUE (cols...)` -> extracted to `uniques`
//  - Table-level `CONSTRAINT name PRIMARY KEY (...)` -> `PRIMARY KEY (...)`
//  - Column-level `[CONSTRAINT name] UNIQUE` -> extracted to `uniques`
//  - Column-level `[CONSTRAINT name] CHECK (...)` -> lifted to table-level
//  - Column-level `CONSTRAINT name PRIMARY KEY / NOT NULL` -> unnamed attribute
bool ExtractCreateTableStandardConstraints(
    string_view sql, string* rewritten,
    std::vector<ExtractedUniqueConstraint>* uniques) {
  const SqlMasks m(sql);
  const auto& mask = m.lower_mask;
  const auto next = [&](size_t pos) {
    return SkipChars(m.comment_mask, pos, kSqlWs);
  };
  auto read_ident = [&](size_t pos, string* out_ident,
                        size_t* out_end) -> bool {
    pos = next(pos);
    if (pos >= sql.size()) return false;
    if (sql[pos] == '`') {
      const size_t cl = sql.find('`', pos + 1);
      if (cl == kNpos || cl == pos + 1) return false;
      *out_ident = string(sql.substr(pos + 1, cl - pos - 1));
      *out_end = cl + 1;
      return true;
    }
    if (!IsIdent(mask[pos])) return false;
    const size_t end = ScanIdentEnd(mask, pos);
    *out_ident = string(sql.substr(pos, end - pos));
    *out_end = end;
    return true;
  };
  auto parse_col_list = [&](size_t lparen, std::vector<string>* cols,
                            size_t* out_close) -> bool {
    if (lparen >= mask.size() || mask[lparen] != '(') return false;
    const size_t close = ScanBalanced(mask, lparen, '(', ')');
    if (close == kNpos) return false;
    size_t p = next(lparen + 1);
    while (p < close - 1) {
      string col;
      size_t ce = 0;
      if (!read_ident(p, &col, &ce)) return false;
      cols->push_back(std::move(col));
      p = next(ce);
      if (p < close - 1) {
        if (mask[p] != ',') return false;
        p = next(p + 1);
      }
    }
    if (cols->empty()) return false;
    *out_close = close;
    return true;
  };

  size_t p = next(0);
  if (!MatchWordAt(mask, p, "create")) return false;
  p = next(p + 6);
  if (const size_t rep =
          MatchPhrase(mask, m.comment_mask, p, {"or", "replace"});
      rep != kNpos) {
    p = next(rep);
  }
  if (MatchWordAt(mask, p, "temp")) {
    p = next(p + 4);
  } else if (MatchWordAt(mask, p, "temporary")) {
    p = next(p + 9);
  }
  if (!MatchWordAt(mask, p, "table")) return false;
  p = next(p + 5);
  if (const size_t ine =
          MatchPhrase(mask, m.comment_mask, p, {"if", "not", "exists"});
      ine != kNpos) {
    p = next(ine);
  }
  // Skip table path.
  string dummy;
  size_t pe = p;
  while (read_ident(pe, &dummy, &pe)) {
    const size_t d = next(pe);
    if (d < mask.size() && mask[d] == '.') {
      pe = next(d + 1);
    } else {
      break;
    }
  }
  const size_t open = next(pe);
  if (open >= mask.size() || mask[open] != '(') return false;
  const size_t close = ScanBalanced(mask, open, '(', ')');
  if (close == kNpos) return false;

  // Split TableElementList by top-level commas.
  std::vector<std::pair<size_t, size_t>> spans;
  size_t seg_start = open + 1;
  int angle_depth = 0;
  for (size_t j = open + 1; j < close - 1;) {
    const char mc = mask[j];
    if (mc == '(' || mc == '[') {
      const size_t cl = ScanBalanced(mask, j, mc, mc == '(' ? ')' : ']');
      if (cl == kNpos) return false;
      j = cl;
    } else if (mc == '<') {
      ++angle_depth;
      ++j;
    } else if (mc == '>' && angle_depth > 0) {
      --angle_depth;
      ++j;
    } else if (mc == ',' && angle_depth == 0) {
      spans.emplace_back(seg_start, j);
      seg_start = j + 1;
      ++j;
    } else {
      ++j;
    }
  }
  spans.emplace_back(seg_start, close - 1);

  std::vector<string> kept_elems;
  std::vector<string> lifted_elems;
  bool changed = false;

  for (const auto& [sb, se] : spans) {
    const size_t eb = next(sb);
    if (eb >= se) continue;
    // Table-level CONSTRAINT <name> ...
    if (MatchWordAt(mask, eb, "constraint")) {
      string cname;
      size_t ce = 0;
      if (read_ident(eb + 10, &cname, &ce)) {
        const size_t kw = next(ce);
        if (MatchWordAt(mask, kw, "unique")) {
          std::vector<string> cols;
          size_t cl = 0;
          if (parse_col_list(next(kw + 6), &cols, &cl) && next(cl) >= se) {
            uniques->push_back(
                {.name = std::move(cname), .columns = std::move(cols)});
            changed = true;
            continue;
          }
        }
        if (const size_t pke =
                MatchPhrase(mask, m.comment_mask, kw, {"primary", "key"});
            pke != kNpos) {
          kept_elems.push_back(string(sql.substr(kw, se - kw)));
          changed = true;
          continue;
        }
      }
      kept_elems.push_back(string(sql.substr(eb, se - eb)));
      continue;
    }
    // Table-level UNIQUE (...)
    if (MatchWordAt(mask, eb, "unique")) {
      std::vector<string> cols;
      size_t cl = 0;
      if (parse_col_list(next(eb + 6), &cols, &cl) && next(cl) >= se) {
        uniques->push_back({.name = {}, .columns = std::move(cols)});
        changed = true;
        continue;
      }
    }
    if (MatchWordAt(mask, eb, "primary") || MatchWordAt(mask, eb, "foreign") ||
        MatchWordAt(mask, eb, "check")) {
      kept_elems.push_back(string(sql.substr(eb, se - eb)));
      continue;
    }

    // Column definition: `<col_name> <type> <attrs...>`.
    string col_name;
    size_t col_end = 0;
    if (!read_ident(eb, &col_name, &col_end)) {
      kept_elems.push_back(string(sql.substr(eb, se - eb)));
      continue;
    }
    string col_out;
    size_t col_copied = eb;
    bool col_changed = false;
    for (size_t j = next(col_end); j < se;) {
      const char mc = mask[j];
      if (mc == '(' || mc == '[') {
        const size_t cl = ScanBalanced(mask, j, mc, mc == '(' ? ')' : ']');
        if (cl == kNpos) break;
        j = cl;
        continue;
      }
      if (!IsIdent(mc)) {
        ++j;
        continue;
      }
      if (MatchWordAt(mask, j, "constraint")) {
        string cname;
        size_t ce = 0;
        if (read_ident(j + 10, &cname, &ce)) {
          const size_t kw = next(ce);
          if (MatchWordAt(mask, kw, "unique")) {
            uniques->push_back(
                {.name = std::move(cname), .columns = {col_name}});
            col_out.append(sql.substr(col_copied, j - col_copied));
            col_copied = j = next(kw + 6);
            col_changed = true;
            continue;
          }
          if (MatchWordAt(mask, kw, "check")) {
            const size_t lp = next(kw + 5);
            if (lp < se && mask[lp] == '(') {
              const size_t cl = ScanBalanced(mask, lp, '(', ')');
              if (cl != kNpos && cl <= se) {
                lifted_elems.push_back(string(sql.substr(j, cl - j)));
                col_out.append(sql.substr(col_copied, j - col_copied));
                col_copied = j = next(cl);
                col_changed = true;
                continue;
              }
            }
          }
          if (MatchPhrase(mask, m.comment_mask, kw, {"primary", "key"}) !=
                  kNpos ||
              MatchPhrase(mask, m.comment_mask, kw, {"not", "null"}) != kNpos) {
            col_out.append(sql.substr(col_copied, j - col_copied));
            col_copied = j = kw;
            col_changed = true;
            continue;
          }
        }
      }
      if (MatchWordAt(mask, j, "unique")) {
        uniques->push_back({.name = {}, .columns = {col_name}});
        col_out.append(sql.substr(col_copied, j - col_copied));
        col_copied = j = next(j + 6);
        col_changed = true;
        continue;
      }
      if (MatchWordAt(mask, j, "check")) {
        const size_t lp = next(j + 5);
        if (lp < se && mask[lp] == '(') {
          const size_t cl = ScanBalanced(mask, lp, '(', ')');
          if (cl != kNpos && cl <= se) {
            lifted_elems.push_back(string(sql.substr(j, cl - j)));
            col_out.append(sql.substr(col_copied, j - col_copied));
            col_copied = j = next(cl);
            col_changed = true;
            continue;
          }
        }
      }
      j = ScanIdentEnd(mask, j);
    }
    if (col_changed) {
      col_out.append(sql.substr(col_copied, se - col_copied));
      kept_elems.push_back(std::move(col_out));
      changed = true;
    } else {
      kept_elems.push_back(string(sql.substr(eb, se - eb)));
    }
  }
  if (!changed) return false;
  for (string& l : lifted_elems) {
    kept_elems.push_back(std::move(l));
  }
  rewritten->clear();
  rewritten->append(sql.substr(0, open + 1));
  for (size_t i = 0; i < kept_elems.size(); ++i) {
    if (i != 0) rewritten->append(", ");
    rewritten->append(kept_elems[i]);
  }
  rewritten->append(sql.substr(close - 1));
  return true;
}

void InjectUniqueConstraints(
    string* ast, const std::vector<ExtractedUniqueConstraint>& uniques) {
  if (uniques.empty()) return;
  size_t pos = 0;
  size_t list_indent = kNpos;
  size_t insert_at = ast->size();
  while (pos < ast->size()) {
    const size_t nl = ast->find('\n', pos);
    const size_t end = nl == kNpos ? ast->size() : nl;
    const size_t ind = SkipChars(*ast, pos, " ", end);
    if (list_indent == kNpos) {
      if (ind < end && ast->compare(ind, 16, "TableElementList") == 0) {
        list_indent = ind - pos;
      }
    } else if (ind < end && (ind - pos) <= list_indent) {
      insert_at = pos;
      break;
    }
    pos = nl == kNpos ? ast->size() : nl + 1;
  }
  if (list_indent == kNpos) return;
  string block;
  const string pad0(list_indent + 2, ' ');
  const string pad1(list_indent + 4, ' ');
  const string pad2(list_indent + 6, ' ');
  for (const auto& u : uniques) {
    block.append(pad0).append("UniqueConstraint [0-0]\n");
    if (!u.name.empty()) {
      block.append(pad1)
          .append("Identifier(")
          .append(u.name)
          .append(") [0-0]\n");
    }
    block.append(pad1).append("ColumnList [0-0]\n");
    for (const string& c : u.columns) {
      block.append(pad2).append("Identifier(").append(c).append(") [0-0]\n");
    }
  }
  if (insert_at == ast->size() && !ast->empty() && ast->back() != '\n') {
    ast->push_back('\n');
    insert_at = ast->size();
  }
  ast->insert(insert_at, block);
}

struct ExtractedSelectExtensions {
  struct ColAliasInjection {
    size_t pos_in_rewritten{0};
    std::vector<string> columns;
  };
  struct UsingAliasInjection {
    size_t pos_in_rewritten{0};
    string alias;
  };
  std::vector<ColAliasInjection> star_aliases;
  std::vector<ColAliasInjection> from_col_aliases;
  std::vector<UsingAliasInjection> using_aliases;

  [[nodiscard]] bool Empty() const {
    return star_aliases.empty() && from_col_aliases.empty() &&
           using_aliases.empty();
  }
};

// Strips ISO SQL alias clauses that GoogleSQL's parser rejects and records
// their positions in the rewritten SQL so AST injection can re-attach them:
//  - `SELECT [rel.]* AS (c1, c2, ...)` -> `SELECT [rel.]*`
//  - `FROM/JOIN ... AS alias (c1, c2, ...)` -> `FROM/JOIN ... AS alias`
//  - `JOIN ... USING (cols...) AS alias` -> `JOIN ... USING (cols...)`
bool ExtractStandardSelectExtensions(string_view sql, string* rewritten,
                                     ExtractedSelectExtensions* exts) {
  const SqlMasks m(sql);
  const auto& mask = m.lower_mask;
  const auto next = [&](size_t pos) {
    return SkipChars(m.comment_mask, pos, kSqlWs);
  };
  auto read_ident = [&](size_t pos, string* out_ident,
                        size_t* out_end) -> bool {
    pos = next(pos);
    if (pos >= sql.size()) return false;
    if (sql[pos] == '`') {
      const size_t cl = sql.find('`', pos + 1);
      if (cl == kNpos || cl == pos + 1) return false;
      *out_ident = string(sql.substr(pos + 1, cl - pos - 1));
      *out_end = cl + 1;
      return true;
    }
    if (!IsIdent(mask[pos])) return false;
    const size_t end = ScanIdentEnd(mask, pos);
    *out_ident = string(sql.substr(pos, end - pos));
    *out_end = end;
    return true;
  };
  auto parse_ident_list = [&](size_t lparen, std::vector<string>* cols,
                              size_t* out_close) -> bool {
    if (lparen >= mask.size() || mask[lparen] != '(') return false;
    const size_t close = ScanBalanced(mask, lparen, '(', ')');
    if (close == kNpos) return false;
    std::vector<string> parsed;
    size_t p = next(lparen + 1);
    while (p < close - 1) {
      string col;
      size_t end = p;
      if (!read_ident(p, &col, &end)) return false;
      const string low = AsciiToLower(col);
      if (low == "select" || low == "with" || low == "from" || low == "where") {
        return false;
      }
      parsed.push_back(std::move(col));
      p = next(end);
      if (p == close - 1) break;
      if (mask[p] != ',') return false;
      p = next(p + 1);
    }
    if (parsed.empty()) return false;
    *cols = std::move(parsed);
    *out_close = close;
    return true;
  };

  string out;
  size_t copied = 0;
  for (size_t i = 0; i < mask.size();) {
    if (mask[i] == '*') {
      const size_t after_star = next(i + 1);
      if (MatchWordAt(mask, after_star, "as")) {
        const size_t lp = next(after_star + 2);
        std::vector<string> cols;
        size_t close = 0;
        if (parse_ident_list(lp, &cols, &close)) {
          out.append(sql.substr(copied, after_star - copied));
          const size_t star_pos = out.size() - (after_star - i);
          exts->star_aliases.push_back({star_pos, std::move(cols)});
          copied = i = close;
          continue;
        }
      }
      ++i;
      continue;
    }
    if (!IsIdent(mask[i])) {
      ++i;
      continue;
    }
    const size_t b = i;
    i = ScanIdentEnd(mask, i);
    const string_view w(mask.data() + b, i - b);
    if (w == "using") {
      const size_t lp = next(i);
      std::vector<string> ucols;
      size_t close = 0;
      if (parse_ident_list(lp, &ucols, &close)) {
        const size_t after_close = next(close);
        if (MatchWordAt(mask, after_close, "as")) {
          string alias;
          size_t aend = 0;
          if (read_ident(after_close + 2, &alias, &aend)) {
            const string low_a = AsciiToLower(alias);
            if (low_a != "select" && low_a != "with" && low_a != "from") {
              out.append(sql.substr(copied, close - copied));
              const size_t using_pos = out.size() - (close - b);
              exts->using_aliases.push_back({using_pos, std::move(alias)});
              copied = i = aend;
              continue;
            }
          }
        }
      }
      continue;
    }
    if (w == "as") {
      string alias;
      size_t aend = 0;
      if (!read_ident(i, &alias, &aend)) continue;
      const string low_a = AsciiToLower(alias);
      if (low_a == "struct" || low_a == "array" || low_a == "table" ||
          low_a == "values" || low_a == "select" || low_a == "with" ||
          low_a == "enum" || low_a == "cast") {
        continue;
      }
      const size_t lp = next(aend);
      std::vector<string> cols;
      size_t close = 0;
      if (parse_ident_list(lp, &cols, &close)) {
        out.append(sql.substr(copied, aend - copied));
        const size_t alias_pos = out.size() - (aend - b);
        exts->from_col_aliases.push_back({alias_pos, std::move(cols)});
        copied = i = close;
        continue;
      }
    }
  }
  if (exts->Empty()) return false;
  out.append(sql.substr(copied));
  *rewritten = std::move(out);
  return true;
}

void InjectChildIntoSpanNode(string* ast, string_view node_kind,
                             size_t target_pos,
                             const std::function<string(size_t)>& make_block) {
  size_t best_indent = kNpos;
  size_t best_span_len = kNpos;
  size_t best_line_end = kNpos;
  for (size_t pos = 0; pos < ast->size();) {
    const size_t nl = ast->find('\n', pos);
    const size_t end = nl == kNpos ? ast->size() : nl;
    const size_t ind = ast->find_first_not_of(' ', pos);
    if (ind != kNpos && ind < end) {
      const string_view trimmed(ast->data() + ind, end - ind);
      if (trimmed.starts_with(node_kind) && trimmed.size() > node_kind.size() &&
          (trimmed[node_kind.size()] == ' ' ||
           trimmed[node_kind.size()] == '(')) {
        const size_t lb = trimmed.rfind('[');
        const size_t rb = trimmed.rfind(']');
        if (lb != kNpos && rb != kNpos && rb > lb + 1) {
          const string_view span = trimmed.substr(lb + 1, rb - lb - 1);
          const size_t dash = span.find('-');
          if (dash != kNpos) {
            size_t s = 0, e = 0;
            const auto r1 = std::from_chars(span.data(), span.data() + dash, s);
            const auto r2 = std::from_chars(span.data() + dash + 1,
                                            span.data() + span.size(), e);
            if (r1.ec == std::errc{} && r2.ec == std::errc{} &&
                s <= target_pos && target_pos < e && (e - s) < best_span_len) {
              best_span_len = e - s;
              best_indent = ind - pos;
              best_line_end = nl == kNpos ? ast->size() : nl + 1;
            }
          }
        }
      }
    }
    pos = nl == kNpos ? ast->size() : nl + 1;
  }
  if (best_indent == kNpos) return;
  size_t insert_at = ast->size();
  for (size_t pos = best_line_end; pos < ast->size();) {
    const size_t nl = ast->find('\n', pos);
    const size_t end = nl == kNpos ? ast->size() : nl;
    const size_t ind = ast->find_first_not_of(' ', pos);
    if (ind != kNpos && ind < end && (ind - pos) <= best_indent) {
      insert_at = pos;
      break;
    }
    pos = nl == kNpos ? ast->size() : nl + 1;
  }
  if (insert_at == ast->size() && !ast->empty() && ast->back() != '\n') {
    ast->push_back('\n');
    insert_at = ast->size();
  }
  ast->insert(insert_at, make_block(best_indent));
}

void InjectStandardSelectExtensions(string* ast,
                                    const ExtractedSelectExtensions& exts) {
  for (const auto& sa : exts.star_aliases) {
    InjectChildIntoSpanNode(
        ast, "SelectColumn", sa.pos_in_rewritten, [&](size_t ind) {
          string block;
          const string pad0(ind + 2, ' ');
          const string pad1(ind + 4, ' ');
          block.append(pad0).append("StarColumnAliasList [0-0]\n");
          for (const string& c : sa.columns) {
            block.append(pad1)
                .append("Identifier(")
                .append(c)
                .append(") [0-0]\n");
          }
          return block;
        });
  }
  for (const auto& fa : exts.from_col_aliases) {
    InjectChildIntoSpanNode(ast, "Alias", fa.pos_in_rewritten, [&](size_t ind) {
      string block;
      const string pad0(ind + 2, ' ');
      const string pad1(ind + 4, ' ');
      block.append(pad0).append("ColumnAliasList [0-0]\n");
      for (const string& c : fa.columns) {
        block.append(pad1).append("Identifier(").append(c).append(") [0-0]\n");
      }
      return block;
    });
  }
  for (const auto& ua : exts.using_aliases) {
    InjectChildIntoSpanNode(
        ast, "UsingClause", ua.pos_in_rewritten, [&](size_t ind) {
          return string(ind + 2, ' ') + "UsingAlias(" + ua.alias + ") [0-0]\n";
        });
  }
}

Result ParseViaSubprocess(string_view sql, size_t depth = 0) {
  constexpr const char* kDepthErr =
      "ERROR: DISTINCT ON nesting depth exceeds limit";
  if (depth > kMaxDistinctOnDepth) {
    return Fail(kDepthErr);
  }
  if (const auto now = Clock::now(); IsStatementTimedOut(now)) {
    return TimeoutFailure(now);
  }
  string cur = NormalizeAtTimeZone(NormalizeCreateTableEngine(
      NormalizeCaseInsensitiveLike(NormalizeGroupByDistinct(sql))));

  size_t ds = 0;
  size_t de = 0;
  string keys;
  if (ExtractDistinctOn(cur, &ds, &de, &keys)) {
    if (depth >= kMaxDistinctOnDepth) {
      return Fail(kDepthErr);
    }
    string main_sql = cur.substr(0, ds) + "DISTINCT " + cur.substr(de);
    Result main_res = ParseViaSubprocess(main_sql, depth + 1);
    if (!main_res.ok) {
      return main_res;
    }
    if (const auto now = Clock::now(); IsStatementTimedOut(now)) {
      return TimeoutFailure(now);
    }
    Result keys_res = ParseViaSubprocess("SELECT " + keys + ";", depth + 1);
    if (!keys_res.ok) {
      return keys_res;
    }
    // Text before `ds` is unchanged, so the owning SELECT offset matches the
    // AST dump span even for nested DISTINCT ON.
    const string mask = AsciiToLower(MaskLiteralsAndComments(main_sql));
    const size_t p = SkipCharsBack(mask, ds);
    const std::optional<size_t> owner =
        (p >= 6 && mask.compare(p - 6, 6, "select") == 0 &&
         (p == 6 || !IsIdent(mask[p - 7], false)))
            ? std::optional<size_t>(p - 6)
            : std::nullopt;
    if (!frontend_detail::InjectDistinctOnKeys(main_res.ast, keys_res.ast,
                                               owner)) {
      main_res.ok = false;
      main_res.ast.clear();
      main_res.error = "cannot preserve DISTINCT ON: unrecognized parser AST";
    }
    return main_res;
  }

  string rewritten;
  bool with_ties = false;
  const bool is_fetch = ExtractFetchWithTies(cur, &rewritten, &with_ties);
  string& target = is_fetch ? rewritten : cur;
  Result res = ParseRawWithWindowExclude(target);
  if (!res.ok && !res.retryable && !IsStatementTimedOut(Clock::now())) {
    string candidate = StandardSpelling(target);
    const string_view base =
        candidate.empty() ? string_view(target) : string_view(candidate);
    string ddl_rewritten;
    std::vector<ExtractedUniqueConstraint> uniques;
    const bool has_ddl =
        ExtractCreateTableStandardConstraints(base, &ddl_rewritten, &uniques);
    const string_view sel_base = has_ddl ? string_view(ddl_rewritten) : base;
    string sel_rewritten;
    ExtractedSelectExtensions sel_exts;
    const bool has_sel_ext =
        ExtractStandardSelectExtensions(sel_base, &sel_rewritten, &sel_exts);
    string standard = has_sel_ext ? std::move(sel_rewritten)
                                  : (has_ddl ? std::move(ddl_rewritten)
                                             : std::move(candidate));
    if (!standard.empty()) {
      auto converted = ParseRawWithWindowExclude(standard);
      if (converted.ok || converted.retryable) {
        if (converted.ok && !uniques.empty()) {
          InjectUniqueConstraints(&converted.ast, uniques);
        }
        if (converted.ok && !sel_exts.Empty()) {
          InjectStandardSelectExtensions(&converted.ast, sel_exts);
        }
        target = std::move(standard);
        res = std::move(converted);
      }
    }
  }
  if (res.ok) {
    if (is_fetch && with_ties) {
      InjectWithTies(res.ast);
    }
    res.source_sql = std::move(target);
  }
  return res;
}

#endif  // GOOGLESQL_FRONTEND_ENABLED

}  // namespace

std::string frontend_detail::CreateAutoZygoteTempDir() {
#ifdef TINYLAMB_OS_POSIX
  string tmpl = "/tmp/tinylamb-gsql-" + std::to_string(::getuid()) + "-" +
                std::to_string(::getpid()) + "-XXXXXX";
  return ::mkdtemp(tmpl.data()) == nullptr ? string{} : tmpl;
#else
  return {};
#endif
}

bool frontend_detail::InjectDistinctOnKeys(
    std::string& ast, const std::string& keys_ast,
    std::optional<size_t> select_offset) {
  size_t sel_pos = kNpos;
  if (select_offset.has_value()) {
    const string span = " [" + std::to_string(*select_offset) + "-";
    for (size_t at = ast.find(span); at != kNpos; at = ast.find(span, at + 1)) {
      const size_t nl = ast.rfind('\n', at);
      const size_t start =
          std::min(ast.find_first_not_of(' ', nl == kNpos ? 0 : nl + 1), at);
      const string_view head(ast.data() + start, at - start);
      if (head == "Select" ||
          (head.starts_with("Select(") && head.ends_with(')'))) {
        sel_pos = start;
        break;
      }
    }
  } else {
    for (const char* pat : {"Select(", "Select [", "Select\n", "Select "}) {
      if (const size_t found = ast.find(pat); found != kNpos) {
        sel_pos = found;
        break;
      }
    }
  }
  const size_t sel_nl = sel_pos == kNpos ? kNpos : ast.find('\n', sel_pos);
  const size_t sl_pos = keys_ast.find("SelectList");
  const size_t sl_nl = sl_pos == kNpos ? kNpos : keys_ast.find('\n', sl_pos);
  if (sel_nl == kNpos || sl_nl == kNpos) {
    return false;
  }
  const size_t sel_indent = LineIndentAt(ast, sel_pos);
  const size_t sl_indent = LineIndentAt(keys_ast, sl_pos);
  string block = string(sel_indent + 2, ' ') + "DistinctOn\n";
  bool has_key = false;
  ForEachLine(string_view(keys_ast).substr(sl_nl + 1), [&](string_view line,
                                                           size_t, size_t) {
    if (line.empty()) {
      return true;
    }
    const size_t sp = std::min(line.find_first_not_of(' '), line.size());
    if (sp <= sl_indent) {
      return false;
    }
    has_key = true;
    block.append(sel_indent + 2 + (sp - sl_indent), ' ')
        .append(line.substr(sp))
        .push_back('\n');
    return true;
  });
  if (!has_key) {
    return false;
  }
  ast.insert(sel_nl + 1, block);
  return true;
}

#if GOOGLESQL_FRONTEND_ENABLED

size_t GoogleSqlFrontend::CachedStatementCountForTest() {
  return ParseCacheState::Instance().SumShards(
      [](const ParseShard& s) { return s.positive_lru.size(); });
}
size_t GoogleSqlFrontend::CachedBytesForTest() {
  return ParseCacheState::Instance().SumShards([](const ParseShard& s) {
    return s.cached_bytes + s.negative_key_bytes;
  });
}
void GoogleSqlFrontend::ClearParseCacheForTest() {
  ParseCacheState::Instance().Clear();
}
size_t GoogleSqlFrontend::ParseCachePerShardLimitForTest(const char* env) {
  return ParseMaxCachedStatementsPerShard(env);
}
bool GoogleSqlFrontend::Available() {
#ifdef TINYLAMB_OS_POSIX
  return ::access(ResolveGoogleSqlExecutable().c_str(), X_OK) == 0;
#else
  std::error_code ec;
  return fs::exists(ResolveGoogleSqlExecutable(), ec);
#endif
}

GoogleSqlParseResult GoogleSqlFrontend::Parse(std::string_view sql) {
  // Zero-copy, zero-stat lookup path before any SQL copy or JSON_TABLE scan.
  const string_view bin_id = CachedParserBinaryIdentityView();
  const ParseCacheKeyView key_view{bin_id, sql};
  ParseShard& shard = ParseCacheState::Instance().ShardFor(key_view);
  std::unique_lock lock(shard.mutex);
  const auto stmt_dl = ThreadStatementDeadline();
  if (!WaitWithDeadline(shard.parse_finished, lock, stmt_dl,
                        [&] { return !shard.pending.contains(key_view); })) {
    return TimeoutFailure(Clock::now());
  }
  static const size_t kMaxPerShard = ParseMaxCachedStatementsPerShard(
      platform::GetEnv("TINYLAMB_PARSE_CACHE_SIZE"));
  static const seconds kNegTtl = ParsePositiveSecondsEnv(
      "TINYLAMB_NEGATIVE_CACHE_TTL_SEC", kNegativeCacheTtl);
  const auto now = Clock::now();
  if (const auto it = shard.positive_index.find(key_view);
      it != shard.positive_index.end()) {
    shard.positive_lru.splice(shard.positive_lru.begin(), shard.positive_lru,
                              it->second);
    return {.ok = true,
            .ast = it->second->ast,
            .source_sql = it->second->source_sql,
            .error = {}};
  }
  if (const auto it = shard.negative_cache.find(key_view);
      it != shard.negative_cache.end()) {
    if (now - it->second.failed_at < kNegTtl) {
      return Fail("GoogleSQL parse failed (recently cached)");
    }
    ParseCacheState::EvictNegativeLocked(shard, it);
  }
  if (ContainsJsonTableCall(sql)) {
    return Fail("JSON_TABLE is not implemented", false, true);
  }
  if (IsStatementTimedOut(now)) {
    return TimeoutFailure(now);
  }

  ParseCacheKey key{string(bin_id), string(sql)};
  shard.pending.insert(key);
  const UnwindGuard finish([&] {
    if (!lock.owns_lock()) {
      lock.lock();
    }
    shard.pending.erase(key);
    lock.unlock();
    shard.parse_finished.notify_all();
  });
  lock.unlock();

  Result parsed;
  {
    if (!parse_process_slots.TryAcquire(stmt_dl)) {
      return TimeoutFailure(Clock::now());
    }
    const UnwindGuard release_slot([] { parse_process_slots.Release(); });
    parsed = ParseViaSubprocess(sql);
  }

  const string_view kv = key_view.sql;
  const ParseCacheKeyView lk_view{key.bin_id, kv};
  auto& budget = ProcessMemoryBudget::Global();
  auto reserve = [&](const auto& c, const size_t& used, size_t cap, size_t b,
                     auto&& evict) {
    while (!c.empty() && (c.size() >= kMaxPerShard || used > cap - b)) {
      evict();
    }
    return budget.TryReserveNoFault(MemoryPoolKind::kColumnar, b);
  };
  if (parsed.ok) {
    const size_t bytes =
        key.ByteSize() + parsed.ast.size() + parsed.source_sql.size();
    if (bytes > kMaxParseCacheBytesPerShard) {
      return parsed;
    }
    lock.lock();
    if (shard.positive_index.contains(lk_view) ||
        !reserve(shard.positive_lru, shard.cached_bytes,
                 kMaxParseCacheBytesPerShard, bytes, [&] {
                   ParseCacheState::EvictPositiveLocked(
                       shard, std::prev(shard.positive_lru.end()));
                 })) {
      return parsed;
    }
    bool pushed = false;
    UnwindGuard rollback([&] {
      if (pushed) {
        shard.positive_lru.pop_front();
      }
      budget.Release(MemoryPoolKind::kColumnar, bytes);
    });
    shard.positive_lru.push_front({key, parsed.ast, parsed.source_sql, bytes});
    pushed = true;
    const auto it = shard.positive_lru.begin();
    shard.positive_index.emplace(ParseCacheKeyView{it->key.bin_id, it->key.sql},
                                 it);
    rollback.Disarm();
    shard.cached_bytes += bytes;
    return parsed;
  }

  const size_t bytes = key.ByteSize();
  // Negative-cache only explicit syntax verdicts, not transient errors.
  const string_view diag = ParserErrorLine(parsed.error);
  if (bytes > kMaxParseCacheKeyBytesPerShard || parsed.retryable ||
      (!diag.starts_with("ERROR: INVALID_ARGUMENT: Syntax error:") &&
       !diag.starts_with("ERROR: Syntax error:") &&
       !diag.starts_with("Syntax error:"))) {
    return parsed;
  }
  lock.lock();
  const auto failed_at = Clock::now();
  if (const auto it = shard.negative_cache.find(lk_view);
      it != shard.negative_cache.end()) {
    it->second.failed_at = failed_at;
    return parsed;
  }
  if (!reserve(shard.negative_cache, shard.negative_key_bytes,
               kMaxParseCacheKeyBytesPerShard, bytes, [&] {
                 ParseCacheState::EvictNegativeLocked(
                     shard, shard.negative_cache.begin());
               })) {
    return parsed;
  }
  UnwindGuard release(
      [&] { budget.Release(MemoryPoolKind::kColumnar, bytes); });
  shard.negative_cache.emplace(
      key, NegativeCacheEntry{.failed_at = failed_at, .charged_bytes = bytes});
  release.Disarm();
  shard.negative_key_bytes += bytes;
  return parsed;
}

#else  // !GOOGLESQL_FRONTEND_ENABLED

size_t GoogleSqlFrontend::CachedStatementCountForTest() { return 0; }
size_t GoogleSqlFrontend::CachedBytesForTest() { return 0; }
void GoogleSqlFrontend::ClearParseCacheForTest() {}
size_t GoogleSqlFrontend::ParseCachePerShardLimitForTest(const char*) {
  return 0;
}
bool GoogleSqlFrontend::Available() { return false; }
GoogleSqlParseResult GoogleSqlFrontend::Parse(std::string_view) {
  return {.ok = false,
          .ast = {},
          .source_sql = {},
          .error = "GoogleSQL AST support is unavailable on this platform"};
}

#endif  // GOOGLESQL_FRONTEND_ENABLED

}  // namespace tinylamb
