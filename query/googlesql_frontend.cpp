/**
 * Copyright 2026 KUMAZAKI Hiroki
 * Licensed under the Apache License, Version 2.0.
 */

#include "query/googlesql_frontend.hpp"

#include "common/platform/os.hpp"
#include "common/platform/process.hpp"
#include "common/platform/socket.hpp"

#ifdef TINYLAMB_OS_POSIX
#include <fcntl.h>
#include <poll.h>
// NOLINTNEXTLINE(modernize-deprecated-headers) POSIX sigset_t APIs
#include <signal.h>
#include <spawn.h>
#include <sys/poll.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/uio.h>
#include <sys/un.h>
#include <sys/wait.h>
#include <unistd.h>
#elif defined(TINYLAMB_OS_WINDOWS)
#ifndef NOMINMAX
#define NOMINMAX
#endif
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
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
#include <functional>
#include <list>
#include <mutex>
#include <ranges>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/unwind_guard.hpp"
#include "transaction/transaction.hpp"

namespace tinylamb {
namespace {

// Everything in this anonymous namespace is only reachable when the external
// GoogleSQL parser is wired in.
#if defined(TINYLAMB_GOOGLESQL_EXECUTABLE) && \
    (defined(TINYLAMB_OS_POSIX) || defined(TINYLAMB_OS_WINDOWS))

GoogleSqlParseResult RetryableParserFailure(std::string error) {
  return {.ok = false,
          .ast = {},
          .source_sql = {},
          .error = std::move(error),
          .retryable = true};
}

// Child stdout and stderr share one pipe; a stderr warning can precede the
// parser's "ERROR:" line, so a leading-only check would misclassify an error
// as a successful AST. A successful dump, however, echoes literal contents
// verbatim: a multi-line literal can hold a line starting with "ERROR:".
// Treat only diagnostics before the AST dump begins as parse errors.
std::string_view ParserErrorLine(std::string_view output) {
  size_t line_start = 0;
  while (line_start < output.size()) {
    const size_t newline = output.find('\n', line_start);
    const size_t line_end =
        newline == std::string_view::npos ? output.size() : newline;
    std::string_view line = output.substr(line_start, line_end - line_start);
    const size_t first = line.find_first_not_of(" \t\r");
    line.remove_prefix(first == std::string_view::npos ? line.size() : first);
    if (line.starts_with("ERROR:") || line.starts_with("Syntax error:")) {
      return line;
    }
    if (!line.empty() && !line.starts_with("WARNING:") &&
        !line.starts_with("INFO:")) {
      // The first non-diagnostic line is the root node of the AST dump.
      break;
    }
    if (newline == std::string_view::npos) {
      break;
    }
    line_start = newline + 1;
  }
  return {};
}

// Strip execute_query CLI usage banners ("Usage: ...", "Pass --help ...") from
// parser error output so user-facing diagnostics never leak tool flags.
std::string SanitizeParserError(std::string_view output) {
  auto is_cli_banner = [](std::string_view trimmed) {
    return trimmed.starts_with("Usage:") || trimmed.starts_with("Pass --help");
  };
  if (!ParserErrorLine(output).empty()) {
    std::string cleaned;
    size_t line_start = 0;
    while (line_start < output.size()) {
      const size_t newline = output.find('\n', line_start);
      const size_t line_end =
          newline == std::string_view::npos ? output.size() : newline;
      std::string_view line = output.substr(line_start, line_end - line_start);
      std::string_view trimmed = line;
      const size_t first = trimmed.find_first_not_of(" \t\r");
      trimmed.remove_prefix(first == std::string_view::npos ? trimmed.size()
                                                            : first);
      if (!is_cli_banner(trimmed)) {
        if (!cleaned.empty()) {
          cleaned.push_back('\n');
        }
        cleaned.append(line);
      }
      if (newline == std::string_view::npos) {
        break;
      }
      line_start = newline + 1;
    }
    return cleaned;
  }
  size_t line_start = 0;
  while (line_start < output.size()) {
    const size_t newline = output.find('\n', line_start);
    const size_t line_end =
        newline == std::string_view::npos ? output.size() : newline;
    std::string_view line = output.substr(line_start, line_end - line_start);
    const size_t first = line.find_first_not_of(" \t\r");
    line.remove_prefix(first == std::string_view::npos ? line.size() : first);
    while (!line.empty() &&
           (line.back() == ' ' || line.back() == '\t' || line.back() == '\r')) {
      line.remove_suffix(1);
    }
    if (!line.empty() && !is_cli_banner(line)) {
      return std::string(line);
    }
    if (newline == std::string_view::npos) {
      break;
    }
    line_start = newline + 1;
  }
  return "GoogleSQL parser failed";
}

// Returns true when `output` contains at least one non-empty, non-diagnostic
// line (i.e. an actual AST node line rather than whitespace/WARNING/INFO only).
bool HasAstContent(std::string_view output) {
  size_t line_start = 0;
  while (line_start < output.size()) {
    const size_t newline = output.find('\n', line_start);
    const size_t line_end =
        newline == std::string_view::npos ? output.size() : newline;
    std::string_view line = output.substr(line_start, line_end - line_start);
    const size_t first = line.find_first_not_of(" \t\r");
    line.remove_prefix(first == std::string_view::npos ? line.size() : first);
    if (!line.empty() && !line.starts_with("WARNING:") &&
        !line.starts_with("INFO:")) {
      return true;
    }
    if (newline == std::string_view::npos) {
      break;
    }
    line_start = newline + 1;
  }
  return false;
}

constexpr size_t kParseCacheShards = 16;
constexpr size_t kMaxCachedStatements = 1024;
constexpr size_t kMaxCachedStatementsPerShard =
    kMaxCachedStatements / kParseCacheShards;
// Bound cache memory as well as entry count: keys hold the full SQL text and
// values hold the AST dump (up to kMaxChildOutputBytes) plus rewritten SQL, so
// a stream of large queries or large ASTs could otherwise pin gigabytes while
// staying under the count limit.
constexpr size_t kMaxParseCacheBytesPerShard = 4ULL << 20;
constexpr size_t kMaxParseCacheKeyBytesPerShard = 4ULL << 20;
// Failed parses are remembered briefly so retries of the same broken SQL do
// not fork one parser process per attempt.
constexpr std::chrono::seconds kNegativeCacheTtl{1};
// Hard bound for one parse round trip; a stuck or flooded child is killed
// instead of blocking the worker forever.
constexpr std::chrono::seconds kParseTimeout{5};

size_t ParseMaxCachedStatementsPerShard(const char* env) noexcept {
  if (env == nullptr || env[0] < '0' || env[0] > '9') {
    return kMaxCachedStatementsPerShard;
  }
  char* end = nullptr;
  errno = 0;
  const unsigned long long val = std::strtoull(env, &end, 10);
  if (errno != 0 || end == env || *end != '\0') {
    return kMaxCachedStatementsPerShard;
  }
  const auto per_shard = val / kParseCacheShards;
  // Keep the default if the requested capacity cannot be represented.
  if (per_shard == 0 || !std::in_range<size_t>(per_shard)) {
    return kMaxCachedStatementsPerShard;
  }
  return static_cast<size_t>(per_shard);
}

// Read once on first parse (process-startup configuration) so the hot
// cache-hit path avoids repeated getenv calls and env-mutation races.
size_t MaxCachedStatementsPerShard() {
  static const size_t kPerShard = ParseMaxCachedStatementsPerShard(
      ::tinylamb::platform::GetEnv("TINYLAMB_PARSE_CACHE_SIZE"));
  return kPerShard;
}

std::chrono::seconds NegativeCacheTtlSeconds() {
  static const std::chrono::seconds kTtl = []() {
    if (const char* env =
            ::tinylamb::platform::GetEnv("TINYLAMB_NEGATIVE_CACHE_TTL_SEC")) {
      char* end = nullptr;
      errno = 0;
      const long val = std::strtol(env, &end, 10);
      if (errno == 0 && val > 0 && end != nullptr && end != env &&
          *end == '\0') {
        return std::chrono::seconds(val);
      }
    }
    return kNegativeCacheTtl;
  }();
  return kTtl;
}

// Tests that exercise EINTR retry on multi-MB inputs under sanitizer
// slowdown need a larger round-trip budget than the production default.
std::chrono::seconds ParseTimeoutSeconds() {
  if (const char* env =
          ::tinylamb::platform::GetEnv("TINYLAMB_PARSE_TIMEOUT_SEC")) {
    char* end = nullptr;
    errno = 0;
    const long value = std::strtol(env, &end, 10);
    // Cap well below the point where adding seconds to a nanosecond
    // steady_clock time_point would overflow its signed rep.
    constexpr long kMaxParseTimeoutSec = 30LL * 24 * 3600;  // 30 days
    if (errno == 0 && value > 0 && value <= kMaxParseTimeoutSec && end != env &&
        *end == '\0') {
      return std::chrono::seconds(value);
    }
  }
  return kParseTimeout;
}

constexpr size_t kMaxChildOutputBytes = 64U << 20;
constexpr size_t kChildReadBufferBytes = 64U * 1024U;
constexpr size_t kMaxDistinctOnDepth = 32;

std::optional<std::chrono::steady_clock::time_point>
ThreadStatementDeadline() noexcept {
  const int64_t deadline_ns = Transaction::ThreadStatementDeadlineNs();
  if (deadline_ns <= 0) {
    return std::nullopt;
  }
  return std::chrono::steady_clock::time_point(
      std::chrono::nanoseconds(deadline_ns));
}

std::chrono::steady_clock::time_point EffectiveParseDeadline(
    std::chrono::steady_clock::time_point base_deadline) noexcept {
  if (const auto stmt_deadline = ThreadStatementDeadline();
      stmt_deadline.has_value()) {
    return std::min(base_deadline, *stmt_deadline);
  }
  return base_deadline;
}

bool IsStatementTimedOut(std::chrono::steady_clock::time_point now) noexcept {
  const auto stmt_deadline = ThreadStatementDeadline();
  return stmt_deadline.has_value() && now >= *stmt_deadline;
}

GoogleSqlParseResult TimeoutFailure(std::chrono::steady_clock::time_point now) {
  if (IsStatementTimedOut(now)) {
    return {.ok = false,
            .ast = {},
            .source_sql = {},
            .error = "statement timeout exceeded",
            .retryable = false};
  }
  return RetryableParserFailure("GoogleSQL parser timed out");
}

struct ParseCacheKey {
  std::string bin_id;
  std::string sql;

  [[nodiscard]] size_t ByteSize() const noexcept {
    return bin_id.size() + 1U + sql.size();
  }
};

struct ParseCacheKeyView {
  std::string_view bin_id;
  std::string_view sql;

  [[nodiscard]] size_t ByteSize() const noexcept {
    return bin_id.size() + 1U + sql.size();
  }
};

struct ParseCacheKeyHash {
  using is_transparent = void;

  static size_t HashParts(std::string_view bin_id,
                          std::string_view sql) noexcept {
    const size_t h1 = std::hash<std::string_view>{}(bin_id);
    const size_t h2 = std::hash<std::string_view>{}(sql);
    return h1 ^ (h2 + 0x9e3779b97f4a7c15ULL + (h1 << 6U) + (h1 >> 2U));
  }

  size_t operator()(const ParseCacheKey& key) const noexcept {
    return HashParts(key.bin_id, key.sql);
  }
  size_t operator()(const ParseCacheKeyView& key) const noexcept {
    return HashParts(key.bin_id, key.sql);
  }
};

struct ParseCacheKeyEqual {
  using is_transparent = void;

  bool operator()(const ParseCacheKey& a,
                  const ParseCacheKey& b) const noexcept {
    return a.bin_id == b.bin_id && a.sql == b.sql;
  }
  bool operator()(const ParseCacheKey& a,
                  const ParseCacheKeyView& b) const noexcept {
    return a.bin_id == b.bin_id && a.sql == b.sql;
  }
  bool operator()(const ParseCacheKeyView& a,
                  const ParseCacheKey& b) const noexcept {
    return a.bin_id == b.bin_id && a.sql == b.sql;
  }
  bool operator()(const ParseCacheKeyView& a,
                  const ParseCacheKeyView& b) const noexcept {
    return a.bin_id == b.bin_id && a.sql == b.sql;
  }
};

struct CachedParseEntry {
  std::string ast;
  std::string source_sql;
};

struct PositiveCacheEntry {
  ParseCacheKey key;
  CachedParseEntry entry;
  size_t charged_bytes{0};
};

struct NegativeCacheEntry {
  std::chrono::steady_clock::time_point failed_at;
  size_t charged_bytes{0};
};

struct alignas(64) ParseShard {
  std::mutex mutex;
  std::condition_variable parse_finished;
  std::unordered_set<ParseCacheKey, ParseCacheKeyHash, ParseCacheKeyEqual>
      pending;
  // Front = most recently used. `positive_index` holds string_views backed by
  // list nodes; always erase from `positive_index` before erasing from
  // `positive_lru`.
  std::list<PositiveCacheEntry> positive_lru;
  std::unordered_map<ParseCacheKeyView, std::list<PositiveCacheEntry>::iterator,
                     ParseCacheKeyHash, ParseCacheKeyEqual>
      positive_index;
  size_t cached_bytes{0};
  std::unordered_map<ParseCacheKey, NegativeCacheEntry, ParseCacheKeyHash,
                     ParseCacheKeyEqual>
      negative_cache;
  size_t negative_key_bytes{0};
};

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

  static void EvictPositiveVictimLocked(
      ParseShard& shard,
      std::list<PositiveCacheEntry>::iterator victim) noexcept {
    const ParseCacheKeyView victim_view{.bin_id = victim->key.bin_id,
                                        .sql = victim->key.sql};
    if (auto idx_it = shard.positive_index.find(victim_view);
        idx_it != shard.positive_index.end()) {
      shard.positive_index.erase(idx_it);
    }
    const size_t victim_bytes = victim->charged_bytes;
    shard.positive_lru.erase(victim);
    shard.cached_bytes -= std::min(shard.cached_bytes, victim_bytes);
    ProcessMemoryBudget::Global().Release(MemoryPoolKind::kColumnar,
                                          victim_bytes);
  }

  size_t Reclaim(size_t target_bytes) noexcept {
    if (target_bytes == 0) {
      return 0;
    }
    size_t freed = 0;
    const size_t start =
        reclaim_cursor_.fetch_add(1, std::memory_order_relaxed) %
        kParseCacheShards;
    for (size_t i = 0; i < kParseCacheShards && freed < target_bytes; ++i) {
      ParseShard& shard = shards_[(start + i) % kParseCacheShards];
      std::unique_lock<std::mutex> lock(shard.mutex, std::try_to_lock);
      if (!lock.owns_lock()) {
        continue;
      }
      while (!shard.positive_lru.empty() && freed < target_bytes) {
        auto victim = std::prev(shard.positive_lru.end());
        const size_t victim_bytes = victim->charged_bytes;
        EvictPositiveVictimLocked(shard, victim);
        freed += victim_bytes;
      }
      while (!shard.negative_cache.empty() && freed < target_bytes) {
        auto victim = shard.negative_cache.begin();
        const size_t victim_bytes = victim->second.charged_bytes;
        shard.negative_cache.erase(victim);
        shard.negative_key_bytes -=
            std::min(shard.negative_key_bytes, victim_bytes);
        ProcessMemoryBudget::Global().Release(MemoryPoolKind::kColumnar,
                                              victim_bytes);
        freed += victim_bytes;
      }
    }
    return freed;
  }

  void Clear() {
    for (ParseShard& shard : shards_) {
      std::scoped_lock lock(shard.mutex);
      const size_t total_bytes = shard.cached_bytes + shard.negative_key_bytes;
      shard.positive_index.clear();
      shard.positive_lru.clear();
      shard.negative_cache.clear();
      shard.cached_bytes = 0;
      shard.negative_key_bytes = 0;
      ProcessMemoryBudget::Global().Release(MemoryPoolKind::kColumnar,
                                            total_bytes);
    }
  }

  [[nodiscard]] size_t CachedStatementCount() {
    size_t total = 0;
    for (ParseShard& shard : shards_) {
      std::scoped_lock lock(shard.mutex);
      total += shard.positive_lru.size();
    }
    return total;
  }

  [[nodiscard]] size_t CachedBytes() {
    size_t total = 0;
    for (ParseShard& shard : shards_) {
      std::scoped_lock lock(shard.mutex);
      total += shard.cached_bytes + shard.negative_key_bytes;
    }
    return total;
  }

 private:
  ParseCacheState()
      : reclaim_hook_(ReclaimStage::kColumnar,
                      [this](size_t target_bytes) -> size_t {
                        return Reclaim(target_bytes);
                      }) {}

  ~ParseCacheState() {
    reclaim_hook_.Reset();
    Clear();
  }

  std::array<ParseShard, kParseCacheShards> shards_{};
  std::atomic<size_t> reclaim_cursor_{0};
  ScopedReclaimHook reclaim_hook_;
};

// Bound child concurrency independently of the cache shard a statement hashes
// to. A slow parse leaves both cache hits and other keys free to proceed.
class ParseProcessSlots {
 public:
  [[nodiscard]] bool TryAcquire(
      std::optional<std::chrono::steady_clock::time_point> deadline) {
    std::unique_lock lock(mutex_);
    if (deadline.has_value()) {
      if (!ready_.wait_until(lock, *deadline,
                             [this] { return running_ < kParseCacheShards; })) {
        return false;
      }
    } else {
      ready_.wait(lock, [this] { return running_ < kParseCacheShards; });
    }
    ++running_;
    return true;
  }

  void Release() {
    {
      std::scoped_lock lock(mutex_);
      --running_;
    }
    ready_.notify_one();
  }

 private:
  std::mutex mutex_;
  std::condition_variable ready_;
  size_t running_{0};
};

ParseProcessSlots parse_process_slots;

class ScopedParseSlot {
 public:
  explicit ScopedParseSlot(
      std::optional<std::chrono::steady_clock::time_point> deadline)
      : acquired_(parse_process_slots.TryAcquire(deadline)) {}
  ~ScopedParseSlot() {
    if (acquired_) {
      parse_process_slots.Release();
    }
  }
  ScopedParseSlot(const ScopedParseSlot&) = delete;
  ScopedParseSlot& operator=(const ScopedParseSlot&) = delete;
  ScopedParseSlot(ScopedParseSlot&&) = delete;
  ScopedParseSlot& operator=(ScopedParseSlot&&) = delete;

  [[nodiscard]] bool Acquired() const noexcept { return acquired_; }

 private:
  bool acquired_{false};
};

#ifdef TINYLAMB_OS_POSIX
// Give an unresponsive zygote time to recover while new requests use spawn.
constexpr std::chrono::seconds kZygoteRetryDelay{5};
std::atomic<std::chrono::steady_clock::time_point> zygote_retry_after{
    std::chrono::steady_clock::time_point::min()};
#endif

ParseShard& ShardFor(const ParseCacheKeyView& key) {
  return ParseCacheState::Instance().ShardFor(key);
}

std::filesystem::path ResolveGoogleSqlExecutable() {
  if (const char* env = ::tinylamb::platform::GetEnv("TINYLAMB_GOOGLESQL_BIN");
      env != nullptr && *env != '\0') {
    return {env};
  }
  std::filesystem::path configured(TINYLAMB_GOOGLESQL_EXECUTABLE);
  std::error_code ec;
  if (std::filesystem::exists(configured, ec)) {
    return configured;
  }
  const std::filesystem::path exe_dir =
      platform::CurrentExecutablePath().parent_path();
  if (!exe_dir.empty()) {
#ifdef TINYLAMB_OS_WINDOWS
    const std::filesystem::path sibling = exe_dir / "execute_query.exe";
#else
    const std::filesystem::path sibling = exe_dir / "execute_query";
#endif
    if (std::filesystem::exists(sibling, ec)) {
      return sibling;
    }
  }
  return configured;
}

std::string BuildParserBinaryIdentity(const std::filesystem::path& exe_path) {
  std::string id = exe_path.string();
#ifdef TINYLAMB_OS_POSIX
  struct stat st{};
  if (::stat(id.c_str(), &st) == 0) {
    id.push_back('\0');
    id.append(std::to_string(static_cast<uint64_t>(st.st_dev)));
    id.push_back(':');
    id.append(std::to_string(static_cast<uint64_t>(st.st_ino)));
    id.push_back(':');
    id.append(std::to_string(static_cast<uint64_t>(st.st_size)));
    id.push_back(':');
    id.append(std::to_string(static_cast<int64_t>(st.st_mtime)));
#ifdef __linux__
    id.push_back('.');
    id.append(std::to_string(static_cast<int64_t>(st.st_mtim.tv_nsec)));
#endif
  }
#elif defined(TINYLAMB_OS_WINDOWS)
  std::error_code ec;
  const auto sz = std::filesystem::file_size(exe_path, ec);
  if (!ec) {
    id.push_back('\0');
    id.append(std::to_string(sz));
  }
  ec.clear();
  const auto mtime = std::filesystem::last_write_time(exe_path, ec);
  if (!ec) {
    id.push_back(':');
    id.append(std::to_string(mtime.time_since_epoch().count()));
  }
#endif
  return id;
}

// Single-stat computation of the default binary identity (cached process-wide
// so cache-hit lookups incur zero stat() syscalls and zero allocations).
const std::string& DefaultParserBinaryIdentity() {
  static const std::string kIdentity = []() {
#ifdef TINYLAMB_OS_POSIX
    std::filesystem::path chosen(TINYLAMB_GOOGLESQL_EXECUTABLE);
    struct stat st{};
    if (::stat(chosen.c_str(), &st) != 0) {
      const std::filesystem::path exe_dir =
          platform::CurrentExecutablePath().parent_path();
      if (!exe_dir.empty()) {
        const std::filesystem::path sibling = exe_dir / "execute_query";
        if (::stat(sibling.c_str(), &st) == 0) {
          chosen = sibling;
        }
      }
    }
    return BuildParserBinaryIdentity(chosen);
#else
    return BuildParserBinaryIdentity(ResolveGoogleSqlExecutable());
#endif
  }();
  return kIdentity;
}

// Returns a stable string_view to the active parser binary identity without
// performing stat() on the cache-hit fast path. When TINYLAMB_GOOGLESQL_BIN is
// set, caches the stat identity per thread for the active path string and
// re-stats only if the env path changes (or when force_refresh is requested on
// a cache miss).
std::string_view CachedParserBinaryIdentityView(bool force_refresh = false) {
  const char* env = ::tinylamb::platform::GetEnv("TINYLAMB_GOOGLESQL_BIN");
  if (env == nullptr || *env == '\0') {
    return DefaultParserBinaryIdentity();
  }
  thread_local std::string tl_env_path;
  thread_local std::string tl_identity;
  const std::string_view env_view(env);
  if (force_refresh || tl_env_path != env_view || tl_identity.empty()) {
    tl_env_path.assign(env_view);
    tl_identity = BuildParserBinaryIdentity(std::filesystem::path(tl_env_path));
  }
  return tl_identity;
}

#ifdef TINYLAMB_OS_WINDOWS

GoogleSqlParseResult ParseRawSubprocess(std::string_view sql) {
  const std::filesystem::path exe_path = ResolveGoogleSqlExecutable();
  struct ScopedHandle {
    HANDLE h = INVALID_HANDLE_VALUE;
    ~ScopedHandle() { Reset(); }
    void Reset() {
      if (h != INVALID_HANDLE_VALUE && h != nullptr) {
        ::CloseHandle(h);
        h = INVALID_HANDLE_VALUE;
      }
    }
    HANDLE Release() {
      HANDLE out = h;
      h = INVALID_HANDLE_VALUE;
      return out;
    }
  };

  std::wstring cmdline = L"\"" + exe_path.wstring() + L"\" --mode=parse -";

  SECURITY_ATTRIBUTES sa{};
  sa.nLength = sizeof(sa);
  sa.bInheritHandle = TRUE;
  sa.lpSecurityDescriptor = nullptr;

  ScopedHandle stdin_read;
  ScopedHandle stdin_write;
  if (!::CreatePipe(&stdin_read.h, &stdin_write.h, &sa, 0)) {
    return RetryableParserFailure("cannot create GoogleSQL pipe");
  }
  (void)::SetHandleInformation(stdin_write.h, HANDLE_FLAG_INHERIT, 0);

  ScopedHandle stdout_read;
  ScopedHandle stdout_write;
  if (!::CreatePipe(&stdout_read.h, &stdout_write.h, &sa, 0)) {
    return RetryableParserFailure("cannot create GoogleSQL pipe");
  }
  if (!::SetHandleInformation(stdout_read.h, HANDLE_FLAG_INHERIT, 0)) {
    return RetryableParserFailure(
        "cannot clear inherit flag on GoogleSQL stdout pipe");
  }

  STARTUPINFOW si{};
  si.cb = sizeof(si);
  si.dwFlags = STARTF_USESTDHANDLES;
  si.hStdInput = stdin_read.h;
  si.hStdOutput = stdout_write.h;
  si.hStdError = stdout_write.h;

  PROCESS_INFORMATION pi{};
  const BOOL started =
      ::CreateProcessW(exe_path.c_str(), cmdline.data(), nullptr, nullptr, TRUE,
                       CREATE_NO_WINDOW, nullptr, nullptr, &si, &pi);
  stdin_read.Reset();
  stdout_write.Reset();
  if (!started) {
    return RetryableParserFailure("cannot start GoogleSQL");
  }

  std::string output;
  bool output_truncated = false;
  std::thread writer;
  std::thread reader;
  try {
    const HANDLE stdin_write_raw = stdin_write.h;
    writer = std::thread([stdin_write_raw, sql]() {
      size_t written = 0;
      while (written < sql.size()) {
        const DWORD chunk = static_cast<DWORD>(
            std::min<size_t>(sql.size() - written, 64U * 1024U));
        DWORD n = 0;
        if (!::WriteFile(stdin_write_raw, sql.data() + written, chunk, &n,
                         nullptr)) {
          break;
        }
        written += n;
      }
      ::CloseHandle(stdin_write_raw);
    });
    (void)stdin_write.Release();

    const HANDLE stdout_read_raw = stdout_read.h;
    reader = std::thread([stdout_read_raw, &output, &output_truncated]() {
      std::array<char, kChildReadBufferBytes> buffer{};
      for (;;) {
        DWORD n = 0;
        if (!::ReadFile(stdout_read_raw, buffer.data(),
                        static_cast<DWORD>(buffer.size()), &n, nullptr) ||
            n == 0) {
          break;
        }
        output.append(buffer.data(), n);
        if (output.size() > kMaxChildOutputBytes) {
          output_truncated = true;
          break;
        }
      }
      ::CloseHandle(stdout_read_raw);
    });
    (void)stdout_read.Release();

  } catch (...) {
    (void)::TerminateProcess(pi.hProcess, 1);
    (void)::WaitForSingleObject(pi.hProcess, INFINITE);
    if (writer.joinable()) {
      writer.join();
    }
    ::CloseHandle(pi.hThread);
    ::CloseHandle(pi.hProcess);
    return RetryableParserFailure("cannot start parser pipe workers");
  }

  const auto now_before_wait = std::chrono::steady_clock::now();
  const auto deadline =
      EffectiveParseDeadline(now_before_wait + ParseTimeoutSeconds());
  const auto remaining_ms =
      deadline <= now_before_wait
          ? std::chrono::milliseconds(0)
          : std::chrono::duration_cast<std::chrono::milliseconds>(
                deadline - now_before_wait);
  const auto timeout_ms = static_cast<DWORD>(remaining_ms.count());
  const DWORD wait_rc = ::WaitForSingleObject(pi.hProcess, timeout_ms);
  bool timed_out = false;
  if (wait_rc == WAIT_TIMEOUT) {
    timed_out = true;
    (void)::TerminateProcess(pi.hProcess, 1);
    (void)::WaitForSingleObject(pi.hProcess, INFINITE);
  }
  writer.join();
  reader.join();

  DWORD exit_code = 1;
  (void)::GetExitCodeProcess(pi.hProcess, &exit_code);
  ::CloseHandle(pi.hThread);
  ::CloseHandle(pi.hProcess);

  if (timed_out) {
    return TimeoutFailure(std::chrono::steady_clock::now());
  }
  if (output_truncated) {
    return {.ok = false,
            .ast = {},
            .error = "GoogleSQL parser output exceeds the size limit"};
  }
  if (exit_code != 0 || !ParserErrorLine(output).empty()) {
    return {.ok = false, .ast = {}, .error = SanitizeParserError(output)};
  }
  // T1811: exit 0 with zero bytes of output was accepted unconditionally,
  // so a bogus TINYLAMB_GOOGLESQL_BIN (any silent exit-0 binary, a stub, a
  // wrong --mode) was indistinguishable from a successful empty parse: all
  // statements became "ok, empty AST" no-ops downstream.  Only whitespace
  // input legitimately parses to nothing; real SQL must produce an AST.
  if (!HasAstContent(output) &&
      std::any_of(sql.begin(), sql.end(),
                  [](unsigned char c) { return std::isspace(c) == 0; })) {
    return {.ok = false,
            .ast = {},
            .error =
                "GoogleSQL parser exited 0 without output for non-empty "
                "SQL"};
  }
  return {.ok = true, .ast = std::move(output), .error = {}};
}

#else  // TINYLAMB_OS_POSIX

void CloseAll(std::array<int, 2>& pipes) {
  ::close(pipes[0]);
  ::close(pipes[1]);
}

// Writing to a pipe whose reader already died raises SIGPIPE, which stays
// queued while blocked and would terminate the thread as soon as the mask
// is restored. Drain any SIGPIPE generated inside this scope before restoring
// the caller's signal mask.
class BlockedSigPipe {
 public:
  BlockedSigPipe() {
    sigemptyset(&set_);
    sigaddset(&set_, SIGPIPE);
    sigset_t pending_before{};
    if (::sigpending(&pending_before) == 0 &&
        sigismember(&pending_before, SIGPIPE) > 0) {
      had_pending_ = true;
    }
    pthread_sigmask(SIG_BLOCK, &set_, &old_);
  }
  ~BlockedSigPipe() {
    if (!had_pending_ && sigismember(&old_, SIGPIPE) == 0) {
      sigset_t pending{};
      if (::sigpending(&pending) == 0 && sigismember(&pending, SIGPIPE) > 0) {
        int sig = 0;
        (void)::sigwait(&set_, &sig);
      }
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

// Lazily spawns a per-process persistent GoogleSQL parser daemon on first
// un-overridden parse when the configured binary supports `--zygote_sock=...`.
// Fork-safe (`owner_pid_ != getpid()` resets child tracking without reaping
// the parent's daemon) and gracefully falls back to per-query spawn if the
// configured binary is stock upstream `execute_query`.
class
    AutoZygoteManager {  // NOLINT(cppcoreguidelines-special-member-functions):
                         // scope-owned cleanup.

 public:
  static AutoZygoteManager& Instance() {
    static AutoZygoteManager instance;
    return instance;
  }

  ~AutoZygoteManager() { Shutdown(/*permanent=*/true); }

  std::string EnsureSocketPath(std::chrono::steady_clock::time_point deadline) {
    const auto retry_after = zygote_retry_after.load(std::memory_order_relaxed);
    if (retry_after != std::chrono::steady_clock::time_point::min() &&
        std::chrono::steady_clock::now() < retry_after) {
      return {};
    }
    if (const char* env_sock =
            ::tinylamb::platform::GetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK");
        env_sock != nullptr && *env_sock != '\0') {
      return {};
    }
    if (const char* disable =
            ::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_AUTO_ZYGOTE");
        disable != nullptr && std::strcmp(disable, "1") == 0) {
      return {};
    }
    if (const char* bin =
            ::tinylamb::platform::GetEnv("TINYLAMB_GOOGLESQL_BIN");
        bin != nullptr && *bin != '\0') {
      return {};
    }
    std::scoped_lock lk(mu_);
    const pid_t self = ::getpid();
    if (owner_pid_ != 0 && owner_pid_ != self) {
      pid_ = -1;
      owner_pid_ = 0;
      sock_path_.clear();
      dir_path_.clear();
      disabled_ = false;
      consecutive_connect_failures_.store(0, std::memory_order_relaxed);
    }
    if (disabled_) {
      return {};
    }
    if (pid_ > 0 && !sock_path_.empty()) {
      return sock_path_;
    }

    const std::string exe = ResolveGoogleSqlExecutable().string();
    std::error_code ec;
    if (exe.empty() || !std::filesystem::exists(exe, ec)) {
      disabled_ = true;
      return {};
    }

    std::string dir = frontend_detail::CreateAutoZygoteTempDir();
    if (dir.empty()) {
      // Transient directory creation failure must not permanently disable the
      // auto-zygote fast path.
      return {};
    }
    std::string sock = dir + "/z.sock";
    struct sockaddr_un probe_addr{};
    if (sock.size() >= sizeof(probe_addr.sun_path)) {
      ::rmdir(dir.c_str());
      disabled_ = true;
      return {};
    }
    probe_addr.sun_family = AF_UNIX;
    std::strncpy(probe_addr.sun_path, sock.c_str(),
                 sizeof(probe_addr.sun_path) - 1);

    pid_t child = -1;
    int spawn_err = 0;
    {
      std::string arg0 = exe;
      std::string arg1 = "--zygote_sock=" + sock;
      std::array<char*, 3> argv = {arg0.data(), arg1.data(), nullptr};
      // Always use posix_spawn (never multithreaded ::fork()) so spawning the
      // auto-zygote from a large buffer-pool process never duplicates page
      // tables or risks fork-in-multithreaded-process deadlocks.
      posix_spawn_file_actions_t actions{};
      spawn_err = posix_spawn_file_actions_init(&actions);
      if (spawn_err == 0) {
        spawn_err = posix_spawn_file_actions_addopen(&actions, STDIN_FILENO,
                                                     "/dev/null", O_RDONLY, 0);
        if (spawn_err == 0) {
          spawn_err = posix_spawn_file_actions_addopen(
              &actions, STDOUT_FILENO, "/dev/null", O_WRONLY, 0);
        }
        if (spawn_err == 0) {
          spawn_err = posix_spawn_file_actions_addopen(
              &actions, STDERR_FILENO, "/dev/null", O_WRONLY, 0);
        }
        if (spawn_err == 0) {
          posix_spawnattr_t attributes{};
          spawn_err = platform::InitSpawnAttributes(&attributes);
          if (spawn_err == 0) {
            spawn_err = posix_spawn(&child, exe.c_str(), &actions, &attributes,
                                    argv.data(), platform::Environment());
            posix_spawnattr_destroy(&attributes);
          }
        }
        posix_spawn_file_actions_destroy(&actions);
      }
    }
    if (spawn_err != 0 || child <= 0) {
      ::rmdir(dir.c_str());
      if (spawn_err == ENOENT || spawn_err == EACCES || spawn_err == ENOEXEC ||
          spawn_err == ENOTDIR) {
        disabled_ = true;
      }
      return {};
    }

    bool caller_timed_out = false;
    {
      for (int iter = 0; iter < 100; ++iter) {
        const auto now = std::chrono::steady_clock::now();
        if (now >= deadline) {
          caller_timed_out = true;
          break;
        }
        int st = 0;
        const pid_t w = ::waitpid(child, &st, WNOHANG);
        if (w == child) {
          ::unlink(sock.c_str());
          ::rmdir(dir.c_str());
          // Only permanently disable when the child exited with a non-zero
          // status (e.g., binary does not support --zygote_sock). Clean exit
          // or signal may be transient and should fall back without disabling
          // the fast path permanently.
          if (WIFEXITED(st) && WEXITSTATUS(st) != 0) {
            disabled_ = true;
          }
          return {};
        }
        if (w < 0 && errno != EINTR) {
          // ECHILD (e.g., SIGCHLD=SIG_IGN or external reaper) is not proof
          // that the zygote binary is unsupported; fall back transiently.
          ::unlink(sock.c_str());
          ::rmdir(dir.c_str());
          return {};
        }
        const int probe_fd = platform::OpenSocket(AF_UNIX, SOCK_STREAM, 0,
                                                  {.nonblocking = true});
        if (probe_fd >= 0) {
          bool connected = false;
          const int rc = ::connect(
              probe_fd, reinterpret_cast<const struct sockaddr*>(&probe_addr),
              sizeof(probe_addr));
          if (rc == 0) {
            connected = true;
          } else if (errno == EINPROGRESS || errno == EAGAIN ||
                     errno == EWOULDBLOCK) {
            pollfd pfd{.fd = probe_fd, .events = POLLOUT, .revents = 0};
            const auto rem = deadline - std::chrono::steady_clock::now();
            const int poll_ms =
                rem <= std::chrono::steady_clock::duration::zero()
                    ? 1
                    : std::max(1, static_cast<int>(
                                      std::min<std::chrono::milliseconds>(
                                          std::chrono::duration_cast<
                                              std::chrono::milliseconds>(rem),
                                          std::chrono::milliseconds(10))
                                          .count()));
            if (::poll(&pfd, 1, poll_ms) > 0 && (pfd.revents & POLLOUT) != 0) {
              int so_err = 0;
              socklen_t so_len = sizeof(so_err);
              if (::getsockopt(probe_fd, SOL_SOCKET, SO_ERROR, &so_err,
                               &so_len) == 0 &&
                  so_err == 0) {
                connected = true;
              }
            }
          }
          ::close(probe_fd);
          if (connected) {
            pid_ = child;
            owner_pid_ = self;
            sock_path_ = std::move(sock);
            dir_path_ = std::move(dir);
            consecutive_connect_failures_.store(0, std::memory_order_relaxed);
            static std::once_flag atexit_once;
            std::call_once(atexit_once, []() {
              // Process cleanup registration is best effort.
              // NOLINTNEXTLINE(cert-err33-c)
              std::atexit(
                  []() { AutoZygoteManager::Instance().Shutdown(true); });
            });
            return sock_path_;
          }
        }
        const auto sleep_rem = deadline - std::chrono::steady_clock::now();
        if (sleep_rem <= std::chrono::steady_clock::duration::zero()) {
          caller_timed_out = true;
          break;
        }
        std::this_thread::sleep_for(
            std::min<std::chrono::steady_clock::duration>(
                std::chrono::milliseconds(2), sleep_rem));
      }

      ::kill(child, SIGTERM);
      bool reaped = false;
      for (int i = 0; i < 25; ++i) {
        int st = 0;
        const pid_t w = ::waitpid(child, &st, WNOHANG);
        if (w == child || (w < 0 && errno == ECHILD)) {
          reaped = true;
          break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
      }
      if (!reaped) {
        ::kill(child, SIGKILL);
        int st = 0;
        while (::waitpid(child, &st, 0) < 0 && errno == EINTR) {
        }
      }
      ::unlink(sock.c_str());
      ::rmdir(dir.c_str());
    }
    if (!caller_timed_out) {
      disabled_ = true;
    }
    return {};
  }

  void Shutdown(bool permanent = true) {
    std::scoped_lock lk(mu_);
    ShutdownLocked(permanent);
  }

  void OnConnectSuccess() noexcept {
    if (consecutive_connect_failures_.load(std::memory_order_relaxed) != 0) {
      consecutive_connect_failures_.store(0, std::memory_order_relaxed);
    }
  }

  void OnConnectFailure() {
    std::scoped_lock lk(mu_);
    if (owner_pid_ != ::getpid() || pid_ <= 0) {
      return;
    }
    int st = 0;
    const pid_t w = ::waitpid(pid_, &st, WNOHANG);
    if (w == pid_ || (w < 0 && errno == ECHILD)) {
      pid_ = -1;
      owner_pid_ = 0;
      disabled_ = false;
      consecutive_connect_failures_.store(0, std::memory_order_relaxed);
      zygote_retry_after.store(
          std::chrono::steady_clock::now() + kZygoteRetryDelay,
          std::memory_order_relaxed);
      if (!sock_path_.empty()) {
        ::unlink(sock_path_.c_str());
        sock_path_.clear();
      }
      if (!dir_path_.empty()) {
        ::rmdir(dir_path_.c_str());
        dir_path_.clear();
      }
      return;
    }
    // Escalate consecutive connect/handoff failures on an unresponsive living
    // zygote to a non-permanent shutdown so a hung daemon recovers cleanly.
    const uint32_t failures =
        consecutive_connect_failures_.fetch_add(1, std::memory_order_relaxed) +
        1;
    if (failures >= kMaxConsecutiveConnectFailures) {
      consecutive_connect_failures_.store(0, std::memory_order_relaxed);
      zygote_retry_after.store(
          std::chrono::steady_clock::now() + kZygoteRetryDelay,
          std::memory_order_relaxed);
      ShutdownLocked(/*permanent=*/false);
    }
  }

 private:
  static constexpr uint32_t kMaxConsecutiveConnectFailures = 3;

  void ShutdownLocked(bool permanent) {
    if (permanent) {
      disabled_ = true;
    }
    if (owner_pid_ != ::getpid() || pid_ <= 0) {
      return;
    }
    const pid_t child = pid_;
    pid_ = -1;
    owner_pid_ = 0;
    consecutive_connect_failures_.store(0, std::memory_order_relaxed);
    ::kill(child, SIGTERM);
    bool reaped = false;
    for (int i = 0; i < 25; ++i) {
      int st = 0;
      const pid_t w = ::waitpid(child, &st, WNOHANG);
      if (w == child || (w < 0 && errno == ECHILD)) {
        reaped = true;
        break;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    if (!reaped) {
      ::kill(child, SIGKILL);
      int st = 0;
      while (::waitpid(child, &st, 0) < 0 && errno == EINTR) {
      }
    }
    if (!sock_path_.empty()) {
      ::unlink(sock_path_.c_str());
      sock_path_.clear();
    }
    if (!dir_path_.empty()) {
      ::rmdir(dir_path_.c_str());
      dir_path_.clear();
    }
  }

  std::mutex mu_;
  pid_t pid_{-1};
  pid_t owner_pid_{0};
  std::string sock_path_;
  std::string dir_path_;
  bool disabled_{false};
  std::atomic<uint32_t> consecutive_connect_failures_{0};
};

// Optional Unix-domain socket fast-path for a pre-warmed GoogleSQL parser
// zygote (TINYLAMB_GOOGLESQL_ZYGOTE_SOCK, or AutoZygoteManager). Passes
// (stdin_fd, stdout_fd) via SCM_RIGHTS and returns the connected socket fd
// (which will yield a 1-byte exit status when the parse finishes), or -1 to
// fall back to posix_spawn.
int TryConnectZygote(int stdin_fd, int stdout_fd,
                     std::chrono::steady_clock::time_point deadline) {
  const auto retry_after = zygote_retry_after.load(std::memory_order_relaxed);
  if (retry_after != std::chrono::steady_clock::time_point::min() &&
      std::chrono::steady_clock::now() < retry_after) {
    return -1;
  }
  const char* sock_path =
      ::tinylamb::platform::GetEnv("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK");
  std::string auto_sock;
  bool using_auto = false;
  if (sock_path == nullptr || *sock_path == '\0') {
    auto_sock = AutoZygoteManager::Instance().EnsureSocketPath(deadline);
    if (auto_sock.empty()) {
      return -1;
    }
    sock_path = auto_sock.c_str();
    using_auto = true;
  }
  const int sock =
      platform::OpenSocket(AF_UNIX, SOCK_STREAM, 0, {.nonblocking = true});
  if (sock < 0) {
    return -1;
  }
  struct sockaddr_un addr{};
  addr.sun_family = AF_UNIX;
  if (std::strlen(sock_path) >= sizeof(addr.sun_path)) {
    ::close(sock);
    return -1;
  }
  std::strncpy(addr.sun_path, sock_path, sizeof(addr.sun_path) - 1);
  bool connected = false;
  if (::connect(sock, reinterpret_cast<const struct sockaddr*>(&addr),
                sizeof(addr)) == 0) {
    connected = true;
  } else if (errno == EINPROGRESS || errno == EAGAIN || errno == EWOULDBLOCK) {
    while (std::chrono::steady_clock::now() < deadline) {
      const auto remaining = deadline - std::chrono::steady_clock::now();
      const int timeout_ms = std::max(
          1, static_cast<int>(
                 std::min<std::chrono::milliseconds>(
                     std::chrono::duration_cast<std::chrono::milliseconds>(
                         remaining),
                     std::chrono::milliseconds(100))
                     .count()));
      pollfd pfd{.fd = sock, .events = POLLOUT, .revents = 0};
      const int r = ::poll(&pfd, 1, timeout_ms);
      if (r < 0) {
        if (errno == EINTR) {
          continue;
        }
        break;
      }
      if (r == 0) {
        continue;
      }
      int so_err = 0;
      socklen_t so_len = sizeof(so_err);
      if (::getsockopt(sock, SOL_SOCKET, SO_ERROR, &so_err, &so_len) == 0 &&
          so_err == 0) {
        connected = true;
      }
      break;
    }
  }
  if (!connected) {
    ::close(sock);
    if (using_auto) {
      AutoZygoteManager::Instance().OnConnectFailure();
    }
    return -1;
  }
  std::array<int, 2> pass_fds = {stdin_fd, stdout_fd};
  char payload = 'x';
  struct iovec iov{};
  iov.iov_base = &payload;
  iov.iov_len = 1;
  alignas(struct cmsghdr) std::array<char, CMSG_SPACE(sizeof(pass_fds))>
      cmsg_buf{};
  struct msghdr msg{};
  msg.msg_iov = &iov;
  msg.msg_iovlen = 1;
  msg.msg_control = cmsg_buf.data();
  msg.msg_controllen = cmsg_buf.size();
  struct cmsghdr* cmsg = CMSG_FIRSTHDR(&msg);
  cmsg->cmsg_level = SOL_SOCKET;
  cmsg->cmsg_type = SCM_RIGHTS;
  cmsg->cmsg_len = CMSG_LEN(sizeof(pass_fds));
  std::memcpy(CMSG_DATA(cmsg), pass_fds.data(), sizeof(pass_fds));
  ssize_t sent = -1;
  while (std::chrono::steady_clock::now() < deadline) {
    sent = platform::SendMsgNoSignal(sock, &msg);
    if (sent >= 0) {
      break;
    }
    if (errno == EINTR) {
      continue;
    }
    if (errno == EAGAIN || errno == EWOULDBLOCK) {
      const auto remaining = deadline - std::chrono::steady_clock::now();
      const int timeout_ms = std::max(
          1, static_cast<int>(
                 std::min<std::chrono::milliseconds>(
                     std::chrono::duration_cast<std::chrono::milliseconds>(
                         remaining),
                     std::chrono::milliseconds(100))
                     .count()));
      pollfd pfd{.fd = sock, .events = POLLOUT, .revents = 0};
      const int r = ::poll(&pfd, 1, timeout_ms);
      if (r < 0 && errno != EINTR) {
        break;
      }
      continue;
    }
    break;
  }
  if (sent <= 0) {
    ::close(sock);
    if (using_auto) {
      // The zygote accepted the connection but failed the fd hand-off; it is
      // just as broken as a refused connect and must leave the pool, or every
      // later parse waits on the same dead socket.
      AutoZygoteManager::Instance().OnConnectFailure();
    }
    return -1;
  }
  if (using_auto) {
    AutoZygoteManager::Instance().OnConnectSuccess();
  }
  return sock;
}

GoogleSqlParseResult ParseRawSubprocess(
    std::string_view sql, bool allow_zygote = true,
    std::chrono::steady_clock::time_point deadline =
        std::chrono::steady_clock::now() + ParseTimeoutSeconds()) {
  deadline = EffectiveParseDeadline(deadline);
  if (const auto now = std::chrono::steady_clock::now(); now >= deadline) {
    return TimeoutFailure(now);
  }
  std::array<int, 2> input_pipe{};
  std::array<int, 2> output_pipe{};
  // Close-on-exec (plus POSIX_SPAWN_CLOEXEC_DEFAULT where the platform cannot
  // set it atomically) keeps concurrent parses' descriptors out of the child;
  // only the dup2'd std{in,out,err} survive exec.
  if (platform::OpenPipe(input_pipe, {}) != 0) {
    return RetryableParserFailure(
        std::string("cannot create GoogleSQL pipe: ") +
        ::tinylamb::platform::StrError(errno));
  }
  if (platform::OpenPipe(output_pipe, {}) != 0) {
    const std::string reason(errno == EMFILE || errno == ENFILE
                                 ? std::string("too many open files")
                                 : ::tinylamb::platform::StrError(errno));
    CloseAll(input_pipe);
    return RetryableParserFailure("cannot create GoogleSQL pipe: " + reason);
  }

  BlockedSigPipe blocked_sigpipe;
  const int zygote_sock =
      allow_zygote ? TryConnectZygote(input_pipe[0], output_pipe[1], deadline)
                   : -1;
  pid_t child = -1;
  if (zygote_sock < 0) {
    // Ensure child pipe ends sit strictly above STDERR_FILENO so adddup2 onto
    // 0/1/2 never aliases an existing source descriptor or leaves FD_CLOEXEC
    // set on an identity dup2(fd, fd). This keeps spawn 100% posix_spawn-based
    // even when standard fds were closed in the parent (no multithreaded fork).
    auto move_above_stderr = [](int& fd) -> int {
      if (fd > STDERR_FILENO) {
        return 0;
      }
      const int moved = ::fcntl(fd, F_DUPFD_CLOEXEC, STDERR_FILENO + 1);
      if (moved < 0) {
        return errno;
      }
      ::close(fd);
      fd = moved;
      return 0;
    };
    int spawn_err = move_above_stderr(input_pipe[0]);
    if (spawn_err == 0) {
      spawn_err = move_above_stderr(output_pipe[1]);
    }
    if (spawn_err == 0) {
      posix_spawn_file_actions_t actions{};
      spawn_err = posix_spawn_file_actions_init(&actions);
      if (spawn_err == 0) {
        spawn_err = posix_spawn_file_actions_adddup2(&actions, input_pipe[0],
                                                     STDIN_FILENO);
        if (spawn_err == 0) {
          spawn_err = posix_spawn_file_actions_adddup2(&actions, output_pipe[1],
                                                       STDOUT_FILENO);
        }
        if (spawn_err == 0) {
          spawn_err = posix_spawn_file_actions_adddup2(&actions, output_pipe[1],
                                                       STDERR_FILENO);
        }
        if (spawn_err == 0) {
          std::string arg0 = ResolveGoogleSqlExecutable().string();
          std::string arg1("--mode=parse");
          std::string arg2("-");
          std::array<char*, 4> argv = {arg0.data(), arg1.data(), arg2.data(),
                                       nullptr};
          posix_spawnattr_t attributes{};
          spawn_err = platform::InitSpawnAttributes(&attributes);
          if (spawn_err == 0) {
            spawn_err = posix_spawn(&child, arg0.c_str(), &actions, &attributes,
                                    argv.data(), platform::Environment());
            posix_spawnattr_destroy(&attributes);
          }
        }
        posix_spawn_file_actions_destroy(&actions);
      }
    }
    if (spawn_err != 0) {
      const std::string reason(::tinylamb::platform::StrError(spawn_err));
      CloseAll(input_pipe);
      CloseAll(output_pipe);
      return RetryableParserFailure("cannot start GoogleSQL: " + reason);
    }
  }

  close(input_pipe[0]);
  input_pipe[0] = -1;
  close(output_pipe[1]);
  output_pipe[1] = -1;

  // Put the parent's pipe ends in non-blocking mode so a single write() of a
  // multi-MB SQL buffer (or read()) can never block inside the poll loop and
  // defeat output draining or the parse deadline.
  if (const int flags = ::fcntl(input_pipe[1], F_GETFL, 0); flags >= 0) {
    (void)::fcntl(input_pipe[1], F_SETFL, flags | O_NONBLOCK);
  }
  if (const int flags = ::fcntl(output_pipe[0], F_GETFL, 0); flags >= 0) {
    (void)::fcntl(output_pipe[0], F_SETFL, flags | O_NONBLOCK);
  }

  bool input_open = true;
  bool output_open = true;
  size_t written = 0;
  std::string output;
  bool output_truncated = false;
  // Interleave writes and reads via poll: the child emits its AST while
  // still consuming the query, so a large result cannot deadlock a parent
  // that is stuck in write(). One syscall per readiness event keeps
  // the blocking descriptors from stalling the loop.
  {
    std::array<char, kChildReadBufferBytes> buffer;
    while (input_open || output_open) {
      const auto remaining = deadline - std::chrono::steady_clock::now();
      if (remaining <= std::chrono::steady_clock::duration::zero()) {
        break;
      }
      // Fully written (or empty) query: hand the child its EOF even when no
      // POLLOUT event will ever fire.
      if (input_open && written >= sql.size()) {
        close(input_pipe[1]);
        input_pipe[1] = -1;
        input_open = false;
      }
      const int timeout_ms = std::max(
          1, static_cast<int>(
                 std::min<std::chrono::milliseconds>(
                     std::chrono::duration_cast<std::chrono::milliseconds>(
                         remaining),
                     std::chrono::milliseconds(100))
                     .count()));
      // Pass fd = -1 for closed endpoints so poll() ignores them instead of
      // returning immediately with POLLNVAL and busy-spinning in kernel space.
      std::array<pollfd, 2> fds{};
      fds[0] = {.fd = output_open ? output_pipe[0] : -1,
                .events = static_cast<short>(output_open ? POLLIN : 0),
                .revents = 0};
      fds[1] = {.fd = (input_open && written < sql.size()) ? input_pipe[1] : -1,
                .events = static_cast<short>(
                    input_open && written < sql.size() ? POLLOUT : 0),
                .revents = 0};
      const int ready = ::poll(fds.data(), 2, timeout_ms);
      if (ready < 0) {
        if (errno == EINTR) {
          continue;
        }
        break;
      }
      if (ready == 0) {
        continue;
      }

      if (output_open &&
          (fds[0].revents & (POLLIN | POLLHUP | POLLERR | POLLNVAL)) != 0) {
        if ((fds[0].revents & POLLNVAL) != 0) {
          output_pipe[0] = -1;
          output_open = false;
        } else {
          const ssize_t count =
              read(output_pipe[0], buffer.data(), buffer.size());
          if (count > 0) {
            output.append(buffer.data(), static_cast<size_t>(count));
            if (output.size() > kMaxChildOutputBytes) {
              // A partial dump must never be reported as a successful parse
              // (nor cached): the AST reader would accept a truncated token.
              output_truncated = true;
              close(output_pipe[0]);
              output_pipe[0] = -1;
              output_open = false;
            }
          } else if (count == 0 || (errno != EINTR && errno != EAGAIN &&
                                    errno != EWOULDBLOCK)) {
            close(output_pipe[0]);
            output_pipe[0] = -1;
            output_open = false;
          }
        }
      }

      if (input_open && written < sql.size() &&
          (fds[1].revents & (POLLOUT | POLLHUP | POLLERR | POLLNVAL)) != 0) {
        if ((fds[1].revents & POLLNVAL) != 0) {
          input_pipe[1] = -1;
          input_open = false;
        } else if ((fds[1].revents & (POLLHUP | POLLERR)) != 0) {
          close(input_pipe[1]);
          input_pipe[1] = -1;
          input_open = false;
        } else {
          const ssize_t count =
              write(input_pipe[1], sql.data() + written, sql.size() - written);
          if (count >= 0) {
            written += static_cast<size_t>(count);
          } else if (errno != EINTR && errno != EAGAIN &&
                     errno != EWOULDBLOCK) {
            // EPIPE: the child died early; stop feeding it.
            close(input_pipe[1]);
            input_pipe[1] = -1;
            input_open = false;
          }
        }
      }
    }
  }
  if (output_open && output_pipe[0] >= 0) {
    close(output_pipe[0]);
  }
  if (input_open && input_pipe[1] >= 0) {
    close(input_pipe[1]);
  }

  if (zygote_sock >= 0) {
    uint8_t exit_code = 1;
    bool got_status = false;
    while (std::chrono::steady_clock::now() < deadline) {
      const auto remaining = deadline - std::chrono::steady_clock::now();
      const int timeout_ms = std::max(
          1, static_cast<int>(
                 std::min<std::chrono::milliseconds>(
                     std::chrono::duration_cast<std::chrono::milliseconds>(
                         remaining),
                     std::chrono::milliseconds(100))
                     .count()));
      pollfd pfd{.fd = zygote_sock, .events = POLLIN, .revents = 0};
      const int r = ::poll(&pfd, 1, timeout_ms);
      if (r < 0) {
        if (errno == EINTR) {
          continue;
        }
        break;
      }
      if (r == 0) {
        continue;
      }
      // NOLINTNEXTLINE(clang-analyzer-unix.BlockInCriticalSection)
      const ssize_t n = ::read(zygote_sock, &exit_code, 1);
      if (n == 1) {
        got_status = true;
        break;
      }
      if (n < 0 && errno == EINTR) {
        continue;
      }
      break;
    }
    ::close(zygote_sock);
    if (!got_status) {
      const auto now = std::chrono::steady_clock::now();
      if (IsStatementTimedOut(now)) {
        // Statement timeout cancelled this query; do not tear down a healthy
        // shared zygote or stall on a spawn retry.
        return TimeoutFailure(now);
      }
      // Retry this parse via spawn within the remaining original deadline
      // (never granting a fresh full timeout on top of an already-expired one)
      // and let subsequent requests reconnect once the cooldown expires.
      zygote_retry_after.store(now + kZygoteRetryDelay,
                               std::memory_order_relaxed);
      AutoZygoteManager::Instance().Shutdown(/*permanent=*/false);
      const auto retry_deadline = EffectiveParseDeadline(deadline);
      if (const auto after_shutdown = std::chrono::steady_clock::now();
          after_shutdown >= retry_deadline) {
        return TimeoutFailure(after_shutdown);
      }
      return ParseRawSubprocess(sql, /*allow_zygote=*/false, retry_deadline);
    }
    if (output_truncated) {
      GoogleSqlParseResult truncated;
      truncated.ok = false;
      truncated.error = "GoogleSQL parser output exceeds the size limit";
      return truncated;
    }
    if (exit_code != 0 || !ParserErrorLine(output).empty()) {
      return {.ok = false,
              .ast = {},
              .source_sql = {},
              .error = SanitizeParserError(output)};
    }
    if (!HasAstContent(output) &&
        std::any_of(sql.begin(), sql.end(),
                    [](unsigned char c) { return std::isspace(c) == 0; })) {
      return {.ok = false,
              .ast = {},
              .source_sql = {},
              .error =
                  "GoogleSQL parser exited 0 without output for non-empty SQL"};
    }
    return {
        .ok = true, .ast = std::move(output), .source_sql = {}, .error = {}};
  }

  // Reap the child with a deadline; escalate to SIGKILL on overrun.
  int status = 0;
  bool reaped = false;
  bool auto_reaped = false;
  std::chrono::microseconds poll_backoff{50};
  while (std::chrono::steady_clock::now() < deadline) {
    const pid_t done = waitpid(
        child, &status, WNOHANG);  // NOLINT(misc-include-cleaner) glibc macro
    if (done == child) {
      reaped = true;
      break;
    }
    if (done < 0 && errno == EINTR) {
      continue;
    }
    if (done < 0 && errno == ECHILD) {
      // Child was already reaped (e.g. SIGCHLD=SIG_IGN or external reaper).
      // Do not wait until the deadline or SIGKILL a potentially recycled PID.
      reaped = true;
      auto_reaped = true;
      break;
    }
    std::this_thread::sleep_for(poll_backoff);
    poll_backoff = std::min(poll_backoff * 2, std::chrono::microseconds(2000));
  }
  if (!reaped) {
    const pid_t check = waitpid(
        child, &status, WNOHANG);  // NOLINT(misc-include-cleaner) glibc macro
    auto_reaped = check < 0 && errno == ECHILD;
    if (check != child && !auto_reaped) {
      kill(child, SIGKILL);
      while (waitpid(child, &status, 0) < 0 && errno == EINTR) {
      }
      return TimeoutFailure(std::chrono::steady_clock::now());
    }
  }
  if (!auto_reaped &&
      (!WIFEXITED(status) ||         // NOLINT(misc-include-cleaner) glibc macro
       WEXITSTATUS(status) != 0)) {  // NOLINT(misc-include-cleaner) glibc macro
    return {.ok = false,
            .ast = {},
            .source_sql = {},
            .error = SanitizeParserError(output)};
  }
  if (output_truncated) {
    GoogleSqlParseResult truncated;
    truncated.ok = false;
    truncated.error = "GoogleSQL parser output exceeds the size limit";
    return truncated;
  }
  if (!ParserErrorLine(output).empty()) {
    return {.ok = false,
            .ast = {},
            .source_sql = {},
            .error = SanitizeParserError(output)};
  }
  // T1811: same guard as the Windows implementation above -- exit 0 with no
  // output is only a valid "empty SQL" result for whitespace input; a broken
  // binary that says nothing and succeeds must not masquerade as an empty AST.
  if (!HasAstContent(output) &&
      std::any_of(sql.begin(), sql.end(),
                  [](unsigned char c) { return std::isspace(c) == 0; })) {
    return {.ok = false,
            .ast = {},
            .source_sql = {},
            .error =
                "GoogleSQL parser exited 0 without output for non-empty "
                "SQL"};
  }
  return {.ok = true, .ast = std::move(output), .source_sql = {}, .error = {}};
}

#endif  // TINYLAMB_OS_WINDOWS

std::string ToLowerCopy(std::string_view s) {
  std::string result;
  result.reserve(s.size());
  for (char c : s) {
    result.push_back(
        static_cast<char>(std::tolower(static_cast<unsigned char>(c))));
  }
  return result;
}

// Returns a same-length copy of `sql` with every byte inside a comment
// replaced by spaces, and -- when `mask_literals` is true (the default) --
// every byte inside a string literal (single/double/triple-quoted, including
// raw/bytes variants) or a backtick identifier replaced by spaces as well.
// With `mask_literals=true`, keyword searches on the mask cannot match inside
// literals, identifiers or comments; positions found in the mask index the
// original text identically.  Pass `mask_literals=false` only when callers
// need comments blanked while preserving literal/backtick tokens verbatim.
// Pre-rewrites that ignored this masking corrupted queries such as
// SELECT 'with ties' (the rewrite deleted bytes from inside the literal).
std::string MaskLiteralsAndComments(std::string_view sql,
                                    bool mask_literals = true) {
  std::string masked(sql);
  const auto blank = [&masked](size_t begin, size_t end) {
    for (size_t k = begin; k < end && k < masked.size(); ++k) {
      masked[k] = ' ';
    }
  };
  const auto has_raw_prefix = [&](size_t quote_pos) {
    auto is_ident = [](char ch) {
      const auto u = static_cast<unsigned char>(ch);
      return std::isalnum(u) != 0 || ch == '_';
    };
    auto is_r = [](char ch) { return ch == 'r' || ch == 'R'; };
    auto is_b = [](char ch) { return ch == 'b' || ch == 'B'; };
    if (quote_pos >= 1 && is_r(sql[quote_pos - 1]) &&
        (quote_pos == 1 || !is_ident(sql[quote_pos - 2]))) {
      return true;
    }
    if (quote_pos >= 2 &&
        ((is_r(sql[quote_pos - 2]) && is_b(sql[quote_pos - 1])) ||
         (is_b(sql[quote_pos - 2]) && is_r(sql[quote_pos - 1]))) &&
        (quote_pos == 2 || !is_ident(sql[quote_pos - 3]))) {
      return true;
    }
    return false;
  };
  size_t i = 0;
  while (i < sql.size()) {
    const char c = sql[i];
    if (c == '-' && i + 1 < sql.size() && sql[i + 1] == '-') {
      const size_t begin = i;
      while (i < sql.size() && sql[i] != '\n') {
        ++i;
      }
      blank(begin, i);
      continue;
    }
    if (c == '#') {
      const size_t begin = i;
      while (i < sql.size() && sql[i] != '\n') {
        ++i;
      }
      blank(begin, i);
      continue;
    }
    if (c == '/' && i + 1 < sql.size() && sql[i + 1] == '*') {
      const size_t begin = i;
      i += 2;
      while (i + 1 < sql.size() && (sql[i] != '*' || sql[i + 1] != '/')) {
        ++i;
      }
      i = std::min(sql.size(), i + 2);
      blank(begin, i);
      continue;
    }
    if ((c == '\'' || c == '"') && i + 2 < sql.size() && sql[i + 1] == c &&
        sql[i + 2] == c) {
      const bool raw = has_raw_prefix(i);
      const size_t begin = i;
      const char quote = c;
      i += 3;
      while (i < sql.size()) {
        if (sql[i] == quote && i + 2 < sql.size() && sql[i + 1] == quote &&
            sql[i + 2] == quote) {
          i += 3;
          break;
        }
        if (!raw && sql[i] == '\\' && i + 1 < sql.size()) {
          ++i;
        }
        ++i;
      }
      if (mask_literals) {
        blank(begin, std::min(i, sql.size()));
      }
      continue;
    }
    if (c == '\'' || c == '"') {
      const size_t begin = i;
      const char quote = c;
      ++i;
      while (i < sql.size() && sql[i] != quote) {
        if (sql[i] == '\\' && i + 1 < sql.size()) {
          i += 2;
          continue;
        }
        ++i;
      }
      i = std::min(sql.size(), i + 1);
      if (mask_literals) {
        blank(begin, i);
      }
      continue;
    }
    if (c == '$') {
      // Dollar-quoted string: $tag$ ... $tag$ with an optional identifier
      // tag.  GoogleSQL literals can legitimately contain quotes and
      // keyword-bearing text, so they must be masked like the quoted forms.
      const size_t begin = i;
      size_t j = i + 1;
      while (j < sql.size() &&
             (std::isalnum(static_cast<unsigned char>(sql[j])) != 0 ||
              sql[j] == '_')) {
        ++j;
      }
      if (j < sql.size() && sql[j] == '$') {
        const std::string tag(sql.substr(i, j - i + 1));
        const size_t end = sql.find(tag, j + 1);
        i = end == std::string_view::npos ? sql.size() : end + tag.size();
        if (mask_literals) {
          blank(begin, std::min(i, sql.size()));
        }
        continue;
      }
      // Not a dollar quote (parameter placeholder or similar); leave the
      // byte in place.
      ++i;
      continue;
    }
    if (c == '`') {
      const size_t begin = i;
      ++i;
      while (i < sql.size() && sql[i] != '`') {
        if (sql[i] == '\\' && i + 1 < sql.size()) {
          i += 2;
          continue;
        }
        ++i;
      }
      i = std::min(sql.size(), i + 1);
      if (mask_literals) {
        blank(begin, i);
      }
      continue;
    }
    ++i;
  }
  return masked;
}

bool ExtractDistinctOn(std::string_view sql, size_t* out_start, size_t* out_end,
                       std::string* out_exprs) {
  std::string lower = ToLowerCopy(sql);
  // Search a literal/comment-masked copy: "distinct on (" inside a string
  // literal, backtick identifier or comment must never trigger the rewrite.
  const std::string mask = ToLowerCopy(MaskLiteralsAndComments(sql));
  size_t pos = 0;
  while (pos < lower.size()) {
    size_t found = mask.find("distinct", pos);
    if (found == std::string::npos) {
      break;
    }
    // The boundary check must read the masked copy: a literal that ends just
    // before "distinct" is blanked there, while the raw text still has an
    // alphanumeric quote-adjacent byte and would reject a valid rewrite.
    if (found > 0 &&
        ((std::isalnum(static_cast<unsigned char>(mask[found - 1])) != 0) ||
         mask[found - 1] == '_' || mask[found - 1] == '$')) {
      pos = found + 8;
      continue;
    }
    // Symmetric trailing boundary: "distinctx" is an identifier, not the
    // DISTINCT keyword (FindOuterKeyword checks both sides already).
    if (found + 8 < mask.size() &&
        ((std::isalnum(static_cast<unsigned char>(mask[found + 8])) != 0) ||
         mask[found + 8] == '_' || mask[found + 8] == '$')) {
      pos = found + 8;
      continue;
    }
    // Scan tokens on the masked copy: a comment between DISTINCT and ON (or
    // ON and '(') is replaced by spaces there, while raw `lower` still has
    // '/' and '*' and would make the rewrite silently no-op.
    size_t after_dist = found + 8;
    while (after_dist < mask.size() &&
           (std::isspace(static_cast<unsigned char>(mask[after_dist])) != 0)) {
      ++after_dist;
    }
    if (mask.compare(after_dist, 2, "on") == 0) {
      size_t after_on = after_dist + 2;
      if (after_on < mask.size() &&
          ((std::isalnum(static_cast<unsigned char>(mask[after_on])) != 0) ||
           mask[after_on] == '_' || mask[after_on] == '$')) {
        pos = after_on;
        continue;
      }
      while (after_on < mask.size() &&
             (std::isspace(static_cast<unsigned char>(mask[after_on])) != 0)) {
        ++after_on;
      }
      if (after_on < mask.size() && mask[after_on] == '(') {
        // Depth-count on the literal-masked copy: mask and sql share
        // positions 1:1, and counting on raw text would let an unbalanced
        // parenthesis inside a string literal (e.g. ON ('a)')) corrupt the
        // slice.
        size_t open_paren = after_on;
        int depth = 1;
        size_t close_paren = open_paren + 1;
        while (close_paren < mask.size() && depth > 0) {
          if (mask[close_paren] == '(') {
            ++depth;
          } else if (mask[close_paren] == ')') {
            --depth;
          }
          ++close_paren;
        }
        if (depth == 0) {
          *out_start = found;
          *out_end = close_paren;
          *out_exprs = std::string(
              sql.substr(open_paren + 1, close_paren - 1 - open_paren - 1));
          return true;
        }
      }
    }
    pos = found + 8;
  }
  return false;
}

// Prepasses may only rewrite a whole keyword (or whitespace-separated keyword
// phrase) at the outer query level. Literal/comment bytes have already been
// blanked by the caller.
std::pair<size_t, size_t> FindOuterKeywordSpan(std::string_view mask,
                                               std::string_view keyword,
                                               size_t from = 0) {
  const auto identifier = [](char c) {
    return std::isalnum(static_cast<unsigned char>(c)) != 0 || c == '_' ||
           c == '$';
  };
  const auto is_space = [](char c) {
    return std::isspace(static_cast<unsigned char>(c)) != 0;
  };
  std::vector<std::string_view> words;
  for (size_t pos = 0; pos < keyword.size();) {
    while (pos < keyword.size() && is_space(keyword[pos])) {
      ++pos;
    }
    const size_t start = pos;
    while (pos < keyword.size() && !is_space(keyword[pos])) {
      ++pos;
    }
    if (pos > start) {
      words.push_back(keyword.substr(start, pos - start));
    }
  }
  if (words.empty()) {
    return {std::string_view::npos, 0};
  }
  size_t depth = 0;
  for (size_t i = 0; i < mask.size(); ++i) {
    if (mask[i] == '(') {
      ++depth;
      continue;
    }
    if (mask[i] == ')') {
      if (depth > 0) {
        --depth;
      }
      continue;
    }
    if (depth != 0 || i < from || (i != 0 && identifier(mask[i - 1]))) {
      continue;
    }
    if (!mask.substr(i).starts_with(words[0])) {
      continue;
    }
    size_t cur = i + words[0].size();
    if (cur < mask.size() && identifier(mask[cur])) {
      continue;
    }
    bool matched = true;
    for (size_t w = 1; w < words.size(); ++w) {
      const size_t ws_start = cur;
      while (cur < mask.size() && is_space(mask[cur])) {
        ++cur;
      }
      if (cur == ws_start || !mask.substr(cur).starts_with(words[w])) {
        matched = false;
        break;
      }
      cur += words[w].size();
      if (cur < mask.size() && identifier(mask[cur])) {
        matched = false;
        break;
      }
    }
    if (matched) {
      return {i, cur - i};
    }
  }
  return {std::string_view::npos, 0};
}

size_t FindOuterKeyword(std::string_view mask, std::string_view keyword,
                        size_t from = 0) {
  return FindOuterKeywordSpan(mask, keyword, from).first;
}

bool ExtractFetchWithTies(std::string_view sql, std::string* out_rewritten,
                          bool* out_with_ties) {
  // Keyword positions come from the literal/comment mask so that a "with
  // ties" / "fetch first" inside a string literal or comment is ignored.
  const std::string mask = ToLowerCopy(MaskLiteralsAndComments(sql));
  std::string lower = ToLowerCopy(sql);
  // The numeric argument scan below runs over the original text; skip block
  // and line comments together with whitespace so a comment between the
  // keyword and the number does not collapse LIMIT to its "1" fallback.
  const auto skip_space_and_comments = [&](size_t cur, size_t end) {
    while (cur < end) {
      if (std::isspace(static_cast<unsigned char>(lower[cur])) != 0) {
        ++cur;
      } else if (lower.compare(cur, 2, "/*") == 0) {
        const size_t close = lower.find("*/", cur + 2);
        cur = close == std::string::npos ? end : close + 2;
      } else if (lower.compare(cur, 2, "--") == 0) {
        const size_t eol = lower.find('\n', cur + 2);
        cur = eol == std::string::npos ? end : eol + 1;
      } else {
        break;
      }
    }
    return cur;
  };
  *out_with_ties = false;
  const size_t limit_pos = FindOuterKeyword(mask, "limit");
  auto [fetch_pos, fetch_kw_len] = FindOuterKeywordSpan(mask, "fetch first");
  if (fetch_pos == std::string::npos) {
    std::tie(fetch_pos, fetch_kw_len) =
        FindOuterKeywordSpan(mask, "fetch next");
  }

  // WITH ties AS (...) names a CTE, not a row-limit modifier. A ties
  // marker must follow the clause whose behavior it changes.
  const size_t bound_pos =
      fetch_pos != std::string::npos ? fetch_pos : limit_pos;
  const auto [ties_pos, ties_len] =
      bound_pos == std::string::npos
          ? std::pair<size_t, size_t>{std::string::npos, 0}
          : FindOuterKeywordSpan(mask, "with ties", bound_pos);
  const bool with_ties = ties_pos != std::string::npos;
  *out_with_ties = with_ties;

  if (fetch_pos != std::string::npos) {
    // LIMIT/OFFSET operands are constant expressions and the engine folds
    // them (OFFSET 5-1 == 4, FETCH FIRST 2+1 == 3). Keeping only leading
    // digits silently dropped the tail and returned the wrong rows.
    const auto is_ident = [](char c) {
      return std::isalnum(static_cast<unsigned char>(c)) != 0 || c == '_' ||
             c == '$';
    };
    // ROW/ROWS terminates the argument. Search the masked text so a keyword
    // inside a literal or comment cannot end the expression early.
    const auto argument_end = [&](size_t from, size_t end) {
      size_t cur = from;
      while (cur < end && lower[cur] != ';') {
        const bool word_start = cur == 0 || !is_ident(mask[cur - 1]);
        if (word_start &&
            ((mask.compare(cur, 4, "rows") == 0 &&
              (cur + 4 >= mask.size() || !is_ident(mask[cur + 4]))) ||
             (mask.compare(cur, 3, "row") == 0 &&
              (cur + 3 >= mask.size() || !is_ident(mask[cur + 3]))))) {
          break;
        }
        ++cur;
      }
      return cur;
    };
    const auto argument = [&](size_t from, size_t end) {
      while (from < end &&
             std::isspace(static_cast<unsigned char>(lower[from])) != 0) {
        ++from;
      }
      while (end > from &&
             std::isspace(static_cast<unsigned char>(lower[end - 1])) != 0) {
        --end;
      }
      return std::string(sql.substr(from, end - from));
    };

    // An OFFSET clause preceding FETCH must be the clause immediately before
    // FETCH (not an identifier like `SELECT offset FROM t` or `t.offset`).
    // Scan all outer `offset` tokens before `fetch_pos` and keep the last one
    // that parses as a valid `OFFSET <expr> [ROW|ROWS]` directly before FETCH.
    auto is_offset_clause = [&](size_t pos, std::string* out_val) {
      // Reject member access (`t.offset`) and clause-introducer predecessors
      // (`SELECT offset`, `WHERE offset = 1`, `ORDER BY offset DESC`, etc.).
      size_t prev = pos;
      while (prev > 0 &&
             std::isspace(static_cast<unsigned char>(mask[prev - 1])) != 0) {
        --prev;
      }
      if (prev > 0) {
        const char prev_ch = mask[prev - 1];
        if (prev_ch == '.' || prev_ch == ',' || prev_ch == '(' ||
            prev_ch == '=' || prev_ch == '<' || prev_ch == '>' ||
            prev_ch == '+' || prev_ch == '-' || prev_ch == '*' ||
            prev_ch == '/') {
          return false;
        }
        if (is_ident(prev_ch)) {
          size_t word_start = prev;
          while (word_start > 0 && is_ident(mask[word_start - 1])) {
            --word_start;
          }
          const std::string_view prev_word =
              std::string_view(mask).substr(word_start, prev - word_start);
          static constexpr std::array<std::string_view, 14> kBadPrev = {
              "select", "distinct", "all", "as",     "from",    "join", "on",
              "using",  "where",    "by",  "having", "qualify", "and",  "or"};
          if (std::ranges::find(kBadPrev, prev_word) != kBadPrev.end()) {
            return false;
          }
        }
      }

      const size_t cur = skip_space_and_comments(pos + 6, fetch_pos);
      const size_t arg_end = argument_end(cur, fetch_pos);
      std::string candidate = argument(cur, arg_end);
      if (candidate.empty()) {
        return false;
      }
      if (arg_end < fetch_pos) {
        // Must be followed by ROW or ROWS and then only whitespace/comments
        // until fetch_pos.
        size_t after_row = arg_end;
        if (mask.compare(after_row, 4, "rows") == 0 &&
            (after_row + 4 >= mask.size() || !is_ident(mask[after_row + 4]))) {
          after_row += 4;
        } else if (mask.compare(after_row, 3, "row") == 0 &&
                   (after_row + 3 >= mask.size() ||
                    !is_ident(mask[after_row + 3]))) {
          after_row += 3;
        } else {
          return false;
        }
        if (skip_space_and_comments(after_row, fetch_pos) != fetch_pos) {
          return false;
        }
      } else {
        // Bare `OFFSET <expr> FETCH ...` (no ROW/ROWS): reject if the span
        // starts with an operator or contains a depth-0 SQL clause keyword
        // (such as `FROM`, `DESC`, `WHERE`).
        if (cur < mask.size()) {
          const char first = mask[cur];
          if (first == '=' || first == '!' || first == '<' || first == '>' ||
              first == ',') {
            return false;
          }
        }
        const std::string_view span =
            std::string_view(mask).substr(cur, fetch_pos - cur);
        static constexpr std::array<std::string_view, 15> kClauseWords = {
            "from",    "where",     "group",  "having", "order",
            "qualify", "window",    "asc",    "desc",   "nulls",
            "union",   "intersect", "except", "as",     "join"};
        for (std::string_view kw : kClauseWords) {
          if (FindOuterKeyword(span, kw) != std::string::npos) {
            return false;
          }
        }
      }
      *out_val = std::move(candidate);
      return true;
    };

    size_t offset_pos = std::string::npos;
    std::string offset_val;
    for (size_t search_from = 0; search_from < fetch_pos;) {
      const size_t cand = FindOuterKeyword(mask, "offset", search_from);
      if (cand == std::string::npos || cand >= fetch_pos) {
        break;
      }
      std::string cand_val;
      if (is_offset_clause(cand, &cand_val)) {
        offset_pos = cand;
        offset_val = std::move(cand_val);
      }
      search_from = cand + 6;
    }

    const size_t count_start =
        skip_space_and_comments(fetch_pos + fetch_kw_len, lower.size());
    const size_t count_end = argument_end(count_start, lower.size());
    std::string count_val = argument(count_start, count_end);
    if (count_val.empty()) {
      count_val = "1";
    }

    // Advance past ROW/ROWS and trailing ONLY / WITH TIES so any subsequent
    // clauses (e.g. FOR UPDATE or trailing comments/semicolon) are preserved.
    size_t tail_pos = count_end;
    if (tail_pos < mask.size()) {
      if (mask.compare(tail_pos, 4, "rows") == 0 &&
          (tail_pos + 4 >= mask.size() || !is_ident(mask[tail_pos + 4]))) {
        tail_pos += 4;
      } else if (mask.compare(tail_pos, 3, "row") == 0 &&
                 (tail_pos + 3 >= mask.size() ||
                  !is_ident(mask[tail_pos + 3]))) {
        tail_pos += 3;
      }
      const size_t after_row = skip_space_and_comments(tail_pos, lower.size());
      if (after_row < mask.size() && mask.compare(after_row, 4, "only") == 0 &&
          (after_row + 4 >= mask.size() || !is_ident(mask[after_row + 4]))) {
        tail_pos = after_row + 4;
      } else if (with_ties && ties_pos >= tail_pos) {
        tail_pos = ties_pos + ties_len;
      }
    }

    size_t cut_pos = (offset_pos != std::string::npos && offset_pos < fetch_pos)
                         ? offset_pos
                         : fetch_pos;
    std::string base = std::string(sql.substr(0, cut_pos));
    base += "LIMIT " + count_val;
    if (!offset_val.empty()) {
      base += " OFFSET " + offset_val;
    }
    if (tail_pos < sql.size()) {
      base += sql.substr(tail_pos);
    }
    *out_rewritten = base;
    return true;
  }

  if (with_ties) {
    std::string modified = std::string(sql);
    if (ties_pos != std::string::npos) {
      modified.erase(ties_pos, ties_len);
      *out_rewritten = modified;
      return true;
    }
  }

  return false;
}

std::string NormalizeGroupByDistinct(std::string_view sql) {
  std::string lower = ToLowerCopy(sql);
  // The mask keeps a "group by distinct" inside a literal/comment from
  // being rewritten into invalid SQL.  Comments are blanked to spaces, so
  // the keyword sequence is matched with arbitrary whitespace between the
  // words — a literal find() misses `GROUP /*c*/ BY DISTINCT`.
  const std::string mask = ToLowerCopy(MaskLiteralsAndComments(sql));
  auto skip_ws = [&](size_t i) {
    while (i < mask.size() &&
           std::isspace(static_cast<unsigned char>(mask[i])) != 0) {
      ++i;
    }
    return i;
  };
  auto ident_char = [](char c) {
    return std::isalnum(static_cast<unsigned char>(c)) != 0 || c == '_' ||
           c == '$';
  };
  std::string result;
  size_t copied = 0;
  for (size_t pos = mask.find("group"); pos != std::string::npos;) {
    if (pos > 0 && ident_char(mask[pos - 1])) {
      pos = mask.find("group", pos + 1);
      continue;  // "mygroup": not the GROUP keyword.
    }
    size_t p = skip_ws(pos + 5);
    if (p + 2 > mask.size() || mask.compare(p, 2, "by") != 0 ||
        (p + 2 < mask.size() && ident_char(mask[p + 2]))) {
      pos = mask.find("group", pos + 1);
      continue;
    }
    p = skip_ws(p + 2);
    if (p + 8 > mask.size() || mask.compare(p, 8, "distinct") != 0) {
      pos = mask.find("group", pos + 1);
      continue;
    }
    const size_t distinct_end = p + 8;
    // `distinct_1` is an ordinary identifier, not the GROUP BY DISTINCT
    // modifier.  Rewriting it would remove the identifier prefix and turn
    // the query into the invalid token `GROUP BY_1`.
    if (distinct_end < lower.size() && ident_char(lower[distinct_end])) {
      pos = mask.find("group", pos + 1);
      continue;
    }
    size_t after = distinct_end;
    while (after < lower.size() &&
           (std::isspace(static_cast<unsigned char>(lower[after])) != 0)) {
      ++after;
    }
    if (copied == 0) {
      result.reserve(sql.size());
    }
    result.append(sql.substr(copied, pos - copied));
    // `all` must be a whole word: `GROUP BY DISTINCT allocate` names a column,
    // and matching its "all" prefix would rewrite it into `GROUP BY ALLOCATE`.
    if (lower.compare(after, 3, "all") == 0 &&
        (after + 3 >= lower.size() || !ident_char(lower[after + 3]))) {
      result += "GROUP BY ALL";
      copied = after + 3;
    } else {
      result += "GROUP BY";
      copied = distinct_end;
    }
    pos = mask.find("group", copied);
  }
  if (copied == 0) {
    return std::string(sql);
  }
  result.append(sql.substr(copied));
  return result;
}

namespace {

// The pinned parser has no ILIKE token, so `x [NOT] ILIKE y` is rewritten to
// the equivalent `LOWER(x) [NOT] LIKE LOWER(y)` before parsing. Every extent
// check is conservative: when an operand boundary cannot be proven the
// rewrite bails and the statement fails to parse loudly — never rewritten
// into different semantics.
bool IsIdentChar(char c) {
  return std::isalnum(static_cast<unsigned char>(c)) != 0 || c == '_' ||
         c == '$';
}

bool IsSqlSpace(char c) {
  return c == ' ' || c == '\t' || c == '\n' || c == '\r';
}

// Keywords that may legally sit immediately before a comparison operand.
// An identifier-shaped atom whose predecessor is a different identifier (or
// nothing on this list) means the "atom" is actually part of a larger
// construction the rewrite does not understand.
bool BoundaryKeywordBeforeOperand(std::string_view word) {
  static constexpr std::array<std::string_view, 16> kKeywords = {
      "SELECT", "WHERE", "AND",     "OR",   "NOT",  "HAVING",   "BY",  "WHEN",
      "THEN",   "ON",    "QUALIFY", "CASE", "ELSE", "DISTINCT", "ALL", "ANY"};
  return std::ranges::any_of(
      kKeywords, [word](std::string_view keyword) { return word == keyword; });
}

// Scans backward from `pos` (exclusive) over the atom ending there and
// returns the atom start, or std::string::npos when the text before `pos`
// is not an operand this rewrite understands. Literal interiors are
// detected through the position-preserving mask (blanked).
size_t LikeOperandBegin(std::string_view sql, std::string_view mask,
                        std::string_view comment_mask, size_t pos) {
  auto scan_backward_balanced = [&](size_t close_pos, char open,
                                    char close) -> size_t {
    size_t depth = 0;
    size_t k = close_pos;
    while (true) {
      if (mask[k] == sql[k]) {
        if (sql[k] == close) {
          ++depth;
        } else if (sql[k] == open) {
          --depth;
          if (depth == 0) {
            return k;
          }
        }
      }
      if (k == 0) {
        return std::string::npos;
      }
      --k;
    }
  };
  size_t j = pos;
  while (j > 0 && IsSqlSpace(comment_mask[j - 1])) {
    --j;
  }
  if (j == 0) {
    return std::string::npos;
  }
  size_t atom_begin = 0;
  bool literal_atom = false;
  bool compound_atom = false;
  while (true) {
    if (j == 0) {
      return std::string::npos;
    }
    if (sql[j - 1] == ']' && mask[j - 1] == ']') {
      const size_t open = scan_backward_balanced(j - 1, '[', ']');
      if (open == std::string::npos) {
        return std::string::npos;
      }
      compound_atom = true;
      j = open;
      while (j > 0 && IsSqlSpace(comment_mask[j - 1])) {
        --j;
      }
      continue;
    }
    if (sql[j - 1] == '\'' || sql[j - 1] == '"' || sql[j - 1] == '`') {
      // Scan backward over the quoted literal itself rather than comparing
      // against `mask`: MaskLiteralsAndComments blanks interior spaces too, so
      // `mask[k] != sql[k]` would stop at the first space inside `'a b'`.
      const char quote = sql[j - 1];
      const bool triple =
          quote != '`' && j >= 3 && sql[j - 2] == quote && sql[j - 3] == quote;
      size_t k = triple ? j - 3 : j - 1;
      bool found_open = false;
      while (k > 0) {
        --k;
        if (triple) {
          if (k >= 2 && sql[k] == quote && sql[k - 1] == quote &&
              sql[k - 2] == quote) {
            atom_begin = k - 2;
            found_open = true;
            break;
          }
        } else if (sql[k] == quote) {
          size_t backslashes = 0;
          size_t b = k;
          while (b > 0 && sql[b - 1] == '\\') {
            ++backslashes;
            --b;
          }
          if (quote == '`' || (backslashes % 2) == 0) {
            atom_begin = k;
            found_open = true;
            break;
          }
        }
      }
      if (!found_open) {
        return std::string::npos;
      }
      if (quote != '`') {
        auto is_r = [](char ch) { return ch == 'r' || ch == 'R'; };
        auto is_b = [](char ch) { return ch == 'b' || ch == 'B'; };
        if (atom_begin >= 2 &&
            ((is_r(sql[atom_begin - 2]) && is_b(sql[atom_begin - 1])) ||
             (is_b(sql[atom_begin - 2]) && is_r(sql[atom_begin - 1]))) &&
            (atom_begin == 2 || !IsIdentChar(sql[atom_begin - 3]))) {
          atom_begin -= 2;
        } else if (atom_begin >= 1 &&
                   (is_r(sql[atom_begin - 1]) || is_b(sql[atom_begin - 1])) &&
                   (atom_begin == 1 || !IsIdentChar(sql[atom_begin - 2]))) {
          atom_begin -= 1;
        }
        literal_atom = true;
        break;
      }
      size_t dot_probe = atom_begin;
      while (dot_probe > 0 && IsSqlSpace(comment_mask[dot_probe - 1])) {
        --dot_probe;
      }
      if (dot_probe > 0 && sql[dot_probe - 1] == '.' &&
          mask[dot_probe - 1] == '.') {
        compound_atom = true;
        j = dot_probe - 1;
        while (j > 0 && IsSqlSpace(comment_mask[j - 1])) {
          --j;
        }
        continue;
      }
      literal_atom = true;
      break;
    }
    if (sql[j - 1] == ')' && mask[j - 1] == ')') {
      // Parenthesized expression (or call tail): match backward.
      const size_t open = scan_backward_balanced(j - 1, '(', ')');
      if (open == std::string::npos) {
        return std::string::npos;
      }
      compound_atom = true;
      atom_begin = open;
      // Function-call tail: absorb the callee name and its dotted path.
      while (atom_begin > 0 &&
             (IsIdentChar(sql[atom_begin - 1]) || sql[atom_begin - 1] == '.')) {
        --atom_begin;
      }
      size_t dot_probe = atom_begin;
      while (dot_probe > 0 && IsSqlSpace(comment_mask[dot_probe - 1])) {
        --dot_probe;
      }
      if (dot_probe > 0 && sql[dot_probe - 1] == '.' &&
          mask[dot_probe - 1] == '.') {
        j = dot_probe - 1;
        while (j > 0 && IsSqlSpace(comment_mask[j - 1])) {
          --j;
        }
        continue;
      }
      break;
    }
    if (IsIdentChar(sql[j - 1])) {
      atom_begin = j - 1;
      while (atom_begin > 0 && IsIdentChar(sql[atom_begin - 1])) {
        --atom_begin;
      }
      size_t dot_probe = atom_begin;
      while (dot_probe > 0 && IsSqlSpace(comment_mask[dot_probe - 1])) {
        --dot_probe;
      }
      if (dot_probe > 0 && sql[dot_probe - 1] == '.' &&
          mask[dot_probe - 1] == '.') {
        compound_atom = true;
        j = dot_probe - 1;
        while (j > 0 && IsSqlSpace(comment_mask[j - 1])) {
          --j;
        }
        continue;
      }
      std::string_view word(sql.data() + atom_begin, j - atom_begin);
      std::string upper;
      upper.reserve(word.size());
      for (const char c : word) {
        upper.push_back(
            static_cast<char>(std::toupper(static_cast<unsigned char>(c))));
      }
      if (upper == "END") {
        // CASE ... END expression ending at `END`: scan backward for the
        // matching CASE keyword outside literals and comments.
        size_t depth = 1;
        size_t k = atom_begin;
        size_t found_case = std::string::npos;
        while (k > 0) {
          --k;
          if (!IsIdentChar(mask[k])) {
            continue;
          }
          const size_t w_end = k + 1;
          while (k > 0 && IsIdentChar(mask[k - 1])) {
            --k;
          }
          std::string kw(sql.substr(k, w_end - k));
          for (char& ch : kw) {
            ch =
                static_cast<char>(std::toupper(static_cast<unsigned char>(ch)));
          }
          if (kw == "END") {
            ++depth;
          } else if (kw == "CASE") {
            --depth;
            if (depth == 0) {
              found_case = k;
              break;
            }
          }
        }
        if (found_case == std::string::npos) {
          return std::string::npos;
        }
        atom_begin = found_case;
        compound_atom = true;
        break;
      }
      // The atom must not be a bare keyword (SELECT ilike ... would otherwise
      // rewrite "SELECT"); literal and compound atoms are exempt.
      if (!compound_atom && BoundaryKeywordBeforeOperand(upper)) {
        return std::string::npos;
      }
      break;
    }
    return std::string::npos;
  }
  if (!literal_atom && !compound_atom && !IsIdentChar(sql[atom_begin])) {
    return std::string::npos;
  }
  return atom_begin;
}

// Scans forward from `pos` (inclusive) over the atom starting there and
// returns one-past-the-end, or npos when the shape is not understood.
size_t LikeOperandEnd(std::string_view sql, std::string_view mask,
                      std::string_view comment_mask, size_t pos) {
  const size_t size = sql.size();
  size_t j = pos;
  while (j < size && IsSqlSpace(comment_mask[j])) {
    ++j;
  }
  if (j >= size) {
    return std::string::npos;
  }
  auto is_r = [](char ch) { return ch == 'r' || ch == 'R'; };
  auto is_b = [](char ch) { return ch == 'b' || ch == 'B'; };
  size_t lit_pos = j;
  bool raw = false;
  if (j + 2 < size &&
      ((is_r(sql[j]) && is_b(sql[j + 1])) ||
       (is_b(sql[j]) && is_r(sql[j + 1]))) &&
      (sql[j + 2] == '\'' || sql[j + 2] == '"')) {
    lit_pos = j + 2;
    raw = true;
  } else if (j + 1 < size && (is_r(sql[j]) || is_b(sql[j])) &&
             (sql[j + 1] == '\'' || sql[j + 1] == '"')) {
    lit_pos = j + 1;
    raw = is_r(sql[j]);
  }
  const char c = sql[lit_pos];
  auto scan_balanced = [&](size_t start, char open, char close) -> size_t {
    size_t depth = 0;
    size_t k = start;
    while (k < size) {
      if (mask[k] == sql[k]) {  // outside literals and comments
        if (sql[k] == open) {
          ++depth;
        } else if (sql[k] == close) {
          --depth;
          if (depth == 0) {
            return k + 1;
          }
        }
      }
      ++k;
    }
    return std::string::npos;
  };
  auto consume_postfix = [&](size_t end) -> size_t {
    // Postfix chain: array/JSON subscript (`[...]`), dotted field access
    // (`.field`), and function-call argument list (`(...)`). Whitespace and
    // comments are allowed before `[` and around `.` (as the pinned parser
    // allows `t . col` and `arr [1]`).
    while (end < size) {
      size_t next = end;
      while (next < size && IsSqlSpace(comment_mask[next])) {
        ++next;
      }
      if (next < size && sql[next] == '[' && mask[next] == '[') {
        end = scan_balanced(next, '[', ']');
        if (end == std::string::npos) {
          return std::string::npos;
        }
      } else if (next < size && sql[next] == '.' && mask[next] == '.') {
        size_t field = next + 1;
        while (field < size && IsSqlSpace(comment_mask[field])) {
          ++field;
        }
        if (field < size && IsIdentChar(sql[field])) {
          end = field + 1;
          while (end < size && IsIdentChar(sql[end])) {
            ++end;
          }
        } else if (field < size && sql[field] == '`') {
          end = field + 1;
          while (end < size && sql[end] != '`') {
            ++end;
          }
          if (end >= size) {
            return std::string::npos;
          }
          ++end;
        } else {
          break;
        }
      } else if (sql[end] == '(' && mask[end] == '(') {
        end = scan_balanced(end, '(', ')');
        if (end == std::string::npos) {
          return std::string::npos;
        }
      } else {
        break;
      }
    }
    return end;
  };
  if (c == '\'' || c == '"' || (lit_pos == j && c == '`')) {
    // Scan the literal itself with its quoting rules. Comparing against the
    // mask (mask[j] != sql[j]) stopped at the first space *inside* a literal
    // such as 'a b%': MaskLiteralsAndComments blanks those bytes too, so the
    // right operand was truncated and LOWER(...) was left unbalanced. Match
    // the quote handling used by MaskLiteralsAndComments instead.
    j = lit_pos;
    const char quote = c;
    const bool triple = quote != '`' && j + 2 < size && sql[j + 1] == quote &&
                        sql[j + 2] == quote;
    j += triple ? 3 : 1;
    while (j < size) {
      if (triple && sql[j] == quote && j + 2 < size && sql[j + 1] == quote &&
          sql[j + 2] == quote) {
        return j + 3;
      }
      if (!triple && sql[j] == quote) {
        return quote == '`' ? consume_postfix(j + 1) : j + 1;
      }
      if (!raw && sql[j] == '\\' && j + 1 < size) {
        ++j;
      }
      ++j;
    }
    return std::string::npos;
  }
  if (c == '(') {
    const size_t end = scan_balanced(j, '(', ')');
    return end == std::string::npos ? std::string::npos : consume_postfix(end);
  }
  if (IsIdentChar(c)) {
    const size_t word_start = j;
    while (j < size && IsIdentChar(sql[j])) {
      ++j;
    }
    std::string upper(sql.substr(word_start, j - word_start));
    for (char& ch : upper) {
      ch = static_cast<char>(std::toupper(static_cast<unsigned char>(ch)));
    }
    if (upper == "CASE") {
      // Scan forward for the matching END keyword outside literals/comments.
      size_t depth = 1;
      size_t k = j;
      while (k < size) {
        if (!IsIdentChar(mask[k])) {
          ++k;
          continue;
        }
        const size_t w_start = k;
        while (k < size && IsIdentChar(mask[k])) {
          ++k;
        }
        std::string kw(sql.substr(w_start, k - w_start));
        for (char& ch : kw) {
          ch = static_cast<char>(std::toupper(static_cast<unsigned char>(ch)));
        }
        if (kw == "CASE") {
          ++depth;
        } else if (kw == "END") {
          --depth;
          if (depth == 0) {
            return consume_postfix(k);
          }
        }
      }
      return std::string::npos;
    }
    return consume_postfix(j);
  }
  return std::string::npos;
}

std::string NormalizeCaseInsensitiveLike(std::string_view sql) {
  std::string result(sql);
  std::string mask;
  std::string comment_mask;
  std::string lower_mask;
  auto rebuild_masks = [&]() {
    mask = MaskLiteralsAndComments(result);
    comment_mask = MaskLiteralsAndComments(result, /*mask_literals=*/false);
    lower_mask = mask;
    for (char& c : lower_mask) {
      c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    }
  };
  rebuild_masks();

  auto find_last_ilike = [&](size_t limit) -> size_t {
    size_t last = std::string::npos;
    for (size_t pos = lower_mask.find("ilike");
         pos != std::string::npos && pos < limit;
         pos = lower_mask.find("ilike", pos + 1)) {
      // Word-bounded on both sides (mask and result agree at these positions).
      if (pos > 0 && (IsIdentChar(mask[pos - 1]) || mask[pos - 1] == '"')) {
        continue;
      }
      if (pos + 5 < mask.size() && IsIdentChar(mask[pos + 5])) {
        continue;
      }
      last = pos;
    }
    return last;
  };

  size_t search_limit = result.size();
  while (true) {
    const size_t ilike_pos = find_last_ilike(search_limit);
    if (ilike_pos == std::string::npos) {
      break;
    }
    size_t operand_end = ilike_pos;
    bool negated = false;
    {
      // Optional NOT immediately before the left operand.
      size_t k = ilike_pos;
      while (k > 0 && IsSqlSpace(comment_mask[k - 1])) {
        --k;
      }
      if (k >= 3) {
        std::string word(result.substr(k - 3, 3));
        for (char& c : word) {
          c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
        }
        const bool word_not = word == "NOT";
        const bool bounded_left =
            k == 3 || (!IsIdentChar(result[k - 4]) && result[k - 4] != '"' &&
                       result[k - 4] != '\'');
        if (word_not && bounded_left) {
          negated = true;
          operand_end = k - 3;
        }
      }
    }
    size_t left_begin =
        LikeOperandBegin(result, mask, comment_mask, operand_end);
    // `||` (string concatenation) binds tighter than LIKE/ILIKE, so absorb any
    // preceding `|| <operand>` chain into the left operand.
    while (left_begin != std::string::npos) {
      size_t probe = left_begin;
      while (probe > 0 && IsSqlSpace(comment_mask[probe - 1])) {
        --probe;
      }
      if (probe >= 2 && result[probe - 1] == '|' && result[probe - 2] == '|' &&
          mask[probe - 1] == '|' && mask[probe - 2] == '|') {
        left_begin = LikeOperandBegin(result, mask, comment_mask, probe - 2);
        continue;
      }
      break;
    }
    if (left_begin == std::string::npos) {
      search_limit = ilike_pos;
      continue;
    }
    // The char before the left atom must be a structural boundary.
    size_t before = left_begin;
    while (before > 0 && IsSqlSpace(comment_mask[before - 1])) {
      --before;
    }
    if (before > 0) {
      const char b = result[before - 1];
      const bool operator_boundary =
          b == '(' || b == ',' || b == '=' || b == '<' || b == '>' ||
          b == '!' || b == '+' || b == '-' || b == '*' || b == '/';
      bool keyword_boundary = false;
      if (IsIdentChar(b)) {
        size_t word_end = before;
        size_t word_begin = before;
        while (word_begin > 0 && IsIdentChar(result[word_begin - 1])) {
          --word_begin;
        }
        std::string word(result.substr(word_begin, word_end - word_begin));
        for (char& c : word) {
          c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
        }
        keyword_boundary = BoundaryKeywordBeforeOperand(word);
      }
      if (!operator_boundary && !keyword_boundary) {
        search_limit = ilike_pos;
        continue;
      }
    }
    const size_t right_begin = ilike_pos + 5;
    size_t right_end = LikeOperandEnd(result, mask, comment_mask, right_begin);
    while (right_end != std::string::npos) {
      size_t probe = right_end;
      while (probe < result.size() && IsSqlSpace(comment_mask[probe])) {
        ++probe;
      }
      if (probe + 1 < result.size() && result[probe] == '|' &&
          result[probe + 1] == '|' && mask[probe] == '|' &&
          mask[probe + 1] == '|') {
        right_end = LikeOperandEnd(result, mask, comment_mask, probe + 2);
        continue;
      }
      break;
    }
    if (right_end == std::string::npos) {
      search_limit = ilike_pos;
      continue;
    }
    // After the right atom the statement must continue at a structural
    // boundary (end, `;`, `,`, depth-0 close, or a clause keyword).
    size_t after = right_end;
    while (after < result.size() && IsSqlSpace(comment_mask[after])) {
      ++after;
    }
    if (after < result.size()) {
      const char a = result[after];
      bool structural = a == ';' || a == ',' || a == ')' || a == ']';
      if (!structural && IsIdentChar(a)) {
        size_t word_end = after;
        while (word_end < result.size() && IsIdentChar(result[word_end])) {
          ++word_end;
        }
        static constexpr std::array<std::string_view, 18> kFollowers = {
            "AND",   "OR",     "NOT",     "GROUP",     "ORDER",  "HAVING",
            "LIMIT", "OFFSET", "QUALIFY", "WINDOW",    "THEN",   "ELSE",
            "END",   "WHEN",   "UNION",   "INTERSECT", "EXCEPT", "AS"};
        std::string word(result.substr(after, word_end - after));
        for (char& c : word) {
          c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
        }
        for (const std::string_view follower : kFollowers) {
          if (word == follower) {
            structural = true;
            break;
          }
        }
      }
      if (!structural) {
        search_limit = ilike_pos;
        continue;
      }
    }
    const std::string left =
        result.substr(left_begin, operand_end - left_begin);
    const std::string right =
        result.substr(right_begin, right_end - right_begin);
    std::string rewritten = result.substr(0, left_begin);
    constexpr std::string_view kLowerPrefix = "LOWER(";
    rewritten += kLowerPrefix;
    rewritten += left;
    rewritten += ")";
    rewritten += negated ? " NOT LIKE" : " LIKE";
    rewritten += " LOWER(";
    rewritten += right;
    rewritten += ")";
    rewritten += result.substr(right_end);
    result = std::move(rewritten);
    // Recompute masks against the rewritten string so any outer or nested
    // ILIKE sees accurate operand spans. `operand_end + kLowerPrefix.size()`
    // sits right after `LOWER(<left>`, preserving any ILIKE inside `left`
    // while excluding the newly emitted LIKE.
    search_limit = operand_end + kLowerPrefix.size();
    rebuild_masks();
  }
  return result;
}

// Rewrites standalone `<expr> AT TIME ZONE <zone>` expressions (outside
// `EXTRACT(... FROM ... AT TIME ZONE ...)` and `CAST(... FORMAT ... AT TIME
// ZONE ...)`, which GoogleSQL parses natively) into
// `EXTRACT(DATETIME FROM (<expr>) AT TIME ZONE (<zone>))`.
std::string NormalizeAtTimeZone(std::string_view sql) {
  std::string result(sql);
  std::string mask;
  std::string comment_mask;
  std::string lower_mask;
  auto rebuild_masks = [&]() {
    mask = MaskLiteralsAndComments(result);
    comment_mask = MaskLiteralsAndComments(result, /*mask_literals=*/false);
    lower_mask = mask;
    for (char& c : lower_mask) {
      c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    }
  };
  rebuild_masks();

  auto is_word_at = [&](size_t pos, std::string_view word) -> bool {
    if (pos + word.size() > lower_mask.size()) {
      return false;
    }
    if (lower_mask.compare(pos, word.size(), word) != 0) {
      return false;
    }
    if (pos > 0 && (IsIdentChar(mask[pos - 1]) || mask[pos - 1] == '"')) {
      return false;
    }
    if (pos + word.size() < mask.size() &&
        IsIdentChar(mask[pos + word.size()])) {
      return false;
    }
    return true;
  };

  auto find_next_at_time_zone = [&](size_t from, size_t* out_at_pos,
                                    size_t* out_zone_end) -> bool {
    for (size_t pos = lower_mask.find("at", from); pos != std::string::npos;
         pos = lower_mask.find("at", pos + 1)) {
      if (!is_word_at(pos, "at")) {
        continue;
      }
      size_t p = pos + 2;
      if (p >= lower_mask.size() || !IsSqlSpace(comment_mask[p])) {
        continue;
      }
      while (p < lower_mask.size() && IsSqlSpace(comment_mask[p])) {
        ++p;
      }
      if (!is_word_at(p, "time")) {
        continue;
      }
      p += 4;
      if (p >= lower_mask.size() || !IsSqlSpace(comment_mask[p])) {
        continue;
      }
      while (p < lower_mask.size() && IsSqlSpace(comment_mask[p])) {
        ++p;
      }
      if (!is_word_at(p, "zone")) {
        continue;
      }
      *out_at_pos = pos;
      *out_zone_end = p + 4;
      return true;
    }
    return false;
  };

  auto inside_native_at_time_zone = [&](size_t at_pos) -> bool {
    size_t depth = 0;
    size_t k = at_pos;
    while (k > 0) {
      --k;
      if (mask[k] != result[k]) {
        continue;
      }
      if (result[k] == ')') {
        ++depth;
      } else if (result[k] == '(') {
        if (depth > 0) {
          --depth;
        } else {
          size_t end = k;
          while (end > 0 && IsSqlSpace(comment_mask[end - 1])) {
            --end;
          }
          size_t begin = end;
          while (begin > 0 && IsIdentChar(result[begin - 1])) {
            --begin;
          }
          std::string callee(result.substr(begin, end - begin));
          for (char& c : callee) {
            c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
          }
          return callee == "EXTRACT" || callee == "CAST" ||
                 callee == "SAFE_CAST";
        }
      }
    }
    return false;
  };

  size_t search_from = 0;
  while (search_from < result.size()) {
    size_t at_pos = 0;
    size_t zone_end = 0;
    if (!find_next_at_time_zone(search_from, &at_pos, &zone_end)) {
      break;
    }
    if (inside_native_at_time_zone(at_pos)) {
      search_from = zone_end;
      continue;
    }
    size_t left_begin = LikeOperandBegin(result, mask, comment_mask, at_pos);
    if (left_begin == std::string::npos) {
      search_from = zone_end;
      continue;
    }
    // Absorb a typed temporal literal keyword (`TIMESTAMP '...'`,
    // `DATETIME '...'`, `DATE '...'`, `TIME '...'`) immediately before a
    // quoted literal operand.
    if (result[left_begin] == '\'' || result[left_begin] == '"' ||
        ((result[left_begin] == 'r' || result[left_begin] == 'R' ||
          result[left_begin] == 'b' || result[left_begin] == 'B') &&
         left_begin + 1 < result.size() &&
         (result[left_begin + 1] == '\'' || result[left_begin + 1] == '"'))) {
      size_t kw_end = left_begin;
      while (kw_end > 0 && IsSqlSpace(comment_mask[kw_end - 1])) {
        --kw_end;
      }
      size_t kw_begin = kw_end;
      while (kw_begin > 0 && IsIdentChar(result[kw_begin - 1])) {
        --kw_begin;
      }
      if (kw_begin < kw_end) {
        std::string kw(result.substr(kw_begin, kw_end - kw_begin));
        for (char& c : kw) {
          c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
        }
        if (kw == "TIMESTAMP" || kw == "DATETIME" || kw == "DATE" ||
            kw == "TIME") {
          left_begin = kw_begin;
        }
      }
    }
    size_t before = left_begin;
    while (before > 0 && IsSqlSpace(comment_mask[before - 1])) {
      --before;
    }
    if (before > 0) {
      const char b = result[before - 1];
      const bool operator_boundary = b == '(' || b == ',' || b == '=' ||
                                     b == '<' || b == '>' || b == '!' ||
                                     b == '+' || b == '-' || b == '*' ||
                                     b == '/' || b == '[' || b == '|';
      bool keyword_boundary = false;
      if (IsIdentChar(b)) {
        size_t word_end = before;
        size_t word_begin = before;
        while (word_begin > 0 && IsIdentChar(result[word_begin - 1])) {
          --word_begin;
        }
        std::string word(result.substr(word_begin, word_end - word_begin));
        for (char& c : word) {
          c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
        }
        keyword_boundary = BoundaryKeywordBeforeOperand(word) ||
                           word == "SET" || word == "VALUES" ||
                           word == "RETURN";
      }
      if (!operator_boundary && !keyword_boundary) {
        search_from = zone_end;
        continue;
      }
    }
    const size_t right_end =
        LikeOperandEnd(result, mask, comment_mask, zone_end);
    if (right_end == std::string::npos) {
      search_from = zone_end;
      continue;
    }
    const std::string left = result.substr(left_begin, at_pos - left_begin);
    const std::string right = result.substr(zone_end, right_end - zone_end);
    std::string replacement = "EXTRACT(DATETIME FROM (";
    replacement += left;
    replacement += ") AT TIME ZONE (";
    replacement += right;
    replacement += "))";
    std::string rewritten = result.substr(0, left_begin);
    rewritten += replacement;
    rewritten += result.substr(right_end);
    result = std::move(rewritten);
    search_from = left_begin + replacement.size();
    rebuild_masks();
  }
  return result;
}

std::string NormalizeCreateTableEngine(std::string_view sql) {
  const std::string mask = MaskLiteralsAndComments(sql);
  const std::string comment_mask =
      MaskLiteralsAndComments(sql, /*mask_literals=*/false);
  const std::string lower_mask = ToLowerCopy(mask);
  const size_t n = lower_mask.size();
  auto skip_ws = [&](size_t p) {
    while (p < n && IsSqlSpace(lower_mask[p])) {
      ++p;
    }
    return p;
  };
  auto read_word = [&](size_t p, std::string_view* out_word) -> size_t {
    p = skip_ws(p);
    if (p >= n || !IsIdentChar(lower_mask[p])) {
      return std::string::npos;
    }
    const size_t start = p;
    while (p < n && IsIdentChar(lower_mask[p])) {
      ++p;
    }
    *out_word = std::string_view(lower_mask.data() + start, p - start);
    return p;
  };

  size_t pos = 0;
  std::string_view word;
  pos = read_word(pos, &word);
  if (pos == std::string::npos || word != "create") {
    return std::string(sql);
  }
  while (true) {
    size_t next = read_word(pos, &word);
    if (next == std::string::npos) {
      return std::string(sql);
    }
    pos = next;
    if (word == "or" || word == "replace" || word == "temp" ||
        word == "temporary") {
      continue;
    }
    break;
  }
  if (word != "table") {
    return std::string(sql);
  }
  // Skip optional IF NOT EXISTS and table name path.
  pos = skip_ws(pos);
  {
    size_t probe = pos;
    std::string_view w1;
    std::string_view w2;
    std::string_view w3;
    size_t p1 = read_word(probe, &w1);
    if (p1 != std::string::npos && w1 == "function") {
      return std::string(sql);
    }
    if (p1 != std::string::npos && w1 == "if") {
      size_t p2 = read_word(p1, &w2);
      size_t p3 =
          p2 != std::string::npos ? read_word(p2, &w3) : std::string::npos;
      if (p3 != std::string::npos && w2 == "not" && w3 == "exists") {
        pos = p3;
      }
    }
  }
  pos = skip_ws(pos);
  // Advance past table path (ident, backtick-quoted ident, or dotted path).
  while (pos < n) {
    if (sql[pos] == '`') {
      ++pos;
      while (pos < n && sql[pos] != '`') {
        ++pos;
      }
      if (pos < n) {
        ++pos;
      }
    } else if (IsIdentChar(lower_mask[pos])) {
      while (pos < n && IsIdentChar(lower_mask[pos])) {
        ++pos;
      }
    } else {
      break;
    }
    pos = skip_ws(pos);
    if (pos < n && lower_mask[pos] == '.') {
      ++pos;
      pos = skip_ws(pos);
      continue;
    }
    break;
  }
  pos = skip_ws(pos);
  // Optional column definition list `(...)`.
  if (pos < n && lower_mask[pos] == '(') {
    int depth = 0;
    while (pos < n) {
      if (lower_mask[pos] == '(') {
        ++depth;
      } else if (lower_mask[pos] == ')') {
        --depth;
        if (depth == 0) {
          ++pos;
          break;
        }
      }
      ++pos;
    }
  }
  pos = skip_ws(pos);
  if (pos >= n) {
    return std::string(sql);
  }

  auto extract_token_value = [&](size_t p, std::string* out_val,
                                 size_t* out_end) -> bool {
    while (p < n && IsSqlSpace(comment_mask[p])) {
      ++p;
    }
    if (p >= n) {
      return false;
    }
    if (sql[p] == '\'' || sql[p] == '"') {
      const char quote = sql[p];
      const size_t val_start = p + 1;
      ++p;
      while (p < n && sql[p] != quote) {
        if (sql[p] == '\\' && p + 1 < n) {
          p += 2;
          continue;
        }
        ++p;
      }
      if (p >= n) {
        return false;
      }
      *out_val = std::string(sql.substr(val_start, p - val_start));
      *out_end = p + 1;
      return true;
    }
    if (IsIdentChar(sql[p])) {
      const size_t val_start = p;
      while (p < n && IsIdentChar(sql[p])) {
        ++p;
      }
      *out_val = std::string(sql.substr(val_start, p - val_start));
      *out_end = p;
      return true;
    }
    return false;
  };

  const size_t clause_start = pos;
  std::string_view kw;
  const size_t after_kw = read_word(pos, &kw);
  if (after_kw == std::string::npos) {
    return std::string(sql);
  }
  if (kw == "using") {
    std::string engine_val;
    size_t clause_end = 0;
    if (extract_token_value(after_kw, &engine_val, &clause_end)) {
      std::string out(sql.substr(0, clause_start));
      out += "OPTIONS (engine = '";
      out += engine_val;
      out += "')";
      out += sql.substr(clause_end);
      return out;
    }
  } else if (kw == "engine" || kw == "storage_engine") {
    size_t p = skip_ws(after_kw);
    if (p < n && lower_mask[p] == '=') {
      ++p;
    }
    std::string engine_val;
    size_t clause_end = 0;
    if (extract_token_value(p, &engine_val, &clause_end)) {
      std::string out(sql.substr(0, clause_start));
      out += "OPTIONS (engine = '";
      out += engine_val;
      out += "')";
      out += sql.substr(clause_end);
      return out;
    }
  } else if (kw == "with" || kw == "options") {
    size_t p = skip_ws(after_kw);
    if (p < n && lower_mask[p] == '(') {
      ++p;
      std::string_view opt_key;
      size_t after_key = read_word(p, &opt_key);
      if (after_key != std::string::npos &&
          (opt_key == "engine" || opt_key == "storage_engine")) {
        size_t eq_pos = skip_ws(after_key);
        if (eq_pos < n && lower_mask[eq_pos] == '=') {
          ++eq_pos;
          std::string engine_val;
          // `clause_end` = end of the value token, same name as in the
          // `using` / `engine` arms above.
          size_t clause_end = 0;
          if (extract_token_value(eq_pos, &engine_val, &clause_end)) {
            // Skip only whitespace and comments, not string literals (which
            // lower_mask blanks), so adjacent concatenated literals such as
            // `'inno' 'db'` or doubled quotes `'inno''db'` are never dropped.
            size_t close_pos = clause_end;
            while (close_pos < n && IsSqlSpace(comment_mask[close_pos])) {
              ++close_pos;
            }
            if (close_pos < n && lower_mask[close_pos] == ')') {
              std::string out(sql.substr(0, clause_start));
              out += "OPTIONS (engine = '";
              out += engine_val;
              out += "')";
              out += sql.substr(close_pos + 1);
              return out;
            }
          }
        }
      }
    }
  }
  return std::string(sql);
}

}  // namespace

struct WindowFrameExcludeSite {
  size_t start{0};
  size_t end{0};
  std::string mode;
};

bool IsFrontendIdentChar(char c) {
  const auto u = static_cast<unsigned char>(c);
  return std::isalnum(u) != 0 || c == '_';
}

bool ContainsAsciiCaseInsensitive(std::string_view haystack,
                                  std::string_view lower_needle) noexcept {
  if (lower_needle.empty() || haystack.size() < lower_needle.size()) {
    return false;
  }
  const auto first = static_cast<unsigned char>(lower_needle[0]);
  const size_t limit = haystack.size() - lower_needle.size();
  for (size_t i = 0; i <= limit; ++i) {
    const auto c = static_cast<unsigned char>(haystack[i]);
    const unsigned char cl =
        (c >= 'A' && c <= 'Z') ? static_cast<unsigned char>(c - 'A' + 'a') : c;
    if (cl != first) {
      continue;
    }
    bool match = true;
    for (size_t j = 1; j < lower_needle.size(); ++j) {
      const auto h = static_cast<unsigned char>(haystack[i + j]);
      const unsigned char hl = (h >= 'A' && h <= 'Z')
                                   ? static_cast<unsigned char>(h - 'A' + 'a')
                                   : h;
      if (hl != static_cast<unsigned char>(lower_needle[j])) {
        match = false;
        break;
      }
    }
    if (match) {
      return true;
    }
  }
  return false;
}

bool ContainsJsonTableCall(std::string_view sql) {
  constexpr std::string_view kNeedle = "json_table";
  if (!ContainsAsciiCaseInsensitive(sql, kNeedle)) {
    return false;
  }
  const std::string mask = ToLowerCopy(MaskLiteralsAndComments(sql));
  size_t pos = 0;
  while ((pos = mask.find(kNeedle, pos)) != std::string::npos) {
    const bool boundary_before =
        pos == 0 ||
        (!IsFrontendIdentChar(mask[pos - 1]) && mask[pos - 1] != '.');
    size_t after = pos + kNeedle.size();
    const bool boundary_after =
        after >= mask.size() || !IsFrontendIdentChar(mask[after]);
    if (boundary_before && boundary_after) {
      while (after < mask.size() &&
             std::isspace(static_cast<unsigned char>(mask[after])) != 0) {
        ++after;
      }
      if (after < mask.size() && mask[after] == '(') {
        return true;
      }
    }
    pos += kNeedle.size();
  }
  return false;
}

bool ExtractWindowFrameExclusions(std::string_view sql,
                                  std::string* out_rewritten,
                                  std::string* out_mask,
                                  std::vector<WindowFrameExcludeSite>* sites) {
  const std::string mask = ToLowerCopy(MaskLiteralsAndComments(sql));
  constexpr std::string_view kExclude = "exclude";
  const auto match_word = [&mask](size_t pos, std::string_view word) -> size_t {
    if (pos + word.size() > mask.size() ||
        mask.compare(pos, word.size(), word) != 0) {
      return std::string::npos;
    }
    const size_t end = pos + word.size();
    if (end < mask.size() && IsFrontendIdentChar(mask[end])) {
      return std::string::npos;
    }
    return end;
  };
  const auto skip_ws = [&mask](size_t p) {
    while (p < mask.size() &&
           std::isspace(static_cast<unsigned char>(mask[p])) != 0) {
      ++p;
    }
    return p;
  };

  sites->clear();
  size_t pos = 0;
  while ((pos = mask.find(kExclude, pos)) != std::string::npos) {
    if (pos > 0 && IsFrontendIdentChar(mask[pos - 1])) {
      pos += kExclude.size();
      continue;
    }
    const size_t after_exclude = match_word(pos, kExclude);
    if (after_exclude == std::string::npos) {
      pos += kExclude.size();
      continue;
    }
    const size_t mode_start = skip_ws(after_exclude);
    size_t mode_end = std::string::npos;
    std::string mode;
    if (const size_t after_cur = match_word(mode_start, "current");
        after_cur != std::string::npos) {
      const size_t row_start = skip_ws(after_cur);
      if (const size_t after_row = match_word(row_start, "row");
          after_row != std::string::npos) {
        mode_end = after_row;
        mode = "CURRENT ROW";
      }
    } else if (const size_t after_grp = match_word(mode_start, "group");
               after_grp != std::string::npos) {
      mode_end = after_grp;
      mode = "GROUP";
    } else if (const size_t after_ties = match_word(mode_start, "ties");
               after_ties != std::string::npos) {
      mode_end = after_ties;
      mode = "TIES";
    } else if (const size_t after_no = match_word(mode_start, "no");
               after_no != std::string::npos) {
      const size_t others_start = skip_ws(after_no);
      if (const size_t after_others = match_word(others_start, "others");
          after_others != std::string::npos) {
        mode_end = after_others;
        mode = "NO OTHERS";
      }
    }
    if (mode_end == std::string::npos) {
      pos = after_exclude;
      continue;
    }
    const size_t after_mode = skip_ws(mode_end);
    if (after_mode < mask.size() && mask[after_mode] == ')') {
      sites->push_back(WindowFrameExcludeSite{
          .start = pos, .end = mode_end, .mode = std::move(mode)});
      pos = mode_end;
      continue;
    }
    pos = mode_end;
  }
  if (sites->empty()) {
    return false;
  }
  *out_rewritten = std::string(sql);
  for (const WindowFrameExcludeSite& site : *sites) {
    for (size_t i = site.start; i < site.end; ++i) {
      (*out_rewritten)[i] = ' ';
    }
  }
  *out_mask = mask;
  return true;
}

bool InjectWindowFrameExclusions(
    std::string& ast, std::string_view mask,
    const std::vector<WindowFrameExcludeSite>& sites) {
  struct FrameNode {
    size_t line_end{0};
    size_t indent{0};
    size_t f_end{0};
    bool used{false};
  };
  std::vector<FrameNode> frames;
  size_t line_start = 0;
  while (line_start < ast.size()) {
    const size_t line_end = ast.find('\n', line_start);
    const size_t end = line_end == std::string::npos ? ast.size() : line_end;
    const size_t indent_pos = ast.find_first_not_of(' ', line_start);
    if (indent_pos < end) {
      const std::string_view line(ast.data() + indent_pos, end - indent_pos);
      if (line.starts_with("WindowFrame") &&
          (line.size() == 11 || line[11] == '(' || line[11] == ' ')) {
        const size_t open = line.rfind(" [");
        if (open != std::string_view::npos && line.back() == ']') {
          const size_t dash = line.rfind('-', line.size() - 2);
          if (dash != std::string_view::npos && dash > open + 2) {
            size_t parsed_end = 0;
            const char* first = line.data() + dash + 1;
            const char* last = line.data() + line.size() - 1;
            const auto res = std::from_chars(first, last, parsed_end);
            if (res.ec == std::errc() && res.ptr == last) {
              frames.push_back(FrameNode{.line_end = end,
                                         .indent = indent_pos - line_start,
                                         .f_end = parsed_end,
                                         .used = false});
            }
          }
        }
      }
    }
    if (line_end == std::string::npos) {
      break;
    }
    line_start = line_end + 1;
  }

  std::vector<std::pair<size_t, std::string>> insertions;
  insertions.reserve(sites.size());
  for (const WindowFrameExcludeSite& site : sites) {
    FrameNode* matched = nullptr;
    for (FrameNode& frame : frames) {
      if (frame.used || frame.f_end > site.start) {
        continue;
      }
      bool only_ws = true;
      for (size_t i = frame.f_end; i < site.start; ++i) {
        if (std::isspace(static_cast<unsigned char>(mask[i])) == 0) {
          only_ws = false;
          break;
        }
      }
      if (only_ws) {
        matched = &frame;
        break;
      }
    }
    if (matched == nullptr) {
      return false;
    }
    matched->used = true;
    insertions.emplace_back(matched->line_end,
                            std::string(matched->indent + 2, ' ') +
                                "WindowFrameExclusion(" + site.mode + ")\n");
  }
  std::sort(
      insertions.begin(), insertions.end(),
      [](const auto& lhs, const auto& rhs) { return lhs.first > rhs.first; });
  for (const auto& [pos, text] : insertions) {
    if (pos == ast.size()) {
      ast.push_back('\n');
      ast.append(text);
    } else {
      ast.insert(pos + 1, text);
    }
  }
  return true;
}

GoogleSqlParseResult ParseRawSubprocessWithWindowExclude(std::string_view sql) {
  std::string rewritten;
  std::string mask;
  std::vector<WindowFrameExcludeSite> sites;
  if (!ExtractWindowFrameExclusions(sql, &rewritten, &mask, &sites)) {
    return ParseRawSubprocess(sql);
  }
  GoogleSqlParseResult res = ParseRawSubprocess(rewritten);
  if (!res.ok) {
    return res;
  }
  if (!InjectWindowFrameExclusions(res.ast, mask, sites)) {
    return {.ok = false,
            .ast = {},
            .source_sql = {},
            .error =
                "ERROR: Syntax error: Window frame EXCLUDE requires a window "
                "frame",
            .retryable = false};
  }
  return res;
}

GoogleSqlParseResult ParseViaSubprocess(  // NOLINT(misc-no-recursion)
    std::string_view sql, size_t depth = 0) {
  if (depth > kMaxDistinctOnDepth) {
    return {.ok = false,
            .ast = {},
            .source_sql = {},
            .error = "ERROR: DISTINCT ON nesting depth exceeds limit",
            .retryable = false};
  }
  if (const auto now = std::chrono::steady_clock::now();
      IsStatementTimedOut(now)) {
    return TimeoutFailure(now);
  }
  std::string current_sql = NormalizeAtTimeZone(NormalizeCreateTableEngine(
      NormalizeCaseInsensitiveLike(NormalizeGroupByDistinct(sql))));

  size_t dist_start = 0;
  size_t dist_end = 0;
  std::string distinct_keys;
  if (ExtractDistinctOn(current_sql, &dist_start, &dist_end, &distinct_keys)) {
    if (depth >= kMaxDistinctOnDepth) {
      return {.ok = false,
              .ast = {},
              .source_sql = {},
              .error = "ERROR: DISTINCT ON nesting depth exceeds limit",
              .retryable = false};
    }
    std::string main_sql = current_sql.substr(0, dist_start) + "DISTINCT " +
                           current_sql.substr(dist_end);
    GoogleSqlParseResult main_res = ParseViaSubprocess(main_sql, depth + 1);
    if (!main_res.ok) {
      return main_res;
    }
    if (const auto now = std::chrono::steady_clock::now();
        IsStatementTimedOut(now)) {
      return TimeoutFailure(now);
    }
    GoogleSqlParseResult keys_res =
        ParseViaSubprocess("SELECT " + distinct_keys + ";", depth + 1);
    if (!keys_res.ok) {
      // A malformed DISTINCT ON key list is a parse error, not a silent
      // downgrade to plain DISTINCT (which would run different semantics).
      return keys_res;
    }

    // Locate the SELECT keyword that owns this DISTINCT ON (the text before
    // dist_start is unchanged in main_sql, so its offset matches the dump
    // span of the owning Select node even when it is nested).
    std::optional<size_t> owner_select;
    {
      const std::string mask = ToLowerCopy(MaskLiteralsAndComments(main_sql));
      size_t p = dist_start;
      while (p > 0 &&
             std::isspace(static_cast<unsigned char>(mask[p - 1])) != 0) {
        --p;
      }
      if (p >= 6 && mask.compare(p - 6, 6, "select") == 0 &&
          (p == 6 ||
           (std::isalnum(static_cast<unsigned char>(mask[p - 7])) == 0 &&
            mask[p - 7] != '_'))) {
        owner_select = p - 6;
      }
    }
    if (!frontend_detail::InjectDistinctOnKeys(main_res.ast, keys_res.ast,
                                               owner_select)) {
      main_res.ok = false;
      main_res.ast.clear();
      main_res.error = "cannot preserve DISTINCT ON: unrecognized parser AST";
    }
    return main_res;
  }

  std::string rewritten_fetch;
  bool with_ties = false;
  if (ExtractFetchWithTies(current_sql, &rewritten_fetch, &with_ties)) {
    GoogleSqlParseResult res =
        ParseRawSubprocessWithWindowExclude(rewritten_fetch);
    if (!res.ok) {
      return res;
    }
    if (with_ties) {
      // The FETCH prepass rewrites only the outer clause. The AST dump is
      // depth-first, so its last LimitOffset can belong to a nested query.
      // Choose the shallowest real LimitOffset node, skipping continuation
      // lines of multiline string/bytes literals so literal text like a
      // column-0 `LimitOffset` line cannot impersonate an AST node.
      auto ast_literal_continues = [](std::string_view label) {
        const size_t first = label.find_first_not_of(' ');
        if (first == std::string_view::npos) {
          return false;
        }
        label.remove_prefix(first);
        if (!label.starts_with("StringLiteral(") &&
            !label.starts_with("StringLiteralComponent(") &&
            !label.starts_with("BytesLiteral(") &&
            !label.starts_with("BytesLiteralComponent(")) {
          return false;
        }
        size_t cursor = label.find('(') + 1;
        bool raw_prefix = false;
        while (cursor < label.size() &&
               (label[cursor] == 'r' || label[cursor] == 'R' ||
                label[cursor] == 'b' || label[cursor] == 'B')) {
          raw_prefix =
              raw_prefix || label[cursor] == 'r' || label[cursor] == 'R';
          ++cursor;
        }
        if (cursor >= label.size()) {
          return true;
        }
        const char quote = label[cursor];
        if (quote != '\'' && quote != '"') {
          return false;
        }
        const bool triple = cursor + 2 < label.size() &&
                            label[cursor + 1] == quote &&
                            label[cursor + 2] == quote;
        cursor += triple ? 3 : 1;
        for (; cursor < label.size(); ++cursor) {
          if (!raw_prefix && label[cursor] == '\\') {
            ++cursor;
          } else if (label[cursor] == quote &&
                     (!triple || (cursor + 2 < label.size() &&
                                  label[cursor + 1] == quote &&
                                  label[cursor + 2] == quote))) {
            return false;
          }
        }
        return true;
      };
      size_t limit_pos = std::string::npos;
      size_t limit_indent = std::numeric_limits<size_t>::max();
      size_t line_start = 0;
      while (line_start < res.ast.size()) {
        const size_t line_end = res.ast.find('\n', line_start);
        const size_t end =
            line_end == std::string::npos ? res.ast.size() : line_end;
        std::string_view line(res.ast.data() + line_start, end - line_start);
        if (ast_literal_continues(line)) {
          std::string logical(line);
          size_t next_start =
              line_end == std::string::npos ? res.ast.size() : line_end + 1;
          while (ast_literal_continues(logical) &&
                 next_start < res.ast.size()) {
            const size_t next_end = res.ast.find('\n', next_start);
            const size_t seg_end =
                next_end == std::string::npos ? res.ast.size() : next_end;
            logical.push_back('\n');
            logical.append(res.ast.data() + next_start, seg_end - next_start);
            next_start =
                next_end == std::string::npos ? res.ast.size() : next_end + 1;
          }
          line_start = next_start;
          continue;
        }
        const size_t indent = res.ast.find_first_not_of(' ', line_start);
        const bool is_limit_offset =
            indent < end && indent > line_start &&
            res.ast.compare(indent, 11, "LimitOffset") == 0 &&
            (indent + 11 == end || res.ast[indent + 11] == ' ');
        if (is_limit_offset && indent - line_start < limit_indent) {
          limit_pos = indent;
          limit_indent = indent - line_start;
        }
        if (line_end == std::string::npos) {
          break;
        }
        line_start = line_end + 1;
      }
      if (limit_pos != std::string::npos) {
        size_t limit_line_end = res.ast.find('\n', limit_pos);
        if (limit_line_end != std::string::npos) {
          res.ast.insert(limit_line_end + 1,
                         std::string(limit_indent + 2, ' ') + "WithTies\n");
        }
      }
    }
    res.source_sql = std::move(rewritten_fetch);
    return res;
  }

  GoogleSqlParseResult res = ParseRawSubprocessWithWindowExclude(current_sql);
  if (res.ok) {
    res.source_sql = std::move(current_sql);
  }
  return res;
}

#endif  // TINYLAMB_GOOGLESQL_EXECUTABLE

}  // namespace

size_t GoogleSqlFrontend::CachedStatementCountForTest() {
#if defined(TINYLAMB_GOOGLESQL_EXECUTABLE) && \
    (defined(TINYLAMB_OS_POSIX) || defined(TINYLAMB_OS_WINDOWS))
  return ParseCacheState::Instance().CachedStatementCount();
#else
  return 0;
#endif
}

size_t GoogleSqlFrontend::CachedBytesForTest() {
#if defined(TINYLAMB_GOOGLESQL_EXECUTABLE) && \
    (defined(TINYLAMB_OS_POSIX) || defined(TINYLAMB_OS_WINDOWS))
  return ParseCacheState::Instance().CachedBytes();
#else
  return 0;
#endif
}

void GoogleSqlFrontend::ClearParseCacheForTest() {
#if defined(TINYLAMB_GOOGLESQL_EXECUTABLE) && \
    (defined(TINYLAMB_OS_POSIX) || defined(TINYLAMB_OS_WINDOWS))
  ParseCacheState::Instance().Clear();
#endif
}

std::string frontend_detail::CreateAutoZygoteTempDir() {
#ifdef TINYLAMB_OS_POSIX
  std::string tmpl = "/tmp/tinylamb-gsql-" + std::to_string(::getuid()) + "-" +
                     std::to_string(::getpid()) + "-XXXXXX";
  if (::mkdtemp(tmpl.data()) == nullptr) {
    return {};
  }
  return tmpl;
#else
  return {};
#endif
}

size_t GoogleSqlFrontend::ParseCachePerShardLimitForTest(const char* env) {
#if defined(TINYLAMB_GOOGLESQL_EXECUTABLE) && \
    (defined(TINYLAMB_OS_POSIX) || defined(TINYLAMB_OS_WINDOWS))
  return ParseMaxCachedStatementsPerShard(env);
#else
  (void)env;
  return 0;
#endif
}

bool frontend_detail::InjectDistinctOnKeys(
    std::string& ast, const std::string& keys_ast,
    std::optional<size_t> select_offset) {
  size_t select_pos = std::string::npos;
  if (select_offset.has_value()) {
    // Nested DISTINCT ON (derived table, CTE body, UNION branch): attach the
    // keys to exactly the Select whose source span starts at the owning
    // SELECT keyword, never to whichever Select the dump lists first.
    // Dump lines look like "Select [s-e]" or "Select(distinct=true) [s-e]".
    const std::string span = " [" + std::to_string(*select_offset) + "-";
    for (size_t at = ast.find(span); at != std::string::npos;
         at = ast.find(span, at + 1)) {
      size_t line_start = ast.rfind('\n', at);
      line_start = line_start == std::string::npos ? 0 : line_start + 1;
      while (line_start < at && ast[line_start] == ' ') {
        ++line_start;
      }
      const std::string_view head(ast.data() + line_start, at - line_start);
      if (head == "Select" ||
          (head.starts_with("Select(") && head.ends_with(")"))) {
        select_pos = line_start;
        break;
      }
    }
    if (select_pos == std::string::npos) {
      return false;
    }
  }
  for (const char* pattern : {"Select(", "Select [", "Select\n", "Select "}) {
    if (select_pos != std::string::npos) {
      break;
    }
    size_t found = ast.find(pattern);
    if (found != std::string::npos) {
      select_pos = found;
      break;
    }
  }
  if (select_pos != std::string::npos) {
    size_t sel_line_start = ast.rfind('\n', select_pos);
    sel_line_start =
        (sel_line_start == std::string::npos) ? 0 : sel_line_start + 1;
    size_t select_indent = 0;
    while (sel_line_start + select_indent < ast.size() &&
           ast[sel_line_start + select_indent] == ' ') {
      ++select_indent;
    }

    bool has_key = false;
    std::string distinct_on_block =
        std::string(select_indent + 2, ' ') + "DistinctOn\n";
    size_t select_list_pos = keys_ast.find("SelectList");
    if (select_list_pos != std::string::npos) {
      size_t sl_line_start = keys_ast.rfind('\n', select_list_pos);
      sl_line_start =
          (sl_line_start == std::string::npos) ? 0 : sl_line_start + 1;
      size_t sl_indent = 0;
      while (sl_line_start + sl_indent < keys_ast.size() &&
             keys_ast[sl_line_start + sl_indent] == ' ') {
        ++sl_indent;
      }

      size_t next_line = keys_ast.find('\n', select_list_pos);
      if (next_line != std::string::npos) {
        ++next_line;
        while (next_line < keys_ast.size()) {
          size_t cur_end = keys_ast.find('\n', next_line);
          if (cur_end == std::string::npos) {
            cur_end = keys_ast.size();
          }
          std::string line = keys_ast.substr(next_line, cur_end - next_line);
          size_t sp = 0;
          while (sp < line.size() && line[sp] == ' ') {
            ++sp;
          }
          if (sp <= sl_indent && !line.empty()) {
            break;
          }
          if (!line.empty()) {
            has_key = true;
            size_t rel = sp - sl_indent;
            distinct_on_block += std::string(select_indent + 2 + rel, ' ') +
                                 line.substr(sp) + "\n";
          }
          next_line = cur_end + 1;
        }
      }
    }

    size_t select_line_end = ast.find('\n', select_pos);
    if (select_line_end != std::string::npos && has_key) {
      ast.insert(select_line_end + 1, distinct_on_block);
      return true;
    }
  }
  return false;
}

bool GoogleSqlFrontend::Available() {
#if defined(TINYLAMB_GOOGLESQL_EXECUTABLE) && defined(TINYLAMB_OS_POSIX)
  // Use the same runtime-resolved path as spawns (env override / installed
  // binary); the compile-time default may not exist in the current tree.
  return access(ResolveGoogleSqlExecutable().c_str(), X_OK) == 0;
#elif defined(TINYLAMB_GOOGLESQL_EXECUTABLE) && defined(TINYLAMB_OS_WINDOWS)
  std::error_code ec;
  return std::filesystem::exists(ResolveGoogleSqlExecutable(), ec);
#else
  return false;
#endif
}

GoogleSqlParseResult GoogleSqlFrontend::Parse(std::string_view sql) {
#if defined(TINYLAMB_GOOGLESQL_EXECUTABLE) && \
    (defined(TINYLAMB_OS_POSIX) || defined(TINYLAMB_OS_WINDOWS))
  // Zero-copy, zero-stat lookup path: probe the sharded cache using a
  // string_view pair before running any SQL copy, JSON_TABLE scan, or stat().
  std::string_view bin_id = CachedParserBinaryIdentityView();
  ParseCacheKeyView key_view{.bin_id = bin_id, .sql = sql};
  ParseShard& shard = ShardFor(key_view);
  std::unique_lock cache_lock(shard.mutex);
  const auto stmt_deadline = ThreadStatementDeadline();
  if (stmt_deadline.has_value()) {
    if (!shard.parse_finished.wait_until(cache_lock, *stmt_deadline, [&] {
          return !shard.pending.contains(key_view);
        })) {
      return TimeoutFailure(std::chrono::steady_clock::now());
    }
  } else {
    shard.parse_finished.wait(
        cache_lock, [&] { return !shard.pending.contains(key_view); });
  }
  const size_t max_per_shard = MaxCachedStatementsPerShard();
  const auto neg_ttl = NegativeCacheTtlSeconds();
  const auto now = std::chrono::steady_clock::now();
  {
    const auto cached = shard.positive_index.find(key_view);
    if (cached != shard.positive_index.end()) {
      shard.positive_lru.splice(shard.positive_lru.begin(), shard.positive_lru,
                                cached->second);
      return {.ok = true,
              .ast = cached->second->entry.ast,
              .source_sql = cached->second->entry.source_sql,
              .error = {}};
    }
    const auto failed = shard.negative_cache.find(key_view);
    if (failed != shard.negative_cache.end()) {
      if (now - failed->second.failed_at < neg_ttl) {
        return {.ok = false,
                .ast = {},
                .source_sql = {},
                .error = "GoogleSQL parse failed (recently cached)"};
      }
      const size_t expired_bytes = failed->second.charged_bytes;
      shard.negative_key_bytes -=
          std::min(shard.negative_key_bytes, expired_bytes);
      shard.negative_cache.erase(failed);
      ProcessMemoryBudget::Global().Release(MemoryPoolKind::kColumnar,
                                            expired_bytes);
    }
  }

  // Cache miss: reject unsupported JSON_TABLE before spawning a parser child
  // (fast zero-alloc case-insensitive precheck inside ContainsJsonTableCall).
  if (ContainsJsonTableCall(sql)) {
    return {.ok = false,
            .ast = {},
            .source_sql = {},
            .error = "JSON_TABLE is not implemented",
            .retryable = false,
            .not_implemented = true};
  }
  if (IsStatementTimedOut(now)) {
    return TimeoutFailure(now);
  }

  // Materialize an owning key only on cache miss and erase from pending on
  // scope exit, including when parsing or cache insertion throws.
  ParseCacheKey cache_key{.bin_id = std::string(bin_id),
                          .sql = std::string(sql)};
  shard.pending.insert(cache_key);
  const UnwindGuard finish_parse([&] {
    if (!cache_lock.owns_lock()) {
      cache_lock.lock();
    }
    shard.pending.erase(cache_key);
    cache_lock.unlock();
    shard.parse_finished.notify_all();
  });
  cache_lock.unlock();
  GoogleSqlParseResult parsed;
  {
    ScopedParseSlot process_slot(stmt_deadline);
    if (!process_slot.Acquired()) {
      return TimeoutFailure(std::chrono::steady_clock::now());
    }
    parsed = ParseViaSubprocess(sql);
  }
  const ParseCacheKeyView cache_key_view{.bin_id = cache_key.bin_id,
                                         .sql = cache_key.sql};
  if (parsed.ok) {
    const size_t entry_bytes =
        cache_key.ByteSize() + parsed.ast.size() + parsed.source_sql.size();
    if (entry_bytes > kMaxParseCacheBytesPerShard) {
      return parsed;
    }
    cache_lock.lock();
    if (shard.positive_index.find(cache_key_view) !=
        shard.positive_index.end()) {
      return parsed;
    }
    const size_t spare = kMaxParseCacheBytesPerShard - entry_bytes;
    while (!shard.positive_lru.empty() &&
           (shard.positive_lru.size() >= max_per_shard ||
            shard.cached_bytes > spare)) {
      ParseCacheState::EvictPositiveVictimLocked(
          shard, std::prev(shard.positive_lru.end()));
    }
    // Budget cache growth against ProcessMemoryBudget::Global() (kColumnar);
    // never fail Parse() when memory is tight — just return uncached.
    if (!ProcessMemoryBudget::Global().TryReserveNoFault(
            MemoryPoolKind::kColumnar, entry_bytes)) {
      return parsed;
    }
    bool pushed = false;
    try {
      shard.positive_lru.push_front(PositiveCacheEntry{
          .key = cache_key,
          .entry = CachedParseEntry{.ast = parsed.ast,
                                    .source_sql = parsed.source_sql},
          .charged_bytes = entry_bytes});
      pushed = true;
      const auto entry_it = shard.positive_lru.begin();
      const ParseCacheKeyView stored_view{.bin_id = entry_it->key.bin_id,
                                          .sql = entry_it->key.sql};
      shard.positive_index.emplace(stored_view, entry_it);
    } catch (...) {
      if (pushed) {
        shard.positive_lru.pop_front();
      }
      ProcessMemoryBudget::Global().Release(MemoryPoolKind::kColumnar,
                                            entry_bytes);
      throw;
    }
    shard.cached_bytes += entry_bytes;
  } else {
    const size_t key_bytes = cache_key.ByteSize();
    if (key_bytes > kMaxParseCacheKeyBytesPerShard) {
      return parsed;
    }
    cache_lock.lock();
    // Negative-cache the parser's explicit syntax verdict. A diagnostic about
    // a resource failure may also start with "ERROR:" and need an immediate
    // retry after the resource becomes available.
    const std::string_view diagnostic = ParserErrorLine(parsed.error);
    if (!parsed.retryable &&
        (diagnostic.starts_with("ERROR: INVALID_ARGUMENT: Syntax error:") ||
         diagnostic.starts_with("ERROR: Syntax error:") ||
         diagnostic.starts_with("Syntax error:"))) {
      const auto failed_at = std::chrono::steady_clock::now();
      if (const auto existing = shard.negative_cache.find(cache_key_view);
          existing != shard.negative_cache.end()) {
        existing->second.failed_at = failed_at;
        return parsed;
      }
      const size_t spare = kMaxParseCacheKeyBytesPerShard - key_bytes;
      while (!shard.negative_cache.empty() &&
             (shard.negative_cache.size() >= max_per_shard ||
              shard.negative_key_bytes > spare)) {
        const auto victim = shard.negative_cache.begin();
        const size_t victim_bytes = victim->second.charged_bytes;
        shard.negative_cache.erase(victim);
        shard.negative_key_bytes -=
            std::min(shard.negative_key_bytes, victim_bytes);
        ProcessMemoryBudget::Global().Release(MemoryPoolKind::kColumnar,
                                              victim_bytes);
      }
      if (!ProcessMemoryBudget::Global().TryReserveNoFault(
              MemoryPoolKind::kColumnar, key_bytes)) {
        return parsed;
      }
      bool inserted = false;
      try {
        const auto [it, ok_ins] = shard.negative_cache.emplace(
            cache_key, NegativeCacheEntry{.failed_at = failed_at,
                                          .charged_bytes = key_bytes});
        inserted = ok_ins;
        if (!ok_ins) {
          it->second.failed_at = failed_at;
        }
      } catch (...) {
        ProcessMemoryBudget::Global().Release(MemoryPoolKind::kColumnar,
                                              key_bytes);
        throw;
      }
      if (inserted) {
        shard.negative_key_bytes += key_bytes;
      } else {
        ProcessMemoryBudget::Global().Release(MemoryPoolKind::kColumnar,
                                              key_bytes);
      }
    }
  }
  return parsed;
#else
  (void)sql;
  return {.ok = false,
          .ast = {},
          .error = "GoogleSQL AST support is unavailable on this platform"};
#endif
}

}  // namespace tinylamb
