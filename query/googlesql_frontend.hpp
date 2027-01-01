/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_GOOGLESQL_FRONTEND_HPP
#define TINYLAMB_GOOGLESQL_FRONTEND_HPP

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace tinylamb {

namespace frontend_detail {
// Returns false without modifying the AST if the parser dump cannot carry
// DISTINCT ON keys. Kept separate so malformed parser responses are testable.
// `select_offset`, when given, is the byte offset of the SELECT keyword that
// owns the DISTINCT ON clause; the keys are then attached to the Select node
// whose dump span starts there (a derived table, CTE body or set-operation
// branch), and the call fails if no such node exists.
bool InjectDistinctOnKeys(std::string& ast, const std::string& keys_ast,
                          std::optional<size_t> select_offset = std::nullopt);

// Creates an exclusive 0700 per-process directory under /tmp via mkdtemp() for
// AutoZygoteManager's Unix-domain socket. Returns empty string on failure or
// non-POSIX platforms.
[[nodiscard]] std::string CreateAutoZygoteTempDir();
}  // namespace frontend_detail

struct GoogleSqlParseResult {
  bool ok{false};
  std::string ast;
  std::string source_sql;
  std::string error;
  bool retryable{false};
  bool not_implemented{false};
};

// Runs the pinned GoogleSQL parser and returns its parser AST dump. Tinylamb
// consumes this tree directly and never parses the SQL text a second time.
// Parses are memoised in a sharded cache whose total capacity is read once on
// first parse from TINYLAMB_PARSE_CACHE_SIZE (process-startup configuration);
// the implementation currently uses a fixed 16-shard cache.
class GoogleSqlFrontend {
 public:
  [[nodiscard]] static GoogleSqlParseResult Parse(std::string_view sql);
  [[nodiscard]] static bool Available();

  // Test hook: total memoised statements across all cache shards. Lets the
  // eviction test prove the cache stays bounded instead of only checking that
  // a fresh statement still parses.
  [[nodiscard]] static size_t CachedStatementCountForTest();
  // Test hook: total tracked bytes (positive + negative) currently charged to
  // ProcessMemoryBudget::Global() (MemoryPoolKind::kColumnar).
  [[nodiscard]] static size_t CachedBytesForTest();
  // Test hook: clears all positive and negative parse cache shards and releases
  // their tracked ProcessMemoryBudget charge.
  static void ClearParseCacheForTest();
  // Test hook: pure parser for TINYLAMB_PARSE_CACHE_SIZE -> per-shard cap.
  [[nodiscard]] static size_t ParseCachePerShardLimitForTest(const char* env);
  // Test hook: max auto-zygote worker slots allowed by ParallelWorkerCount().
  // Returns 0 on non-POSIX platforms or when the frontend is disabled.
  [[nodiscard]] static size_t AutoZygotePoolLimitForTest();
  // Test hook: PIDs of currently live auto-zygote worker processes.
  [[nodiscard]] static std::vector<int64_t> AutoZygoteLivePidsForTest();
  // Test hook: overrides the executable spawned by AutoZygoteManager when
  // non-empty; clearing terminates override workers and re-enables probing the
  // default executable. Ignored when TINYLAMB_GOOGLESQL_BIN or
  // TINYLAMB_GOOGLESQL_ZYGOTE_SOCK is set.
  static void SetAutoZygoteExecutableForTest(std::string_view path);
  // Test hook: reaps idle auto-zygote workers unused for at least `idle_ms`
  // milliseconds (0 reaps all currently idle workers). Returns count reaped.
  static size_t ReapIdleAutoZygotesForTest(int64_t idle_ms);
  // Test hook: terminates and reaps all live auto-zygote workers.
  static void ShutdownAutoZygotesForTest(bool permanent = false);
};

}  // namespace tinylamb

#endif  // TINYLAMB_GOOGLESQL_FRONTEND_HPP
