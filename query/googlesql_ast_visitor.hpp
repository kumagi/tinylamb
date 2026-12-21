/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_GOOGLESQL_AST_VISITOR_HPP
#define TINYLAMB_GOOGLESQL_AST_VISITOR_HPP

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>

#include "common/status_or.hpp"
#include "expression/expression.hpp"
#include "type/date.hpp"

namespace tinylamb {

struct GoogleSqlAstNode;
class Statement;

// Normalizes a TIMESTAMP string to UTC ("...+00"), interpreting an explicit
// offset / UTC marker when present and the session default time zone
// otherwise.  Shared by TIMESTAMP literals, typed array elements, and the
// SQL-template binder (which must reproduce the literal normalization when
// re-binding a cached template).  Returns nullopt for literals the visitor
// rejects (unparsable text, unknown named zones, impossible dates, second >
// 60, fractional seconds without digits; leap second 60 is accepted and rolled
// into the next minute) so the template scanner can decline to cache them.
std::optional<std::string> NormalizeTimestampText(const std::string& text);

// Parses TIMESTAMP / DATETIME / TIME SQL literal text into native U3
// representations.  Shared by the AST visitor, SQL-template binder, DML
// string-to-temporal coercion, and PGWire text parameter decoding.
[[nodiscard]] std::optional<TimestampValue> ParseTimestampText(
    std::string_view text);
[[nodiscard]] std::optional<TimestampValue> ParseDatetimeText(
    std::string_view text);
[[nodiscard]] std::optional<int64_t> ParseTimeText(std::string_view text);

// Decodes the backslash escape sequences inside an already quote-stripped,
// non-raw string literal body.  Shared by the AST visitor and the SQL
// template scanner: the template cache must extract byte-identical literals
// to the first parse, so both consumers decode through this one function
// (a `\'` swallowed only by the parser made cached replays bind the raw
// text and shift every following token).
StatusOr<std::string> DecodeStringEscapes(std::string_view value, bool is_bytes,
                                          bool is_triple, char quote);

struct StoredViewDefinition {
  std::shared_ptr<GoogleSqlAstNode> query;
  std::string source;
  // Set when catalog discovery found the view but could not load/parse its
  // definition; surfaced in the kCorrupt error at FROM resolution so the
  // underlying cause is not lost.
  std::string load_error;
  // Session-only TEMP views are never persisted to the durable catalog and
  // must survive catalog-driven pruning in EnsureViewsRegistered.
  bool is_temp{false};
};

// Session-scoped view registry.
// Named sessions (UdfSessionScope() != 0, e.g. PostgresServer client ids) live
// in a process-shared, sharded-mutex session registry so disconnect cleanup on
// the event-loop thread reliably releases entries populated on worker threads.
// Default scope 0 stays thread-local for standalone CLI and multi-threaded
// tests. CREATE VIEW registers here immediately; SqlEngine re-registers
// persisted definitions on demand so views survive a restart.
std::unordered_map<std::string, StoredViewDefinition>& ViewRegistry();
// Read-only lookup for the current session's view registry; returns nullptr
// without inserting an empty outer-map entry if the session has none.
const std::unordered_map<std::string, StoredViewDefinition>* FindViewRegistry();
// Registration-epoch stamp helpers bound to the current session's view
// registry entry (avoiding per-thread single-slot thrashing and stale stamps
// after ClearSessionRegistries).
bool ViewRegistryRegisteredAt(uint64_t catalog_instance_id, uint64_t epoch);
void SetViewRegistryRegisteredStamp(uint64_t catalog_instance_id,
                                    uint64_t epoch);
void ClearViewRegistryRegisteredStamp();
void EraseViewRegistryIfEmpty();
// Diagnostic for tests verifying that disconnected sessions do not leak
// shared view-registry entries across worker threads.
size_t ActiveSharedViewRegistryCountForTest();
// True when the current session scope has any thread-local TEMP views, UDFs,
// or session constant expressions that must not leak through shared caches.
bool HasSessionLocalDefinitions();

// Clones `query` into the view registry under `name` (used by the engine to
// re-seed persisted definitions after a reopen; CREATE VIEW registers
// through the visitor directly).
void RegisterViewDefinition(std::string_view name,
                            const GoogleSqlAstNode& query,
                            std::string_view source, bool is_temp = false);

// Session scope for CREATE [TEMP] FUNCTION definitions, which live in a
// thread-local registry. Each server connection scopes lookups to its own id,
// so a function never resolves in another session that shares the event-loop
// thread; 0 is the unscoped default of the CLI, the plan cache and the
// single-connection test harness.
void SetUdfSessionScope(uint64_t session_id);
uint64_t UdfSessionScope();
// Drops every definition created by `session_id` (server disconnect).
void PurgeUdfSessionDefinitions(uint64_t session_id);

// Drop the calling thread's frontend registries: the current scope's UDFs,
// plus session constants, views and named windows. The server calls this at
// session boundaries so a later session on the same event-loop thread cannot
// resolve identifiers through the previous session's temporary objects.
void ClearSessionRegistries();

class GoogleSqlAstVisitor {
 public:
  // `source` is the original SQL the dump was produced from.  The dump does
  // not carry per-pair set-operator text, so Visit slices it out of the
  // source via the recorded byte ranges; pass it whenever available.
  static StatusOr<std::unique_ptr<Statement>> Visit(
      const GoogleSqlAstNode& root, std::string_view source = {});
};

// True when an expression needs the relational interpreter's evaluation
// scope (subqueries, window functions, general function calls, nested-field
// paths, ...). Shared by the visitor's Phase 8 routing marks and the
// engine's post-rewrite routing re-check, which must apply the identical
// rule to the rewritten statement.
bool NeedsRelationalEvaluation(const Expression& expression,
                               bool top_level = true);

}  // namespace tinylamb

#endif  // TINYLAMB_GOOGLESQL_AST_VISITOR_HPP
