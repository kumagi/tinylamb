/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "server/postgres_server.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <exception>
#include <functional>
#include <iostream>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <random>
#include <ranges>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/exception_status.hpp"
#include "common/log_message.hpp"
#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/cpu_affinity.hpp"
#include "common/platform/event_poller.hpp"
#include "common/platform/file_io.hpp"
#include "common/platform/os.hpp"
#if defined(TINYLAMB_OS_LINUX) && __has_include(<sys/random.h>)
#include <sys/random.h>
#endif
#ifdef TINYLAMB_OS_POSIX
#include <unistd.h>
#endif
#ifdef TINYLAMB_HAS_OPENSSL
#include <openssl/err.h>
#include <openssl/ssl.h>
#endif
#include "common/platform/process.hpp"
#include "common/platform/socket.hpp"
#include "common/query_parallelism.hpp"
#include "common/scope_exit.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "common/value_type.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/executor_base.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/rewrite.hpp"
#include "expression/statement.hpp"
#include "query/googlesql_ast.hpp"
#include "query/googlesql_ast_visitor.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/plan_cache.hpp"
#include "query/sql_engine.hpp"
#include "query/sql_engine_internal.hpp"
#include "query/sql_template.hpp"
#include "recovery/recovery_manager.hpp"
#include "server/cli_util.hpp"
#include "server/postgres_protocol.hpp"
#include "server/select_result_names.hpp"
#include "server/sql_scanner.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/vector.hpp"

namespace tinylamb {
using TxCtx = TransactionContext;
using PlanScope = ScopedPreparedPlanSession;
static constexpr auto kMoAcq = std::memory_order_acquire;
static constexpr auto kMoRel = std::memory_order_release;
static constexpr auto kMoRlx = std::memory_order_relaxed;
static constexpr auto kMoAcqRel = std::memory_order_acq_rel;
static constexpr auto kMoSeq = std::memory_order_seq_cst;
namespace {

bool FillCsprngBytes(uint8_t* dst, size_t len) noexcept {
#ifdef TINYLAMB_OS_MACOS
  ::arc4random_buf(dst, len);
  return true;
#else
#ifdef TINYLAMB_OS_POSIX
  auto read_loop = [&](auto&& fn) -> bool {
    size_t pos = 0;
    while (pos < len) {
      const ssize_t n = fn(dst + pos, len - pos);
      if (n > 0) {
        pos += static_cast<size_t>(n);
      } else if (n >= 0 || errno != EINTR) {
        break;
      }
    }
    return pos == len;
  };
#if defined(TINYLAMB_OS_LINUX) && __has_include(<sys/random.h>)
  if (read_loop(
          [](uint8_t* p, size_t rem) { return ::getrandom(p, rem, 0); })) {
    return true;
  }
#endif
  if (const int fd = platform::OpenFile("/dev/urandom", {}); fd >= 0) {
    const bool ok =
        read_loop([fd](uint8_t* p, size_t rem) { return ::read(fd, p, rem); });
    platform::ReleaseFile(fd);
    if (ok) {
      return true;
    }
  }
#endif
  try {
    std::random_device entropy;
    for (size_t pos = 0; pos < len;) {
      const unsigned int word = entropy();
      const size_t chunk = std::min(sizeof(word), len - pos);
      std::memcpy(dst + pos, &word, chunk);
      pos += chunk;
    }
    return true;
  } catch (...) {
    return false;
  }
#endif
}

constexpr size_t kClientStreamChunkBytes = 256U << 10;
constexpr size_t kClientTxBufferFloorBytes = 512U << 10;
constexpr size_t kMaxStreamBytesPerWriteTurn = 1U << 20;
constexpr int kIdleSweepIntervalMs = 1000;
constexpr auto kIdleAutoAnalyzeAgeProbeInterval = std::chrono::seconds(5);
constexpr size_t kMaxPreAuthInputBytes = 10000 + 4;
constexpr size_t kMaxQueuedOutputBytes = 4U << 20;
constexpr std::string_view kPgServerVersion = "16.0-tinylamb";

std::string PgTypeVirtualSubquery() {
  return "(SELECT 16 AS oid, 'bool' AS typname, 1 AS typlen, 'b' AS typtype, "
         "'B' AS typcategory, 1000 AS typarray, 0 AS typelem, 11 AS "
         "typnamespace "
         "UNION ALL SELECT 17, 'bytea', -1, 'b', 'U', 1001, 0, 11 "
         "UNION ALL SELECT 20, 'int8', 8, 'b', 'N', 1016, 0, 11 "
         "UNION ALL SELECT 21, 'int2', 2, 'b', 'N', 1005, 0, 11 "
         "UNION ALL SELECT 23, 'int4', 4, 'b', 'N', 1007, 0, 11 "
         "UNION ALL SELECT 25, 'text', -1, 'b', 'S', 1009, 0, 11 "
         "UNION ALL SELECT 700, 'float4', 4, 'b', 'N', 1021, 0, 11 "
         "UNION ALL SELECT 701, 'float8', 8, 'b', 'N', 1022, 0, 11 "
         "UNION ALL SELECT 1042, 'bpchar', -1, 'b', 'S', 1014, 0, 11 "
         "UNION ALL SELECT 1043, 'varchar', -1, 'b', 'S', 1015, 0, 11 "
         "UNION ALL SELECT 1082, 'date', 4, 'b', 'D', 1182, 0, 11 "
         "UNION ALL SELECT 1083, 'time', 8, 'b', 'D', 1183, 0, 11 "
         "UNION ALL SELECT 1114, 'timestamp', 8, 'b', 'D', 1115, 0, 11 "
         "UNION ALL SELECT 1184, 'timestamptz', 8, 'b', 'D', 1185, 0, 11 "
         "UNION ALL SELECT 1186, 'interval', 16, 'b', 'T', 1187, 0, 11 "
         "UNION ALL SELECT 1700, 'numeric', -1, 'b', 'N', 1231, 0, 11 "
         "UNION ALL SELECT " +
         std::to_string(pgwire::kPgVectorTypeOid) +
         ", 'vector', -1, 'b', 'U', 0, 0, 11)";
}

template <class Range>
bool SvEqualsAny(const Range& r, std::string_view s, bool fold_ascii = false) {
  return std::ranges::any_of(r, [&](std::string_view item) {
    return fold_ascii ? IdentifierEquals(item, s) : item == s;
  });
}

inline bool SvEqualsAny(std::string_view s,
                        std::initializer_list<std::string_view> vals,
                        bool fold_ascii = false) {
  return SvEqualsAny(vals, s, fold_ascii);
}

template <class Range>
bool SvContainsAny(const Range& r, std::string_view haystack) {
  return std::ranges::any_of(r, [&](std::string_view needle) {
    return haystack.find(needle) != std::string_view::npos;
  });
}

bool ContainsAsciiCaseInsensitive(std::string_view haystack,
                                  std::string_view needle) {
  if (needle.empty() || haystack.size() < needle.size()) {
    return false;
  }
  for (size_t i = 0; i + needle.size() <= haystack.size(); ++i) {
    if (IdentifierEquals(haystack.substr(i, needle.size()), needle)) {
      return true;
    }
  }
  return false;
}

bool IsUndefinedColumnMessage(std::string_view msg) noexcept {
  static constexpr auto kPrefixes = std::to_array<std::string_view>(
      {"unknown INSERT column:", "UPDATE SET target not found:",
       "MERGE UPDATE SET target not found:",
       "MERGE INSERT target column not found:", "PRIMARY KEY column not found:",
       "column not found", "unknown column"});
  if (SvContainsAny(kPrefixes, msg)) {
    return true;
  }
  return msg.find("column ") != std::string_view::npos &&
         (msg.find(" not found") != std::string_view::npos ||
          msg.find(" does not exist") != std::string_view::npos);
}

std::string_view ServerSqlStateForStatus(
    const Status& s, std::string_view message = {},
    std::string_view fallback = "XX000",
    std::optional<StatementType> stmt_type = std::nullopt) noexcept {
  const std::string_view msg = message.empty() ? s.GetMessage() : message;
  if (s.GetCode() == StatusCode::kNotExists) {
    if (IsUndefinedColumnMessage(msg) ||
        (stmt_type.has_value() && *stmt_type == StatementType::kSelect &&
         (msg.empty() || msg == "NotExists"))) {
      return "42703";
    }
  } else if (s.GetCode() == StatusCode::kInvalidArgument) {
    static constexpr auto kFnMsgs = std::to_array<std::string_view>(
        {"unsupported function", "unknown function", "unknown table function",
         "Function calls are not yet executable:"});
    if (msg.find("NULL value in non-nullable column") !=
        std::string_view::npos) {
      return "23502";
    }
    if (SvContainsAny(kFnMsgs, msg)) {
      return "42883";
    }
    if (IsUndefinedColumnMessage(msg)) {
      return "42703";
    }
  }
  return SqlStateForStatus(s, fallback);
}

std::string_view ScanSqlWord(std::string_view sql, size_t* pos) {
  const size_t start = (*pos)++;
  while (*pos < sql.size() && pgwire::IsSqlWordCont(sql[*pos])) {
    ++(*pos);
  }
  return sql.substr(start, *pos - start);
}

bool IsPgTypeAliasFollowup(std::string_view sql, size_t pos) {
  static_cast<void>(pgwire::SkipSqlTrivia(sql, &pos));
  if (pos >= sql.size() || !pgwire::IsSqlWordStart(sql[pos])) {
    return false;
  }
  const std::string_view word = ScanSqlWord(sql, &pos);
  static constexpr auto kNonAliasKeywords = std::to_array<std::string_view>(
      {"WHERE",  "ORDER",     "GROUP",  "HAVING",  "LIMIT", "OFFSET",
       "UNION",  "INTERSECT", "EXCEPT", "JOIN",    "INNER", "LEFT",
       "RIGHT",  "FULL",      "CROSS",  "NATURAL", "ON",    "USING",
       "WINDOW", "QUALIFY",   "FOR",    "FETCH",   "SET",   "VALUES"});
  return !SvEqualsAny(kNonAliasKeywords, word, true);
}

std::optional<std::string> RewritePgCatalogQueries(std::string_view sql) {
  if (!ContainsAsciiCaseInsensitive(sql, "pg_type")) {
    return std::nullopt;
  }
  const std::string subquery = PgTypeVirtualSubquery();
  std::string out;
  out.reserve(sql.size() + subquery.size());
  bool rewritten = false;
  std::vector<bool> in_from_stack{false};
  std::string prev_word;
  static constexpr auto kEndFromKeywords = std::to_array<std::string_view>(
      {"WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET", "UNION",
       "INTERSECT", "EXCEPT", "SELECT", "SET", "VALUES", "RETURNING", "WINDOW",
       "QUALIFY", "FETCH", "FOR"});
  auto append_pg_type = [&](size_t next_pos) {
    out.append(subquery);
    if (!IsPgTypeAliasFollowup(sql, next_pos)) {
      out.append(" AS pg_type");
    }
    rewritten = true;
    prev_word = "PG_TYPE";
  };
  for (size_t i = 0; i < sql.size();) {
    const size_t span_start = i;
    static_cast<void>(pgwire::SkipSqlTrivia(sql, &i));
    if (i > span_start) {
      out.append(sql.substr(span_start, i - span_start));
      continue;
    }
    const char ch = sql[i];
    if (pgwire::SkipSqlLiteralOrComment(sql, &i, /*allow_triple=*/true)) {
      out.append(sql.substr(span_start, i - span_start));
      prev_word.clear();
      continue;
    }
    if (pgwire::IsSqlWordStart(ch)) {
      std::string upper = AsciiToUpper(ScanSqlWord(sql, &i));
      if (upper == "PG_CATALOG" && i < sql.size() && sql[i] == '.') {
        size_t e2 = i + 1;
        if (e2 < sql.size() && pgwire::IsSqlWordStart(sql[e2]) &&
            IdentifierEquals(ScanSqlWord(sql, &e2), "PG_TYPE") &&
            (e2 == sql.size() || sql[e2] != '.')) {
          append_pg_type(e2);
          i = e2;
          continue;
        }
      }
      if (upper == "PG_TYPE" &&
          (prev_word == "FROM" || prev_word == "JOIN" || prev_word == ",") &&
          (i == sql.size() || sql[i] != '.')) {
        append_pg_type(i);
        continue;
      }
      if (upper == "FROM") {
        in_from_stack.back() = true;
      } else if (SvEqualsAny(kEndFromKeywords, upper)) {
        in_from_stack.back() = false;
      }
      out.append(sql.substr(span_start, i - span_start));
      prev_word = std::move(upper);
      continue;
    }
    if (ch == '(') {
      in_from_stack.push_back(false);
    } else if (ch == ')' && in_from_stack.size() > 1) {
      in_from_stack.pop_back();
    } else if (ch == ';') {
      in_from_stack.assign(1, false);
    }
    if (ch == ',' && in_from_stack.back()) {
      prev_word = ",";
    } else if (std::isspace(static_cast<unsigned char>(ch)) == 0) {
      prev_word.clear();
    }
    out.push_back(ch);
    ++i;
  }
  return rewritten ? std::optional<std::string>(std::move(out)) : std::nullopt;
}

const SelectStatement* ParseSelectStatementAst(
    std::string_view sql, std::unique_ptr<Statement>* stmt_owner) {
  const GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(sql);
  if (!parsed.ok) {
    return nullptr;
  }
  auto ast = GoogleSqlAstParser::Parse(parsed.ast);
  if (!ast.HasValue() || ast.Value() == nullptr) {
    return nullptr;
  }
  const std::string_view visit_sql =
      parsed.source_sql.empty() ? sql : std::string_view(parsed.source_sql);
  auto visited = GoogleSqlAstVisitor::Visit(*ast.Value(), visit_sql);
  if (!visited.HasValue()) {
    return nullptr;
  }
  *stmt_owner = std::move(visited).MoveValue();
  return dynamic_cast<const SelectStatement*>(stmt_owner->get());
}

const GoogleSqlAstNode* FindTopLevelSelectNode(
    const GoogleSqlAstNode& node) {  // NOLINT(misc-no-recursion)
  if (node.kind == "Select") {
    return &node;
  }
  if (node.kind == "QueryStatement") {
    const auto* q = node.Child("Query");
    return q != nullptr ? FindTopLevelSelectNode(*q) : nullptr;
  }
  if (node.kind == "Query") {
    for (const char* k : {"Select", "SetOperation", "Query"}) {
      if (const auto* child = node.Child(k)) {
        return k == std::string_view("Select") ? child
                                               : FindTopLevelSelectNode(*child);
      }
    }
    return nullptr;
  }
  if (node.kind == "Script" || node.kind == "SetOperation") {
    for (const auto& child : node.children) {
      if (node.kind == "Script" || child->kind == "Select" ||
          child->kind == "Query" || child->kind == "SetOperation") {
        if (const GoogleSqlAstNode* found = FindTopLevelSelectNode(*child)) {
          return found;
        }
      }
    }
  }
  return nullptr;
}

bool IsBooleanAstExpression(const GoogleSqlAstNode& node) {
  static constexpr auto kBoolBinOps = std::to_array<std::string_view>(
      {"=", "!=", "<>", "<", "<=", ">", ">=", "LIKE", "NOT LIKE", "IS",
       "IS NOT", "IS DISTINCT FROM", "IS NOT DISTINCT FROM"});
  static constexpr auto kBoolKinds = std::to_array<std::string_view>(
      {"BooleanLiteral", "AndExpr", "OrExpr", "InExpression", "LikeExpression",
       "BetweenExpression", "QuantifiedComparisonExpression",
       "ExistsSubquery"});
  if (SvEqualsAny(kBoolKinds, node.kind) ||
      (node.kind == "UnaryExpression" && node.detail == "NOT") ||
      (node.kind == "BinaryExpression" &&
       SvEqualsAny(kBoolBinOps, node.detail))) {
    return true;
  }
  if (node.kind == "CastExpression" && node.children.size() >= 2) {
    const GoogleSqlAstNode* type_node = node.children[1].get();
    if (type_node != nullptr && type_node->kind == "SimpleType") {
      const GoogleSqlAstNode* path = type_node->Child("PathExpression");
      const GoogleSqlAstNode* ident = path != nullptr
                                          ? path->Child("Identifier")
                                          : type_node->Child("Identifier");
      if (ident != nullptr) {
        std::string stripped;
        for (const char ch : ident->detail) {
          if (ch != '`') {
            stripped.push_back(ch);
          }
        }
        return IdentifierEquals(stripped, "BOOL") ||
               IdentifierEquals(stripped, "BOOLEAN");
      }
    }
  }
  return false;
}

std::optional<std::string_view> ExtractTopLevelSelectListSlice(
    std::string_view sql) {
  size_t i = 0;
  static_cast<void>(pgwire::SkipSqlTrivia(sql, &i));
  if (!pgwire::MatchAsciiKeyword(sql, i, "SELECT")) {
    return std::nullopt;
  }
  i += 6;
  const size_t start = i;
  int paren_depth = 0;
  static constexpr auto kTerminators = std::to_array<std::string_view>(
      {"FROM", "WHERE", "GROUP", "HAVING", "QUALIFY", "WINDOW", "ORDER",
       "LIMIT", "FETCH", "UNION", "INTERSECT", "EXCEPT", "INTO", "FOR"});
  while (i < sql.size()) {
    if (pgwire::SkipSqlLiteralOrComment(sql, &i, /*allow_triple=*/true)) {
      continue;
    }
    const char ch = sql[i];
    if (ch == '(') {
      ++paren_depth;
    } else if (ch == ')') {
      paren_depth = std::max(0, paren_depth - 1);
    } else if (paren_depth == 0) {
      if (ch == ';') {
        return sql.substr(start, i - start);
      }
      if (std::isalpha(static_cast<unsigned char>(ch)) != 0) {
        for (const std::string_view kw : kTerminators) {
          if (pgwire::MatchAsciiKeyword(sql, i, kw)) {
            return sql.substr(start, i - start);
          }
        }
      }
    }
    if (paren_depth == 0 && std::isalpha(static_cast<unsigned char>(ch)) != 0) {
      while (i < sql.size() &&
             pgwire::IsSqlIdentChar(static_cast<unsigned char>(sql[i]))) {
        ++i;
      }
    } else {
      ++i;
    }
  }
  return sql.substr(start);
}

bool HasBooleanExpressionSqlHint(std::string_view sql) {
  const std::optional<std::string_view> select_slice =
      ExtractTopLevelSelectListSlice(sql);
  const std::string_view scan = select_slice.value_or(sql);
  static constexpr auto kKeywords = std::to_array<std::string_view>(
      {"TRUE", "FALSE", "BOOL", "BOOLEAN", "NOT", "AND", "OR", "IS", "IN",
       "LIKE", "ILIKE", "BETWEEN", "EXISTS"});
  for (size_t i = 0; i < scan.size();) {
    if (pgwire::SkipSqlLiteralOrComment(scan, &i, /*allow_triple=*/true)) {
      continue;
    }
    const char ch = scan[i];
    if (ch == '=' || ch == '<' || ch == '>' || ch == '!') {
      return true;
    }
    if (pgwire::IsSqlWordStart(ch)) {
      const size_t ws = i;
      while (i < scan.size() &&
             pgwire::IsSqlIdentChar(static_cast<unsigned char>(scan[i]))) {
        ++i;
      }
      if (SvEqualsAny(kKeywords, scan.substr(ws, i - ws), true)) {
        return true;
      }
      continue;
    }
    ++i;
  }
  return false;
}

std::vector<uint32_t> ExtractBareParamSelectColumnOids(
    std::string_view sql, const std::vector<uint32_t>& param_types) {
  if (param_types.empty()) {
    return {};
  }
  const std::optional<std::string_view> slice_opt =
      ExtractTopLevelSelectListSlice(sql);
  if (!slice_opt.has_value()) {
    return {};
  }
  std::string_view slice = *slice_opt;
  size_t pos = 0;
  static_cast<void>(pgwire::SkipSqlTrivia(slice, &pos));
  if (pgwire::MatchAsciiKeyword(slice, pos, "DISTINCT")) {
    pos += 8;
    static_cast<void>(pgwire::SkipSqlTrivia(slice, &pos));
    if (pgwire::MatchAsciiKeyword(slice, pos, "ON")) {
      pos += 2;
      static_cast<void>(pgwire::SkipSqlTrivia(slice, &pos));
      if (pos < slice.size() && slice[pos] == '(') {
        int depth = 1;
        ++pos;
        while (pos < slice.size() && depth > 0) {
          if (pgwire::SkipSqlLiteralOrComment(slice, &pos, true)) {
            continue;
          }
          const char ch = slice[pos++];
          depth += (ch == '(' ? 1 : (ch == ')' ? -1 : 0));
        }
      }
    }
  } else if (pgwire::MatchAsciiKeyword(slice, pos, "ALL")) {
    pos += 3;
  }

  std::vector<std::string_view> items;
  size_t item_start = pos;
  for (int depth = 0; pos < slice.size();) {
    if (pgwire::SkipSqlLiteralOrComment(slice, &pos, true)) {
      continue;
    }
    const char ch = slice[pos];
    if (ch == '(') {
      ++depth;
    } else if (ch == ')') {
      depth = std::max(0, depth - 1);
    } else if (depth == 0 && ch == ',') {
      items.push_back(slice.substr(item_start, pos - item_start));
      item_start = ++pos;
      continue;
    }
    ++pos;
  }
  items.push_back(slice.substr(item_start));

  auto parse_bare_param_oid = [&](std::string_view item) -> uint32_t {
    size_t i = 0;
    static_cast<void>(pgwire::SkipSqlTrivia(item, &i));
    size_t open_parens = 0;
    while (i < item.size() && item[i] == '(') {
      ++open_parens;
      ++i;
      static_cast<void>(pgwire::SkipSqlTrivia(item, &i));
    }
    size_t param_idx = 0;
    bool overflow = false;
    if (!pgwire::TryParseBindParamDigits(item, i, param_types.size(), false,
                                         false, &param_idx, &i, &overflow) ||
        overflow || param_idx == 0 || param_idx > param_types.size() ||
        (i < item.size() &&
         pgwire::IsSqlIdentChar(static_cast<unsigned char>(item[i])))) {
      return 0;
    }
    static_cast<void>(pgwire::SkipSqlTrivia(item, &i));
    for (size_t p = 0; p < open_parens; ++p) {
      if (i >= item.size() || item[i] != ')') {
        return 0;
      }
      ++i;
      static_cast<void>(pgwire::SkipSqlTrivia(item, &i));
    }
    if (i == item.size()) {
      return param_types[param_idx - 1];
    }
    if (pgwire::MatchAsciiKeyword(item, i, "AS")) {
      i += 2;
      static_cast<void>(pgwire::SkipSqlTrivia(item, &i));
      if (i >= item.size()) {
        return 0;
      }
    }
    if (item[i] == '"' || item[i] == '`') {
      static_cast<void>(pgwire::SkipSqlQuoted(item, &i, true));
    } else if (pgwire::IsSqlWordStart(item[i])) {
      while (i < item.size() &&
             pgwire::IsSqlIdentChar(static_cast<unsigned char>(item[i]))) {
        ++i;
      }
    } else {
      return 0;
    }
    static_cast<void>(pgwire::SkipSqlTrivia(item, &i));
    return i == item.size() ? param_types[param_idx - 1] : 0;
  };
  std::vector<uint32_t> oids;
  oids.reserve(items.size());
  bool any_nonzero = false;
  for (const std::string_view item : items) {
    const uint32_t oid = parse_bare_param_oid(item);
    any_nonzero = any_nonzero || oid != 0;
    oids.push_back(oid);
  }
  return any_nonzero ? oids : std::vector<uint32_t>{};
}

// Returns true when `sql` uses only literal and comment syntax whose lexical
// validity matches `ExtractSqlTemplate`'s scanner and cannot turn a valid
// template fingerprint into a parse error under a different literal value.
// Any construct where GoogleSQL's lexer is stricter than `ExtractSqlTemplate`
// (such as `#` line comments, dollar-quoted strings, raw/bytes string prefixes,
// triple-quoted literals, adjacent/doubled quotes, raw newlines, non-ASCII
// bytes in single-quoted literals, non-standard escapes, backslashes inside
// double-quoted or backtick-quoted spans, or unclosed literals/comments) fails
// closed so `GoogleSqlFrontend::Parse` validates the exact SQL text.
bool IsSafeForTemplateParseCache(std::string_view sql) noexcept {
  constexpr std::string_view kSimpleEscapes = "'\"`\\?abfnrtv";
  for (size_t i = 0; i < sql.size();) {
    const char ch = sql[i];
    if (ch == '#' || ch == '$' || ch == '\0') {
      return false;
    }
    if (ch == '-' && i + 1 < sql.size() && sql[i + 1] == '-') {
      i += 2;
      while (i < sql.size() && sql[i] != '\n') {
        if (sql[i] == '\0' ||
            (sql[i] == '\r' && (i + 1 >= sql.size() || sql[i + 1] != '\n'))) {
          return false;
        }
        ++i;
      }
      if (i < sql.size()) {
        ++i;
      }
      continue;
    }
    if (ch == '/' && i + 1 < sql.size() && sql[i + 1] == '*') {
      const size_t end = sql.find("*/", i + 2);
      if (end == std::string_view::npos) {
        return false;
      }
      i = end + 2;
      continue;
    }
    if (ch == '\'') {
      size_t prefix = i;
      while (i - prefix < 2 && prefix > 0) {
        const char prev = AsciiToUpper(sql[prefix - 1]);
        if (prev != 'R' && prev != 'B') {
          break;
        }
        --prefix;
      }
      if (prefix < i &&
          (prefix == 0 || !pgwire::IsSqlIdentChar(
                              static_cast<unsigned char>(sql[prefix - 1])))) {
        return false;
      }
      if (i + 2 < sql.size() && sql[i + 1] == '\'' && sql[i + 2] == '\'') {
        return false;
      }
      ++i;
      bool closed = false;
      while (i < sql.size()) {
        const unsigned char uc = static_cast<unsigned char>(sql[i]);
        if (uc == '\n' || uc == '\r' || uc == '\0' || uc >= 0x80U) {
          return false;
        }
        if (uc == '\\') {
          if (i + 1 >= sql.size() ||
              kSimpleEscapes.find(sql[i + 1]) == std::string_view::npos) {
            return false;
          }
          i += 2;
          continue;
        }
        if (uc == '\'') {
          ++i;
          if (i < sql.size() && sql[i] == '\'') {
            return false;
          }
          closed = true;
          break;
        }
        ++i;
      }
      if (!closed) {
        return false;
      }
      continue;
    }
    if (ch == '"' || ch == '`') {
      if (ch == '"' && i + 2 < sql.size() && sql[i + 1] == '"' &&
          sql[i + 2] == '"') {
        return false;
      }
      const char quote = ch;
      ++i;
      bool closed = false;
      while (i < sql.size()) {
        const unsigned char uc = static_cast<unsigned char>(sql[i]);
        if (uc == '\\' || uc == '\n' || uc == '\r' || uc == '\0') {
          return false;
        }
        if (sql[i] == quote) {
          ++i;
          if (i < sql.size() && sql[i] == quote) {
            return false;
          }
          closed = true;
          break;
        }
        ++i;
      }
      if (!closed) {
        return false;
      }
      continue;
    }
    ++i;
  }
  return true;
}

template <typename ValueT>
class ShardedFingerprintCache {
 public:
  static constexpr size_t kShards = 16;
  static constexpr size_t kMaxEntriesPerShard = 64;
  static constexpr size_t kMaxKeyBytes = 4096;

  std::optional<ValueT> Find(const std::string& key) {
    if (key.empty() || key.size() > kMaxKeyBytes) {
      return std::nullopt;
    }
    Shard& shard = ShardFor(key);
    std::scoped_lock lock(shard.mu);
    const auto it = shard.entries.find(key);
    if (it == shard.entries.end()) {
      return std::nullopt;
    }
    it->second.last_used = shard.clock++;
    return it->second.value;
  }

  void Store(const std::string& key, ValueT value) {
    if (key.empty() || key.size() > kMaxKeyBytes) {
      return;
    }
    Shard& shard = ShardFor(key);
    std::scoped_lock lock(shard.mu);
    if (shard.entries.size() >= kMaxEntriesPerShard &&
        !shard.entries.contains(key)) {
      auto oldest = std::ranges::min_element(
          shard.entries, [](const auto& a, const auto& b) {
            return a.second.last_used < b.second.last_used;
          });
      if (oldest != shard.entries.end()) {
        shard.entries.erase(oldest);
      }
    }
    shard.entries.insert_or_assign(key, Entry{std::move(value), shard.clock++});
  }

 private:
  struct Entry {
    ValueT value;
    uint64_t last_used{0};
  };
  struct alignas(64) Shard {
    std::mutex mu;
    uint64_t clock{1};
    std::unordered_map<std::string, Entry> entries;
  };
  Shard& ShardFor(const std::string& key) {
    return shards_[std::hash<std::string>{}(key) % kShards];
  }
  std::array<Shard, kShards> shards_;
};

ShardedFingerprintCache<std::vector<uint8_t>>& BoolMaskCache() {
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory) process-lifetime cache
  static auto* cache = new ShardedFingerprintCache<std::vector<uint8_t>>();
  return *cache;
}

ShardedFingerprintCache<std::vector<std::string>>& ResultColumnNameCache() {
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory) process-lifetime cache
  static auto* cache = new ShardedFingerprintCache<std::vector<std::string>>();
  return *cache;
}

bool ExpressionDependsOnLiteral(const Expression& expr) {
  if (!expr) {
    return false;
  }
  switch (expr->Type()) {
    case TypeTag::kConstantValue:
    case TypeTag::kQueryExp:
    case TypeTag::kWindowFunctionExp:
    case TypeTag::kIntervalExp:
    case TypeTag::kLambdaExp:
      return true;
    case TypeTag::kAggregateExp: {
      const auto& agg = expr->AsAggregateExpression();
      if (agg.HasWhereFilter() || agg.SecondaryArg() ||
          !agg.TrailingArgs().empty() || !agg.InnerOrderBy().empty() ||
          agg.HasInnerGroupBy() ||
          agg.Having() != AggregateHavingModifier::kNone) {
        return true;
      }
      return ExpressionDependsOnLiteral(agg.Child());
    }
    default:
      return std::ranges::any_of(ExpressionChildren(expr),
                                 ExpressionDependsOnLiteral);
  }
}

bool SelectNamesDependOnLiterals(const SelectStatement& select) {
  return std::ranges::any_of(
      select.SelectList(), [](const NamedExpression& item) {
        return (item.expression &&
                item.expression->Type() == TypeTag::kColumnValue &&
                item.expression->AsColumnValue().GetColumnName().name == "*") ||
               (item.name.empty() &&
                ExpressionDependsOnLiteral(item.expression));
      });
}

std::string TrySqlFingerprint(std::string_view sql) {
  try {
    return ExtractSqlTemplate(sql).fingerprint;
  } catch (const std::exception&) {
    return {};
  }
}

void AnnotateBooleanColumnsFromSql(std::string_view sql,
                                   const std::vector<std::string>& column_names,
                                   const std::vector<ValueType>& column_types,
                                   std::vector<Column>* columns) {
  if (columns == nullptr || sql.empty()) {
    return;
  }
  const size_t count = !columns->empty()       ? columns->size()
                       : !column_types.empty() ? column_types.size()
                                               : column_names.size();
  if (count == 0) {
    return;
  }
  bool has_candidate = false;
  for (size_t i = 0; i < count; ++i) {
    const ValueType declared =
        i < column_types.size() ? column_types[i] : ValueType::kNull;
    const ValueType col_type =
        i < columns->size() ? (*columns)[i].Type() : ValueType::kNull;
    const bool narrow = i < columns->size() &&
                        ((*columns)[i].IsBool() || (*columns)[i].IsUnsigned() ||
                         (*columns)[i].IntegerBits() != 64);
    if (!narrow &&
        (declared == ValueType::kInt64 || declared == ValueType::kNull) &&
        (col_type == ValueType::kInt64 || col_type == ValueType::kNull)) {
      has_candidate = true;
      break;
    }
  }
  if (!has_candidate || !HasBooleanExpressionSqlHint(sql)) {
    return;
  }
  const std::string fingerprint = TrySqlFingerprint(sql);
  std::vector<uint8_t> bool_mask;
  if (auto cached = BoolMaskCache().Find(fingerprint); cached.has_value()) {
    bool_mask = std::move(*cached);
  } else {
    const GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(sql);
    auto ast = parsed.ok ? GoogleSqlAstParser::Parse(parsed.ast)
                         : StatusOr<std::unique_ptr<GoogleSqlAstNode>>(
                               Status::kInvalidArgument);
    if (!parsed.ok || !ast.HasValue() || ast.Value() == nullptr) {
      return;
    }
    if (const auto* select = FindTopLevelSelectNode(*ast.Value())) {
      if (const auto* select_list = select->Child("SelectList")) {
        const auto select_cols = select_list->Children("SelectColumn");
        bool_mask.resize(select_cols.size(), 0);
        for (size_t i = 0; i < select_cols.size(); ++i) {
          for (const auto& child : select_cols[i]->children) {
            if (child->kind != "Alias" && child->kind != "Location") {
              if (child->kind != "Star" && child->kind != "DotStar" &&
                  IsBooleanAstExpression(*child)) {
                bool_mask[i] = 1;
              }
              break;
            }
          }
        }
      }
    }
    BoolMaskCache().Store(fingerprint, bool_mask);
  }
  if (bool_mask.size() != count) {
    return;
  }
  for (size_t i = 0; i < count; ++i) {
    if (bool_mask[i] == 0) {
      continue;
    }
    if (columns->size() != count) {
      columns->clear();
      columns->reserve(count);
      for (size_t k = 0; k < count; ++k) {
        columns->emplace_back(
            k < column_names.size() ? column_names[k] : std::string(),
            k < column_types.size() ? column_types[k] : ValueType::kNull);
      }
    }
    Column& col = (*columns)[i];
    if (col.Type() == ValueType::kNull) {
      col.SetType(ValueType::kInt64);
    }
    if (col.Type() == ValueType::kInt64 && !col.IsUnsigned() &&
        col.IntegerBits() == 64) {
      col.SetBool(true);
    }
  }
}

struct IoCpuMasks {
  platform::CpuSet available;
  platform::CpuSet io;
  mutable bool widened{false};
};
thread_local const IoCpuMasks* current_io_masks = nullptr;
thread_local std::optional<platform::CpuSet> current_applied_affinity;

bool ApplyThreadAffinityIfChanged(const platform::CpuSet& target,
                                  bool warn_on_fail = false) {
  if (current_applied_affinity.has_value() &&
      *current_applied_affinity == target) {
    return true;
  }
  if (!target.ApplyToCurrentThread()) {
    if (warn_on_fail) {
      const int restore_errno = errno;
      LOG(WARN) << "could not restore I/O thread CPU affinity: "
                << ::tinylamb::platform::StrError(restore_errno);
    }
    return false;
  }
  current_applied_affinity = target;
  return true;
}

class ScopedIoCpuAffinity {
 public:
  ScopedIoCpuAffinity() {
    if (::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_IO_AFFINITY")) {
      return;
    }
    const auto available = platform::CpuSet::CurrentThread();
    if (!available.has_value() || available->Count() < 2) {
      return;
    }
    masks_.available = *available;
    current_applied_affinity = masks_.available;
    const int cpu = masks_.available.First();
    if (cpu >= 0) {
      masks_.io = platform::CpuSet::Single(cpu);
      if (ApplyThreadAffinityIfChanged(masks_.io)) {
        previous_ = current_io_masks;
        current_io_masks = &masks_;
        cpu_ = cpu;
      }
    }
  }
  ~ScopedIoCpuAffinity() {
    if (cpu_ < 0) {
      return;
    }
    current_io_masks = previous_;
    static_cast<void>(ApplyThreadAffinityIfChanged(masks_.available, true));
    if (previous_ == nullptr) {
      current_applied_affinity.reset();
    }
  }
  void RestoreIoAffinityIfDeferred() {
    if (cpu_ >= 0 && masks_.widened) {
      masks_.widened = false;
      static_cast<void>(ApplyThreadAffinityIfChanged(masks_.io, true));
    }
  }
  ScopedIoCpuAffinity(const ScopedIoCpuAffinity&) = delete;
  ScopedIoCpuAffinity& operator=(const ScopedIoCpuAffinity&) = delete;
  ScopedIoCpuAffinity(ScopedIoCpuAffinity&&) = delete;
  ScopedIoCpuAffinity& operator=(ScopedIoCpuAffinity&&) = delete;
  [[nodiscard]] int Cpu() const { return cpu_; }

 private:
  IoCpuMasks masks_{};
  const IoCpuMasks* previous_{nullptr};
  int cpu_{-1};
};

class SqlCpuGuard {
 public:
  SqlCpuGuard() {
    const IoCpuMasks* masks = current_io_masks;
    if (masks != nullptr && !masks->widened &&
        ApplyThreadAffinityIfChanged(masks->available)) {
      masks->widened = true;
    }
  }
  ~SqlCpuGuard() = default;
  SqlCpuGuard(const SqlCpuGuard&) = delete;
  SqlCpuGuard& operator=(const SqlCpuGuard&) = delete;
  SqlCpuGuard(SqlCpuGuard&&) = delete;
  SqlCpuGuard& operator=(SqlCpuGuard&&) = delete;
};

std::string ErrnoMessage(std::string_view operation) {
  return std::string(operation) + ": " + ::tinylamb::platform::StrError(errno);
}

std::string PeerIpKey(platform::SocketFd fd) {
  sockaddr_storage peer{};
  socklen_t peer_len = sizeof(peer);
  if (getpeername(fd, reinterpret_cast<sockaddr*>(&peer), &peer_len) != 0) {
    return {};
  }
  std::array<char, INET6_ADDRSTRLEN> buf{};
  auto ntop = [&](int af, const void* addr) {
    return inet_ntop(af, addr, buf.data(), buf.size()) != nullptr
               ? std::string(buf.data())
               : std::string();
  };
  if (peer.ss_family == AF_INET) {
    return ntop(AF_INET,
                &reinterpret_cast<const sockaddr_in*>(&peer)->sin_addr);
  }
  if (peer.ss_family == AF_INET6) {
    const auto* in6 = reinterpret_cast<const sockaddr_in6*>(&peer);
    std::array<uint8_t, 16> raw{};
    std::memcpy(raw.data(), &in6->sin6_addr, raw.size());
    static constexpr std::array<uint8_t, 12> kV4MapPrefix = {
        0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff};
    if (std::equal(kV4MapPrefix.begin(), kV4MapPrefix.end(), raw.begin())) {
      in_addr v4{};
      std::memcpy(&v4, raw.data() + 12, sizeof(v4));
      if (std::string s = ntop(AF_INET, &v4); !s.empty()) {
        return s;
      }
    }
    return ntop(AF_INET6, &in6->sin6_addr);
  }
  return {};
}

bool IsLoopbackListenAddress(std::string_view address) {
  if (address == "localhost") {
    return true;
  }
  if (address.starts_with("127.")) {
    size_t pos = 4;
    for (int octet = 0; octet < 3; ++octet) {
      const size_t begin = pos;
      int value = 0;
      while (pos < address.size() && address[pos] >= '0' &&
             address[pos] <= '9') {
        value = (value * 10) + (address[pos] - '0');
        if (value > 255) {
          return false;
        }
        ++pos;
      }
      if (begin == pos) {
        return false;
      }
      if (octet == 2) {
        return pos == address.size();
      }
      if (pos >= address.size() || address[pos] != '.') {
        return false;
      }
      ++pos;
    }
  }
  if (address.size() >= 2 && address.front() == '[' && address.back() == ']') {
    address = address.substr(1, address.size() - 2);
  }
  return address == "::1" || address == "0:0:0:0:0:0:0:1";
}

std::string StatusMessage(const Status& status) {
  return status.GetMessage().empty() ? ToString(status) : status.GetMessage();
}

bool IsVersionSelect(std::string_view sql) {
  for (std::string_view kw : {"SELECT", "VERSION", "(", ")"}) {
    sql = pgwire::StripLeadingSqlTrivia(sql);
    if (kw.size() == 1 ? !sql.starts_with(kw[0])
                       : !pgwire::MatchAsciiKeyword(sql, 0, kw)) {
      return false;
    }
    sql.remove_prefix(kw.size());
  }
  return pgwire::StripLeadingSqlTrivia(sql).empty();
}

StatusOr<QueryResult> ExecuteServerSql(
    SqlEngine& engine, TxCtx& ctx, std::string_view sql,
    const std::vector<Value>* bound_params = nullptr) {
  if (bound_params != nullptr && !bound_params->empty()) {
    const auto rewritten = RewritePgCatalogQueries(sql);
    return engine.ExecuteParameterized(
        ctx, rewritten.has_value() ? std::string_view(*rewritten) : sql,
        *bound_params);
  }
  if (IsVersionSelect(sql)) {
    return engine.Execute(ctx, "SELECT 'PostgreSQL " +
                                   std::string(kPgServerVersion) +
                                   " (TinyLamb)' AS version");
  }
  if (const auto rewritten = RewritePgCatalogQueries(sql);
      rewritten.has_value()) {
    return engine.Execute(ctx, *rewritten);
  }
  return engine.Execute(ctx, sql);
}

std::string ExpandParameterizedMetadataSql(
    std::string_view sql, const std::vector<Value>* bound_params) {
  if (bound_params != nullptr && !bound_params->empty()) {
    if (const auto expanded = ExpandDollarParameters(sql, *bound_params);
        expanded.HasValue() && !expanded.Value().expanded_sql.empty()) {
      return expanded.Value().expanded_sql;
    }
  }
  return std::string(sql);
}

std::string_view LeadingKeywordSpan(std::string_view sql) {
  sql = pgwire::StripLeadingSqlTrivia(sql);
  if (sql.empty()) {
    return {};
  }
  size_t end = 0;
  while (end < sql.size() &&
         pgwire::IsSqlIdentChar(static_cast<unsigned char>(sql[end]))) {
    ++end;
  }
  return sql.substr(0, end == 0 ? 1U : end);
}

std::string UppercaseCommand(std::string_view sql) {
  return AsciiToUpper(LeadingKeywordSpan(sql));
}

bool IsCatalogCommand(std::string_view command) {
  return command == "CREATE" || command == "DROP" || command == "ALTER" ||
         command == "ANALYZE";
}

bool IsCopyFrom(std::string_view sql) {
  sql = pgwire::StripLeadingSqlTrivia(sql);
  const std::string_view kw = LeadingKeywordSpan(sql);
  if (kw.empty()) {
    return false;
  }
  size_t pos = static_cast<size_t>(kw.data() - sql.data()) + kw.size();
  for (size_t depth = 0; pos < sql.size();) {
    if (pgwire::SkipSqlLiteralOrComment(sql, &pos, /*allow_triple=*/true)) {
      continue;
    }
    const char c = sql[pos];
    if (c == '(') {
      ++depth;
    } else if (c == ')') {
      depth = depth > 0 ? depth - 1 : 0;
    } else if (depth == 0 && pgwire::IsSqlWordStart(c)) {
      const std::string_view word = ScanSqlWord(sql, &pos);
      if (IdentifierEquals(word, "FROM")) {
        return true;
      }
      if (IdentifierEquals(word, "TO")) {
        return false;
      }
      continue;
    }
    ++pos;
  }
  return false;
}

bool IsBeginStatement(std::string_view sql) {
  const std::string command = UppercaseCommand(sql);
  if (command == "BEGIN") {
    return true;
  }
  if (command != "START") {
    return false;
  }
  const std::string_view rest = pgwire::StripLeadingSqlTrivia(sql);
  const std::string_view kw = LeadingKeywordSpan(rest);
  if (kw.empty()) {
    return false;
  }
  return UppercaseCommand(rest.substr(
             static_cast<size_t>(kw.data() - rest.data()) + kw.size())) ==
         "TRANSACTION";
}

enum class TransactionAccessMode : uint8_t {
  kDefault,
  kReadOnly,
  kReadWrite,
};

std::vector<std::string> TokenizeSqlWords(std::string_view sql) {
  std::vector<std::string> words;
  for (size_t pos = 0; pos < sql.size();) {
    static_cast<void>(pgwire::SkipSqlTrivia(sql, &pos));
    if (pos >= sql.size()) {
      break;
    }
    const char c = sql[pos];
    if (c == ',' || c == '=' || c == ';') {
      ++pos;
      continue;
    }
    if (c == '\'') {
      ++pos;
      std::string lit;
      while (pos < sql.size()) {
        if (sql[pos] == '\'') {
          ++pos;
          if (pos < sql.size() && sql[pos] == '\'') {
            lit.push_back('\'');
            ++pos;
            continue;
          }
          break;
        }
        lit.push_back(AsciiToUpper(sql[pos++]));
      }
      words.push_back(std::move(lit));
      continue;
    }
    if (pgwire::IsSqlIdentChar(static_cast<unsigned char>(c))) {
      const size_t begin = pos;
      while (pos < sql.size() &&
             pgwire::IsSqlIdentChar(static_cast<unsigned char>(sql[pos]))) {
        ++pos;
      }
      words.push_back(AsciiToUpper(sql.substr(begin, pos - begin)));
      continue;
    }
    words.emplace_back(1, sql[pos++]);
  }
  return words;
}

struct ParsedTransactionModes {
  bool ok{true};
  bool unsupported{false};
  std::string unsupported_reason{};
  TransactionAccessMode mode{TransactionAccessMode::kDefault};
};

ParsedTransactionModes ParseTransactionModeKeywords(
    const std::vector<std::string>& words, size_t start_idx,
    bool require_at_least_one) {
  ParsedTransactionModes out;
  auto set_unsup = [&](std::string reason) {
    out.unsupported = true;
    if (out.unsupported_reason.empty()) {
      out.unsupported_reason = std::move(reason);
    }
  };
  if (require_at_least_one && start_idx >= words.size()) {
    out.ok = false;
    return out;
  }
  for (size_t i = start_idx; i < words.size();) {
    const auto rem = words.size() - i;
    if (words[i] == "READ" && rem >= 2 &&
        (words[i + 1] == "ONLY" || words[i + 1] == "WRITE")) {
      out.mode = words[i + 1] == "ONLY" ? TransactionAccessMode::kReadOnly
                                        : TransactionAccessMode::kReadWrite;
      i += 2;
    } else if (words[i] == "ISOLATION" && rem >= 3 && words[i + 1] == "LEVEL") {
      if (words[i + 2] == "SERIALIZABLE") {
        set_unsup(
            "ISOLATION LEVEL SERIALIZABLE is not supported (only REPEATABLE "
            "READ snapshot isolation is supported)");
        i += 3;
      } else if (rem >= 4 && words[i + 2] == "REPEATABLE" &&
                 words[i + 3] == "READ") {
        i += 4;
      } else if (rem >= 4 && words[i + 2] == "READ" &&
                 (words[i + 3] == "COMMITTED" ||
                  words[i + 3] == "UNCOMMITTED")) {
        set_unsup(
            "ISOLATION LEVEL READ " + words[i + 3] +
            " is not supported (only REPEATABLE READ snapshot isolation is "
            "supported)");
        i += 4;
      } else {
        out.ok = false;
        return out;
      }
    } else if (words[i] == "DEFERRABLE") {
      set_unsup("DEFERRABLE transaction mode is not supported");
      ++i;
    } else if (words[i] == "NOT" && rem >= 2 && words[i + 1] == "DEFERRABLE") {
      i += 2;
    } else {
      out.ok = false;
      return out;
    }
  }
  return out;
}

ParsedTransactionModes ParseBeginAccessMode(std::string_view sql) {
  const std::vector<std::string> words = TokenizeSqlWords(sql);
  if (words.empty()) {
    return {.ok = false, .mode = TransactionAccessMode::kDefault};
  }
  size_t start = 1;
  if (words[0] == "START") {
    if (words.size() < 2 || words[1] != "TRANSACTION") {
      return {.ok = false, .mode = TransactionAccessMode::kDefault};
    }
    start = 2;
  } else if (words[0] == "BEGIN") {
    if (words.size() >= 2 &&
        (words[1] == "WORK" || words[1] == "TRANSACTION")) {
      start = 2;
    }
  } else {
    return {.ok = false, .mode = TransactionAccessMode::kDefault};
  }
  return ParseTransactionModeKeywords(words, start, false);
}

struct SetTransactionModeResult {
  bool is_set_transaction{false};
  bool is_session_characteristics{false};
  bool syntax_error{false};
  bool unsupported{false};
  std::string unsupported_reason;
  TransactionAccessMode mode{TransactionAccessMode::kDefault};
};

SetTransactionModeResult ParseSetTransactionMode(std::string_view sql) {
  SetTransactionModeResult out;
  const std::vector<std::string> words = TokenizeSqlWords(sql);
  if (words.size() < 2 || words[0] != "SET") {
    return out;
  }
  auto apply_keywords = [&](size_t start_idx, bool session) {
    const ParsedTransactionModes parsed =
        ParseTransactionModeKeywords(words, start_idx, true);
    out.is_session_characteristics = session;
    out.is_set_transaction = !session;
    out.syntax_error = !parsed.ok;
    out.unsupported = parsed.ok && parsed.unsupported;
    out.unsupported_reason = parsed.unsupported_reason;
    out.mode = parsed.mode;
    return out;
  };
  if (words[1] == "TRANSACTION") {
    return apply_keywords(2, false);
  }
  if (words.size() >= 3 && words[1] == "LOCAL" && words[2] == "TRANSACTION") {
    return apply_keywords(3, false);
  }
  if (words.size() >= 5 && words[1] == "SESSION" &&
      words[2] == "CHARACTERISTICS" && words[3] == "AS" &&
      words[4] == "TRANSACTION") {
    return apply_keywords(5, true);
  }
  size_t idx = 1;
  const bool is_local = words[idx] == "LOCAL";
  if (words[idx] == "SESSION" || is_local) {
    ++idx;
  }
  if (idx < words.size() && words[idx] == "DEFAULT_TRANSACTION_READ_ONLY") {
    idx += (idx + 1 < words.size() && words[idx + 1] == "TO") ? 2 : 1;
    if (idx < words.size()) {
      const std::string& val = words[idx];
      if (val == "ON" || val == "TRUE" || val == "1") {
        out.is_set_transaction = is_local;
        out.is_session_characteristics = !is_local;
        out.mode = TransactionAccessMode::kReadOnly;
      } else if (val == "OFF" || val == "FALSE" || val == "0" ||
                 val == "DEFAULT") {
        out.is_set_transaction = is_local;
        out.is_session_characteristics = !is_local;
        out.mode = TransactionAccessMode::kReadWrite;
      }
    }
  }
  return out;
}

std::string CommandTag(StatementType type, int64_t affected_rows) {
  static constexpr std::array<std::pair<StatementType, std::string_view>, 18>
      kTags = {{
          {StatementType::kCreateTable, "CREATE TABLE"},
          {StatementType::kCreateIndex, "CREATE INDEX"},
          {StatementType::kDropIndex, "DROP INDEX"},
          {StatementType::kDropTable, "DROP TABLE"},
          {StatementType::kAlterTable, "ALTER TABLE"},
          {StatementType::kSelect, "SELECT "},
          {StatementType::kInsert, "INSERT 0 "},
          {StatementType::kUpdate, "UPDATE "},
          {StatementType::kDelete, "DELETE "},
          {StatementType::kMerge, "MERGE "},
          {StatementType::kAnalyze, "ANALYZE"},
          {StatementType::kCreateMaterializedView, "CREATE MATERIALIZED VIEW"},
          {StatementType::kDropMaterializedView, "DROP MATERIALIZED VIEW"},
          {StatementType::kRefreshMaterializedView,
           "REFRESH MATERIALIZED VIEW"},
          {StatementType::kCreateView, "CREATE VIEW"},
          {StatementType::kDropView, "DROP VIEW"},
          {StatementType::kCreateFunction, "CREATE FUNCTION"},
          {StatementType::kCreateConstant, "CREATE CONSTANT"},
      }};
  for (const auto& [t, prefix] : kTags) {
    if (t == type) {
      return prefix.ends_with(' ')
                 ? std::string(prefix) + std::to_string(affected_rows)
                 : std::string(prefix);
    }
  }
  return "OK";
}

}  // namespace

// Pins the thread-local UDF definition registry to one connection for the
// duration of a statement batch: CREATE [TEMP] FUNCTION registers under this
// id and call sites only resolve definitions of the same scope. Without this,
// two sessions sharing the event-loop thread would see each other's TEMP
// functions (and a new session's handshake would wipe a live one's).
class UdfScope {
 public:
  explicit UdfScope(uint64_t session_id) : previous_(UdfSessionScope()) {
    SetUdfSessionScope(session_id);
  }
  ~UdfScope() { SetUdfSessionScope(previous_); }
  UdfScope(const UdfScope&) = delete;
  UdfScope& operator=(const UdfScope&) = delete;
  UdfScope(UdfScope&&) = delete;
  UdfScope& operator=(UdfScope&&) = delete;

 private:
  uint64_t previous_;
};

Status DrainCommandResult(QueryResult& result, int64_t* affected_rows) {
  const int64_t count = result.AffectedRows();
  result.Drain();
  if (affected_rows != nullptr) {
    *affected_rows = count;
  }
  return result.GetStatus();
}

#ifdef TINYLAMB_HAS_OPENSSL
namespace {
struct SslCtxDeleter {
  void operator()(SSL_CTX* ctx) const noexcept {
    if (ctx != nullptr) {
      ::SSL_CTX_free(ctx);
    }
  }
};

struct SslDeleter {
  void operator()(SSL* ssl) const noexcept {
    if (ssl != nullptr) {
      ::SSL_free(ssl);
    }
  }
};

std::string OpenSslErrorString(int ssl_err) {
  const unsigned long err_code = ::ERR_get_error();
  if (err_code != 0UL) {
    std::array<char, 256> buf{};
    ::ERR_error_string_n(err_code, buf.data(), buf.size());
    while (::ERR_get_error() != 0UL) {
    }
    return {buf.data()};
  }
  if (ssl_err == SSL_ERROR_SYSCALL && errno != 0) {
    return ErrnoMessage("OpenSSL syscall");
  }
  return "OpenSSL error code " + std::to_string(ssl_err);
}
}  // namespace
#endif

// NOLINTNEXTLINE(clang-analyzer-optin.performance.Padding) logical order
class PostgresServer::Impl {
 public:
  Impl(std::string database_path, PostgresServerOptions options)
      : database_path_(cli::NormalizeDatabasePrefix(std::move(database_path))),
        options_(std::move(options)) {
    if (options_.max_connections >
        std::numeric_limits<size_t>::max() / kClientTxBufferFloorBytes) {
      startup_error_ = "max_connections exceeds the server buffer limit";
      worker_cnt_ = 0;
      return;
    }
    if (options_.read_worker_threads.has_value()) {
      worker_cnt_ = std::min(*options_.read_worker_threads, kMaxReadWorkers);
      if (*options_.read_worker_threads > kMaxReadWorkers) {
        LOG(WARN) << "read_worker_threads " << *options_.read_worker_threads
                  << " exceeds the server cap of " << kMaxReadWorkers
                  << "; using " << kMaxReadWorkers;
      }
    } else {
      worker_cnt_ = std::clamp<size_t>(ParallelWorkerCount(kMaxReadWorkers),
                                       size_t{1}, kMaxReadWorkers);
    }
    const size_t floor = options_.max_connections * kClientTxBufferFloorBytes;
    if (!ProcessMemoryBudget::Global().TryAddServerBufferFloorBytes(floor)) {
      startup_error_ = "combined server buffer floor exceeds the byte limit";
      worker_cnt_ = 0;
      return;
    }
    server_tx_floor_bytes_ = floor;
  }

  Impl(const Impl&) = delete;
  Impl& operator=(const Impl&) = delete;
  Impl(Impl&&) = delete;
  Impl& operator=(Impl&&) = delete;

  ~Impl() {
    StopReadWorkers();
    for (auto& [fd, client] : clients_) {
      CleanupActiveStream(client);
      AbortTx(client);
#ifdef TINYLAMB_HAS_OPENSSL
      client.ssl.reset();
#endif
      platform::CloseSocket(fd);
    }
    if (platform::IsValidSocketFd(listener_fd_)) {
      platform::CloseSocket(listener_fd_);
    }
    waker_.Close();
    poller_.Close();
    if (reserve_fd_ >= 0) {
      platform::CloseFile(reserve_fd_);
    }
    ProcessMemoryBudget::Global().SubServerBufferFloorBytes(
        server_tx_floor_bytes_);
  }

  bool Listen(std::string* error) {
    if (platform::IsValidSocketFd(listener_fd_)) {
      return true;
    }
    stopping_.store(false, kMoRel);
    if (!startup_error_.empty()) {
      *error = startup_error_;
      return false;
    }
    platform::EnsureSocketSubsystemInitialized();
    addrinfo hints{};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_PASSIVE;
    addrinfo* addresses = nullptr;
    const std::string port = std::to_string(options_.port);
    if (const int rc = getaddrinfo(options_.listen_address.c_str(),
                                   port.c_str(), &hints, &addresses);
        rc != 0) {
      *error = std::string("getaddrinfo: ") + gai_strerror(rc);
      return false;
    }
    ScopeExit free_addrs([&] { freeaddrinfo(addresses); });
    std::string cert = options_.tls_cert_path, key = options_.tls_key_path;
    auto fill_env = [](const char* name, std::string* dst) {
      if (dst->empty()) {
        if (const char* v = ::tinylamb::platform::GetEnv(name);
            v != nullptr && v[0] != '\0') {
          *dst = v;
        }
      }
    };
    fill_env("TINYLAMB_SSL_CERT_FILE", &cert);
    fill_env("TINYLAMB_SSL_KEY_FILE", &key);
    if (cert.empty() != key.empty()) {
      *error = "both tls_cert_path and tls_key_path must be specified for TLS";
      return false;
    }
    const bool has_tls = !cert.empty();
    const bool is_loopback = IsLoopbackListenAddress(options_.listen_address);
    auto check_remote = [&](bool configured, bool allowed,
                            std::string_view err_msg,
                            std::string_view warn_msg) -> bool {
      if (is_loopback || configured) {
        return true;
      }
      if (!allowed) {
        *error = std::string(err_msg);
        return false;
      }
      LOG(WARN) << warn_msg;
      return true;
    };
    if (!check_remote(
            !options_.password.empty(), options_.allow_unauthenticated_remote,
            "refusing to listen on non-loopback address without "
            "authentication (set TINYLAMB_SERVER_PASSWORD or pass "
            "--allow-unauthenticated-remote)",
            "tinylamb is listening beyond loopback without authentication "
            "(--allow-unauthenticated-remote); every connecting user is "
            "trusted.") ||
        !check_remote(has_tls, options_.allow_insecure_remote,
                      "refusing to listen on non-loopback address without TLS "
                      "(set TINYLAMB_SSL_CERT_FILE / TINYLAMB_SSL_KEY_FILE or "
                      "pass --allow-insecure-remote)",
                      "tinylamb is listening beyond loopback without TLS "
                      "(--allow-insecure-remote); wire traffic is "
                      "unencrypted.") ||
        (has_tls && !InitSslContext(cert, key, error))) {
      return false;
    }
    for (addrinfo* a = addresses; a != nullptr; a = a->ai_next) {
      const platform::SocketFd cand =
          platform::OpenSocket(a->ai_family, a->ai_socktype, a->ai_protocol,
                               {.nonblocking = true, .close_on_exec = true});
      if (!platform::IsValidSocketFd(cand)) {
        continue;
      }
      if (platform::SetSocketOptInt(cand, SOL_SOCKET, SO_REUSEADDR, 1) != 0) {
        LOG(WARN) << ErrnoMessage("setsockopt(SO_REUSEADDR)");
      }
      if (bind(cand, a->ai_addr, a->ai_addrlen) == 0 &&
          listen(cand, options_.backlog) == 0) {
        listener_fd_ = cand;
        break;
      }
      platform::CloseSocket(cand);
    }
    if (!platform::IsValidSocketFd(listener_fd_)) {
      *error = ErrnoMessage("could not bind PostgreSQL listener");
      return false;
    }
    ScopeExit listener_cleanup([&] {
      static_cast<void>(poller_.Remove(listener_fd_));
      waker_.Close();
      poller_.Close();
      waker_registered_ = false;
      platform::CloseSocket(listener_fd_);
      listener_fd_ = platform::kInvalidSocketFd;
    });
    sockaddr_storage bound{};
    socklen_t bound_size = sizeof(bound);
    if (getsockname(listener_fd_, reinterpret_cast<sockaddr*>(&bound),
                    &bound_size) != 0) {
      *error = ErrnoMessage("getsockname");
      return false;
    }
    bound_port_ =
        ntohs(bound.ss_family == AF_INET
                  ? reinterpret_cast<sockaddr_in*>(&bound)->sin_port
                  : reinterpret_cast<sockaddr_in6*>(&bound)->sin6_port);
    if (!poller_.Open()) {
      *error = ErrnoMessage("event poller");
      return false;
    }
    if (!waker_.Open()) {
      *error = ErrnoMessage("event loop waker");
      return false;
    }
    if (!AddPollFd(listener_fd_, platform::kPollReadable, error) ||
        (!waker_registered_ &&
         !AddPollFd(waker_.ReadFd(), platform::kPollReadable, error))) {
      return false;
    }
    waker_registered_ = true;
    waker_.Drain();
    if (!database_) {
      RecoveryManager::SetTornTailTruncationAllowed(options_.force_recovery);
      auto created = Database::Create(database_path_, 1, true);
      if (!created.HasValue()) {
        *error = "failed to open database " + database_path_ + ": " +
                 ToString(created.GetStatus());
        return false;
      }
      database_ = created.MoveValue();
      metrics_enabled_ =
          ::tinylamb::platform::EnvTruthy("TINYLAMB_SERVER_METRICS");
      database_->SetTransactionMetricsEnabled(metrics_enabled_);
      if (worker_cnt_ >= 2) {
        database_->SetDeadlockPolicy(Database::DeadlockPolicy::kDeadlockDetect);
        if (options_.write_intent_wait_limit.has_value()) {
          database_->SetWriteIntentWaitLimit(*options_.write_intent_wait_limit);
        }
        database_->SetMaxConcurrentIntentWaiters(
            std::max<size_t>(1, worker_cnt_ - 2));
      } else {
        database_->SetDeadlockPolicy(Database::DeadlockPolicy::kNoWait);
      }
    }
#ifdef TINYLAMB_OS_POSIX
    if (reserve_fd_ < 0) {
      reserve_fd_ = platform::OpenFile("/dev/null", {});
    }
#endif
    listener_cleanup.Release();
    StartReadWorkers();
    return true;
  }

  int Run(std::string* error) {
    if (!platform::IsValidSocketFd(listener_fd_) && !Listen(error)) {
      return 1;
    }
    ScopedIoCpuAffinity affinity;
    io_cpu_ = affinity.Cpu();
    std::array<platform::PollResult, 64> events{};
    auto listener_retry_at = std::chrono::steady_clock::now();
    int poll_wait_ms = kIdleSweepIntervalMs;
    if (options_.authentication_timeout > std::chrono::milliseconds::zero()) {
      poll_wait_ms = static_cast<int>(std::min<int64_t>(
          poll_wait_ms,
          std::max<int64_t>(10, options_.authentication_timeout.count() / 2)));
    }
    auto run_io = [&](auto&& fn) -> bool {
      try {
        return fn();
      } catch (const std::bad_alloc&) {
        return false;
      }
    };
    while (!stopping_.load(kMoAcq)) {
      affinity.RestoreIoAffinityIfDeferred();
      const int count = poller_.Wait(events, poll_wait_ms);
      if (count < 0) {
        if (errno == EINTR) {
          continue;
        }
        *error = ErrnoMessage("event poller wait");
        RequestStop();
        StopReadWorkers();
        return 1;
      }
      for (int i = 0; i < count; ++i) {
        if (events[static_cast<size_t>(i)].fd == waker_.ReadFd()) {
          waker_.Drain();
          ProcessReadCompletions();
          break;
        }
      }
      for (int i = 0; i < count; ++i) {
        const platform::SocketFd fd = events[static_cast<size_t>(i)].fd;
        const uint32_t flags = events[static_cast<size_t>(i)].events;
        if (fd == listener_fd_) {
          AcceptClients();
          continue;
        }
        const auto cit =
            fd == waker_.ReadFd() ? clients_.end() : clients_.find(fd);
        if (cit == clients_.end()) {
          continue;
        }
        bool alive = true;
        Client& c = cit->second;
        if (c.tls_hs) {
          if ((flags & (platform::kPollReadable | platform::kPollWritable |
                        platform::kPollPeerClosed)) != 0U) {
            if (!TryAdvanceTlsHandshake(c)) {
              alive = false;
            } else if (c.tls_hs) {
              UpdateClientInterest(c);
            } else {
              alive = run_io([&] { return ReadClient(fd); });
            }
          }
        } else {
          const bool tls_rw = c.tls_rw;
          const bool tls_wr = c.tls_wr;
          if ((flags & platform::kPollReadable) != 0U ||
              ((flags & platform::kPollPeerClosed) != 0U && !c.in_flight) ||
              ((flags & platform::kPollWritable) != 0U && tls_rw)) {
            alive = run_io([&] { return ReadClient(fd); });
          }
          if (alive && clients_.contains(fd) &&
              ((flags & platform::kPollWritable) != 0U ||
               ((flags & platform::kPollReadable) != 0U && tls_wr))) {
            alive = run_io([&] { return WriteClient(fd); });
          }
        }
        if ((flags & platform::kPollError) != 0U) {
          alive = false;
        }
        if ((flags & platform::kPollHangup) != 0U) {
          if (alive && clients_.contains(fd)) {
            static_cast<void>(run_io([&] { return WriteClient(fd); }));
          }
          alive = false;
        }
        if (!alive) {
          CloseClient(fd);
        }
      }
      SweepIdleClients();
      if (count == 0) {
        MaybeScheduleIdleAutoAnalyze();
      }
      if (listener_shed_due_to_fd_pressure_) {
        if (const auto now = std::chrono::steady_clock::now();
            now >= listener_retry_at) {
          listener_retry_at =
              now + std::chrono::milliseconds(kIdleSweepIntervalMs);
          AcceptClients();
        }
      }
      EmitMetrics();
    }
    StopReadWorkers();
    return 0;
  }

  void EmitMetrics() {
    if (!metrics_enabled_) {
      return;
    }
    const auto now = std::chrono::steady_clock::now();
    if (now - last_metrics_ < std::chrono::seconds(1)) {
      return;
    }
    last_metrics_ = now;
    const auto stats = database_->TransactionStats();
    const auto rx = [](const auto& a) { return a.load(kMoRlx); };
    const auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                        now.time_since_epoch())
                        .count();
    std::ostringstream line;
    line << "TINYLAMB_METRICS {\"time_ns\":" << ns << ",\"fixed_size_wal\":"
         << (database_->FixedSizeWal() ? "true" : "false")
         << ",\"io_cpu\":" << io_cpu_ << ",\"tasks\":" << rx(executed_tasks_)
         << ",\"queue_ns\":" << rx(queue_ns_)
         << ",\"execution_ns\":" << rx(execution_ns_)
         << ",\"completion_ns\":" << rx(completion_ns_)
         << ",\"direct_replies\":" << rx(direct_cnt_)
         << ",\"durability_commands\":" << rx(durability_commands_)
         << ",\"durability_wait_ns\":" << rx(durability_wait_ns_)
         << ",\"durability_batches\":" << rx(durability_batches_)
         << ",\"commit_driven_wal_sync\":" << (rx(defer_on_) ? "true" : "false")
         << ",\"pending_tasks\":" << rx(pending_)
         << ",\"wal_wait_count\":" << stats.wal_wait_count
         << ",\"wal_wait_ns\":" << stats.wal_wait_ns
         << ",\"wal_sync_count\":" << stats.wal_sync_count
         << ",\"wal_sync_ns\":" << stats.wal_sync_ns
         << ",\"wal_buffered_bytes\":" << stats.wal_buffered_bytes
         << ",\"wal_durable_bytes\":" << stats.wal_durable_bytes
         << ",\"active_transactions\":" << stats.active_transactions
         << ",\"version_chains\":" << stats.version_chains
         << ",\"oldest_snapshot_ts\":" << stats.oldest_snapshot_ts
         << ",\"current_commit_ts\":" << stats.current_commit_ts << "}";
    std::cerr << line.str() << '\n';
  }

  void RequestStop() {
    {
      std::scoped_lock lock(read_completion_mutex_);
      stopping_.store(true, kMoRel);
    }
    waker_.Wake();
  }

  void RequestStopFromSignal() noexcept {
    // Must remain async-signal-safe (invoked from SIGINT/SIGTERM handler):
    // only an atomic store and non-blocking waker write, no mutex lock.
    stopping_.store(true, kMoRel);
    waker_.Wake();
  }

  uint16_t BoundPort() const { return bound_port_; }
  size_t ReadWorkerCount() const { return worker_cnt_; }
  uint64_t CachedLiteralReplyCount() const { return cached_cnt_.load(kMoRlx); }
  uint64_t DirectReplyCount() const { return direct_cnt_.load(kMoRlx); }
  size_t PeakConcurrentReadQueries() const {
    return peak_concurrent_reads_.load(kMoAcq);
  }

 private:
  // Unpredictable BackendKeyData secret matched by incoming CancelRequest
  // startup packets so the key cannot be guessed from the fd alone. Draws
  // directly from the OS CSPRNG (`SRV-05`) rather than std::mt19937_64.
  static std::optional<uint32_t> NextSecret() noexcept {
    uint32_t secret = 0;
    if (!FillCsprngBytes(reinterpret_cast<uint8_t*>(&secret), sizeof(secret))) {
      return std::nullopt;
    }
    return secret;
  }

  struct ReplySocket {
    explicit ReplySocket(platform::SocketFd socket) : fd(socket) {}
    ReplySocket(const ReplySocket&) = delete;
    ReplySocket& operator=(const ReplySocket&) = delete;
    ReplySocket(ReplySocket&&) = delete;
    ReplySocket& operator=(ReplySocket&&) = delete;
    ~ReplySocket() { Close(); }
    void Close() {
      std::scoped_lock lock(mutex);
      closed = true;
      if (platform::IsValidSocketFd(fd)) {
        platform::CloseSocket(fd);
      }
      fd = platform::kInvalidSocketFd;
    }
    void Cancel(std::string_view fatal = {}) {
      cancel_in_flight.store(true, kMoRel);
      std::scoped_lock lock(mutex);
      if (active_txn != nullptr) {
        active_txn->Cancel();
      }
      if (!fatal.empty() && !tls_enabled.load(kMoAcq) &&
          platform::IsValidSocketFd(fd)) {
        static_cast<void>(platform::SendNoSignal(fd, fatal.data(), fatal.size(),
                                                 MSG_DONTWAIT));
      }
    }
    void CancelAndSendFatal(std::string_view fatal) { Cancel(fatal); }
    void MarkTlsEnabled() noexcept { tls_enabled.store(true, kMoRel); }
    [[nodiscard]] bool IsCancelled() const noexcept {
      return cancel_in_flight.load(kMoAcq);
    }
    void SetActiveTransaction(Transaction* txn) {
      std::scoped_lock lock(mutex);
      active_txn = txn;
      if (txn != nullptr && IsCancelled()) {
        txn->Cancel();
      }
    }
    ssize_t Send(std::string_view response, int* failure,
                 const std::atomic<bool>* stopping = nullptr) {
      if (tls_enabled.load(kMoAcq)) {
        *failure = EAGAIN;
        return -1;
      }
      std::scoped_lock lock(mutex);
      if (closed || (stopping != nullptr && stopping->load(kMoAcq)) ||
          IsCancelled()) {
        *failure = EAGAIN;
        return -1;
      }
      if (!platform::IsValidSocketFd(fd)) {
        *failure = EBADF;
        return -1;
      }
      ssize_t sent = 0;
      do {
        sent = platform::SendNoSignal(fd, response.data(), response.size(),
                                      MSG_DONTWAIT);
      } while (sent < 0 && errno == EINTR);
      *failure = sent < 0 ? errno : 0;
      return sent;
    }
    std::mutex mutex;
    platform::SocketFd fd;
    bool closed{false};
    std::atomic<bool> tls_enabled{false};
    std::atomic<bool> cancel_in_flight{false};
    Transaction* active_txn{nullptr};
  };

  struct ActiveTxGuard {
    ActiveTxGuard(ReplySocket* socket, Transaction* txn) : socket_(socket) {
      if (socket_ != nullptr) {
        socket_->SetActiveTransaction(txn);
      }
    }
    ActiveTxGuard(const ActiveTxGuard&) = delete;
    ActiveTxGuard& operator=(const ActiveTxGuard&) = delete;
    ActiveTxGuard(ActiveTxGuard&&) = delete;
    ActiveTxGuard& operator=(ActiveTxGuard&&) = delete;
    ~ActiveTxGuard() { Reset(); }
    void Reset() {
      if (socket_ != nullptr) {
        socket_->SetActiveTransaction(nullptr);
        socket_ = nullptr;
      }
    }
    ReplySocket* socket_{nullptr};
  };

  struct SelectStream {
    SelectStream() = default;
    SelectStream(const SelectStream&) = delete;
    SelectStream& operator=(const SelectStream&) = delete;
    SelectStream(SelectStream&&) = delete;
    SelectStream& operator=(SelectStream&&) = delete;
    struct SuspendedPortalChunk {
      DataChunk chunk;
      size_t reserved_bytes{0};
    };

    void ReleaseSuspendedBytes(size_t bytes) noexcept {
      if (bytes == 0) {
        return;
      }
      buf_charge.Release(bytes);
      if (cli_susp_bytes != nullptr) {
        size_t cur = cli_susp_bytes->load(kMoAcq);
        while (!cli_susp_bytes->compare_exchange_weak(
            cur, cur >= bytes ? cur - bytes : 0, kMoRel, kMoAcq)) {
        }
      }
    }

    ~SelectStream() {
      size_t total = chunk_resv;
      chunk_resv = 0;
      for (const SuspendedPortalChunk& entry : buf_chunks) {
        total += entry.reserved_bytes;
      }
      buf_chunks.clear();
      ReleaseSuspendedBytes(total);
      buf_charge.ReleaseAll();
      result.reset();
      for (auto* tp : {&owned_txn, &implicit_txn}) {
        if (*tp && !(*tp)->IsFinished()) {
          try {
            if (const Status st = (*tp)->Abort(); st != Status::kSuccess) {
              LOG(WARN) << "transaction rollback failed: " << StatusMessage(st)
                        << " during stream teardown";
            }
          } catch (...) {
            LOG(WARN) << "transaction rollback threw during stream teardown";
          }
        }
      }
    }
    // Declared BEFORE `result` so executor shuts down before
    // TransactionContext.
    std::unique_ptr<TxCtx> owned_txn;
    std::unique_ptr<TxCtx> implicit_txn;
    std::unique_ptr<QueryResult> result;
    std::deque<SuspendedPortalChunk> buf_chunks;
    ProcessMemoryCharge buf_charge{MemoryPoolKind::kTx};
    std::shared_ptr<std::atomic<size_t>> cli_susp_bytes;
    size_t chunk_resv{0};
    bool buf_done{false};
    Status buf_err{Status::kSuccess};
    DataChunk chunk;
    size_t chunk_off{0};
    size_t chunk_cnt{0};
    std::vector<std::string> column_names;
    std::vector<ValueType> column_types;
    std::vector<Column> columns;
    std::vector<uint32_t> select_param_oids;
    std::vector<pgwire::ColumnDescription> col_descs;
    std::vector<uint16_t> result_formats;
    size_t row_count{0};
    bool header_sent{false};
    bool emit_desc{true};
    bool emit_rfq{true};
    bool eof_sent{false};
    bool in_client_txn{false};
    bool in_blk{false};
    std::shared_ptr<const std::vector<pgwire::SqlStatement>> statements;
    size_t next_idx{0};
    lsn_t dur_lsn{0};
    bool can_defer{false};
    std::string pending_wire;
    bool pending_eof{false};
  };

  struct SqlTextHash {
    using is_transparent = void;
    size_t operator()(std::string_view text) const noexcept {
      return std::hash<std::string_view>{}(text);
    }
  };

  struct Client {
    struct CachedDescribeState {
      uint64_t schema_epoch{0};
      bool is_select{false};
      std::vector<pgwire::ColumnDescription> columns;
      std::vector<ValueType> result_column_types;
    };
    struct PreparedStatementState {
      std::string query;
      std::vector<uint32_t> param_types;
      std::optional<std::vector<ValueType>> result_column_types;
      std::optional<uint64_t> result_column_types_epoch;
      std::optional<CachedDescribeState> cached_describe;
    };
    struct PortalState {
      std::string statement_name;
      std::string query;
      std::vector<Value> bound_params;
      bool has_bound_params{false};
      std::vector<uint16_t> result_formats;
      std::optional<std::vector<ValueType>> result_column_types;
      std::optional<uint64_t> result_column_types_epoch;
      std::vector<uint32_t> select_param_oids;
      bool source_has_params{false};
      bool described{false};
      bool is_select{false};
      bool completed{false};
      bool completed_empty_query{false};
      bool cancelled{false};
      std::string completed_tag;
      std::unique_ptr<SelectStream> stream;
    };

    Client(platform::SocketFd socket, uint64_t identifier, uint32_t secret_key,
           bool create_plan_cache = true)
        : id(identifier),
          plan_cache(create_plan_cache
                         ? std::make_unique<PreparedPlanSessionCache>()
                         : nullptr),
          reply_socket(create_plan_cache ? std::make_shared<ReplySocket>(socket)
                                         : nullptr),
          fd(socket),
          secret(secret_key) {}

    uint64_t id;
    size_t out_off{0};
    std::unique_ptr<TxCtx> transaction;
    std::unique_ptr<PreparedPlanSessionCache> plan_cache;
    std::unique_ptr<Client> worker_shell;
    std::chrono::steady_clock::time_point connected_at{
        std::chrono::steady_clock::now()};
    std::chrono::steady_clock::time_point last_activity{connected_at};
    lsn_t dur_lsn{0};
    std::unique_ptr<SelectStream> cur_stream;
    std::shared_ptr<std::atomic<size_t>> portal_bytes{
        std::make_shared<std::atomic<size_t>>(0)};
    size_t lit_bytes{0};
    std::unique_ptr<TxCtx> ext_txn;
    std::shared_ptr<ReplySocket> reply_socket{};
    std::string input;
    std::string output;
    std::string user;
    std::string database;
    std::string peer_addr;
    std::string application_name;
    std::unordered_map<std::string, std::string, SqlTextHash, std::equal_to<>>
        lit_cache;
    std::optional<std::pair<std::string, std::string>> pending_ext_lit;
    std::unordered_map<std::string, PreparedStatementState> prepared_statements;
    std::unordered_map<std::string, PortalState> portals;
    platform::SocketFd fd;
    uint32_t secret;
    enum class AuthStage : uint8_t {
      kNone = 0,
      kCleartextPassword,
      kScramInitial,
      kScramFinal,
    };
    uint32_t reg_ev{platform::kPollReadable | platform::kPollPeerClosed};
    AuthStage auth_stage{AuthStage::kNone};
    std::unique_ptr<pgwire::ScramSha256Session> scram;
#ifdef TINYLAMB_HAS_OPENSSL
    std::unique_ptr<SSL, SslDeleter> ssl;
#endif
    bool tls_up{false};
    bool tls_hs{false};
    bool tls_active{false};
    bool tls_want_read{false};
    bool tls_want_write{false};
    bool tls_rw{false};
    bool tls_wr{false};
    bool ready{false};
    bool closing{false};
    bool cancel_requested{false};
    bool blk_ddl{false};
    bool peer_eof_seen{false};
    char tx_st{'I'};
    bool sess_ro{false};
    bool tx_ro{false};
    bool tx_snap{false};
    bool in_flight{false};
    bool has_temp{false};
    size_t ext_queued{0};
    bool overflow = false;
    bool fatal_sent = false;
    bool can_defer{false};
    bool did_commit{false};
    bool ext_ddl{false};
    bool ext_failed{false};
  };

  struct ExtendedFrame {
    char type{'\0'};
    std::string payload;
  };

  enum class TaskKind : uint8_t {
    kSimpleRead,
    kSimpleSession,
    kExtendedBatch,
    kPumpStream,
    kSessionCleanup,
    kAutoAnalyze,
  };

  struct ReadTask {
    TaskKind kind{TaskKind::kSimpleRead};
    platform::SocketFd client_fd{platform::kInvalidSocketFd};
    uint64_t client_id{};
    std::vector<pgwire::SqlStatement> statements;
    std::vector<ExtendedFrame> extended_frames;
    std::unique_ptr<Client> session;
    std::unique_ptr<SelectStream> pump_stream;
    decltype(Client::portals) p_portals;
    std::unique_ptr<TxCtx> p_cli_txn;
    std::unique_ptr<TxCtx> p_ext_txn;
    std::unique_ptr<PreparedPlanSessionCache> plan_cache{};
    std::chrono::steady_clock::time_point enqueued_at{
        std::chrono::steady_clock::now()};
    bool counts_as_read_query{false};
    bool potential_commit{false};
    std::shared_ptr<ReplySocket> reply_socket{};
    std::shared_ptr<ReplySocket> cancel_socket{};
  };

  struct DurabilityWait {
    bool active{false};
    lsn_t target{0};
    Status status{Status::kSuccess};
    bool in_client_txn{false};
    bool emit_rfq{true};
    bool read_only_error{false};
    bool abort_open_txn_on_fail{false};
    bool prior_failed{false};
    bool suspend_portal{false};
    std::string portal_name;
    std::unique_ptr<TxCtx> client_txn;
  };

  struct WorkComp {
    TaskKind kind{TaskKind::kSimpleRead};
    platform::SocketFd client_fd{platform::kInvalidSocketFd};
    uint64_t client_id{0};
    std::string response;
    std::string unconsumed_input;
    std::unique_ptr<Client> session;
    std::string literal_constant_sql;
    std::unique_ptr<PreparedPlanSessionCache> plan_cache{};
    std::chrono::steady_clock::time_point ready_at{
        std::chrono::steady_clock::now()};
    std::shared_ptr<ReplySocket> reply_socket{};
    bool reply_send_failed{false};
    bool partial_direct_sent{false};
    bool quiescent_published{false};
    bool extended_ended_with_sync{false};
    bool worker_cancelled{false};
    lsn_t dur_lsn{0};
    std::unique_ptr<SelectStream> cur_stream;
    decltype(Client::portals) p_portals;
    std::unique_ptr<TxCtx> p_cli_txn{};
    std::unique_ptr<TxCtx> p_ext_txn{};
    bool pump_eof{false};
    Status pump_status{Status::kSuccess};
    bool pump_durability_failed{false};
    DurabilityWait dur;
    bool committed{false};
  };

  bool AddPollFd(platform::SocketFd fd, uint32_t interest,
                 std::string* error) const {
    if (!poller_.Add(fd, interest)) {
      *error = ErrnoMessage("event poller add");
      return false;
    }
    return true;
  }

  bool InitSslContext(const std::string& cert, const std::string& key,
                      std::string* error) {
#ifdef TINYLAMB_HAS_OPENSSL
    auto fail_ssl = [&](const std::string& prefix) {
      *error = prefix + ": " + OpenSslErrorString(SSL_ERROR_SSL);
      return false;
    };
    ::OPENSSL_init_ssl(0, nullptr);
    std::unique_ptr<SSL_CTX, SslCtxDeleter> ctx(
        ::SSL_CTX_new(::TLS_server_method()));
    if (!ctx) {
      return fail_ssl("SSL_CTX_new failed");
    }
    if (::SSL_CTX_set_min_proto_version(ctx.get(), TLS1_2_VERSION) != 1) {
      return fail_ssl("SSL_CTX_set_min_proto_version failed");
    }
    ::SSL_CTX_set_options(ctx.get(), SSL_OP_NO_COMPRESSION);
    ::SSL_CTX_set_mode(ctx.get(), SSL_MODE_ENABLE_PARTIAL_WRITE |
                                      SSL_MODE_ACCEPT_MOVING_WRITE_BUFFER);
    if (::SSL_CTX_use_certificate_chain_file(ctx.get(), cert.c_str()) != 1) {
      return fail_ssl("failed to load TLS certificate chain from " + cert);
    }
    if (::SSL_CTX_use_PrivateKey_file(ctx.get(), key.c_str(),
                                      SSL_FILETYPE_PEM) != 1) {
      return fail_ssl("failed to load TLS private key from " + key);
    }
    if (::SSL_CTX_check_private_key(ctx.get()) != 1) {
      return fail_ssl("TLS certificate and private key do not match");
    }
    ssl_ctx_ = std::move(ctx);
    return true;
#else
    (void)cert;
    (void)key;
    *error =
        "TLS certificate configured, but tinylamb was built without OpenSSL "
        "support (rebuild with TINYLAMB_HAS_OPENSSL)";
    return false;
#endif
  }

  static void RefuseAndClose(platform::SocketFd fd, std::string_view msg,
                             std::string_view sqlstate) {
    SendBestEffortFatal(fd, msg, sqlstate);
    platform::CloseSocket(fd);
  }

  void AcceptClients() {
#ifdef TINYLAMB_OS_POSIX
    if (listener_shed_due_to_fd_pressure_) {
      reserve_fd_ = platform::OpenFile("/dev/null", {});
      if (reserve_fd_ < 0) {
        return;
      }
      std::string error;
      if (!AddPollFd(listener_fd_, platform::kPollReadable, &error)) {
        LOG(WARN) << error;
        platform::CloseFile(reserve_fd_);
        reserve_fd_ = -1;
        return;
      }
      listener_shed_due_to_fd_pressure_ = false;
    }
#endif
    while (true) {
      const platform::SocketFd fd = platform::AcceptSocket(
          listener_fd_, {.nonblocking = true, .close_on_exec = true});
      if (!platform::IsValidSocketFd(fd)) {
#ifdef TINYLAMB_OS_POSIX
        if ((errno == EMFILE || errno == ENFILE) && reserve_fd_ >= 0) {
          const std::string reason = ErrnoMessage("accept");
          platform::CloseFile(reserve_fd_);
          reserve_fd_ = -1;
          if (const auto shed = platform::AcceptSocket(
                  listener_fd_, {.nonblocking = true, .close_on_exec = true});
              platform::IsValidSocketFd(shed)) {
            RefuseAndClose(shed, "too many connections", "53300");
          }
          ++fd_pressure_sheds_since_warn_;
          if (const auto warn_now = std::chrono::steady_clock::now();
              warn_now - last_fd_pressure_warn_ >= std::chrono::seconds(60)) {
            last_fd_pressure_warn_ = warn_now;
            LOG(WARN) << "descriptor limit hit (" << reason
                      << "); shed one pending connection ("
                      << fd_pressure_sheds_since_warn_
                      << " sheds since previous notice)";
            fd_pressure_sheds_since_warn_ = 0;
          }
          reserve_fd_ = platform::OpenFile("/dev/null", {});
          if (reserve_fd_ < 0) {
            if (!poller_.Remove(listener_fd_)) {
              LOG(WARN) << ErrnoMessage(
                  "poller.Remove(listener) on descriptor pressure");
            }
            listener_shed_due_to_fd_pressure_ = true;
          }
        } else
#endif
            if (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) {
          LOG(WARN) << ErrnoMessage("accept");
        }
        return;
      }
      if (platform::SetSocketOptInt(fd, IPPROTO_TCP, TCP_NODELAY, 1) != 0) {
        LOG(WARN) << ErrnoMessage("setsockopt(TCP_NODELAY)");
      }
      if (clients_.size() >= options_.max_connections) {
        RefuseAndClose(fd, "too many connections", "53300");
        continue;
      }
      std::optional<uint32_t> secret;
      for (int attempt = 0; attempt < 16 && !secret.has_value(); ++attempt) {
        if (const auto cand = NextSecret();
            cand.has_value() && !secret_to_fd_.contains(*cand)) {
          secret = cand;
        }
      }
      if (!secret.has_value()) {
        LOG(WARN) << "failed to generate cancel key secret from OS CSPRNG";
        RefuseAndClose(fd, "entropy source unavailable", "53000");
        continue;
      }
      try {
        if (auto [it, inserted] =
                clients_.try_emplace(fd, fd, next_client_id_++, *secret);
            inserted) {
          it->second.peer_addr = PeerIpKey(fd);
          secret_to_fd_[*secret] = fd;
        }
      } catch (const std::exception& error) {
        LOG(WARN) << "failed to register connection: " << error.what();
        platform::CloseSocket(fd);
        continue;
      }
      std::string error;
      if (!AddPollFd(fd, platform::kPollReadable | platform::kPollPeerClosed,
                     &error)) {
        LOG(WARN) << error;
        CloseClient(fd);
      }
    }
  }

  static void SendBestEffortFatal(platform::SocketFd fd,
                                  std::string_view message,
                                  std::string_view sqlstate) {
    const std::string fatal = pgwire::ErrorResponse(message, sqlstate, "FATAL");
    static_cast<void>(platform::SendNoSignal(fd, fatal.data(), fatal.size()));
  }

  static void SendBestEffortFatalToClient(Client& client,
                                          std::string_view message,
                                          std::string_view sqlstate) {
    if (!client.tls_active) {
      if (!client.tls_up) {
        SendBestEffortFatal(client.fd, message, sqlstate);
      }
      return;
    }
#ifdef TINYLAMB_HAS_OPENSSL
    if (client.ssl != nullptr && !client.tls_hs) {
      const std::string fatal =
          pgwire::ErrorResponse(message, sqlstate, "FATAL");
      ::ERR_clear_error();
      static_cast<void>(::SSL_write(client.ssl.get(), fatal.data(),
                                    static_cast<int>(fatal.size())));
    }
#endif
  }

  bool HasTlsConfigured() const noexcept {
#ifdef TINYLAMB_HAS_OPENSSL
    return ssl_ctx_ != nullptr;
#else
    return false;
#endif
  }

  static bool TryAdvanceTlsHandshake(Client& client) {
#ifdef TINYLAMB_HAS_OPENSSL
    if (client.ssl == nullptr) {
      return false;
    }
    ::ERR_clear_error();
    const int rc = ::SSL_accept(client.ssl.get());
    if (rc == 1) {
      client.tls_hs = false;
      client.tls_want_read = false;
      client.tls_want_write = false;
      return true;
    }
    const int err = ::SSL_get_error(client.ssl.get(), rc);
    if (err == SSL_ERROR_WANT_READ || err == SSL_ERROR_WANT_WRITE) {
      client.tls_want_read = (err == SSL_ERROR_WANT_READ);
      client.tls_want_write = (err == SSL_ERROR_WANT_WRITE);
      return true;
    }
    LOG(WARN) << "TLS handshake failed: " << OpenSslErrorString(err);
    return false;
#else
    (void)client;
    return false;
#endif
  }

  static ValueType TypeTagToValueType(TypeTag tag) {
    switch (tag) {
      case TypeTag::kInteger:
      case TypeTag::kBigInt:
        return ValueType::kInt64;
      case TypeTag::kDouble:
        return ValueType::kDouble;
      case TypeTag::kVarChar:
        return ValueType::kVarChar;
      case TypeTag::kDate:
        return ValueType::kDate;
      case TypeTag::kTimestamp:
        return ValueType::kTimestamp;
      case TypeTag::kDatetime:
        return ValueType::kDatetime;
      case TypeTag::kTime:
        return ValueType::kTime;
      case TypeTag::kInterval:
        return ValueType::kInterval;
      case TypeTag::kBytes:
        return ValueType::kBytes;
      case TypeTag::kArray:
        return ValueType::kArray;
      default:
        return ValueType::kNull;
    }
  }

  std::optional<std::vector<Column>> FetchTableSchemaColumns(
      TxCtx& ctx, std::string_view table_name) const {
    if (table_name.empty() || table_name.find('`') != std::string_view::npos) {
      return std::nullopt;
    }
    SqlEngine engine(*database_);
    engine.SetCapturePipelineExplain(false);
    auto res = ExecuteServerSql(
        engine, ctx, "SELECT * FROM `" + std::string(table_name) + "` LIMIT 0");
    return res.HasValue() ? std::optional(res.Value().Columns()) : std::nullopt;
  }

  void ResolveDescribeMetadata(std::string_view sql, TxCtx& ctx,
                               bool source_has_params,
                               std::vector<std::string>* column_names,
                               std::vector<ValueType>* column_types) const {
    const bool need_types = column_types != nullptr &&
                            std::ranges::any_of(*column_types, [](ValueType t) {
                              return t == ValueType::kNull;
                            });
    const bool need_names =
        source_has_params && column_names != nullptr && !column_names->empty();
    if (!need_types && !need_names) {
      return;
    }
    std::unique_ptr<Statement> stmt_owner;
    const SelectStatement* select_stmt =
        ParseSelectStatementAst(sql, &stmt_owner);
    if (select_stmt == nullptr) {
      return;
    }
    const auto& select = *select_stmt;
    if (std::ranges::any_of(
            select.SelectList(), [](const NamedExpression& item) {
              return item.expression &&
                     item.expression->Type() == TypeTag::kColumnValue &&
                     item.expression->AsColumnValue().GetColumnName().name ==
                         "*";
            })) {
      return;
    }
    if (need_names && select.SelectList().size() == column_names->size()) {
      for (size_t i = 0; i < column_names->size(); ++i) {
        const auto& item = select.SelectList()[i];
        if (item.name.empty() &&
            (!item.expression ||
             item.expression->Type() != TypeTag::kColumnValue)) {
          (*column_names)[i] = "?column?";
        }
      }
    }
    if (!need_types || select.SelectList().size() != column_types->size()) {
      return;
    }
    std::vector<Column> input_columns;
    for (const SelectSource& src : select.Sources()) {
      const auto cols = FetchTableSchemaColumns(ctx, src.table);
      if (!cols.has_value()) {
        continue;
      }
      const std::string qual = src.alias.empty() ? src.table : src.alias;
      for (Column col : *cols) {
        col.Name().schema = qual;
        input_columns.push_back(std::move(col));
      }
    }
    const Schema input_schema("", std::move(input_columns));
    for (size_t i = 0; i < column_types->size(); ++i) {
      if ((*column_types)[i] != ValueType::kNull) {
        continue;
      }
      const Expression& expr = select.SelectList()[i].expression;
      if (!expr) {
        continue;
      }
      try {
        const ValueType inferred =
            TypeTagToValueType(expr->ResultType(input_schema).GetType());
        if (inferred != ValueType::kNull &&
            (inferred != ValueType::kInt64 ||
             (expr->Type() != TypeTag::kFunctionCallExp &&
              expr->Type() != TypeTag::kBinaryExp) ||
             std::ranges::none_of(
                 expr->TouchedColumns(), [&](const ColumnName& cn) {
                   return cn.name != "*" && input_schema.Offset(cn) < 0;
                 }))) {
          (*column_types)[i] = inferred;
        }
      } catch (const std::exception&) {
        continue;
      }
    }
  }

  static size_t EstimateChunkBytes(const DataChunk& chunk) {
    size_t bytes = chunk.Size() * sizeof(RowPosition);
    for (size_t col = 0; col < chunk.ColumnCount(); ++col) {
      const ColumnVector& cv = chunk.ColumnAt(col);
      bytes += (cv.NullBitmap().capacity() * sizeof(uint64_t)) +
               (cv.IntegerData().capacity() * sizeof(int64_t)) +
               (cv.DoubleData().capacity() * sizeof(double)) +
               (cv.Decimal128Data().capacity() * sizeof(Decimal128Bits)) +
               (cv.TimestampData().capacity() * sizeof(TimestampValue)) +
               (cv.StringData().capacity() * sizeof(std::string)) +
               (cv.NestedData().capacity() * sizeof(Value)) + 64;
      for (const std::string& s : cv.StringData()) {
        bytes += s.capacity();
      }
      for (const Value& v : cv.NestedData()) {
        bytes += v.owned_data.RetainedHeapBytes();
      }
    }
    return bytes;
  }

  static bool PopBufferedStreamChunk(SelectStream* stream) {
    stream->ReleaseSuspendedBytes(stream->chunk_resv);
    stream->chunk_resv = 0;
    if (stream->buf_chunks.empty()) {
      return false;
    }
    stream->chunk = std::move(stream->buf_chunks.front().chunk);
    stream->chunk_resv = stream->buf_chunks.front().reserved_bytes;
    stream->buf_chunks.pop_front();
    return true;
  }

  static size_t PullNextStreamBatch(SelectStream* stream) {
    if (PopBufferedStreamChunk(stream)) {
      return stream->chunk.Size();
    }
    return (!stream->buf_done && stream->result != nullptr)
               ? stream->result->NextBatch(&stream->chunk)
               : 0;
  }

  static bool PullNextStreamRow(SelectStream* stream, Row* row) {
    if (stream->chunk_off < stream->chunk_cnt) {
      *row = stream->chunk.RowAt(stream->chunk_off++);
      return true;
    }
    while (PopBufferedStreamChunk(stream)) {
      stream->chunk_off = 0;
      stream->chunk_cnt = stream->chunk.Size();
      if (stream->chunk_cnt > 0) {
        *row = stream->chunk.RowAt(stream->chunk_off++);
        return true;
      }
    }
    return !stream->buf_done && stream->result != nullptr &&
           stream->result->Next(row);
  }

  static Status StreamResultStatus(const SelectStream& stream) {
    return stream.buf_done
               ? stream.buf_err
               : (stream.result != nullptr ? stream.result->GetStatus()
                                           : Status::kSuccess);
  }

  Status DetachResultForSuspend(Client& client, SelectStream* stream) const {
    if (stream == nullptr) {
      return Status::kSuccess;
    }
    if (!stream->cli_susp_bytes) {
      stream->cli_susp_bytes = client.portal_bytes;
    }
    if (stream->chunk_off >= stream->chunk_cnt) {
      stream->ReleaseSuspendedBytes(stream->chunk_resv);
      stream->chunk_resv = 0;
    }
    const size_t conn_limit = options_.max_suspended_portal_buffer_bytes;
    auto charge_chunk = [&](size_t bytes, bool check_conn) -> Status {
      if (bytes == 0) {
        return Status::kSuccess;
      }
      if (check_conn && conn_limit > 0) {
        const size_t cur = client.portal_bytes->load(kMoAcq);
        if (bytes > conn_limit || cur > conn_limit - bytes) {
          return StatusError(
              StatusCode::kMemoryLimitExceeded,
              "suspended portal buffer exceeds per-connection limit");
        }
      }
      if (!stream->buf_charge.TryAddWithReclaim(bytes)) {
        return StatusError(
            StatusCode::kMemoryLimitExceeded,
            "suspended portal buffer exceeds process memory limit");
      }
      client.portal_bytes->fetch_add(bytes, kMoAcqRel);
      return Status::kSuccess;
    };
    if (stream->chunk_off < stream->chunk_cnt && stream->chunk_resv == 0) {
      const size_t chunk_bytes = EstimateChunkBytes(stream->chunk);
      RETURN_IF_FAIL(charge_chunk(chunk_bytes, true));
      stream->chunk_resv = chunk_bytes;
    }
    if (stream->result == nullptr || stream->buf_done || conn_limit == 0) {
      return Status::kSuccess;
    }
    while (
        client.portal_bytes->load(kMoAcq) < conn_limit &&
        ProcessMemoryBudget::Global().CanReserve(MemoryPoolKind::kTx, 4096)) {
      DataChunk next;
      if (stream->result->NextBatch(&next) == 0) {
        stream->buf_err = stream->result->GetStatus();
        stream->buf_done = true;
        stream->result.reset();
        return Status::kSuccess;
      }
      const size_t chunk_bytes = EstimateChunkBytes(next);
      RETURN_IF_FAIL(charge_chunk(chunk_bytes, false));
      stream->buf_chunks.push_back(SelectStream::SuspendedPortalChunk{
          .chunk = std::move(next), .reserved_bytes = chunk_bytes});
    }
    return Status::kSuccess;
  }

  static std::vector<std::string> ResolveResultColumnNames(
      std::string_view sql, const QueryResult& result) {
    std::vector<std::string> names = result.ColumnNames();
    const std::vector<Column>& cols = result.Columns();
    auto is_unresolved = [](const std::string& n) {
      return n.empty() || n == "*";
    };
    const bool had_star = std::ranges::any_of(
        names, [](const std::string& n) { return n == "*"; });
    const bool width_mismatch = !cols.empty() && names.size() != cols.size();
    if (!std::ranges::any_of(names, is_unresolved) && !width_mismatch) {
      return names;
    }
    if (!cols.empty()) {
      if (width_mismatch || had_star) {
        std::vector<std::string> resolved;
        resolved.reserve(cols.size());
        for (size_t i = 0; i < cols.size(); ++i) {
          const std::string& col_name = cols[i].Name().name;
          if (!col_name.empty() && col_name != "*") {
            resolved.push_back(col_name);
          } else {
            resolved.push_back((i < names.size() && !is_unresolved(names[i]))
                                   ? names[i]
                                   : std::string());
          }
        }
        names = std::move(resolved);
      } else {
        for (size_t i = 0; i < names.size(); ++i) {
          if (names[i].empty() && !cols[i].Name().name.empty()) {
            names[i] = cols[i].Name().name;
          }
        }
      }
    }
    if (!std::ranges::any_of(names, is_unresolved)) {
      return names;
    }
    if (!sql.empty()) {
      const std::string fp = TrySqlFingerprint(sql);
      std::vector<std::string> ast_names;
      if (auto cached = ResultColumnNameCache().Find(fp); cached.has_value()) {
        ast_names = std::move(*cached);
      } else {
        std::unique_ptr<Statement> stmt_owner;
        if (const auto* sel = ParseSelectStatementAst(sql, &stmt_owner)) {
          ExpandSelectListNamesFromAst(*sel, {}, &ast_names);
          if (!ast_names.empty() && !SelectNamesDependOnLiterals(*sel)) {
            ResultColumnNameCache().Store(fp, ast_names);
          }
        }
      }
      if (!ast_names.empty()) {
        if (had_star || cols.empty() || ast_names.size() == cols.size()) {
          return ast_names;
        }
        if (ast_names.size() == names.size()) {
          for (size_t i = 0; i < names.size(); ++i) {
            if (is_unresolved(names[i]) && !ast_names[i].empty()) {
              names[i] = ast_names[i];
            }
          }
        }
      }
    }
    for (std::string& n : names) {
      if (n.empty()) {
        n = "?column?";
      }
    }
    return names;
  }

  static std::optional<size_t> FindIdentifierPositionInSql(
      std::string_view sql, std::string_view ident, size_t stmt_byte_offset) {
    if (ident.empty()) {
      return std::nullopt;
    }
    const std::string needle = AsciiToLower(ident);
    for (size_t i = 0; i < sql.size();) {
      if (pgwire::SkipSqlLiteralOrComment(sql, &i, false)) {
        continue;
      }
      if (i + needle.size() <= sql.size()) {
        const bool left_ok =
            i == 0 ||
            !pgwire::IsSqlIdentChar(static_cast<unsigned char>(sql[i - 1]));
        const bool right_ok =
            i + needle.size() == sql.size() ||
            !pgwire::IsSqlIdentChar(
                static_cast<unsigned char>(sql[i + needle.size()]));
        if (left_ok && right_ok &&
            IdentifierEquals(sql.substr(i, needle.size()), needle)) {
          return stmt_byte_offset + i + 1;
        }
      }
      ++i;
    }
    return std::nullopt;
  }

  void EnrichUndefinedColumnError(std::string_view sql, TxCtx* ctx,
                                  size_t stmt_byte_offset,
                                  std::string_view sqlstate,
                                  std::string* message,
                                  std::optional<size_t>* position) const {
    if (sqlstate != "42703" || message == nullptr ||
        (!message->empty() && *message != "NotExists" &&
         !message->starts_with("column not found:"))) {
      return;
    }
    std::unique_ptr<Statement> stmt_owner;
    const SelectStatement* select_stmt =
        (!sql.empty() && ctx != nullptr)
            ? ParseSelectStatementAst(sql, &stmt_owner)
            : nullptr;
    if (select_stmt != nullptr && !select_stmt->Sources().empty()) {
      const auto& select = *select_stmt;
      std::unordered_set<std::string> known_unqualified;
      std::unordered_set<std::string> known_qualified;
      auto record_col = [&](std::string_view rel, std::string_view cn) {
        const std::string lower = AsciiToLower(cn);
        known_unqualified.insert(lower);
        if (!rel.empty()) {
          known_qualified.insert(std::string(rel) + "." + lower);
        }
      };
      bool all_sources_known = true;
      for (const SelectSource& src : select.Sources()) {
        const std::string rel =
            AsciiToLower(src.alias.empty() ? src.table : src.alias);
        if (src.query != nullptr) {
          std::vector<std::string> sub_names;
          ExpandSelectListNamesFromAst(*src.query, select.WithQueries(),
                                       &sub_names);
          for (const std::string& cn : sub_names) {
            record_col(rel, cn);
          }
        } else if (const auto cols = FetchTableSchemaColumns(*ctx, src.table);
                   cols.has_value()) {
          for (const Column& col : *cols) {
            record_col(rel, col.Name().name);
          }
        } else {
          all_sources_known = false;
        }
      }
      if (all_sources_known) {
        std::optional<ColumnName> missing;
        const auto check_expr = [&](const Expression& expr) {
          if (!expr || missing.has_value()) {
            return;
          }
          for (const ColumnName& cn : expr->TouchedColumns()) {
            if (cn.name.empty() || cn.name == "*") {
              continue;
            }
            const std::string lower_name = AsciiToLower(cn.name);
            const bool found =
                !cn.schema.empty()
                    ? known_qualified.contains(AsciiToLower(cn.schema) + "." +
                                               lower_name)
                    : known_unqualified.contains(lower_name);
            if (!found) {
              missing = cn;
              return;
            }
          }
        };
        for (const auto& item : select.SelectList()) {
          check_expr(item.expression);
        }
        check_expr(select.WhereClause());
        for (const auto& item : select.SelectList()) {
          if (!item.name.empty()) {
            known_unqualified.insert(AsciiToLower(item.name));
          }
        }
        for (const Expression& g : select.GroupBy()) {
          check_expr(g);
        }
        check_expr(select.Having());
        for (const auto& term : select.OrderBy()) {
          check_expr(term.expression);
        }
        if (missing.has_value()) {
          *message = "column \"" +
                     (missing->schema.empty()
                          ? missing->name
                          : (missing->schema + "." + missing->name)) +
                     "\" does not exist";
          if (position != nullptr && !position->has_value()) {
            *position = FindIdentifierPositionInSql(sql, missing->name,
                                                    stmt_byte_offset);
          }
          return;
        }
      }
    }
    *message = "column does not exist";
  }

  static bool ResultTypesMatch(const std::vector<ValueType>& expected,
                               const std::vector<ValueType>& actual) {
    if (expected.size() != actual.size()) {
      return false;
    }
    for (size_t i = 0; i < expected.size(); ++i) {
      if (expected[i] != ValueType::kNull && actual[i] != ValueType::kNull &&
          expected[i] != actual[i]) {
        return false;
      }
    }
    return true;
  }

  static bool IsSchemaOrSyntaxError(const Status& status,
                                    std::string_view error) {
    static constexpr auto kNeedles = std::to_array<std::string_view>(
        {"does not exist", "not found", "Not found", "Unrecognized name",
         "Syntax error", "syntax error"});
    return status == Status::kNotExists || SvContainsAny(kNeedles, error);
  }

  void EndExtendedImplicitDdl(Client& client) {
    if (client.ext_ddl) {
      client.ext_ddl = false;
      ddl_sessions_.fetch_sub(1, kMoAcqRel);
    }
  }

  static void CloseImpPortals(Client& client) {
    for (auto& [name, portal] : client.portals) {
      (void)name;
      AbortStream(client, portal.stream);
    }
    client.portals.clear();
  }

  void AbortExtTx(Client& client) {
    if (client.transaction == nullptr) {
      CloseImpPortals(client);
    }
    AbortAndRelease(client, client.ext_txn);
    EndExtendedImplicitDdl(client);
  }

  static std::string_view BindErrorSqlState(std::string_view message) {
    static constexpr std::array<std::pair<std::string_view, std::string_view>,
                                8>
        kMap = {{
            {"exceeds maximum size", "54000"},
            {"out of range", "22003"},
            {"invalid byte sequence", "22021"},
            {"invalid input syntax", "22P02"},
            {"invalid binary", "22P02"},
            {"infinite DATE", "22P02"},
            {"infinite TIMESTAMP", "22P02"},
            {"infinite INTERVAL", "22P02"},
        }};
    for (const auto& [needle, state] : kMap) {
      if (message.find(needle) != std::string_view::npos) {
        return state;
      }
    }
    return "08P01";
  }

  [[nodiscard]] size_t MaxBoundSqlBytes() const {
    if (options_.max_message_bytes == 0) {
      return pgwire::kMaxBoundSqlBytes;
    }
    constexpr size_t kHalfMax = std::numeric_limits<size_t>::max() / 2;
    return options_.max_message_bytes > kHalfMax
               ? std::numeric_limits<size_t>::max()
               : options_.max_message_bytes * 2;
  }

  void SweepIdleClients() {
    const bool check_idle =
        options_.idle_timeout > std::chrono::seconds::zero();
    const bool check_auth =
        options_.authentication_timeout > std::chrono::milliseconds::zero();
    if (!check_idle && !check_auth) {
      return;
    }
    const auto now = std::chrono::steady_clock::now();
    const auto sweep_interval =
        (check_auth &&
         options_.authentication_timeout < std::chrono::milliseconds(200))
            ? std::chrono::milliseconds(10)
            : std::chrono::milliseconds(100);
    if (now - last_idle_sweep_ < sweep_interval) {
      return;
    }
    last_idle_sweep_ = now;
    for (auto it = clients_.begin(); it != clients_.end();) {
      Client& client = it->second;
      const platform::SocketFd fd = it->first;
      ++it;
      if (check_auth && !client.ready &&
          now - client.connected_at > options_.authentication_timeout) {
        SendBestEffortFatalToClient(
            client, "canceling authentication due to timeout", "57014");
        CloseClient(fd);
      } else if (check_idle && !client.in_flight &&
                 now - client.last_activity > options_.idle_timeout) {
        SendBestEffortFatalToClient(
            client, "terminating connection due to idle timeout", "57P05");
        CloseClient(fd);
      }
    }
  }

  void RunIdleAutoAnalyze() {
    try {
      static_cast<void>(database_->MaybeTriggerAutoAnalyzeIfIdle(1));
    } catch (...) {
      LOG(WARN) << "idle auto-analyze failed: "
                << StatusFromCurrentException("unknown").GetMessage();
    }
  }

  // Invoked only after an idle poller_.Wait timeout (never on a foreground
  // query path). Dispatches onto the existing worker pool when enabled so
  // scanning a table does not block accept/I/O/cancel on the event loop;
  // counting it in pending_ preserves DDL quiescence (55006).
  void MaybeScheduleIdleAutoAnalyze() {
    if (stopping_.load(kMoAcq) || !database_ || pending_.load(kMoAcq) != 0 ||
        ddl_sessions_.load(kMoAcq) != 0) {
      return;
    }
    const bool any_busy_client =
        std::ranges::any_of(clients_, [&](const auto& entry) {
          const Client& c = entry.second;
          return c.in_flight || c.tx_st != 'I' || c.ext_txn != nullptr ||
                 HasOpenImplicitStreamTransaction(c);
        });
    if (any_busy_client ||
        database_->TransactionStats().active_transactions != 0) {
      return;
    }
    const auto now = std::chrono::steady_clock::now();
    const bool has_pending = database_->HasPendingAutoAnalyze();
    // Run immediately on the first idle timeout when pending work is hinted
    // (throttled to kIdleSweepIntervalMs so a short authentication_timeout or
    // retry backoff cannot spin). Otherwise probe periodically so age-based
    // staleness inside MaybeTriggerAutoAnalyzeIfIdle is not masked when the
    // pending hint is zero.
    if (last_auto_analyze_check_ == std::chrono::steady_clock::time_point{}) {
      last_auto_analyze_check_ = now;
      if (!has_pending) {
        return;
      }
    } else {
      const auto min_interval =
          has_pending ? std::chrono::milliseconds(kIdleSweepIntervalMs)
                      : std::chrono::duration_cast<std::chrono::milliseconds>(
                            kIdleAutoAnalyzeAgeProbeInterval);
      if (now - last_auto_analyze_check_ < min_interval) {
        return;
      }
      last_auto_analyze_check_ = now;
    }
    if (read_workers_.empty()) {
      RunIdleAutoAnalyze();
      return;
    }
    ReadTask task;
    task.kind = TaskKind::kAutoAnalyze;
    try {
      EnqueueSqlTask(std::move(task));
    } catch (...) {
      LOG(WARN) << "failed to schedule idle auto-analyze: "
                << StatusFromCurrentException("unknown").GetMessage();
    }
  }

  static void Err(Client& c, std::string_view msg,
                  std::string_view sqlstate = "XX000",
                  std::string_view sev = "ERROR",
                  std::optional<size_t> pos = std::nullopt) {
    Queue(c, pgwire::ErrorResponse(msg, sqlstate, sev, pos));
  }
  static void Rfq(Client& c) { Queue(c, pgwire::ReadyForQuery(c.tx_st)); }

  enum class IoStep : uint8_t { kOk, kEof, kBlocked, kYield, kError };

  bool HandlePendingTlsHandshake(Client& client, bool* keep_waiting_out) {
    *keep_waiting_out = false;
    if (!client.tls_hs) {
      return true;
    }
    if (!TryAdvanceTlsHandshake(client)) {
      return false;
    }
    if (client.tls_hs) {
      UpdateClientInterest(client);
      *keep_waiting_out = true;
    }
    return true;
  }

  static IoStep RecvClientChunk(Client& client, char* dst, size_t cap,
                                size_t* bytes_out, bool* ssl_pending_out) {
    *bytes_out = 0;
    *ssl_pending_out = false;
    if (client.tls_active) {
#ifdef TINYLAMB_HAS_OPENSSL
      ::ERR_clear_error();
      const int n = ::SSL_read(client.ssl.get(), dst, static_cast<int>(cap));
      if (n > 0) {
        client.tls_rw = false;
        *bytes_out = static_cast<size_t>(n);
        *ssl_pending_out = ::SSL_pending(client.ssl.get()) > 0;
        return IoStep::kOk;
      }
      const int err = ::SSL_get_error(client.ssl.get(), n);
      client.tls_rw = (err == SSL_ERROR_WANT_WRITE);
      if (err == SSL_ERROR_ZERO_RETURN) {
        return IoStep::kEof;
      }
      if (err == SSL_ERROR_WANT_READ) {
        return IoStep::kBlocked;
      }
      if (err == SSL_ERROR_WANT_WRITE) {
        return IoStep::kYield;
      }
      LOG(WARN) << "TLS read failed: " << OpenSslErrorString(err);
#endif
      return IoStep::kError;
    }
    const ssize_t size = platform::RecvSocket(client.fd, dst, cap, 0);
    if (size > 0) {
      *bytes_out = static_cast<size_t>(size);
      return IoStep::kOk;
    }
    if (size == 0) {
      return IoStep::kEof;
    }
    if (errno == EINTR) {
      return IoStep::kYield;
    }
    if (errno == EAGAIN || errno == EWOULDBLOCK) {
      return IoStep::kBlocked;
    }
    LOG(WARN) << "client recv failed: " << ErrnoMessage("recv");
    return IoStep::kError;
  }

  static IoStep SendClientChunk(Client& client, const char* data, size_t len,
                                size_t* sent_out) {
    *sent_out = 0;
    if (client.tls_active) {
#ifdef TINYLAMB_HAS_OPENSSL
      ::ERR_clear_error();
      const int chunk = static_cast<int>(
          std::min<size_t>(len, std::numeric_limits<int>::max()));
      const int written = ::SSL_write(client.ssl.get(), data, chunk);
      if (written > 0) {
        client.tls_wr = false;
        *sent_out = static_cast<size_t>(written);
        return IoStep::kOk;
      }
      const int err = ::SSL_get_error(client.ssl.get(), written);
      if (err == SSL_ERROR_WANT_WRITE || err == SSL_ERROR_WANT_READ) {
        client.tls_wr = (err == SSL_ERROR_WANT_READ);
        return IoStep::kBlocked;
      }
      LOG(WARN) << "TLS write failed: " << OpenSslErrorString(err);
#endif
      return IoStep::kError;
    }
    const ssize_t size = platform::SendNoSignal(client.fd, data, len);
    if (size > 0) {
      *sent_out = static_cast<size_t>(size);
      return IoStep::kOk;
    }
    if (size < 0 && errno == EINTR) {
      return IoStep::kYield;
    }
    if (size < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
      return IoStep::kBlocked;
    }
    return IoStep::kError;
  }

  bool BeginTlsUpgrade(Client& client, bool* keep_waiting_out) {
#ifdef TINYLAMB_HAS_OPENSSL
    client.tls_up = false;
    SSL* raw_ssl = ::SSL_new(ssl_ctx_.get());
    if (raw_ssl == nullptr ||
        ::SSL_set_fd(raw_ssl, static_cast<int>(client.fd)) != 1) {
      if (raw_ssl != nullptr) {
        ::SSL_free(raw_ssl);
      }
      return false;
    }
    ::SSL_set_accept_state(raw_ssl);
    client.ssl.reset(raw_ssl);
    client.tls_active = true;
    client.tls_hs = true;
    return HandlePendingTlsHandshake(client, keep_waiting_out);
#else
    (void)client;
    *keep_waiting_out = false;
    return false;
#endif
  }

  bool ReadClient(platform::SocketFd fd) {
    auto found = clients_.find(fd);
    if (found == clients_.end()) {
      return false;
    }
    Client& client = found->second;
    if (client.tls_up) {
      return client.out_off < client.output.size() ? WriteClient(fd) : true;
    }
    bool wait_handshake = false;
    if (!HandlePendingTlsHandshake(client, &wait_handshake)) {
      return false;
    }
    if (wait_handshake) {
      return true;
    }
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-member-init)
    std::array<char, 8192> buffer;
    bool eof_seen = false;
    bool read_blocked = false;
    size_t cached_packets = 0;
    while (true) {
      const size_t input_limit =
          client.ready ? options_.max_message_bytes + 5 : kMaxPreAuthInputBytes;
      if (client.input.size() >= input_limit) {
        break;
      }
      const size_t recv_cap =
          std::min(buffer.size(), input_limit - client.input.size());
      size_t size = 0;
      bool ssl_pending = false;
      const IoStep step =
          RecvClientChunk(client, buffer.data(), recv_cap, &size, &ssl_pending);
      if (step == IoStep::kError) {
        return false;
      }
      if (step == IoStep::kEof) {
        eof_seen = true;
        break;
      }
      if (step == IoStep::kBlocked) {
        read_blocked = true;
        break;
      }
      if (step == IoStep::kYield) {
        if (client.tls_rw) {
          break;
        }
        continue;
      }
      client.last_activity = std::chrono::steady_clock::now();
      if (client.input.empty() &&
          TryCachedQueryPacket(client, std::string_view(buffer.data(), size))) {
        if (client.overflow || (size < buffer.size() && !ssl_pending) ||
            ++cached_packets == 32) {
          break;
        }
        continue;
      }
      client.input.append(buffer.data(), size);
      if (client.input.size() > input_limit) {
        Err(client, "message exceeds server limit", "54000", "FATAL");
        client.closing = true;
        break;
      }
      if (size < recv_cap && !ssl_pending) {
        break;
      }
    }
    if (!client.input.empty()) {
      ProcessInput(client);
    }
    if (read_blocked && client.input.empty() &&
        client.input.capacity() > 4096) {
      client.input.shrink_to_fit();
    }
    if (eof_seen) {
      client.peer_eof_seen = true;
    }
    if (client.peer_eof_seen && !client.in_flight &&
        client.cur_stream == nullptr) {
      client.closing = true;
    }
    if (client.overflow) {
      SendBestEffortFatalToClient(client, "output buffer overflow", "53200");
      CloseClient(fd);
      return false;
    }
    if (client.out_off < client.output.size() || client.cur_stream != nullptr) {
      return WriteClient(fd);
    }
    UpdateClientInterest(client);
    return client.in_flight || client.cur_stream != nullptr ||
           !client.closing || !client.output.empty();
  }

  bool WriteClient(platform::SocketFd fd) {
    auto found = clients_.find(fd);
    if (found == clients_.end()) {
      return false;
    }
    Client& client = found->second;
    if (client.overflow) {
      return false;
    }
    bool wait_handshake = false;
    if (!HandlePendingTlsHandshake(client, &wait_handshake)) {
      return false;
    }
    if (wait_handshake) {
      return true;
    }
    size_t sent_turn = 0;
    while (true) {
      while (client.out_off < client.output.size()) {
        size_t sent = 0;
        const IoStep step =
            SendClientChunk(client, client.output.data() + client.out_off,
                            client.output.size() - client.out_off, &sent);
        if (step == IoStep::kOk) {
          client.out_off += sent;
          sent_turn += sent;
          client.last_activity = std::chrono::steady_clock::now();
          continue;
        }
        if (step == IoStep::kYield) {
          continue;
        }
        if (step == IoStep::kBlocked) {
          MaybeOffloadStreamPump(client);
          UpdateClientInterest(client);
          return true;
        }
        return false;
      }
      client.output.clear();
      client.out_off = 0;
      const size_t retain_cap =
          client.cur_stream != nullptr ? kClientStreamChunkBytes : 4096;
      if (client.output.capacity() > 4 * retain_cap) {
        client.output.shrink_to_fit();
      }
      if (client.tls_up) {
        if (!BeginTlsUpgrade(client, &wait_handshake)) {
          return false;
        }
        if (wait_handshake) {
          return true;
        }
      }
      if (client.cur_stream != nullptr) {
        if (!client.in_flight && CanOffloadStreamPump(client)) {
          SchedulePumpStream(client);
          break;
        }
        if (sent_turn >= kMaxStreamBytesPerWriteTurn) {
          break;
        }
        const bool eof_marker = client.cur_stream->eof_sent;
        PumpActiveStream(client);
        if (client.overflow) {
          return false;
        }
        if (eof_marker && (client.out_off < client.output.size() ||
                           client.cur_stream != nullptr || client.in_flight)) {
          break;
        }
        if (client.out_off < client.output.size() ||
            client.cur_stream != nullptr) {
          continue;
        }
      }
      if (!client.in_flight && client.cur_stream == nullptr &&
          !client.input.empty() && !client.closing) {
        ProcessInput(client);
        if (client.overflow) {
          return false;
        }
        if (client.peer_eof_seen && !client.in_flight &&
            client.cur_stream == nullptr) {
          client.closing = true;
        }
        if (client.out_off < client.output.size() ||
            client.cur_stream != nullptr) {
          continue;
        }
      }
      if (client.closing && !client.in_flight && client.cur_stream == nullptr &&
          client.out_off == client.output.size()) {
        return false;
      }
      break;
    }
    UpdateClientInterest(client);
    return true;
  }

  void UpdateClientInterest(Client& c) const {
    uint32_t interest = 0;
    if (c.tls_hs) {
      if (c.tls_want_read) {
        interest |= platform::kPollReadable | platform::kPollPeerClosed;
      }
      if (c.tls_want_write) {
        interest |= platform::kPollWritable;
      }
    } else if (c.tls_up) {
      interest |= platform::kPollPeerClosed;
      if (c.out_off < c.output.size()) {
        interest |= platform::kPollWritable;
      }
    } else {
      if (c.tls_wr ||
          ((!c.in_flight || c.input.size() < 65536) &&
           c.cur_stream == nullptr && !c.peer_eof_seen && !c.closing)) {
        interest |= platform::kPollReadable | platform::kPollPeerClosed;
      }
      if (c.tls_rw || c.out_off < c.output.size() || c.cur_stream != nullptr) {
        interest |= platform::kPollWritable;
      }
    }
    if (interest != c.reg_ev && poller_.Modify(c.fd, interest)) {
      c.reg_ev = interest;
    }
  }

  void MaybeOffloadStreamPump(Client& c) {
    if (c.output.size() - c.out_off <= kClientStreamChunkBytes &&
        !c.in_flight && CanOffloadStreamPump(c)) {
      SchedulePumpStream(c);
    }
  }

  static void Queue(Client& c, std::string_view msg) {
    if (c.fatal_sent) {
      return;
    }
    c.last_activity = std::chrono::steady_clock::now();
    if (c.out_off != 0) {
      c.output.erase(0, c.out_off);
      c.out_off = 0;
    }
    if (c.output.size() + msg.size() > kMaxQueuedOutputBytes) {
      c.overflow = true;
      return;
    }
    c.output.append(msg);
  }

  static std::string TakeReplySuffix(Client& c, size_t base) {
    const size_t cur = c.output.size() - c.out_off;
    if (cur <= base) {
      return {};
    }
    const size_t keep = c.out_off + base;
    std::string held(c.output, keep, c.output.size() - keep);
    c.output.resize(keep);
    return held;
  }

  void HandleSyncMessage(Client& c, bool in_worker,
                         size_t earlier_pending = 0) {
    const bool prev_defer = c.can_defer;
    if (!in_worker && defer_on_.load(kMoAcq)) {
      c.can_defer = true;
    }
    if (c.transaction == nullptr) {
      CloseImpPortals(c);
      if (c.ext_txn != nullptr) {
        if (c.ext_failed) {
          AbortAndRelease(c, c.ext_txn);
        } else {
          TrackDep(c, *c.ext_txn);
          if (const Status st = CommitForReply(c, *c.ext_txn);
              st != Status::kSuccess) {
            AbortAndRelease(c, c.ext_txn);
            Err(c, "transaction commit failed: " + StatusMessage(st),
                SqlStateForStatus(st, "40001"));
          } else {
            c.ext_txn.reset();
          }
        }
        EndExtendedImplicitDdl(c);
      }
    } else {
      TrackDep(c, *c.transaction);
    }
    if (!in_worker) {
      c.can_defer = prev_defer;
    }
    auto fail_dur = [&](const Status& st) {
      if (c.transaction) {
        AbortDurFail(c, st, std::nullopt);
      } else {
        Err(c, "transaction durability failed: " + StatusMessage(st),
            SqlStateForStatus(st, "XX000"));
      }
    };
    if (c.dur_lsn > database_->DurableWalLSN()) {
      if (in_worker) {
        if (!c.can_defer) {
          if (const Status st = WaitDurSafe(c.dur_lsn);
              st != Status::kSuccess) {
            fail_dur(st);
          }
          c.dur_lsn = 0;
        }
      } else {
        std::string held = TakeReplySuffix(c, earlier_pending);
        const bool in_txn = c.transaction != nullptr;
        c.ext_failed = false;
        if (EnqueueDurWait(c, c.dur_lsn, &held, nullptr, in_txn, true, false,
                           in_txn)) {
          return;
        }
        if (const Status st = WaitDurSafe(c.dur_lsn); st != Status::kSuccess) {
          fail_dur(st);
        } else if (!held.empty()) {
          Queue(c, held);
        }
        c.dur_lsn = 0;
        Rfq(c);
        return;
      }
    } else if (!in_worker) {
      c.dur_lsn = 0;
    }
    c.ext_failed = false;
    Rfq(c);
  }

  bool TryScheduleExtendedQueryBatch(Client& client, size_t start_offset,
                                     size_t* batch_end) {
    auto classify = [](std::string_view sql) -> uint8_t {
      // bit 0: inline_only, bit 1: is_ro_select, bit 2: is_commit, bit 3:
      // is_dml
      if (PostgresServer::RegistersTempObject(sql)) {
        return 1;
      }
      auto split = pgwire::SplitSqlStatementsWithPositions(sql);
      if (!split.HasValue() || split.Value().size() > 1) {
        return 1;
      }
      if (split.Value().empty()) {
        return 0;
      }
      const std::string& stmt = split.Value()[0].text;
      const std::string cmd = UppercaseCommand(stmt);
      static constexpr auto kSafe = std::to_array<std::string_view>(
          {"SELECT", "WITH", "VALUES", "EXPLAIN", "SHOW", "INSERT", "UPDATE",
           "DELETE", "MERGE", "BEGIN", "START", "COMMIT", "END", "ROLLBACK",
           "ABORT", "SET"});
      if (IsCatalogCommand(cmd) || cmd == "COPY" ||
          std::ranges::find(kSafe, cmd) == kSafe.end()) {
        return 1;
      }
      uint8_t f = 0;
      if (cmd == "SELECT" && !HasForLockingClause(stmt)) {
        f |= 2;
      }
      if (cmd == "COMMIT" || cmd == "END") {
        f |= 4;
      }
      if (SvEqualsAny(cmd, {"INSERT", "UPDATE", "DELETE", "MERGE"})) {
        f |= 8;
      }
      return f;
    };

    std::vector<std::pair<char, std::string_view>> spans;
    std::unordered_map<std::string, std::optional<std::string>> b_stmts;
    std::unordered_map<std::string,
                       std::optional<std::pair<std::string, std::string>>>
        b_portals;
    auto find_stmt =
        [&](const std::string& name) -> std::optional<std::string_view> {
      if (const auto it = b_stmts.find(name); it != b_stmts.end()) {
        return it->second ? std::optional<std::string_view>(*it->second)
                          : std::nullopt;
      }
      const auto cit = client.prepared_statements.find(name);
      return cit != client.prepared_statements.end()
                 ? std::optional<std::string_view>(cit->second.query)
                 : std::nullopt;
    };
    auto find_portal =
        [&](const std::string& name) -> std::optional<std::string_view> {
      if (const auto it = b_portals.find(name); it != b_portals.end()) {
        return it->second ? std::optional<std::string_view>(it->second->second)
                          : std::nullopt;
      }
      const auto cit = client.portals.find(name);
      return cit != client.portals.end()
                 ? std::optional<std::string_view>(cit->second.query)
                 : std::nullopt;
    };
    auto portal_streaming = [&](const std::string& pname) -> bool {
      if (b_portals.contains(pname)) {
        return false;
      }
      const auto cit = client.portals.find(pname);
      return cit != client.portals.end() && cit->second.stream != nullptr;
    };

    bool all_ro = (client.tx_st == 'I' && client.ext_txn == nullptr);
    bool has_ro = false, has_commit = false, has_dml = false, has_exec = false;
    size_t pos = start_offset;
    auto check = [&](std::optional<std::string_view> sql, bool count_ro,
                     bool count_exec) -> int {
      if (!sql.has_value()) {
        all_ro = false;
        return 1;
      }
      const uint8_t f = classify(*sql);
      if ((f & 1U) != 0U) {
        return (!spans.empty() && has_exec) ? 0 : -1;
      }
      if ((f & 2U) != 0U) {
        if (count_ro) {
          has_ro = true;
        }
      } else {
        all_ro = false;
      }
      if (count_exec) {
        has_commit = has_commit || (f & 4U) != 0U;
        has_dml = has_dml || (f & 8U) != 0U;
      }
      return 1;
    };

    while (pos + 5 <= client.input.size()) {
      const StatusOr<uint32_t> lf = pgwire::ReadUint32(client.input, pos + 1);
      if (!lf.HasValue() || lf.Value() < 4 ||
          lf.Value() > options_.max_message_bytes) {
        break;
      }
      const size_t total = static_cast<size_t>(lf.Value()) + 1;
      if (client.input.size() - pos < total) {
        break;
      }
      const char ftype = client.input[pos];
      if (std::string_view("PBDECHS").find(ftype) == std::string_view::npos) {
        break;
      }
      const std::string_view fp(client.input.data() + pos + 5, lf.Value() - 4);
      int verdict = 1;
      if (ftype == 'P') {
        if (auto p = pgwire::ParseParseMessage(fp); !p.HasValue()) {
          verdict = -1;
        } else {
          verdict = check(p.Value().query, false, false);
          if (verdict == 1) {
            has_exec = true;
            if (p.Value().statement_name.empty()) {
              b_portals[""] = std::nullopt;
            }
            b_stmts[p.Value().statement_name] = std::move(p.Value().query);
          }
        }
      } else if (ftype == 'B') {
        if (auto p = pgwire::ParseBindMessage(fp); !p.HasValue()) {
          verdict = -1;
        } else {
          const auto sql = find_stmt(p.Value().statement_name);
          verdict = check(sql, false, false);
          if (verdict == 1) {
            if (sql.has_value()) {
              b_portals[p.Value().portal_name] =
                  std::make_pair(p.Value().statement_name, std::string(*sql));
            }
            has_exec = true;
          }
        }
      } else if (ftype == 'D') {
        if (auto p = pgwire::ParseDescribeMessage(fp); !p.HasValue()) {
          verdict = -1;
        } else {
          verdict = check(p.Value().target == 'S' ? find_stmt(p.Value().name)
                                                  : find_portal(p.Value().name),
                          true, false);
          has_exec = has_exec || verdict == 1;
        }
      } else if (ftype == 'E') {
        if (auto p = pgwire::ParseExecuteMessage(fp); !p.HasValue()) {
          verdict = -1;
        } else {
          verdict = check(find_portal(p.Value().portal_name), true, true);
          has_exec = has_exec || verdict == 1;
        }
      } else if (ftype == 'C') {
        if (auto p = pgwire::ParseCloseMessage(fp); !p.HasValue()) {
          verdict = -1;
        } else if (p.Value().target == 'S') {
          b_stmts[p.Value().name] = std::nullopt;
          for (auto& [pname, pval] : b_portals) {
            (void)pname;
            if (pval.has_value() && pval->first == p.Value().name) {
              pval = std::nullopt;
            }
          }
          for (const auto& [pname, ps] : client.portals) {
            if (ps.statement_name == p.Value().name) {
              has_exec = has_exec || portal_streaming(pname);
              b_portals.try_emplace(pname, std::nullopt);
            }
          }
        } else {
          has_exec = has_exec || portal_streaming(p.Value().name);
          b_portals[p.Value().name] = std::nullopt;
        }
      } else if (ftype == 'S' && client.ext_txn != nullptr) {
        has_exec = true;
      }
      if (verdict < 0) {
        return false;
      }
      if (verdict == 0) {
        break;
      }
      spans.emplace_back(ftype, fp);
      pos += total;
      if (ftype == 'S' || ftype == 'H') {
        break;
      }
    }
    if (spans.empty() || !has_exec) {
      return false;
    }
    std::vector<ExtendedFrame> frames;
    frames.reserve(spans.size());
    for (const auto& [t, p] : spans) {
      frames.push_back(ExtendedFrame{.type = t, .payload = std::string(p)});
    }
    const bool potential_commit =
        has_commit || (client.tx_st == 'I' && spans.back().first == 'S' &&
                       (has_dml || client.ext_txn != nullptr));
    ScheduleExtendedQuery(client, std::move(frames), all_ro && has_ro,
                          potential_commit);
    *batch_end = pos;
    return true;
  }

  static bool HasOpenPortalStream(const Client& c) {
    return std::ranges::any_of(
        c.portals, [](const auto& kv) { return kv.second.stream != nullptr; });
  }

  static bool RemainingFramesEndInSyncWithoutExec(
      const std::vector<ExtendedFrame>& frames, size_t next_idx) {
    for (size_t j = next_idx; j < frames.size(); ++j) {
      if (frames[j].type == 'S') {
        return frames[j].payload.empty();
      }
      if (frames[j].type != 'C') {
        return false;
      }
    }
    return false;
  }

  static bool RemainingInputEndsInSyncWithoutExec(std::string_view remaining,
                                                  uint32_t max_message_bytes) {
    size_t pos = 0;
    while (pos + 5 <= remaining.size()) {
      const StatusOr<uint32_t> lf = pgwire::ReadUint32(remaining, pos + 1);
      if (!lf.HasValue() || lf.Value() < 4 || lf.Value() > max_message_bytes) {
        return false;
      }
      const size_t total = static_cast<size_t>(lf.Value()) + 1;
      if (remaining.size() - pos < total) {
        return false;
      }
      const char ftype = remaining[pos];
      if (ftype == 'S') {
        return lf.Value() == 4;
      }
      if (ftype != 'C') {
        return false;
      }
      pos += total;
    }
    return false;
  }

  void ProcessInput(Client& client) {
    // Advance `consumed` instead of erase(0, total) per message to avoid O(N^2)
    // backlog memmoves.
    size_t consumed = 0;
    size_t earlier_pending_base = client.output.size() - client.out_off;
    while (!client.closing && !client.overflow) {
      if (client.in_flight || client.cur_stream != nullptr) {
        break;
      }
      if (!client.ready) {
        if (!ProcessStartup(client)) {
          break;
        }
        earlier_pending_base = client.output.size() - client.out_off;
        continue;
      }
      const size_t remaining = client.input.size() - consumed;
      if (remaining < 5) {
        break;
      }
      const StatusOr<uint32_t> lf =
          pgwire::ReadUint32(client.input, consumed + 1);
      if (!lf.HasValue()) {
        break;
      }
      const uint32_t length = lf.Value();
      if (length < 4 || length > options_.max_message_bytes) {
        Err(client,
            length < 4 ? "invalid frontend message length"
                       : "message exceeds server limit",
            length < 4 ? "08P01" : "54000", "FATAL");
        client.closing = true;
        break;
      }
      const size_t total = static_cast<size_t>(length) + 1;
      if (remaining < total) {
        break;
      }
      const char type = client.input[consumed];
      if ((!client.ext_failed || (type == 'S' && client.ext_txn != nullptr)) &&
          std::string_view("PBDECHS").find(type) != std::string_view::npos &&
          !read_workers_.empty() && !client.has_temp) {
        size_t batch_end = consumed;
        if (TryScheduleExtendedQueryBatch(client, consumed, &batch_end)) {
          consumed = batch_end;
          break;
        }
      }
      const std::string_view payload(client.input.data() + consumed + 5,
                                     length - 4);
      consumed += total;
      if (type == 'X') {
        client.closing = true;
        break;
      }
      if (type == 'H') {
        continue;
      }
      if (type == 'S') {
        HandleSyncMessage(client, false, earlier_pending_base);
        if (!client.in_flight && client.cur_stream == nullptr) {
          earlier_pending_base = client.output.size() - client.out_off;
        }
        continue;
      }
      if (client.ext_failed) {
        continue;
      }
      switch (type) {
        case 'Q':
          DestroyUnnamedPreparedAndPortal(client);
          if (payload.empty() || payload.back() != '\0') {
            Err(client, "unterminated simple query message", "08P01");
            AbortTxProto(client);
            Rfq(client);
          } else {
            ExecuteSimpleQuery(client, payload.substr(0, payload.find('\0')));
          }
          if (!client.in_flight && client.cur_stream == nullptr) {
            earlier_pending_base = client.output.size() - client.out_off;
          }
          break;
        case 'P':
          HandleParseMessage(client, payload);
          break;
        case 'B':
          HandleBindMessage(client, payload);
          break;
        case 'D':
          HandleDescribeMessage(client, payload);
          break;
        case 'E':
          HandleExecuteMessage(
              client, payload, false, nullptr, nullptr, nullptr,
              RemainingInputEndsInSyncWithoutExec(
                  std::string_view(client.input).substr(consumed),
                  options_.max_message_bytes));
          break;
        case 'C':
          HandleCloseMessage(client, payload);
          break;
        case 'd':
        case 'c':
        case 'f':
          FailExt(client, "COPY is not in progress", "08P01");
          break;
        default:
          FailExt(client, "frontend message type is not supported", "0A000");
          break;
      }
    }
    if (consumed > 0) {
      client.input.erase(0, consumed);
    }
  }

  static void CompleteStartup(Client& client) {
    Queue(client, pgwire::AuthenticationOk());
    std::string params;
    params.reserve(384);
    static constexpr auto kStatusParams =
        std::to_array<std::pair<std::string_view, std::string_view>>({
            {"server_version", kPgServerVersion},
            {"server_version_num", "160000"},
            {"server_encoding", "UTF8"},
            {"client_encoding", "UTF8"},
            {"is_superuser", "on"},
            {"default_transaction_read_only", "off"},
            {"DateStyle", "ISO, MDY"},
            {"integer_datetimes", "on"},
            {"standard_conforming_strings", "off"},
            {"TimeZone", "UTC"},
        });
    for (const auto& [k, v] : kStatusParams) {
      pgwire::AppendParameterStatus(&params, k, v);
    }
    pgwire::AppendParameterStatus(&params, "application_name",
                                  client.application_name);
    pgwire::AppendParameterStatus(&params, "session_authorization",
                                  client.user);
    Queue(client, params);
    Queue(client,
          pgwire::BackendKeyData(static_cast<uint32_t>(platform::GetPid()),
                                 client.secret));
    Queue(client, pgwire::ReadyForQuery('I'));
    {
      UdfScope udf_scope(client.id);
      ClearSessionRegistries();
    }
    client.ready = true;
  }

  struct AuthThrottleState {
    uint32_t consecutive_failures{0};
    std::chrono::steady_clock::time_point last_failure{};
    std::chrono::steady_clock::time_point lockout_until{};
  };
  static constexpr size_t kMaxAuthThrottleEntries = 4096;
  static constexpr std::chrono::seconds kAuthFailureResetWindow{300};

  bool IsAuthLockedOut(const std::string& peer_addr,
                       std::chrono::steady_clock::time_point now) const {
    if (peer_addr.empty()) {
      return false;
    }
    const auto it = auth_throttle_by_peer_.find(peer_addr);
    if (it == auth_throttle_by_peer_.end()) {
      return false;
    }
    const AuthThrottleState& state = it->second;
    return state.lockout_until != std::chrono::steady_clock::time_point{} &&
           now < state.lockout_until;
  }

  void RecordAuthFailure(const std::string& peer_addr,
                         std::chrono::steady_clock::time_point now) {
    constexpr uint32_t kAuthFailureGraceCount = 2;
    constexpr uint32_t kAuthMaxBackoffShift = 6;
    constexpr std::chrono::milliseconds kAuthBaseBackoff{250};
    constexpr std::chrono::milliseconds kAuthMaxBackoff{5000};
    if (peer_addr.empty()) {
      return;
    }
    auto it = auth_throttle_by_peer_.find(peer_addr);
    if (it == auth_throttle_by_peer_.end()) {
      if (auth_throttle_by_peer_.size() >= kMaxAuthThrottleEntries) {
        std::erase_if(auth_throttle_by_peer_, [&](const auto& entry) {
          const AuthThrottleState& s = entry.second;
          return s.last_failure != std::chrono::steady_clock::time_point{} &&
                 now - s.last_failure > kAuthFailureResetWindow &&
                 (s.lockout_until == std::chrono::steady_clock::time_point{} ||
                  now >= s.lockout_until);
        });
        if (auth_throttle_by_peer_.size() >= kMaxAuthThrottleEntries) {
          auto oldest = std::ranges::min_element(
              auth_throttle_by_peer_, [](const auto& a, const auto& b) {
                return a.second.last_failure < b.second.last_failure;
              });
          if (oldest != auth_throttle_by_peer_.end()) {
            auth_throttle_by_peer_.erase(oldest);
          }
        }
      }
      it = auth_throttle_by_peer_.try_emplace(peer_addr).first;
    }
    AuthThrottleState& state = it->second;
    if (state.last_failure != std::chrono::steady_clock::time_point{} &&
        now - state.last_failure > kAuthFailureResetWindow) {
      state.consecutive_failures = 0;
    }
    state.last_failure = now;
    ++state.consecutive_failures;
    if (state.consecutive_failures > kAuthFailureGraceCount) {
      const uint32_t shift =
          std::min(state.consecutive_failures - kAuthFailureGraceCount - 1,
                   kAuthMaxBackoffShift);
      const auto delay =
          std::min(kAuthBaseBackoff * (int64_t{1} << shift), kAuthMaxBackoff);
      state.lockout_until = now + delay;
    }
  }

  void ResetAuthFailures(const std::string& peer_addr) {
    if (!peer_addr.empty()) {
      auth_throttle_by_peer_.erase(peer_addr);
    }
  }

  static bool ValidateStartupParameters(
      const std::unordered_map<std::string, std::string>& params,
      std::string* err_msg, std::string_view* sqlstate) {
    static constexpr auto kEncodings = std::to_array<std::string_view>(
        {"utf8", "utf-8", "unicode", "sql_ascii"});
    static constexpr auto kUtcZones = std::to_array<std::string_view>(
        {"utc", "etc/utc", "gmt", "+00", "+00:00", "z"});
    auto fail = [&](std::string msg, std::string_view st) {
      *err_msg = std::move(msg);
      *sqlstate = st;
      return false;
    };
    for (const auto& [raw_name, raw_val] : params) {
      const std::string name = AsciiToLower(raw_name);
      const std::string_view trimmed = pgwire::TrimSqlAscii(raw_val);
      const std::string lower = AsciiToLower(trimmed);
      const bool is_false = SvEqualsAny(lower, {"off", "false", "0"});
      if (name == "client_encoding" &&
          std::ranges::find(kEncodings, lower) == kEncodings.end()) {
        return fail(R"(invalid value for parameter "client_encoding": ")" +
                        raw_val + "\"",
                    "28000");
      }
      if (name == "default_transaction_read_only" && !is_false) {
        return fail(
            "unsupported value for parameter \"default_transaction_read_only\""
            ": \"" +
                raw_val + "\"",
            "0A000");
      }
      if (name == "timezone" &&
          std::ranges::find(kUtcZones, lower) == kUtcZones.end()) {
        return fail(
            R"(unsupported value for parameter "TimeZone": ")" + raw_val + "\"",
            "0A000");
      }
      if (name == "datestyle") {
        bool has_iso = false, ok = !trimmed.empty();
        for (size_t pos = 0; ok && pos <= trimmed.size();) {
          const size_t comma = trimmed.find(',', pos);
          const std::string tok =
              AsciiToLower(pgwire::TrimSqlAscii(trimmed.substr(
                  pos, comma == std::string_view::npos ? std::string_view::npos
                                                       : comma - pos)));
          if (tok == "iso") {
            has_iso = true;
          } else if (!SvEqualsAny(tok, {"mdy", "dmy", "ymd"})) {
            ok = false;
          }
          if (comma == std::string_view::npos) {
            break;
          }
          pos = comma + 1;
        }
        if (!has_iso || !ok) {
          return fail(R"(unsupported value for parameter "DateStyle": ")" +
                          raw_val + "\"",
                      "0A000");
        }
      } else if (name == "options" && !trimmed.empty()) {
        return fail(
            "unsupported startup parameter \"options\": command-line options "
            "are not supported",
            "0A000");
      } else if (name == "standard_conforming_strings" && !is_false) {
        return fail(
            "unsupported value for parameter \"standard_conforming_strings\": "
            "\"" +
                raw_val + "\"",
            "0A000");
      }
    }
    return true;
  }

  bool ProcessStartup(Client& client) {
    auto fail = [&](std::string_view msg, std::string_view st,
                    size_t consume = 0) {
      if (consume > 0) {
        client.input.erase(0, consume);
      }
      Err(client, msg, st, "FATAL");
      client.closing = true;
      return false;
    };
    if (client.auth_stage != Client::AuthStage::kNone) {
      if (client.input.size() < 5) {
        return false;
      }
      const StatusOr<uint32_t> pw_lf = pgwire::ReadUint32(client.input, 1);
      if (!pw_lf.HasValue()) {
        return false;
      }
      const uint32_t pw_len = pw_lf.Value();
      if (pw_len < 4 || pw_len > kMaxPreAuthInputBytes - 1) {
        return fail("invalid password message", "08P01");
      }
      const size_t total = static_cast<size_t>(pw_len) + 1;
      if (client.input.size() < total) {
        return false;
      }
      const std::string_view payload(client.input.data() + 5, pw_len - 4);
      if (client.input[0] != 'p') {
        return fail("invalid password message", "08P01", total);
      }
      if (client.auth_stage == Client::AuthStage::kCleartextPassword) {
        if (payload.empty() || payload.back() != '\0' ||
            payload.find('\0') != payload.size() - 1) {
          return fail("invalid password message", "08P01", total);
        }
        const auto now = std::chrono::steady_clock::now();
        if (IsAuthLockedOut(client.peer_addr, now)) {
          return fail("too many failed authentication attempts; retry later",
                      "28P01", total);
        }
        const bool ok = pgwire::ConstantTimeBytesEqual(
            payload.substr(0, payload.size() - 1), options_.password);
        client.input.erase(0, total);
        if (!ok) {
          RecordAuthFailure(client.peer_addr, now);
          return fail("password authentication failed", "28P01");
        }
        ResetAuthFailures(client.peer_addr);
        client.auth_stage = Client::AuthStage::kNone;
        CompleteStartup(client);
        return true;
      }
      if (client.scram == nullptr) {
        return fail("SCRAM session uninitialized", "XX000", total);
      }
      if (client.auth_stage == Client::AuthStage::kScramInitial) {
        std::array<uint8_t, 18> nonce_raw{};
        std::array<uint8_t, 16> salt_raw{};
        if (!FillCsprngBytes(nonce_raw.data(), nonce_raw.size()) ||
            !FillCsprngBytes(salt_raw.data(), salt_raw.size())) {
          return fail("entropy source unavailable", "53000", total);
        }
        const StatusOr<std::string> server_first =
            client.scram->HandleClientFirst(
                payload, pgwire::Base64Encode(nonce_raw), salt_raw, 4096);
        client.input.erase(0, total);
        if (!server_first.HasValue()) {
          return fail(
              server_first.GetStatus().GetMessage(),
              server_first.GetStatus().GetCode() == StatusCode::kNotImplemented
                  ? "28P01"
                  : "08P01");
        }
        Queue(client, pgwire::AuthenticationSASLContinue(server_first.Value()));
        client.auth_stage = Client::AuthStage::kScramFinal;
        return true;
      }
      if (client.auth_stage == Client::AuthStage::kScramFinal) {
        const auto now = std::chrono::steady_clock::now();
        if (IsAuthLockedOut(client.peer_addr, now)) {
          return fail("too many failed authentication attempts; retry later",
                      "28P01", total);
        }
        const auto verified =
            client.scram->VerifyClientFinal(payload, options_.password);
        client.input.erase(0, total);
        client.scram.reset();
        if (verified.status ==
            pgwire::ScramSha256Session::VerifyStatus::kProtocolError) {
          return fail(verified.payload, "08P01");
        }
        if (verified.status ==
            pgwire::ScramSha256Session::VerifyStatus::kAuthFailed) {
          RecordAuthFailure(client.peer_addr, now);
          return fail(verified.payload, "28P01");
        }
        ResetAuthFailures(client.peer_addr);
        client.auth_stage = Client::AuthStage::kNone;
        Queue(client, pgwire::AuthenticationSASLFinal(verified.payload));
        CompleteStartup(client);
        return true;
      }
    }
    if (client.input.size() < 4) {
      return false;
    }
    const StatusOr<uint32_t> lf = pgwire::ReadUint32(client.input, 0);
    if (!lf.HasValue()) {
      return false;
    }
    const uint32_t length = lf.Value();
    if (length < 8 || length > kMaxPreAuthInputBytes) {
      return fail("invalid startup packet", "08P01");
    }
    if (client.input.size() >= 8) {
      const StatusOr<uint32_t> early = pgwire::ReadUint32(client.input, 4);
      if (early.HasValue() && (early.Value() == pgwire::kSSLRequestCode ||
                               early.Value() == pgwire::kGSSEncRequestCode)) {
        const bool is_ssl = early.Value() == pgwire::kSSLRequestCode;
        client.input.erase(0, 8);
        if (is_ssl && HasTlsConfigured() && !client.tls_active &&
            !client.tls_up && !client.tls_hs) {
          if (client.reply_socket) {
            client.reply_socket->MarkTlsEnabled();
          }
          client.tls_up = true;
          Queue(client, "S");
          return false;
        }
        Queue(client, "N");
        return true;
      }
    }
    if (client.input.size() < length) {
      return false;
    }
    const std::string_view packet(client.input.data(), length);
    const StatusOr<uint32_t> code = pgwire::ReadUint32(packet, 4);
    if (!code.HasValue()) {
      return fail("invalid startup packet", "08P01");
    }
    if (code.Value() == pgwire::kCancelRequestCode) {
      if (length == 16) {
        const StatusOr<uint32_t> pid = pgwire::ReadUint32(packet, 8);
        const StatusOr<uint32_t> sec = pgwire::ReadUint32(packet, 12);
        if (pid.HasValue() && sec.HasValue() &&
            std::cmp_equal(pid.Value(), platform::GetPid())) {
          HandleCancelRequest(client.fd, sec.Value());
        }
      }
      client.input.erase(0, length);
      client.closing = true;
      return false;
    }
    std::string parse_err;
    auto startup = pgwire::ParseStartupPacket(packet, &parse_err);
    client.input.erase(0, length);
    if (!startup) {
      return fail(parse_err, "08P01");
    }
    if ((startup->protocol_version >> 16U) !=
        pgwire::kProtocolVersion30 >> 16U) {
      return fail("only PostgreSQL protocol v3 is supported", "0A000");
    }
    const auto user = startup->parameters.find("user");
    if (user == startup->parameters.end() || user->second.empty()) {
      return fail("startup packet must include a user", "28000");
    }
    const bool enforce_remote_tls =
        !IsLoopbackListenAddress(options_.listen_address) &&
        HasTlsConfigured() && !options_.allow_insecure_remote;
    if (!client.tls_active && (options_.require_tls || enforce_remote_tls)) {
      return fail("TLS encryption is required for this connection", "28000");
    }
    if ((startup->protocol_version & 0xffffU) >
        (pgwire::kProtocolVersion30 & 0xffffU)) {
      std::vector<std::string> unsup;
      for (const auto& [k, v] : startup->parameters) {
        (void)v;
        if (k.starts_with("_pq_.")) {
          unsup.push_back(k);
        }
      }
      Queue(client, pgwire::NegotiateProtocolVersion(pgwire::kProtocolVersion30,
                                                     unsup));
    }
    for (const auto& [k, v] : startup->parameters) {
      if (!IsValidUtf8Text(k) || !IsValidUtf8Text(v)) {
        return fail("invalid byte sequence for encoding \"UTF8\"", "22021");
      }
    }
    client.user = user->second;
    const auto db = startup->parameters.find("database");
    client.database =
        db == startup->parameters.end() ? client.user : db->second;
    if (const auto app = startup->parameters.find("application_name");
        app != startup->parameters.end()) {
      client.application_name = app->second;
    }
    std::string param_err;
    std::string_view param_st;
    if (!ValidateStartupParameters(startup->parameters, &param_err,
                                   &param_st)) {
      return fail(param_err, param_st);
    }
    if (!options_.password.empty()) {
      if (IsAuthLockedOut(client.peer_addr, std::chrono::steady_clock::now())) {
        return fail("too many failed authentication attempts; retry later",
                    "28P01");
      }
      if (options_.auth_method == PostgresAuthMethod::kScramSha256) {
        client.scram = std::make_unique<pgwire::ScramSha256Session>();
        client.auth_stage = Client::AuthStage::kScramInitial;
        Queue(client, pgwire::AuthenticationSASL({"SCRAM-SHA-256"}));
      } else {
        Queue(client, pgwire::AuthenticationCleartextPassword());
        client.auth_stage = Client::AuthStage::kCleartextPassword;
      }
      return true;
    }
    CompleteStartup(client);
    return true;
  }

  static void SendCachedLiteralReply(Client& c, const std::string& resp) {
    if (c.overflow) {
      return;
    }
    if (c.tls_active || c.tls_up || c.tls_hs || !c.output.empty()) {
      Queue(c, resp);
      return;
    }
    ssize_t sent = 0;
    do {
      sent = platform::SendNoSignal(c.fd, resp.data(), resp.size());
    } while (sent < 0 && errno == EINTR);
    if (std::cmp_equal(sent, resp.size())) {
      return;
    }
    if (sent > 0) {
      Queue(c, resp);
      if (!c.overflow) {
        c.out_off = static_cast<size_t>(sent);
      }
    } else if (sent < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
      Queue(c, resp);
    } else {
      c.overflow = true;
      c.closing = true;
    }
  }

  static std::string MakeExtendedLiteralCacheKey(
      std::string_view sql, bool emit_desc,
      const std::vector<uint16_t>& result_formats) {
    // Leading NUL keeps Extended Query keys disjoint from Simple Query SQL.
    std::string key;
    key.reserve(5 + result_formats.size() * 2 + sql.size());
    key.push_back('\0');
    key.push_back('E');
    key.push_back(emit_desc ? '1' : '0');
    pgwire::AppendUint16(&key, static_cast<uint16_t>(result_formats.size()));
    for (const uint16_t fmt : result_formats) {
      pgwire::AppendUint16(&key, fmt);
    }
    key.append(sql);
    return key;
  }

  bool TryCachedQueryPacket(Client& c, std::string_view packet) {
    if (!c.ready || c.closing || c.cancel_requested || c.overflow ||
        c.in_flight || c.cur_stream != nullptr || c.ext_failed ||
        c.tx_st != 'I' || c.transaction != nullptr || c.dur_lsn != 0 ||
        c.has_temp || packet.size() < 6 || packet[0] != 'Q' ||
        packet.back() != '\0') {
      return false;
    }
    const auto length = pgwire::ReadUint32(packet, 1);
    if (!length.HasValue() || length.Value() < 5 ||
        length.Value() > options_.max_message_bytes ||
        static_cast<size_t>(length.Value()) + 1 != packet.size()) {
      return false;
    }
    const std::string_view sql = packet.substr(5, packet.size() - 6);
    if (sql.find('\0') != std::string_view::npos) {
      return false;
    }
    const auto found = c.lit_cache.find(sql);
    if (found == c.lit_cache.end()) {
      return false;
    }
    DestroyUnnamedPreparedAndPortal(c);
    cached_cnt_.fetch_add(1, kMoRlx);
    SendCachedLiteralReply(c, found->second);
    return true;
  }

  static void DestroyUnnamedPreparedAndPortal(Client& client) {
    if (!client.prepared_statements.empty()) {
      client.prepared_statements.erase("");
    }
    if (!client.portals.empty()) {
      if (auto it = client.portals.find(""); it != client.portals.end()) {
        AbortStream(client, it->second.stream);
        client.portals.erase(it);
      }
    }
  }

  void AbortSimpleQuery(Client& c, std::string_view msg, std::string_view st,
                        std::optional<size_t> pos = std::nullopt) {
    if (c.transaction) {
      AbortTx(c);
      c.tx_st = 'E';
    }
    Err(c, msg, st, "ERROR", pos);
    Rfq(c);
  }

  static bool TouchesCatalogOrUserTable(std::string_view sql,
                                        std::string_view cmd) {
    return IsCatalogCommand(cmd) ||
           SvEqualsAny(cmd, {"INSERT", "UPDATE", "DELETE", "MERGE", "TRUNCATE",
                             "REPLACE"}) ||
           (cmd == "COPY" && IsCopyFrom(sql));
  }

  void ExecuteSimpleQuery(Client& c, std::string_view sql) {
    if (c.cancel_requested) {
      c.cancel_requested = false;
      AbortSimpleQuery(c, "canceling statement due to user request", "57014");
      return;
    }
    auto split = pgwire::SplitSqlStatementsWithPositions(sql);
    if (!split.HasValue()) {
      Err(c, StatusMessage(split.GetStatus()), "54000");
      Rfq(c);
      return;
    }
    const auto stmts = std::move(split).MoveValue();
    if (stmts.empty()) {
      Queue(c, pgwire::EmptyQueryResponse());
      Rfq(c);
      return;
    }
    // Syntax-check multi-statement messages up front so a trailing error never
    // leaves an earlier BEGIN ... COMMIT committed (PostgreSQL §54.2.2.1).
    if (stmts.size() > 1 && c.tx_st != 'E') {
      std::unordered_set<std::string> validated_fps;
      for (const pgwire::SqlStatement& stmt : stmts) {
        const std::string cmd = UppercaseCommand(stmt.text);
        if (IsBeginStatement(stmt.text)) {
          if (!ParseBeginAccessMode(stmt.text).ok) {
            AbortSimpleQuery(c, "syntax error at or near \"" + stmt.text + "\"",
                             "42601");
            return;
          }
          continue;
        }
        if (SvEqualsAny(
                cmd, {"COMMIT", "END", "ROLLBACK", "ABORT", "SET", "COPY"})) {
          continue;
        }
        std::string_view target = stmt.text;
        pgwire::SqlStatement pos_stmt = stmt;
        if (cmd == "EXPLAIN") {
          if (const auto exp = ParseExplain(stmt.text); exp.has_value()) {
            if (!exp->error.empty()) {
              AbortSimpleQuery(c, exp->error, "42601");
              return;
            }
            target = exp->query;
            pos_stmt.text = std::string(exp->query);
            pos_stmt.position +=
                static_cast<size_t>(exp->query.data() - stmt.text.data());
          }
        }
        const SqlTemplate tpl = ExtractSqlTemplate(target);
        if (tpl.templatable && validated_fps.contains(tpl.fingerprint)) {
          continue;
        }
        const GoogleSqlParseResult chk = GoogleSqlFrontend::Parse(target);
        if (!chk.ok && !chk.retryable) {
          const std::string err =
              chk.error.empty() ? "syntax error" : chk.error;
          AbortSimpleQuery(c, err, "42601",
                           FindSqlErrorPositionInLines(err, pos_stmt, 0));
          return;
        }
        if (chk.ok && tpl.templatable) {
          validated_fps.insert(tpl.fingerprint);
        }
      }
    }
    if (ddl_sessions_.load(kMoAcq) != 0 && !c.blk_ddl &&
        std::ranges::any_of(stmts, [](const pgwire::SqlStatement& s) {
          return TouchesCatalogOrUserTable(s.text, UppercaseCommand(s.text));
        })) {
      AbortSimpleQuery(
          c, "catalog change in progress in another session; retry", "55006");
      return;
    }
    if (stmts.size() == 1) {
      const std::string cmd = UppercaseCommand(stmts[0].text);
      if (c.transaction == nullptr && (IsBeginStatement(stmts[0].text) ||
                                       cmd == "ROLLBACK" || cmd == "ABORT")) {
        ExecuteStatements(c, stmts, false, nullptr, 0, nullptr, 0, nullptr,
                          true);
        return;
      }
      if (c.tx_st == 'I' && c.transaction == nullptr && c.dur_lsn == 0 &&
          !c.has_temp) {
        if (auto it = c.lit_cache.find(stmts[0].text);
            it != c.lit_cache.end()) {
          cached_cnt_.fetch_add(1, kMoRlx);
          SendCachedLiteralReply(c, it->second);
          return;
        }
      }
    }
    if (c.tx_st == 'I' && IsReadOnly(stmts) && !c.has_temp) {
      ScheduleReadQuery(c, stmts);
      return;
    }
    const bool has_open_txn_portal =
        std::ranges::any_of(c.portals, [](const auto& kv) {
          return kv.second.stream != nullptr && kv.second.stream->in_client_txn;
        });
    if (!c.has_temp && !has_open_txn_portal && !read_workers_.empty() &&
        std::ranges::all_of(stmts, [](const pgwire::SqlStatement& s) {
          return SvEqualsAny(
              UppercaseCommand(s.text),
              {"SELECT", "INSERT", "UPDATE", "DELETE", "MERGE", "BEGIN",
               "START", "COMMIT", "END", "ROLLBACK", "ABORT", "SET"});
        })) {
      ScheduleSessionQuery(c, stmts);
      return;
    }
    if (std::ranges::any_of(stmts,
                            [](const pgwire::SqlStatement& s) {
                              return IsCatalogCommand(UppercaseCommand(s.text));
                            }) &&
        HasUnquiescedSessionForCatalogChange(c)) {
      if (c.transaction) {
        EndOpenBlockDdl(c);
      }
      AbortSimpleQuery(c, "catalog change requires quiescent sessions; retry",
                       "55006");
      return;
    }
    ExecuteStatements(c, stmts, false, nullptr, 0, nullptr, 0, nullptr, true);
  }

  void FailExt(Client& c, std::string_view msg, std::string_view st,
               bool abort_tx_block = true,
               std::optional<size_t> pos = std::nullopt) {
    c.ext_failed = true;
    Err(c, msg, st, "ERROR", pos);
    if (abort_tx_block) {
      AbortExtTx(c);
      AbortTxProto(c);
    }
  }

  bool CheckNotAbortedExtended(Client& c, std::string_view sql,
                               bool stream_live = false) {
    if (c.tx_st == 'E' &&
        (stream_live ||
         !IsSingleTransactionControlAllowedInAbortedBlock(sql))) {
      FailExt(c,
              "current transaction is aborted, commands ignored until end of "
              "transaction block",
              "25P02");
      return false;
    }
    return true;
  }

  void FailMissingPreparedOrPortal(Client& c, char target,
                                   std::string_view name) {
    if (c.tx_st == 'E') {
      FailExt(c,
              "current transaction is aborted, commands ignored until end of "
              "transaction block",
              "25P02");
      return;
    }
    FailExt(
        c,
        target == 'S'
            ? "prepared statement \"" + std::string(name) + "\" does not exist"
            : "portal \"" + std::string(name) + "\" does not exist",
        target == 'S' ? "26000" : "34000");
  }

  static bool IsSingleTransactionControlAllowedInAbortedBlock(
      std::string_view query) {
    auto split = pgwire::SplitSqlStatementsWithPositions(query);
    if (!split.HasValue() || split.Value().size() != 1) {
      return false;
    }
    const std::string& text = split.Value()[0].text;
    const std::string cmd = UppercaseCommand(text);
    const ParsedTransactionModes m = IsBeginStatement(text)
                                         ? ParseBeginAccessMode(text)
                                         : ParsedTransactionModes{.ok = false};
    return (m.ok && !m.unsupported) ||
           SvEqualsAny(cmd, {"ROLLBACK", "ABORT", "COMMIT", "END"});
  }

  void ReportExtendedProbeError(Client& c, const Status& st,
                                const SqlEngine& engine, TxCtx* ctx,
                                std::string_view metadata_sql,
                                std::string error = {}) {
    if (error.empty()) {
      error =
          engine.LastError().empty() ? StatusMessage(st) : engine.LastError();
    }
    const std::string_view sqlstate =
        ServerSqlStateForStatus(st, error, "42601", engine.LastStatementType());
    std::optional<size_t> pos;
    EnrichUndefinedColumnError(metadata_sql, ctx, 0, sqlstate, &error, &pos);
    FailExt(c, error, sqlstate, true, pos);
  }

  template <typename OnSuccess, typename OnError>
  bool ExecuteExtendedProbe(Client& c, std::string_view probe_sql,
                            const std::vector<Value>* exec_params,
                            bool include_ext_implicit,
                            std::string_view exception_ctx,
                            bool suppress_exceptions, SqlEngine* pooled_engine,
                            ReplySocket* cancel_socket, bool* cancelled_out,
                            OnSuccess&& on_success, OnError&& on_error,
                            bool* probe_cancelled_out = nullptr,
                            bool bypass_plan_cache = false) {
    try {
      SqlCpuGuard sql_affinity;
      UdfScope udf_scope(c.id);
      // ScopedPreparedPlanSession(nullptr) falls back to the thread-local
      // cache, so isolate dummy-parameter probes in a throwaway session cache
      // (preventing volatile_fingerprints and compiled-plan pollution).
      std::optional<PreparedPlanSessionCache> probe_cache;
      if (bypass_plan_cache) {
        probe_cache.emplace();
      }
      PlanScope plan_cache_scope(bypass_plan_cache ? &*probe_cache
                                                   : c.plan_cache.get());
      PlanCacheStats().pgwire_probe_executions.fetch_add(
          1, std::memory_order_relaxed);
      std::unique_ptr<TxCtx> owned_txn;
      TxCtx* ctx = c.transaction.get();
      if (ctx == nullptr && include_ext_implicit) {
        ctx = c.ext_txn.get();
      }
      if (ctx == nullptr) {
        owned_txn = std::make_unique<TxCtx>(database_->BeginReadOnlyContext());
        ctx = owned_txn.get();
      }
      ActiveTxGuard active_txn_guard(cancel_socket, &ctx->txn_);
      std::optional<SqlEngine> local_engine;
      SqlEngine& engine = pooled_engine != nullptr
                              ? *pooled_engine
                              : local_engine.emplace(*database_);
      engine.SetCapturePipelineExplain(false);
      const bool prev_bypass_plan_cache = engine.BypassPlanCache();
      if (bypass_plan_cache) {
        engine.SetBypassPlanCache(true);
      }
      ScopeExit restore_bypass([&]() noexcept {
        engine.SetBypassPlanCache(prev_bypass_plan_cache);
      });
      StatusOr<QueryResult> executed =
          ExecuteServerSql(engine, *ctx, probe_sql, exec_params);
      active_txn_guard.Reset();
      if (!executed.HasValue()) {
        if (executed.GetStatus() == Status::kQueryCanceled &&
            cancel_socket != nullptr && cancel_socket->IsCancelled()) {
          if (cancelled_out != nullptr) {
            *cancelled_out = true;
          }
          if (probe_cancelled_out != nullptr) {
            *probe_cancelled_out = true;
          }
          FailExt(c, "canceling statement due to user request", "57014");
          return false;
        }
        return on_error(executed.GetStatus(), engine, *ctx);
      }
      return on_success(executed.Value(), *ctx);
    } catch (...) {
      if (!suppress_exceptions) {
        const Status f = StatusFromCurrentException(std::string(exception_ctx));
        FailExt(c, f.GetMessage(), SqlStateForStatus(f, "XX000"));
      }
      return false;
    }
  }

  template <typename ParseFn, typename Msg>
  bool ParseExt(Client& c, std::string_view payload, ParseFn fn, Msg* out) {
    auto res = fn(payload);
    if (!res.HasValue()) {
      FailExt(c, StatusMessage(res.GetStatus()), "08P01");
      return false;
    }
    *out = std::move(res).MoveValue();
    return true;
  }

  bool SplitExt(Client& c, std::string_view sql,
                std::vector<pgwire::SqlStatement>* out) {
    auto split = pgwire::SplitSqlStatementsWithPositions(sql);
    if (!split.HasValue()) {
      FailExt(c, StatusMessage(split.GetStatus()), "54000");
      return false;
    }
    *out = std::move(split).MoveValue();
    return true;
  }

  bool ValidateParsedSyntax(std::string_view sql, std::string_view cmd,
                            std::string* error_out) {
    static constexpr uint8_t kValidatedExact = 1;
    static constexpr uint8_t kValidatedTemplate = 2;
    std::string cache_key;
    uint8_t required_kind = 0;
    if (!IsCatalogCommand(cmd) && IsSafeForTemplateParseCache(sql)) {
      try {
        const SqlTemplate tpl = ExtractSqlTemplate(sql);
        if (tpl.templatable && !tpl.fingerprint.empty()) {
          cache_key = tpl.fingerprint;
          required_kind = kValidatedTemplate;
        } else if (tpl.parameters.empty() && !sql.empty()) {
          cache_key = std::string(sql);
          required_kind = kValidatedExact;
        }
      } catch (const std::exception&) {
        required_kind = 0;
      }
    }
    const bool cache_eligible =
        required_kind != 0 &&
        cache_key.size() <= ShardedFingerprintCache<uint8_t>::kMaxKeyBytes;
    if (cache_eligible) {
      if (const auto cached = validated_parse_cache_.Find(cache_key);
          cached.has_value() && *cached >= required_kind) {
        return true;
      }
    }
    const GoogleSqlParseResult chk = GoogleSqlFrontend::Parse(sql);
    if (!chk.ok && !chk.retryable) {
      *error_out = chk.error.empty() ? "syntax error" : chk.error;
      return false;
    }
    if (chk.ok && cache_eligible) {
      validated_parse_cache_.Store(cache_key, required_kind);
    }
    return true;
  }

  static bool CanCacheDescribe(const Client& c) noexcept {
    return !c.blk_ddl && !c.ext_ddl && !c.has_temp;
  }

  void InvalidateStalePreparedMetadata(
      Client::PreparedStatementState& ps) const noexcept {
    const uint64_t epoch = database_->SchemaEpoch();
    if (ps.cached_describe.has_value() &&
        ps.cached_describe->schema_epoch != epoch) {
      ps.cached_describe.reset();
    }
    if (ps.result_column_types.has_value() &&
        (!ps.result_column_types_epoch.has_value() ||
         *ps.result_column_types_epoch != epoch)) {
      ps.result_column_types.reset();
      ps.result_column_types_epoch.reset();
    }
  }

  void InvalidateStaleUndescribedPortalTypes(
      const Client& c, Client::PortalState& portal) const noexcept {
    if (!portal.described && portal.result_column_types.has_value() &&
        (!CanCacheDescribe(c) ||
         !portal.result_column_types_epoch.has_value() ||
         *portal.result_column_types_epoch != database_->SchemaEpoch())) {
      portal.result_column_types.reset();
      portal.result_column_types_epoch.reset();
    }
  }

  void HandleParseMessage(Client& c, std::string_view payload,
                          bool in_worker = false,
                          SqlEngine* pooled_engine = nullptr,
                          ReplySocket* cancel_socket = nullptr,
                          bool* cancelled_out = nullptr) {
    (void)in_worker;
    (void)pooled_engine;
    (void)cancel_socket;
    (void)cancelled_out;
    pgwire::ParseMessage msg;
    if (!ParseExt(c, payload, pgwire::ParseParseMessage, &msg) ||
        !CheckNotAbortedExtended(c, msg.query)) {
      return;
    }
    if (msg.statement_name.empty()) {
      DestroyUnnamedPreparedAndPortal(c);
    } else if (c.prepared_statements.contains(msg.statement_name)) {
      FailExt(
          c, "prepared statement \"" + msg.statement_name + "\" already exists",
          "42P05");
      return;
    }
    std::vector<pgwire::SqlStatement> stmts;
    if (!SplitExt(c, msg.query, &stmts)) {
      return;
    }
    if (stmts.size() > 1) {
      FailExt(c, "cannot insert multiple commands into a prepared statement",
              "42601");
      return;
    }
    if (options_.max_prepared_statements > 0 &&
        !c.prepared_statements.contains(msg.statement_name) &&
        c.prepared_statements.size() >= options_.max_prepared_statements) {
      FailExt(c, "too many prepared statements in session", "53200");
      return;
    }
    for (const uint32_t oid : msg.param_types) {
      if (!pgwire::IsSupportedPgTypeOid(oid)) {
        FailExt(c, "type with OID " + std::to_string(oid) + " does not exist",
                "42704");
        return;
      }
    }
    const size_t max_inferred = MaxUnquotedParamIndex(msg.query);
    if (max_inferred > kMaxBindParameterIndex) {
      FailExt(c, "bind parameter index out of range", "08P01");
      return;
    }
    msg.param_types.resize(max_inferred, 0U);
    if (stmts.size() == 1) {
      const std::string& stmt_sql = stmts[0].text;
      const std::string cmd = UppercaseCommand(stmt_sql);
      if (!IsBeginStatement(stmt_sql) &&
          !SvEqualsAny(cmd, {"COMMIT", "END", "ROLLBACK", "ABORT", "SET"})) {
        if (cmd == "COPY") {
          FailExt(c, "COPY is not supported", "0A000");
          return;
        }
        const size_t param_count = msg.param_types.size();
        std::string expanded_sql;
        std::string_view check_sql = stmt_sql;
        if (param_count > 0) {
          InferPreparedParamTypes(c, stmt_sql, param_count, &msg.param_types);
          const std::vector<Value> dummy_params =
              DummyDescribeParamValues(msg.param_types, nullptr);
          expanded_sql =
              ExpandParameterizedMetadataSql(stmt_sql, &dummy_params);
          check_sql = expanded_sql;
        }
        std::string_view syntax_sql = check_sql;
        std::string syntax_cmd = cmd;
        if (cmd == "EXPLAIN") {
          if (const auto exp = ParseExplain(check_sql); exp.has_value()) {
            if (!exp->error.empty()) {
              FailExt(c, exp->error, "42601");
              return;
            }
            if (exp->query.empty()) {
              FailExt(c, "EXPLAIN requires a statement", "42601");
              return;
            }
            syntax_sql = exp->query;
            syntax_cmd = UppercaseCommand(exp->query);
          }
        }
        std::string parse_err;
        if (!ValidateParsedSyntax(syntax_sql, syntax_cmd, &parse_err)) {
          FailExt(c, parse_err, "42601");
          return;
        }
      }
    }
    c.prepared_statements.insert_or_assign(
        std::move(msg.statement_name),
        Client::PreparedStatementState{
            .query = std::move(msg.query),
            .param_types = std::move(msg.param_types),
            .result_column_types = std::nullopt,
        });
    Queue(c, pgwire::ParseComplete());
  }

  void HandleBindMessage(Client& c, std::string_view payload,
                         bool in_worker = false,
                         SqlEngine* pooled_engine = nullptr,
                         ReplySocket* cancel_socket = nullptr,
                         bool* cancelled_out = nullptr) {
    (void)in_worker;
    pgwire::BindMessage msg;
    if (!ParseExt(c, payload, pgwire::ParseBindMessage, &msg)) {
      return;
    }
    auto it = c.prepared_statements.find(msg.statement_name);
    if (it == c.prepared_statements.end()) {
      FailMissingPreparedOrPortal(c, 'S', msg.statement_name);
      return;
    }
    if (!CheckNotAbortedExtended(c, it->second.query)) {
      return;
    }
    InvalidateStalePreparedMetadata(it->second);
    if (!msg.portal_name.empty() && c.portals.contains(msg.portal_name)) {
      FailExt(c, "cursor \"" + msg.portal_name + "\" already exists", "42P03");
      return;
    }
    if (options_.max_portals > 0 && !c.portals.contains(msg.portal_name) &&
        c.portals.size() >= options_.max_portals) {
      FailExt(c, "too many portals in session", "53200");
      return;
    }
    const size_t expected_params = it->second.param_types.size();
    if (expected_params > kMaxBindParameterIndex) {
      FailExt(c, "bind parameter index out of range", "08P01");
      return;
    }
    if (msg.params.size() != expected_params) {
      FailExt(c,
              "bind message supplies " + std::to_string(msg.params.size()) +
                  " parameters, but prepared statement \"" +
                  msg.statement_name + "\" requires " +
                  std::to_string(expected_params),
              "08P01");
      return;
    }
    StatusOr<std::vector<Value>> bound_or =
        pgwire::DecodeAndValidateBoundSqlParameters(
            it->second.query, it->second.param_types, msg.param_formats,
            msg.params, MaxBoundSqlBytes());
    if (!bound_or.HasValue()) {
      const std::string err = StatusMessage(bound_or.GetStatus());
      FailExt(c, err, BindErrorSqlState(err));
      return;
    }
    std::vector<Value> bound_params = std::move(bound_or).MoveValue();
    if (msg.result_formats.size() > 1) {
      bool checked_from_cache = false;
      if (CanCacheDescribe(c) && it->second.cached_describe.has_value()) {
        const auto& cached = *it->second.cached_describe;
        checked_from_cache = true;
        if (cached.is_select &&
            msg.result_formats.size() != cached.columns.size()) {
          FailExt(c,
                  "bind message has " +
                      std::to_string(msg.result_formats.size()) +
                      " result formats but query has " +
                      std::to_string(cached.columns.size()) + " columns",
                  "08P01");
          return;
        }
      }
      if (!checked_from_cache) {
        std::vector<pgwire::SqlStatement> stmts;
        if (!SplitExt(c, it->second.query, &stmts)) {
          return;
        }
        if (stmts.size() == 1 && IsSelectStatement(stmts)) {
          const std::string probe_sql =
              BuildDescribeProbeSql(stmts[0].text, IsReadOnly(stmts));
          const std::string meta_sql =
              ExpandParameterizedMetadataSql(probe_sql, &bound_params);
          bool format_mismatch = false, probe_cancelled = false;
          size_t col_count = 0;
          if (!ExecuteExtendedProbe(
                  c, probe_sql, &bound_params, false, "statement bind probe",
                  true, pooled_engine, cancel_socket, cancelled_out,
                  [&](QueryResult& result, TxCtx&) {
                    if (result.Statement() &&
                        *result.Statement() == StatementType::kSelect) {
                      const size_t n =
                          ResolveResultColumnNames(meta_sql, result).size();
                      if (msg.result_formats.size() != n) {
                        format_mismatch = true;
                        col_count = n;
                        return false;
                      }
                    }
                    return true;
                  },
                  [](const Status&, const SqlEngine&, TxCtx&) { return true; },
                  &probe_cancelled)) {
            if (probe_cancelled) {
              return;
            }
            if (format_mismatch) {
              FailExt(c,
                      "bind message has " +
                          std::to_string(msg.result_formats.size()) +
                          " result formats but query has " +
                          std::to_string(col_count) + " columns",
                      "08P01");
              return;
            }
          }
        }
      }
    }
    Client::PortalState portal;
    portal.statement_name = msg.statement_name;
    portal.query = it->second.query;
    portal.bound_params = std::move(bound_params);
    portal.has_bound_params = (expected_params > 0);
    portal.result_formats = std::move(msg.result_formats);
    if (CanCacheDescribe(c) && it->second.result_column_types.has_value() &&
        it->second.result_column_types_epoch.has_value() &&
        *it->second.result_column_types_epoch == database_->SchemaEpoch()) {
      portal.result_column_types = it->second.result_column_types;
      portal.result_column_types_epoch = it->second.result_column_types_epoch;
    }
    portal.select_param_oids = ExtractBareParamSelectColumnOids(
        it->second.query, it->second.param_types);
    portal.source_has_params = (expected_params > 0);
    if (auto existing = c.portals.find(msg.portal_name);
        existing != c.portals.end()) {
      AbortStream(c, existing->second.stream);
    }
    c.portals.insert_or_assign(std::move(msg.portal_name), std::move(portal));
    Queue(c, pgwire::BindComplete());
  }

  void HandleCloseMessage(Client& c, std::string_view payload) {
    pgwire::CloseMessage msg;
    if (!ParseExt(c, payload, pgwire::ParseCloseMessage, &msg)) {
      return;
    }
    if (msg.target == 'S') {
      c.prepared_statements.erase(msg.name);
      for (auto it = c.portals.begin(); it != c.portals.end();) {
        if (it->second.statement_name == msg.name) {
          AbortStream(c, it->second.stream);
          it = c.portals.erase(it);
        } else {
          ++it;
        }
      }
    } else if (auto it = c.portals.find(msg.name); it != c.portals.end()) {
      AbortStream(c, it->second.stream);
      c.portals.erase(it);
    }
    Queue(c, pgwire::CloseComplete());
  }

  static void FillNullTypesFromExpected(const std::vector<ValueType>* expected,
                                        std::vector<ValueType>* probed) {
    if (expected == nullptr || expected->size() != probed->size()) {
      return;
    }
    for (size_t i = 0; i < probed->size(); ++i) {
      if ((*probed)[i] == ValueType::kNull &&
          (*expected)[i] != ValueType::kNull) {
        (*probed)[i] = (*expected)[i];
      }
    }
  }

  static bool CheckCancelOrPullError(const Status& st,
                                     const ReplySocket* cancel_socket,
                                     bool* cancelled_out, std::string* msg_out,
                                     std::string_view* sqlstate_out) {
    if (st == Status::kSuccess) {
      return true;
    }
    const bool cancelled = st == Status::kQueryCanceled &&
                           cancel_socket != nullptr &&
                           cancel_socket->IsCancelled();
    if (cancelled && cancelled_out != nullptr) {
      *cancelled_out = true;
    }
    *msg_out =
        cancelled ? "canceling statement due to user request" : st.GetMessage();
    *sqlstate_out =
        cancelled ? "57014" : ServerSqlStateForStatus(st, {}, "XX000");
    return false;
  }

  static void MarkTempObjectStatementType(Client& c, StatementType type) {
    if (type == StatementType::kCreateView ||
        type == StatementType::kCreateFunction ||
        type == StatementType::kCreateConstant) {
      c.has_temp = true;
    }
  }

  bool ValidateStatementContext(Client& c, const TxCtx& ctx,
                                bool is_session_txn, bool extended_mode,
                                std::string_view sql, std::string_view cmd,
                                std::string* err_msg,
                                std::string_view* err_state) {
    if ((ctx.txn_.IsReadOnly() || (is_session_txn && c.tx_ro)) &&
        StatementRequiresWrite(sql, cmd)) {
      *err_msg =
          "cannot execute " + std::string(cmd) + " in a read-only transaction";
      *err_state = "25006";
      return false;
    }
    if (cmd == "COPY") {
      *err_msg = "COPY is not supported";
      *err_state = "0A000";
      return false;
    }
    if (is_session_txn) {
      c.tx_snap = true;
    }
    if (IsCatalogCommand(cmd)) {
      if (c.transaction && !c.blk_ddl) {
        c.blk_ddl = true;
        ddl_sessions_.fetch_add(1, kMoAcqRel);
      } else if (extended_mode && !c.transaction && c.ext_txn && !c.ext_ddl) {
        c.ext_ddl = true;
        ddl_sessions_.fetch_add(1, kMoAcqRel);
      }
    }
    if (PostgresServer::RegistersTempObject(sql)) {
      c.has_temp = true;
    }
    return true;
  }

  void AbortDurFail(Client& c, const Status& durable,
                    std::optional<size_t> discard_earlier) {
    const bool block = c.tx_st != 'I';
    AbortTx(c);
    c.tx_st = block ? 'E' : 'I';
    if (discard_earlier.has_value()) {
      pgwire::DiscardQueuedReply(c.output, c.out_off, *discard_earlier);
    }
    Err(c, "transaction durability failed: " + StatusMessage(durable),
        SqlStateForStatus(durable, "XX000"));
  }

  static void TrackActiveDeps(Client& c, TxCtx* auto_txn, TxCtx* implicit_txn) {
    for (TxCtx* tx : {auto_txn, implicit_txn, c.transaction.get()}) {
      if (tx != nullptr) {
        TrackDep(c, *tx);
      }
    }
  }

  bool EncodeRowDescriptionOrFail(
      Client& c, const std::vector<pgwire::ColumnDescription>& columns,
      const std::vector<uint16_t>& result_formats, std::string* wire_out) {
    auto res = pgwire::TryRowDescription(columns, result_formats);
    if (!res.HasValue()) {
      const Status st = res.GetStatus();
      FailExt(c, StatusMessage(st),
              st.GetCode() == StatusCode::kTooBigData ? "54000" : "54001");
      return false;
    }
    *wire_out = res.MoveValue();
    return true;
  }

  bool EncodeParameterDescriptionOrFail(Client& c,
                                        const std::vector<uint32_t>& param_oids,
                                        std::string* wire_out) {
    auto res = pgwire::TryParameterDescription(param_oids);
    if (!res.HasValue()) {
      const Status st = res.GetStatus();
      FailExt(c, StatusMessage(st),
              st.GetCode() == StatusCode::kTooBigData ? "54000" : "08P01");
      return false;
    }
    *wire_out = res.MoveValue();
    return true;
  }

  bool ProbeDescribeRowDescription(
      Client& c, QueryResult& result, TxCtx& ctx, std::string_view metadata_sql,
      bool source_has_params, const std::vector<uint32_t>& param_col_oids,
      const std::vector<uint16_t>& result_formats,
      const std::optional<std::vector<ValueType>>& expected_types,
      bool enforce_type_match, std::vector<ValueType>* probed_types_out,
      std::string* row_desc_wire_out, bool* is_select_out,
      std::vector<pgwire::ColumnDescription>* col_descs_out = nullptr) {
    *is_select_out = false;
    const auto stmt_type = result.Statement();
    if (!stmt_type.has_value() || *stmt_type != StatementType::kSelect) {
      return true;
    }
    *is_select_out = true;
    std::vector<std::string> col_names =
        ResolveResultColumnNames(metadata_sql, result);
    const size_t col_count = col_names.size();
    std::vector<ValueType> probed_types = result.ColumnTypes();
    ResolveDescribeMetadata(metadata_sql, ctx, source_has_params, &col_names,
                            &probed_types);
    FillNullTypesFromExpected(
        expected_types.has_value() ? &*expected_types : nullptr, &probed_types);
    if (enforce_type_match && expected_types.has_value() &&
        !ResultTypesMatch(*expected_types, probed_types)) {
      FailExt(c, "cached plan must not change result type", "XX000");
      return false;
    }
    if (result_formats.size() > 1 && result_formats.size() != col_count) {
      FailExt(c, "result format count does not match column count", "08P01");
      return false;
    }
    if (col_count > std::numeric_limits<uint16_t>::max()) {
      FailExt(c, "too many columns for PostgreSQL protocol", "54001");
      return false;
    }
    std::vector<Column> probed_columns = result.Columns();
    AnnotateBooleanColumnsFromSql(metadata_sql, col_names, probed_types,
                                  &probed_columns);
    std::vector<pgwire::ColumnDescription> col_descs =
        BuildColumnDescriptions(col_names, Row(), col_count, probed_types,
                                probed_columns, param_col_oids);
    if (!EncodeRowDescriptionOrFail(c, col_descs, result_formats,
                                    row_desc_wire_out)) {
      return false;
    }
    if (col_descs_out != nullptr) {
      *col_descs_out = std::move(col_descs);
    }
    *probed_types_out = std::move(probed_types);
    return true;
  }

  void HandleDescribeMessage(Client& c, std::string_view payload,
                             bool in_worker = false,
                             SqlEngine* pooled_engine = nullptr,
                             ReplySocket* cancel_socket = nullptr,
                             bool* cancelled_out = nullptr) {
    (void)in_worker;
    pgwire::DescribeMessage msg;
    if (!ParseExt(c, payload, pgwire::ParseDescribeMessage, &msg)) {
      return;
    }
    if (msg.target == 'S') {
      auto it = c.prepared_statements.find(msg.name);
      if (it == c.prepared_statements.end()) {
        FailMissingPreparedOrPortal(c, 'S', msg.name);
        return;
      }
      if (!CheckNotAbortedExtended(c, it->second.query)) {
        return;
      }
      InvalidateStalePreparedMetadata(it->second);
      const std::vector<uint32_t>& param_oids = it->second.param_types;
      const size_t param_count = param_oids.size();
      if (param_count > kMaxBindParameterIndex) {
        FailExt(c, "bind parameter index out of range", "08P01");
        return;
      }
      std::string param_desc_wire;
      if (!EncodeParameterDescriptionOrFail(c, param_oids, &param_desc_wire)) {
        return;
      }
      if (CanCacheDescribe(c) && it->second.cached_describe.has_value()) {
        const auto& cached = *it->second.cached_describe;
        std::string row_desc_wire;
        if (cached.is_select && !EncodeRowDescriptionOrFail(
                                    c, cached.columns, {}, &row_desc_wire)) {
          return;
        }
        Queue(c, param_desc_wire);
        Queue(c, cached.is_select ? row_desc_wire : pgwire::NoData());
        return;
      }
      auto split = pgwire::SplitSqlStatementsWithPositions(it->second.query);
      if (!split.HasValue() || split.Value().empty() ||
          !IsSelectStatement(split.Value())) {
        Queue(c, param_desc_wire);
        Queue(c, pgwire::NoData());
        return;
      }
      bool has_untyped_param = false;
      const std::vector<Value> dummy =
          param_count > 0
              ? DummyDescribeParamValues(param_oids, &has_untyped_param)
              : std::vector<Value>{};
      const std::string probe_sql = BuildDescribeProbeSql(
          split.Value()[0].text, IsReadOnly(split.Value()));
      const std::string meta_sql =
          ExpandParameterizedMetadataSql(probe_sql, &dummy);
      const bool can_cache = CanCacheDescribe(c);
      const uint64_t epoch_before = database_->SchemaEpoch();
      static_cast<void>(ExecuteExtendedProbe(
          c, probe_sql, &dummy, true, "statement describe failed", false,
          pooled_engine, cancel_socket, cancelled_out,
          [&](QueryResult& result, TxCtx& ctx) {
            bool is_select = false;
            std::string row_desc_wire;
            std::vector<ValueType> probed_types;
            std::vector<pgwire::ColumnDescription> col_descs;
            const auto param_col_oids = ExtractBareParamSelectColumnOids(
                it->second.query, it->second.param_types);
            if (!ProbeDescribeRowDescription(
                    c, result, ctx, meta_sql, param_count > 0, param_col_oids,
                    {}, std::nullopt, false, &probed_types, &row_desc_wire,
                    &is_select, &col_descs)) {
              return false;
            }
            const bool store_cache = can_cache && CanCacheDescribe(c) &&
                                     database_->SchemaEpoch() == epoch_before;
            if (store_cache) {
              it->second.cached_describe = Client::CachedDescribeState{
                  .schema_epoch = epoch_before,
                  .is_select = is_select,
                  .columns = std::move(col_descs),
                  .result_column_types =
                      is_select ? probed_types : std::vector<ValueType>{},
              };
            }
            Queue(c, param_desc_wire);
            if (!is_select) {
              Queue(c, pgwire::NoData());
              return true;
            }
            if (store_cache) {
              it->second.result_column_types = std::move(probed_types);
              it->second.result_column_types_epoch = epoch_before;
            }
            Queue(c, row_desc_wire);
            return true;
          },
          [&](const Status& st, const SqlEngine& engine, TxCtx& ctx) {
            std::string error = engine.LastError().empty() ? StatusMessage(st)
                                                           : engine.LastError();
            if (param_count > 0 && has_untyped_param &&
                !IsSchemaOrSyntaxError(st, error)) {
              Queue(c, param_desc_wire);
              Queue(c, pgwire::NoData());
              return false;
            }
            ReportExtendedProbeError(c, st, engine, &ctx, meta_sql,
                                     std::move(error));
            return false;
          },
          /*probe_cancelled_out=*/nullptr,
          /*bypass_plan_cache=*/param_count > 0));
      return;
    }

    const auto it = c.portals.find(msg.name);
    if (it == c.portals.end()) {
      FailMissingPreparedOrPortal(c, 'P', msg.name);
      return;
    }
    Client::PortalState& portal = it->second;
    if (!CheckNotAbortedExtended(c, portal.query)) {
      return;
    }
    InvalidateStaleUndescribedPortalTypes(c, portal);
    if (!portal.has_bound_params && CanCacheDescribe(c)) {
      if (auto sit = c.prepared_statements.find(portal.statement_name);
          sit != c.prepared_statements.end() &&
          sit->second.query == portal.query) {
        InvalidateStalePreparedMetadata(sit->second);
        if (sit->second.cached_describe.has_value()) {
          const auto& cached = *sit->second.cached_describe;
          if (!cached.is_select) {
            portal.described = true;
            portal.is_select = false;
            Queue(c, pgwire::NoData());
            return;
          }
          if (portal.result_column_types.has_value() &&
              !ResultTypesMatch(*portal.result_column_types,
                                cached.result_column_types)) {
            FailExt(c, "cached plan must not change result type", "XX000");
            return;
          }
          if (portal.result_formats.size() > 1 &&
              portal.result_formats.size() != cached.columns.size()) {
            FailExt(c, "result format count does not match column count",
                    "08P01");
            return;
          }
          std::string row_desc_wire;
          if (!EncodeRowDescriptionOrFail(
                  c, cached.columns, portal.result_formats, &row_desc_wire)) {
            return;
          }
          portal.described = true;
          portal.is_select = true;
          portal.result_column_types = cached.result_column_types;
          portal.result_column_types_epoch = cached.schema_epoch;
          Queue(c, row_desc_wire);
          return;
        }
      }
    }
    std::vector<pgwire::SqlStatement> stmts;
    if (!SplitExt(c, portal.query, &stmts)) {
      return;
    }
    if (stmts.empty() || !IsSelectStatement(stmts)) {
      portal.described = true;
      portal.is_select = false;
      Queue(c, pgwire::NoData());
      return;
    }
    const std::string probe_sql =
        BuildDescribeProbeSql(stmts[0].text, IsReadOnly(stmts));
    const std::vector<Value>* exec_params =
        portal.has_bound_params ? &portal.bound_params : nullptr;
    const std::string meta_sql =
        ExpandParameterizedMetadataSql(probe_sql, exec_params);
    const bool can_cache = !portal.has_bound_params && CanCacheDescribe(c);
    const uint64_t epoch_before = database_->SchemaEpoch();
    static_cast<void>(ExecuteExtendedProbe(
        c, probe_sql, exec_params, true, "portal describe failed", false,
        pooled_engine, cancel_socket, cancelled_out,
        [&](QueryResult& result, TxCtx& ctx) {
          bool is_select = false;
          std::string row_desc_wire;
          std::vector<ValueType> probed_types;
          std::vector<pgwire::ColumnDescription> col_descs;
          if (!ProbeDescribeRowDescription(
                  c, result, ctx, meta_sql, portal.source_has_params,
                  portal.select_param_oids, portal.result_formats,
                  portal.result_column_types, true, &probed_types,
                  &row_desc_wire, &is_select, &col_descs)) {
            return false;
          }
          const bool store_cache = can_cache && CanCacheDescribe(c) &&
                                   database_->SchemaEpoch() == epoch_before;
          if (store_cache) {
            if (auto sit = c.prepared_statements.find(portal.statement_name);
                sit != c.prepared_statements.end() &&
                sit->second.query == portal.query) {
              sit->second.cached_describe = Client::CachedDescribeState{
                  .schema_epoch = epoch_before,
                  .is_select = is_select,
                  .columns = std::move(col_descs),
                  .result_column_types =
                      is_select ? probed_types : std::vector<ValueType>{},
              };
              if (is_select) {
                sit->second.result_column_types = probed_types;
                sit->second.result_column_types_epoch = epoch_before;
              }
            }
          }
          portal.described = true;
          portal.is_select = is_select;
          if (!is_select) {
            Queue(c, pgwire::NoData());
            return true;
          }
          portal.result_column_types = std::move(probed_types);
          portal.result_column_types_epoch =
              store_cache ? std::optional(epoch_before) : std::nullopt;
          Queue(c, row_desc_wire);
          return true;
        },
        [&](const Status& st, const SqlEngine& engine, TxCtx& ctx) {
          ReportExtendedProbeError(c, st, engine, &ctx, meta_sql);
          return false;
        }));
  }

  enum class DurOutcome : uint8_t { kReady, kOffloaded, kFailed };

  DurOutcome AwaitOrOffloadDurability(
      Client& c, lsn_t target, std::string* wire,
      std::unique_ptr<SelectStream>* stream, bool in_client_txn, bool emit_rfq,
      bool ro_err, bool abort_open, bool prior_failed, bool suspend_portal,
      std::string_view portal_name, bool allow_offload,
      Status* fail_status_out) {
    if (target <= database_->DurableWalLSN()) {
      return DurOutcome::kReady;
    }
    if (allow_offload &&
        EnqueueDurWait(
            c, target, wire, stream, in_client_txn, emit_rfq, ro_err,
            abort_open, prior_failed, suspend_portal,
            suspend_portal ? std::string(portal_name) : std::string())) {
      return DurOutcome::kOffloaded;
    }
    *fail_status_out = WaitDurSafe(target);
    return *fail_status_out == Status::kSuccess ? DurOutcome::kReady
                                                : DurOutcome::kFailed;
  }

  template <typename OnResult>
  bool RunSqlWithEngine(Client& c, TxCtx& ctx, const pgwire::SqlStatement& stmt,
                        std::string_view meta_sql,
                        const std::vector<Value>* params, bool with_plan_cache,
                        SqlEngine* pooled_engine, ReplySocket* cancel_socket,
                        bool* cancelled_out, OnResult&& on_result,
                        std::string* err_msg, std::string_view* err_state,
                        std::optional<size_t>* err_pos,
                        bool* is_literal_constant = nullptr) {
    try {
      SqlCpuGuard sql_affinity;
      UdfScope udf_scope(c.id);
      std::optional<PlanScope> plan_scope;
      if (with_plan_cache) {
        plan_scope.emplace(c.plan_cache.get());
      }
      ActiveTxGuard txn_guard(cancel_socket, &ctx.txn_);
      std::optional<SqlEngine> local_engine;
      SqlEngine& engine =
          pooled_engine ? *pooled_engine : local_engine.emplace(*database_);
      engine.SetCapturePipelineExplain(false);
      StatusOr<QueryResult> executed =
          ExecuteServerSql(engine, ctx, stmt.text, params);
      if (!executed.HasValue()) {
        txn_guard.Reset();
        static_cast<void>(BuildStatementErrorWire(
            engine, executed.GetStatus(), stmt, meta_sql, &ctx, cancel_socket,
            cancelled_out, err_msg, err_state, err_pos));
        return false;
      }
      if (is_literal_constant != nullptr) {
        *is_literal_constant = engine.LastQueryIsLiteralConstant();
      }
      std::optional<QueryResult> result(std::move(executed.Value()));
      const auto st = result->Statement();
      if (!st.has_value()) {
        txn_guard.Reset();
        *err_msg = "SQL statement type is unavailable";
        *err_state = "XX000";
        return false;
      }
      MarkTempObjectStatementType(c, *st);
      return on_result(result, *st, txn_guard);
    } catch (...) {
      const Status f = StatusFromCurrentException("statement execution failed");
      *err_msg = f.GetMessage();
      *err_state = SqlStateForStatus(f, "XX000");
      return false;
    }
  }

  void StreamPortalSelect(Client& c, Client::PortalState& portal,
                          std::string_view portal_name, uint32_t max_rows,
                          bool in_worker, ReplySocket* cancel_socket,
                          bool* cancelled_out,
                          std::unique_ptr<SelectStream> stream,
                          std::string* capture_complete_wire = nullptr) {
    auto fail_stream = [&](std::string_view msg, std::string_view st) {
      AbortStream(c, stream);
      portal.completed = true;
      AbortStream(c, portal.stream);
      FailExt(c, msg, st, true);
    };
    auto fail_if_pull_err = [&](const Status& st) -> bool {
      std::string err_msg;
      std::string_view err_state;
      if (!CheckCancelOrPullError(st, cancel_socket, cancelled_out, &err_msg,
                                  &err_state)) {
        fail_stream(err_msg, err_state);
        return true;
      }
      return false;
    };
    auto over_limit = [&](size_t total, bool strict_ge, size_t base) -> bool {
      if (!(strict_ge ? total >= kMaxQueuedOutputBytes
                      : total > kMaxQueuedOutputBytes)) {
        return false;
      }
      fail_stream(base > 0 ? "result exceeds the server's queued-output limit "
                             "(pending unread output)"
                           : "result exceeds the server's queued-output limit",
                  "53200");
      return true;
    };
    auto handle_dur = [&](std::string& wire,
                          std::unique_ptr<SelectStream>* st_ptr, bool ro_err,
                          bool abort_open, bool suspend_portal,
                          bool mark_done) -> bool {
      if (c.dur_lsn <= database_->DurableWalLSN()) {
        return true;
      }
      if (mark_done) {
        portal.completed = true;
        portal.completed_tag = "SELECT 0";
      }
      if (in_worker && c.can_defer) {
        Queue(c, wire);
        if (suspend_portal) {
          portal.stream = std::move(*st_ptr);
        } else if (st_ptr != nullptr && *st_ptr != nullptr) {
          c.cur_stream = std::move(*st_ptr);
        }
        return false;
      }
      Status dur_st;
      const DurOutcome out = AwaitOrOffloadDurability(
          c, c.dur_lsn, &wire, st_ptr, stream->in_client_txn, false, ro_err,
          abort_open, false, suspend_portal, portal_name, !in_worker, &dur_st);
      if (out == DurOutcome::kOffloaded) {
        return false;
      }
      if (out == DurOutcome::kFailed) {
        fail_stream(dur_st.GetMessage(), SqlStateForStatus(dur_st, "XX000"));
        return false;
      }
      return true;
    };
    auto finish_stream = [&](std::string& wire, bool append_complete,
                             size_t already_queued) {
      if (append_complete) {
        wire += pgwire::CommandComplete("SELECT " +
                                        std::to_string(stream->row_count));
        if (over_limit(already_queued + wire.size(), false, 0)) {
          return;
        }
      }
      stream->result.reset();
      if (stream->owned_txn && !stream->owned_txn->IsFinished()) {
        TrackDep(c, *stream->owned_txn);
        if (const Status st = CommitForReply(c, *stream->owned_txn);
            st != Status::kSuccess) {
          fail_stream("transaction commit failed: " + StatusMessage(st),
                      SqlStateForStatus(st, "40001"));
          return;
        }
      } else if (c.transaction) {
        TrackDep(c, *c.transaction);
      } else if (c.ext_txn) {
        TrackDep(c, *c.ext_txn);
      }
      if (!handle_dur(wire, nullptr, !stream->in_client_txn,
                      stream->in_client_txn, false, true)) {
        return;
      }
      if (!in_worker || !c.can_defer) {
        c.dur_lsn = 0;
      }
      if (capture_complete_wire != nullptr && c.dur_lsn == 0) {
        *capture_complete_wire = wire;
      }
      portal.completed = true;
      portal.completed_tag = "SELECT 0";
      Queue(c, wire);
    };

    stream->emit_rfq = false;
    stream->in_blk = true;
    stream->row_count = 0;
    if (!stream->statements) {
      stream->statements =
          std::make_shared<const std::vector<pgwire::SqlStatement>>();
      stream->next_idx = 0;
    }
    if (max_rows > 0) {
      const size_t already_queued =
          c.ext_queued + (c.output.size() - c.out_off);
      std::string wire;
      size_t sent_this_call = 0;
      const auto pull_batch = [&]() -> bool {
        if (cancel_socket != nullptr && cancel_socket->IsCancelled()) {
          if (cancelled_out != nullptr) {
            *cancelled_out = true;
          }
          fail_stream("canceling statement due to user request", "57014");
          return false;
        }
        stream->chunk_off = 0;
        {
          TxCtx* pctx = ResolveStreamTxnContext(c, *stream);
          ActiveTxGuard pull_guard(cancel_socket,
                                   pctx != nullptr ? &pctx->txn_ : nullptr);
          stream->chunk_cnt = PullNextStreamBatch(stream.get());
        }
        return stream->chunk_cnt > 0 ||
               !fail_if_pull_err(StreamResultStatus(*stream));
      };
      while (sent_this_call < max_rows) {
        if (stream->chunk_off >= stream->chunk_cnt) {
          if (!pull_batch()) {
            return;
          }
          const Row sample =
              stream->chunk_cnt > 0
                  ? BuildSampleRowFromChunk(stream->chunk, stream->chunk_cnt)
                  : Row();
          if (const Status hdr_st =
                  EnsureStreamHeader(stream.get(), sample, &wire);
              hdr_st != Status::kSuccess) {
            fail_stream(hdr_st.GetMessage(), "54001");
            return;
          }
          if (stream->chunk_cnt == 0) {
            finish_stream(wire, true, already_queued);
            return;
          }
        }
        if (over_limit(already_queued + wire.size(), true, 0)) {
          return;
        }
        const size_t want =
            std::min(stream->chunk_cnt - stream->chunk_off,
                     static_cast<size_t>(max_rows) - sent_this_call);
        size_t written = 0;
        if (const Status st = pgwire::AppendDataRowsFromChunk(
                &wire, stream->chunk, stream->chunk_off,
                stream->chunk_off + want,
                kMaxQueuedOutputBytes - already_queued, stream->result_formats,
                &written, stream->col_descs);
            st != Status::kSuccess) {
          fail_stream(st.GetMessage(), SqlStateForStatus(st, "XX000"));
          return;
        }
        if (written == 0) {
          over_limit(kMaxQueuedOutputBytes + 1, false, already_queued);
          return;
        }
        if (over_limit(already_queued + wire.size(), false, already_queued)) {
          return;
        }
        stream->chunk_off += written;
        stream->row_count += written;
        sent_this_call += written;
      }
      if (stream->chunk_off >= stream->chunk_cnt) {
        if (!pull_batch()) {
          return;
        }
        if (stream->chunk_cnt == 0) {
          finish_stream(wire, true, already_queued);
          return;
        }
      }
      if (const Status st = DetachResultForSuspend(c, stream.get());
          st != Status::kSuccess) {
        fail_stream(st.GetMessage(), ServerSqlStateForStatus(st, {}, "53200"));
        return;
      }
      wire += pgwire::PortalSuspended();
      TrackStreamDeps(c, *stream);
      if (over_limit(already_queued + wire.size(), false, 0) ||
          !handle_dur(wire, &stream, false, false, true, false)) {
        return;
      }
      Queue(c, wire);
      portal.stream = std::move(stream);
      return;
    }

    std::string wire;
    bool eof = false;
    Status chunk_st = Status::kSuccess;
    {
      TxCtx* pctx = ResolveStreamTxnContext(c, *stream);
      ActiveTxGuard pull_guard(cancel_socket,
                               pctx != nullptr ? &pctx->txn_ : nullptr);
      chunk_st = PullSelectWireChunk(stream.get(), kClientStreamChunkBytes,
                                     &wire, &eof, cancel_socket);
    }
    if (fail_if_pull_err(chunk_st)) {
      return;
    }
    if (!eof) {
      TrackStreamDeps(c, *stream);
      const size_t queued = c.ext_queued + (c.output.size() - c.out_off);
      if (over_limit(queued + wire.size(), false, 0)) {
        return;
      }
      stream->dur_lsn = c.dur_lsn;
      if (!handle_dur(wire, &stream, false, false, false, true)) {
        return;
      }
      portal.completed = true;
      portal.completed_tag = "SELECT 0";
      Queue(c, wire);
      c.cur_stream = std::move(stream);
      return;
    }
    finish_stream(wire, false, 0);
  }

  bool ExecBeginShared(Client& c, std::string_view sql,
                       std::unique_ptr<TxCtx>* implicit, bool adopt_ext,
                       std::string* fail_msg, std::string* fail_sqlstate) {
    const ParsedTransactionModes parsed = ParseBeginAccessMode(sql);
    if (!parsed.ok || parsed.unsupported) {
      *fail_msg = !parsed.ok
                      ? "syntax error at or near \"" + std::string(sql) + "\""
                      : parsed.unsupported_reason;
      *fail_sqlstate = !parsed.ok ? "42601" : "0A000";
      return false;
    }
    if (c.tx_st == 'E') {
      Queue(c,
            pgwire::NoticeResponse("there is already a transaction in progress",
                                   "25001", "WARNING"));
      Queue(c, pgwire::CommandComplete("BEGIN"));
      return true;
    }
    if (!c.transaction) {
      const bool ro =
          parsed.mode == TransactionAccessMode::kReadOnly ||
          (parsed.mode == TransactionAccessMode::kDefault && c.sess_ro);
      if (adopt_ext && c.ext_txn) {
        c.transaction = std::move(c.ext_txn);
        c.tx_ro = ro || c.transaction->txn_.IsReadOnly();
        c.tx_snap = true;
        if (c.ext_ddl) {
          c.ext_ddl = false;
          c.blk_ddl = true;
        }
      } else if (!adopt_ext && implicit != nullptr && *implicit) {
        const bool imp_ro = c.tx_ro || (*implicit)->txn_.IsReadOnly();
        if (!ro && imp_ro) {
          if (c.tx_snap) {
            *fail_msg =
                "transaction read-write mode must be set before any query";
            *fail_sqlstate = "25001";
            return false;
          }
          AbortAndRelease(c, *implicit);
          c.transaction = std::make_unique<TxCtx>(database_->BeginContext());
          c.tx_ro = false;
          c.tx_snap = false;
        } else {
          c.transaction = std::move(*implicit);
          c.tx_ro = ro ? true : imp_ro;
        }
      } else {
        c.transaction = std::make_unique<TxCtx>(
            ro ? database_->BeginReadOnlyContext() : database_->BeginContext());
        c.tx_ro = ro;
        c.tx_snap = false;
      }
    } else {
      Queue(c,
            pgwire::NoticeResponse("there is already a transaction in progress",
                                   "25001", "WARNING"));
    }
    c.tx_st = 'T';
    Queue(c, pgwire::CommandComplete("BEGIN"));
    return true;
  }

  void ExecRollbackShared(Client& c, std::unique_ptr<TxCtx>* implicit,
                          bool extended_mode) {
    const bool no_open =
        c.transaction == nullptr &&
        (extended_mode ? c.ext_txn == nullptr
                       : (implicit == nullptr || *implicit == nullptr)) &&
        c.tx_st != 'E';
    AbortTx(c);
    if (implicit != nullptr) {
      AbortAndRelease(c, *implicit);
    }
    EndOpenBlockDdl(c);
    c.tx_st = 'I';
    if (no_open) {
      Queue(c, pgwire::NoticeResponse("there is no transaction in progress",
                                      "25P01", "WARNING"));
    }
    Queue(c, pgwire::CommandComplete("ROLLBACK"));
  }

  bool ExecCommitShared(Client& c, std::unique_ptr<TxCtx>* implicit,
                        bool in_worker, bool extended_mode,
                        bool* async_wait_started, std::string* fail_msg,
                        std::string* fail_state) {
    *async_wait_started = false;
    if (c.tx_st == 'E') {
      if (implicit != nullptr) {
        AbortAndRelease(c, *implicit);
      }
      EndOpenBlockDdl(c);
      c.tx_st = 'I';
      Queue(c, pgwire::CommandComplete("ROLLBACK"));
      return true;
    }
    const bool no_open =
        c.transaction == nullptr &&
        (extended_mode ? c.ext_txn == nullptr
                       : (implicit == nullptr || *implicit == nullptr));
    auto fail_commit = [&](std::string msg, std::string_view state) {
      EndOpenBlockDdl(c);
      if (extended_mode) {
        EndExtendedImplicitDdl(c);
      }
      c.tx_st = 'I';
      *fail_msg = std::move(msg);
      *fail_state = std::string(state);
      return false;
    };
    if (extended_mode) {
      std::unique_ptr<TxCtx>& active =
          c.transaction ? c.transaction : c.ext_txn;
      if (active) {
        if (c.transaction) {
          CloseTxPortals(c);
        } else {
          CloseImpPortals(c);
        }
        const bool prev_defer = c.can_defer;
        if (!in_worker && defer_on_.load(kMoAcq)) {
          c.can_defer = true;
        }
        TrackDep(c, *active);
        const Status st = CommitForReply(c, *active);
        if (!in_worker) {
          c.can_defer = prev_defer;
        }
        if (st != Status::kSuccess) {
          AbortContext(c, *active);
          active.reset();
          c.tx_ro = false;
          c.tx_snap = false;
          return fail_commit("transaction commit failed: " + StatusMessage(st),
                             SqlStateForStatus(st, "40001"));
        }
        active.reset();
        c.tx_ro = false;
        c.tx_snap = false;
        EndOpenBlockDdl(c);
        EndExtendedImplicitDdl(c);
        c.tx_st = 'I';
        if (c.dur_lsn > database_->DurableWalLSN()) {
          if (in_worker && c.can_defer) {
            Queue(c, pgwire::CommandComplete("COMMIT"));
            return true;
          }
          std::string commit_wire = pgwire::CommandComplete("COMMIT");
          Status dur_st;
          const DurOutcome out = AwaitOrOffloadDurability(
              c, c.dur_lsn, &commit_wire, nullptr, false, false, false, false,
              false, false, {}, !in_worker, &dur_st);
          if (out == DurOutcome::kOffloaded) {
            *async_wait_started = true;
            return true;
          }
          if (out == DurOutcome::kFailed) {
            return fail_commit(
                "transaction durability failed: " + StatusMessage(dur_st),
                SqlStateForStatus(dur_st, "XX000"));
          }
          c.dur_lsn = 0;
        }
        Queue(c, pgwire::CommandComplete("COMMIT"));
        return true;
      }
      EndExtendedImplicitDdl(c);
    } else {
      if (c.transaction) {
        CloseTxPortals(c);
        const Status st = CommitForReply(c, *c.transaction);
        c.transaction.reset();
        c.tx_ro = false;
        c.tx_snap = false;
        if (st != Status::kSuccess) {
          return fail_commit("transaction commit failed: " + StatusMessage(st),
                             SqlStateForStatus(st, "40001"));
        }
      }
      if (implicit != nullptr && *implicit) {
        const bool finished = (*implicit)->IsFinished();
        const Status st =
            finished ? Status::kSuccess : CommitForReply(c, **implicit);
        implicit->reset();
        if (!finished && st != Status::kSuccess) {
          return fail_commit("transaction commit failed: " + StatusMessage(st),
                             SqlStateForStatus(st, "40001"));
        }
      }
    }
    EndOpenBlockDdl(c);
    c.tx_st = 'I';
    if (no_open) {
      Queue(c, pgwire::NoticeResponse("there is no transaction in progress",
                                      "25P01", "WARNING"));
    }
    Queue(c, pgwire::CommandComplete("COMMIT"));
    return true;
  }

  static bool DrainNonSelectCommand(QueryResult& result,
                                    ReplySocket* cancel_socket,
                                    bool* cancelled_out, int64_t* affected_out,
                                    std::string* err_msg,
                                    std::string_view* sqlstate) {
    const Status st = DrainCommandResult(result, affected_out);
    if (st != Status::kSuccess ||
        (cancel_socket != nullptr && cancel_socket->IsCancelled())) {
      const bool cancelled =
          (cancel_socket != nullptr && cancel_socket->IsCancelled()) &&
          (st == Status::kSuccess || st == Status::kQueryCanceled);
      if (cancelled && cancelled_out != nullptr) {
        *cancelled_out = true;
      }
      *err_msg = cancelled ? "canceling statement due to user request"
                           : "statement execution failed: " + StatusMessage(st);
      *sqlstate =
          cancelled ? "57014" : ServerSqlStateForStatus(st, {}, "XX000");
      return false;
    }
    return true;
  }

  void HandleExecuteMessage(Client& c, std::string_view payload,
                            bool in_worker = false,
                            SqlEngine* pooled_engine = nullptr,
                            ReplySocket* cancel_socket = nullptr,
                            bool* cancelled_out = nullptr,
                            bool allow_read_only_implicit = false) {
    pgwire::ExecuteMessage msg;
    if (!ParseExt(c, payload, pgwire::ParseExecuteMessage, &msg)) {
      return;
    }
    const auto it = c.portals.find(msg.portal_name);
    if (it == c.portals.end()) {
      FailMissingPreparedOrPortal(c, 'P', msg.portal_name);
      return;
    }
    Client::PortalState& portal = it->second;
    if (!CheckNotAbortedExtended(c, portal.query, portal.stream != nullptr)) {
      return;
    }
    if (portal.completed) {
      Queue(c, portal.completed_empty_query
                   ? pgwire::EmptyQueryResponse()
                   : pgwire::CommandComplete(
                         portal.completed_tag.empty()
                             ? std::string_view("SELECT 0")
                             : std::string_view(portal.completed_tag)));
      return;
    }
    auto fail_portal = [&](std::string_view message, std::string_view sqlstate,
                           std::optional<size_t> pos = std::nullopt) {
      portal.completed = true;
      AbortStream(c, portal.stream);
      FailExt(c, message, sqlstate, true, pos);
    };
    if (portal.cancelled || c.cancel_requested) {
      portal.cancelled = false;
      c.cancel_requested = false;
      fail_portal("canceling statement due to user request", "57014");
      return;
    }
    if (portal.stream != nullptr) {
      try {
        StreamPortalSelect(c, portal, msg.portal_name, msg.max_rows, in_worker,
                           cancel_socket, cancelled_out,
                           std::move(portal.stream));
      } catch (...) {
        const Status f = StatusFromCurrentException("portal execution failed");
        fail_portal(f.GetMessage(), SqlStateForStatus(f, "XX000"));
      }
      return;
    }
    auto split = pgwire::SplitSqlStatementsWithPositions(portal.query);
    if (!split.HasValue()) {
      fail_portal(StatusMessage(split.GetStatus()), "54000");
      return;
    }
    if (split.Value().empty()) {
      portal.completed = true;
      portal.completed_empty_query = true;
      Queue(c, pgwire::EmptyQueryResponse());
      return;
    }
    if (split.Value().size() > 1) {
      fail_portal("cannot insert multiple commands into a prepared statement",
                  "42601");
      return;
    }
    const pgwire::SqlStatement& stmt = split.Value()[0];
    const std::string cmd = UppercaseCommand(stmt.text);
    std::string ctrl_err, ctrl_st;
    if (IsBeginStatement(stmt.text)) {
      if (!ExecBeginShared(c, stmt.text, nullptr, true, &ctrl_err, &ctrl_st)) {
        fail_portal(ctrl_err, ctrl_st);
        return;
      }
      portal.completed = true;
      portal.completed_tag = "BEGIN";
      return;
    }
    if (cmd == "ROLLBACK" || cmd == "ABORT") {
      portal.completed = true;
      portal.completed_tag = "ROLLBACK";
      ExecRollbackShared(c, nullptr, true);
      return;
    }
    if (cmd == "COMMIT" || cmd == "END") {
      portal.completed = true;
      portal.completed_tag = c.tx_st == 'E' ? "ROLLBACK" : "COMMIT";
      bool async_started = false;
      if (!ExecCommitShared(c, nullptr, in_worker, true, &async_started,
                            &ctrl_err, &ctrl_st)) {
        FailExt(c, ctrl_err, ctrl_st, false);
      }
      return;
    }
    if (cmd == "SET") {
      portal.completed = true;
      portal.completed_tag = "SET";
      std::unique_ptr<TxCtx> no_implicit;
      if (!ApplySetTransactionMode(c, no_implicit, stmt.text, &ctrl_err,
                                   &ctrl_st)) {
        fail_portal(ctrl_err, ctrl_st);
        return;
      }
      Queue(c, pgwire::CommandComplete("SET"));
      return;
    }
    if (ddl_sessions_.load(kMoAcq) != 0 && !c.blk_ddl && !c.ext_ddl &&
        TouchesCatalogOrUserTable(stmt.text, cmd)) {
      fail_portal("catalog change in progress in another session; retry",
                  "55006");
      return;
    }
    if (IsCatalogCommand(cmd) &&
        (in_worker || HasUnquiescedSessionForCatalogChange(c))) {
      fail_portal("catalog change requires quiescent sessions; retry", "55006");
      return;
    }
    const bool emit_desc = !(portal.described && portal.is_select);
    const bool ext_lit_eligible =
        allow_read_only_implicit && c.tx_st == 'I' &&
        c.transaction == nullptr && c.ext_txn == nullptr && !c.blk_ddl &&
        !c.ext_ddl && !c.has_temp && c.dur_lsn == 0 && msg.max_rows == 0 &&
        !HasOpenPortalStream(c) && !portal.has_bound_params &&
        !portal.source_has_params && portal.result_formats.size() <= 64 &&
        IsReadOnly(split.Value());
    if (ext_lit_eligible && !c.lit_cache.empty()) {
      const std::string key = MakeExtendedLiteralCacheKey(
          stmt.text, emit_desc, portal.result_formats);
      if (const auto found = c.lit_cache.find(key);
          found != c.lit_cache.end() &&
          c.ext_queued + (c.output.size() - c.out_off) + found->second.size() <=
              kMaxQueuedOutputBytes) {
        portal.completed = true;
        portal.completed_tag = "SELECT 0";
        Queue(c, found->second);
        cached_cnt_.fetch_add(1, kMoRlx);
        return;
      }
    }
    TxCtx* ctx = c.transaction.get();
    if (ctx == nullptr) {
      if (c.ext_txn == nullptr) {
        // Use a read-only implicit transaction only when Sync is already
        // buffered immediately after Execute (allowing only Close frames in
        // between) and no explicit block, DDL, temp state, max_rows fetch, or
        // open portal can follow with a write before Sync.
        const bool use_read_only =
            c.sess_ro ||
            (allow_read_only_implicit && c.tx_st == 'I' && !c.blk_ddl &&
             !c.ext_ddl && !c.has_temp && msg.max_rows == 0 &&
             !HasOpenPortalStream(c) && IsReadOnly(split.Value()));
        c.ext_txn = std::make_unique<TxCtx>(
            use_read_only ? database_->BeginReadOnlyContext()
                          : database_->BeginContext());
      }
      ctx = c.ext_txn.get();
    }
    std::string err_msg;
    std::string_view err_state;
    if (!ValidateStatementContext(c, *ctx, ctx == c.transaction.get(), true,
                                  stmt.text, cmd, &err_msg, &err_state)) {
      fail_portal(err_msg, err_state);
      return;
    }
    const std::vector<Value>* exec_params =
        portal.has_bound_params ? &portal.bound_params : nullptr;
    const std::string meta_sql =
        ExpandParameterizedMetadataSql(stmt.text, exec_params);
    std::optional<size_t> err_pos;
    std::unique_ptr<SelectStream> stream;
    bool drained_non_select = false;
    StatementType executed_type{};
    int64_t affected_rows = 0;
    bool is_lit_const = false;
    const bool ok = RunSqlWithEngine(
        c, *ctx, stmt, meta_sql, exec_params, true, pooled_engine,
        cancel_socket, cancelled_out,
        [&](std::optional<QueryResult>& result, StatementType type,
            ActiveTxGuard& txn_guard) {
          executed_type = type;
          if (type == StatementType::kSelect) {
            txn_guard.Reset();
            InvalidateStaleUndescribedPortalTypes(c, portal);
            const std::vector<ValueType>* exp_types = nullptr;
            if (portal.result_column_types.has_value()) {
              exp_types = &*portal.result_column_types;
            } else if (const auto sit =
                           c.prepared_statements.find(portal.statement_name);
                       sit != c.prepared_statements.end() &&
                       sit->second.query == portal.query &&
                       sit->second.result_column_types.has_value() &&
                       CanCacheDescribe(c) &&
                       sit->second.result_column_types_epoch.has_value() &&
                       *sit->second.result_column_types_epoch ==
                           database_->SchemaEpoch()) {
              exp_types = &*sit->second.result_column_types;
            }
            std::string mismatch;
            stream = CreateSelectStreamFromResult(
                meta_sql, std::move(*result), ctx, portal.source_has_params,
                portal.select_param_oids, portal.result_formats, exp_types,
                &mismatch);
            result.reset();
            if (!stream) {
              err_msg = std::move(mismatch);
              err_state = "XX000";
              return false;
            }
            stream->emit_desc = !(portal.described && portal.is_select);
            stream->in_client_txn = (c.transaction != nullptr);
            if (stream->result_formats.size() > 1 &&
                stream->result_formats.size() != stream->column_names.size()) {
              AbortStream(c, stream);
              err_msg = "result format count does not match column count";
              err_state = "08P01";
              return false;
            }
            return true;
          }
          const bool drained =
              DrainNonSelectCommand(*result, cancel_socket, cancelled_out,
                                    &affected_rows, &err_msg, &err_state);
          txn_guard.Reset();
          result.reset();
          drained_non_select = drained;
          return drained;
        },
        &err_msg, &err_state, &err_pos,
        ext_lit_eligible ? &is_lit_const : nullptr);
    if (!ok) {
      fail_portal(err_msg, err_state, err_pos);
      return;
    }
    if (stream != nullptr) {
      std::string captured_wire;
      try {
        StreamPortalSelect(
            c, portal, msg.portal_name, msg.max_rows, in_worker, cancel_socket,
            cancelled_out, std::move(stream),
            (ext_lit_eligible && is_lit_const) ? &captured_wire : nullptr);
      } catch (...) {
        const Status f =
            StatusFromCurrentException("statement execution failed");
        fail_portal(f.GetMessage(), SqlStateForStatus(f, "XX000"));
        return;
      }
      if (ext_lit_eligible && is_lit_const && !captured_wire.empty() &&
          !c.ext_failed && c.dur_lsn == 0 && c.ext_txn != nullptr &&
          c.ext_txn->txn_.DurabilityDependence() == 0) {
        std::string key = MakeExtendedLiteralCacheKey(stmt.text, emit_desc,
                                                      portal.result_formats);
        if (key.size() + captured_wire.size() <= 65536) {
          if (in_worker) {
            c.pending_ext_lit.emplace(std::move(key), std::move(captured_wire));
          } else {
            FileLiteralConstantReply(c, key, captured_wire);
          }
        }
      }
      return;
    }
    if (drained_non_select) {
      portal.completed = true;
      portal.completed_tag = CommandTag(executed_type, 0);
      Queue(c,
            pgwire::CommandComplete(CommandTag(executed_type, affected_rows)));
    }
  }

  void EndOpenBlockDdl(Client& client) {
    if (client.blk_ddl) {
      client.blk_ddl = false;
      ddl_sessions_.fetch_sub(1, kMoAcqRel);
    }
  }

  static void TrackDep(Client& client, const TxCtx& context) {
    client.dur_lsn =
        std::max(client.dur_lsn, context.txn_.DurabilityDependence());
  }

  static TxCtx* ResolveStreamTxnContext(const Client& client,
                                        const SelectStream& stream) noexcept {
    if (stream.owned_txn) {
      return stream.owned_txn.get();
    }
    if (stream.implicit_txn) {
      return stream.implicit_txn.get();
    }
    return client.transaction ? client.transaction.get() : client.ext_txn.get();
  }

  static void TrackStreamDeps(Client& client, const SelectStream& stream) {
    if (stream.owned_txn) {
      TrackDep(client, *stream.owned_txn);
    }
    if (client.transaction) {
      TrackDep(client, *client.transaction);
    }
    if (client.ext_txn) {
      TrackDep(client, *client.ext_txn);
    }
  }

  Status WaitDurSafe(lsn_t target) noexcept {
    try {
      return database_->WaitForCommitDurable(target);
    } catch (const std::exception&) {
      return StatusFromCurrentException("commit durability wait failed");
    } catch (...) {
      return SafeStatusError(
          StatusCode::kRuntimeError,
          "commit durability wait failed: unknown exception");
    }
  }

  static Status CommitForReply(Client& client, TxCtx& context) {
    try {
      if (!client.can_defer) {
        const Status status = context.PreCommit();
        if (status == Status::kSuccess) {
          client.did_commit = true;
        }
        return status;
      }
      ASSIGN_OR_RETURN(lsn_t, target, context.PrepareCommitForDurableReply());
      client.dur_lsn = std::max(client.dur_lsn, target);
      client.did_commit = true;
      return Status::kSuccess;
    } catch (const std::exception&) {
      return StatusFromCurrentException("transaction commit failed");
    } catch (...) {
      return StatusError(StatusCode::kRuntimeError,
                         "transaction commit failed: unknown exception");
    }
  }

  void ExecuteStatements(
      Client& c, const std::vector<pgwire::SqlStatement>& stmts,
      bool can_defer = false, SqlEngine* pooled_engine = nullptr,
      size_t start_idx = 0, std::unique_ptr<TxCtx> resumed_implicit = nullptr,
      lsn_t initial_durability_target = 0, ReplySocket* cancel_socket = nullptr,
      bool offload_durability_on_loop = false) {
    UdfScope udf_scope(c.id);
    const bool allow_loop_defer =
        offload_durability_on_loop && defer_on_.load(kMoAcq);
    c.can_defer =
        (can_defer || allow_loop_defer) && stmts.size() == 1 && start_idx == 0;
    c.did_commit = false;
    c.dur_lsn = initial_durability_target;
    const size_t earlier_pending = c.output.size() - c.out_off;
    std::unique_ptr<TxCtx> implicit = std::move(resumed_implicit);
    bool ok = true;
    auto abort_tx_on = [&]() {
      if (c.transaction) {
        EndOpenBlockDdl(c);
        AbortTx(c);
        if (c.tx_st == 'T') {
          c.tx_st = 'E';
        }
      }
    };
    for (size_t idx = start_idx; idx < stmts.size(); ++idx) {
      if (c.overflow) {
        abort_tx_on();
        ok = false;
        break;
      }
      if (cancel_socket != nullptr && cancel_socket->IsCancelled()) {
        abort_tx_on();
        Err(c, "canceling statement due to user request", "57014");
        ok = false;
        break;
      }
      const pgwire::SqlStatement& stmt = stmts[idx];
      const std::string cmd = UppercaseCommand(stmt.text);
      const bool needs_no_ctx =
          SvEqualsAny(cmd, {"COMMIT", "END", "ROLLBACK", "ABORT", "SET"}) ||
          IsBeginStatement(stmt.text);
      if (!implicit && c.transaction == nullptr && c.tx_st != 'E' &&
          !needs_no_ctx) {
        implicit = std::make_unique<TxCtx>(
            c.sess_ro ? database_->BeginReadOnlyContext()
                      : database_->BeginContext());
        c.tx_ro = c.sess_ro;
        c.tx_snap = false;
      }
      if (PostgresServer::RegistersTempObject(stmt.text)) {
        c.has_temp = true;
      }
      if (allow_loop_defer && idx + 1 == stmts.size() &&
          (cmd == "COMMIT" || cmd == "END")) {
        c.can_defer = true;
      }
      if (!ExecuteStatement(c, stmt, implicit, pooled_engine, stmts, idx + 1,
                            earlier_pending, cancel_socket, allow_loop_defer)) {
        ok = false;
        break;
      }
      if (c.overflow) {
        abort_tx_on();
        ok = false;
        break;
      }
      if (c.cur_stream != nullptr || c.in_flight) {
        return;
      }
      if (stmts.size() > 1) {
        TrackActiveDeps(c, nullptr, implicit.get());
      }
    }
    if (implicit != nullptr) {
      if (ok && cancel_socket != nullptr && cancel_socket->IsCancelled()) {
        AbortContext(c, *implicit);
        pgwire::DiscardQueuedReply(c.output, c.out_off, earlier_pending);
        c.dur_lsn = 0;
        Err(c, "canceling statement due to user request", "57014");
      } else if (ok) {
        if (allow_loop_defer) {
          c.can_defer = true;
        }
        if (const Status st = CommitForReply(c, *implicit);
            st != Status::kSuccess) {
          AbortContext(c, *implicit);
          pgwire::DiscardQueuedReply(c.output, c.out_off, earlier_pending);
          c.dur_lsn = 0;
          Err(c, "transaction commit failed: " + StatusMessage(st),
              SqlStateForStatus(st, "40001"));
        } else {
          TrackDep(c, *implicit);
        }
      } else {
        AbortContext(c, *implicit);
      }
    }
    if (c.transaction) {
      TrackDep(c, *c.transaction);
    }
    std::string held;
    bool stripped_held = false;
    if (allow_loop_defer && c.dur_lsn > database_->DurableWalLSN()) {
      stripped_held = (c.output.size() - c.out_off) > earlier_pending;
      held = TakeReplySuffix(c, earlier_pending);
      if (EnqueueDurWait(c, c.dur_lsn, &held, nullptr, c.transaction != nullptr,
                         true, false, true)) {
        c.can_defer = false;
        return;
      }
    }
    if (!can_defer && c.dur_lsn > database_->DurableWalLSN()) {
      const Status durable = WaitDurSafe(c.dur_lsn);
      if (durable != Status::kSuccess) {
        held.clear();
        AbortDurFail(c, durable,
                     stripped_held ? std::nullopt
                                   : std::optional<size_t>(earlier_pending));
      } else if (!held.empty()) {
        Queue(c, held);
      }
      c.dur_lsn = 0;
    } else {
      if (!held.empty()) {
        Queue(c, held);
      }
      if (!can_defer) {
        c.dur_lsn = 0;
      }
    }
    c.can_defer = false;
    Rfq(c);
  }

  bool ExecuteStatement(Client& c, const pgwire::SqlStatement& stmt,
                        std::unique_ptr<TxCtx>& implicit,
                        SqlEngine* pooled_engine = nullptr,
                        const std::vector<pgwire::SqlStatement>& stmts = {},
                        size_t next_stmt_idx = 0, size_t earlier_pending = 0,
                        ReplySocket* cancel_socket = nullptr,
                        bool allow_loop_defer = false) {
    const std::string& sql = stmt.text;
    const std::string cmd = UppercaseCommand(sql);
    std::string ctrl_err, ctrl_st;
    if (IsBeginStatement(sql)) {
      if (!ExecBeginShared(c, sql, &implicit, false, &ctrl_err, &ctrl_st)) {
        std::unique_ptr<TxCtx> no_auto;
        FailStatement(c, no_auto, implicit, ctrl_err, ctrl_st);
        return false;
      }
      return true;
    }
    if (cmd == "ROLLBACK" || cmd == "ABORT") {
      ExecRollbackShared(c, &implicit, false);
      return true;
    }
    if (cmd == "COMMIT" || cmd == "END") {
      bool async_started = false;
      if (!ExecCommitShared(c, &implicit, false, false, &async_started,
                            &ctrl_err, &ctrl_st)) {
        Err(c, ctrl_err, ctrl_st);
        return false;
      }
      return true;
    }
    if (c.tx_st == 'E') {
      Err(c,
          "current transaction is aborted, commands ignored until end of "
          "transaction block",
          "25P02");
      return false;
    }
    if (cmd == "SET") {
      if (!ApplySetTransactionMode(c, implicit, sql, &ctrl_err, &ctrl_st)) {
        std::unique_ptr<TxCtx> no_auto;
        FailStatement(c, no_auto, implicit, ctrl_err, ctrl_st);
        return false;
      }
      Queue(c, pgwire::CommandComplete("SET"));
      return true;
    }

    std::unique_ptr<TxCtx> automatic;
    TxCtx* ctx = c.transaction.get();
    if (ctx == nullptr) {
      if (implicit != nullptr) {
        ctx = implicit.get();
      } else {
        automatic = std::make_unique<TxCtx>(
            c.sess_ro ? database_->BeginReadOnlyContext()
                      : database_->BeginContext());
        ctx = automatic.get();
      }
    }
    std::string err_msg;
    std::string_view err_state;
    const bool is_session_txn =
        (ctx == c.transaction.get() || ctx == implicit.get());
    if (!ValidateStatementContext(c, *ctx, is_session_txn, false, sql, cmd,
                                  &err_msg, &err_state)) {
      FailStatement(c, automatic, implicit, err_msg, err_state);
      return false;
    }

    std::optional<size_t> err_pos;
    bool suspended_stream = false;
    bool dur_aborted = false;
    const bool ok = RunSqlWithEngine(
        c, *ctx, stmt, sql, nullptr, false, pooled_engine, cancel_socket,
        nullptr,
        [&](std::optional<QueryResult>& result, StatementType type,
            ActiveTxGuard& txn_guard) {
          if (type == StatementType::kSelect) {
            auto stream = CreateSelectStreamFromResult(sql, std::move(*result));
            result.reset();
            std::string wire;
            bool eof = false;
            const Status chunk_st =
                PullSelectWireChunk(stream.get(), kClientStreamChunkBytes,
                                    &wire, &eof, cancel_socket);
            txn_guard.Reset();
            if (chunk_st != Status::kSuccess) {
              stream->result.reset();
              static_cast<void>(CheckCancelOrPullError(
                  chunk_st, cancel_socket, nullptr, &err_msg, &err_state));
              return false;
            }
            if (!eof) {
              TrackActiveDeps(c, automatic.get(), implicit.get());
              if (c.output.size() - c.out_off + wire.size() >
                  kMaxQueuedOutputBytes) {
                stream->result.reset();
                err_msg = "result exceeds the server's queued-output limit";
                err_state = "53200";
                return false;
              }
              stream->owned_txn = std::move(automatic);
              stream->implicit_txn = std::move(implicit);
              stream->in_client_txn = (c.transaction != nullptr);
              stream->in_blk = true;
              stream->statements =
                  std::make_shared<const std::vector<pgwire::SqlStatement>>(
                      stmts);
              stream->next_idx = next_stmt_idx;
              stream->can_defer = c.can_defer;
              stream->dur_lsn = c.dur_lsn;
              Status dur_st;
              const DurOutcome out = AwaitOrOffloadDurability(
                  c, c.dur_lsn, &wire, &stream, stream->in_client_txn, true,
                  false, stream->in_client_txn, false, false, {},
                  allow_loop_defer, &dur_st);
              if (out == DurOutcome::kOffloaded) {
                c.dur_lsn = 0;
                suspended_stream = true;
                return true;
              }
              if (c.dur_lsn > database_->DurableWalLSN()) {
                if (out == DurOutcome::kFailed &&
                    (!c.can_defer || allow_loop_defer)) {
                  automatic = std::move(stream->owned_txn);
                  implicit = std::move(stream->implicit_txn);
                  stream->result.reset();
                  stream.reset();
                  AbortAndRelease(c, automatic);
                  AbortAndRelease(c, implicit);
                  AbortDurFail(c, dur_st, earlier_pending);
                  c.dur_lsn = 0;
                  dur_aborted = true;
                  return false;
                }
                if (!c.can_defer || allow_loop_defer) {
                  c.dur_lsn = 0;
                }
              }
              Queue(c, wire);
              c.cur_stream = std::move(stream);
              suspended_stream = true;
              return true;
            }
            stream->result.reset();
            Queue(c, wire);
            return true;
          }
          int64_t affected = 0;
          const bool drained = DrainNonSelectCommand(
              *result, cancel_socket, nullptr, &affected, &err_msg, &err_state);
          txn_guard.Reset();
          result.reset();
          if (!drained) {
            return false;
          }
          Queue(c, pgwire::CommandComplete(CommandTag(type, affected)));
          return true;
        },
        &err_msg, &err_state, &err_pos);
    if (!ok) {
      if (!dur_aborted) {
        FailStatement(c, automatic, implicit, err_msg, err_state, err_pos);
      }
      return false;
    }
    if (suspended_stream) {
      return true;
    }
    if (c.overflow) {
      if (automatic) {
        AbortContext(c, *automatic);
      }
      return false;
    }
    if (automatic) {
      TrackDep(c, *automatic);
      if (const Status st = CommitForReply(c, *automatic);
          st != Status::kSuccess) {
        FailStatement(c, automatic, implicit,
                      "transaction commit failed: " + StatusMessage(st),
                      SqlStateForStatus(st, "40001"));
        return false;
      }
    }
    return true;
  }

  static Row BuildSampleRowFromChunk(const DataChunk& chunk, size_t row_count) {
    const size_t cols = chunk.ColumnCount();
    const size_t limit = std::min(row_count, chunk.Size());
    if (cols == 0 || limit == 0) {
      return {};
    }
    std::vector<Value> sample_vals;
    sample_vals.reserve(cols);
    for (size_t c = 0; c < cols; ++c) {
      const ColumnVector& col = chunk.ColumnAt(c);
      const size_t col_limit = std::min(limit, col.Size());
      Value chosen;
      for (size_t r = 0; r < col_limit; ++r) {
        if (!col.IsNull(r)) {
          chosen = col.ValueAt(r);
          break;
        }
      }
      sample_vals.push_back(std::move(chosen));
    }
    return Row(std::move(sample_vals));
  }

  static void ApplyDeclaredColumnMetadata(const Column& col,
                                          pgwire::ColumnDescription* out,
                                          bool set_varchar_mod) {
    if (col.IsBool()) {
      out->pg_type_oid = pgwire::kPgBoolTypeOid;
      out->pg_type_length = 1;
    } else if (col.Type() == ValueType::kInt64 && !col.IsUnsigned() &&
               (col.IntegerBits() == 16 || col.IntegerBits() == 32)) {
      const bool i16 = col.IntegerBits() == 16;
      out->pg_type_oid = i16 ? 21U : 23U;
      out->pg_type_length = i16 ? 2 : 4;
    } else if (col.IsFloat32()) {
      out->pg_type_oid = 700;
      out->pg_type_length = 4;
    } else if (col.Type() == ValueType::kNumeric ||
               col.GetDeclaredNumericKind() == DeclaredNumericKind::kNumeric ||
               col.GetDeclaredNumericKind() ==
                   DeclaredNumericKind::kBigNumeric) {
      out->pg_type_oid = pgwire::kPgNumericTypeOid;
      out->pg_type_length = -1;
      if (col.NumericPrecision() > 0) {
        const int32_t scale = col.HasNumericScale()
                                  ? static_cast<int32_t>(col.NumericScale())
                                  : 0;
        out->pg_type_modifier =
            ((static_cast<int32_t>(col.NumericPrecision()) << 16) | scale) + 4;
      }
      return;
    } else if (set_varchar_mod && col.Type() == ValueType::kVarChar &&
               col.MaxLength() > 0) {
      out->pg_type_oid = 1043;
      out->pg_type_length = -1;
      if (col.MaxLength() <=
          static_cast<uint64_t>(std::numeric_limits<int32_t>::max() - 4)) {
        out->pg_type_modifier = static_cast<int32_t>(col.MaxLength() + 4);
      }
      return;
    } else if (col.IsVector()) {
      out->pg_type_oid = pgwire::kPgVectorTypeOid;
      out->pg_type_length = -1;
      if (col.VectorDimension() > 0) {
        out->pg_type_modifier = static_cast<int32_t>(col.VectorDimension());
      }
      return;
    } else if (col.Type() == ValueType::kBytes) {
      out->pg_type_oid = 17;
      out->pg_type_length = -1;
    } else if (col.Type() == ValueType::kTime) {
      out->pg_type_oid = pgwire::kPgTimeTypeOid;
      out->pg_type_length = 8;
    } else if (col.Type() == ValueType::kDatetime) {
      out->pg_type_oid = pgwire::kPgTimestampTypeOid;
      out->pg_type_length = 8;
    } else if (col.Type() == ValueType::kTimestamp) {
      out->pg_type_oid = pgwire::kPgTimestamptzTypeOid;
      out->pg_type_length = 8;
    } else if (col.Type() == ValueType::kInterval) {
      out->pg_type_oid = pgwire::kPgIntervalTypeOid;
      out->pg_type_length = 16;
    } else {
      return;
    }
    out->pg_type_modifier = -1;
  }

  static std::vector<pgwire::ColumnDescription> BuildColumnDescriptions(
      const std::vector<std::string>& names, const Row& sample,
      size_t fallback_count, const std::vector<ValueType>& declared_types,
      const std::vector<Column>& declared_columns = {},
      const std::vector<uint32_t>& param_col_oids = {}) {
    size_t col_count = names.empty() ? fallback_count : names.size();
    if (!sample.values_.empty()) {
      col_count = sample.values_.size();
    }
    const bool have_declared =
        declared_types.size() == col_count &&
        std::ranges::any_of(declared_types,
                            [](ValueType t) { return t != ValueType::kNull; });
    const bool have_cols = declared_columns.size() == col_count;
    struct PgOverride {
      uint32_t oid;
      int16_t len;
      ValueType type;
    };
    static constexpr auto kParamOidOverrides = std::to_array<PgOverride>({
        {.oid = pgwire::kPgBoolTypeOid, .len = 1, .type = ValueType::kInt64},
        {.oid = 21, .len = 2, .type = ValueType::kInt64},
        {.oid = 23, .len = 4, .type = ValueType::kInt64},
        {.oid = 20, .len = 8, .type = ValueType::kInt64},
        {.oid = 700, .len = 4, .type = ValueType::kDouble},
        {.oid = 701, .len = 8, .type = ValueType::kDouble},
        {.oid = 1082, .len = 4, .type = ValueType::kDate},
        {.oid = pgwire::kPgTimeTypeOid, .len = 8, .type = ValueType::kTime},
        {.oid = pgwire::kPgTimestampTypeOid,
         .len = 8,
         .type = ValueType::kDatetime},
        {.oid = pgwire::kPgTimestamptzTypeOid,
         .len = 8,
         .type = ValueType::kTimestamp},
        {.oid = pgwire::kPgIntervalTypeOid,
         .len = 16,
         .type = ValueType::kInterval},
        {.oid = pgwire::kPgNumericTypeOid,
         .len = -1,
         .type = ValueType::kNumeric},
        {.oid = 17, .len = -1, .type = ValueType::kBytes},
        {.oid = pgwire::kPgVectorTypeOid, .len = -1, .type = ValueType::kBytes},
        {.oid = 25, .len = -1, .type = ValueType::kVarChar},
        {.oid = 114, .len = -1, .type = ValueType::kVarChar},
        {.oid = 1042, .len = -1, .type = ValueType::kVarChar},
        {.oid = 1043, .len = -1, .type = ValueType::kVarChar},
    });
    std::vector<pgwire::ColumnDescription> cols(col_count);
    for (size_t i = 0; i < col_count; ++i) {
      cols[i].name =
          i < names.size() && !names[i].empty() ? names[i] : "?column?";
      cols[i].type = (have_declared && declared_types[i] != ValueType::kNull)
                         ? declared_types[i]
                     : (i < sample.values_.size() && !sample[i].IsNull())
                         ? sample[i].type
                         : ValueType::kVarChar;
      if (have_cols) {
        ApplyDeclaredColumnMetadata(declared_columns[i], &cols[i], true);
      }
      if (cols[i].pg_type_oid == 0 && cols[i].type == ValueType::kNumeric) {
        cols[i].pg_type_oid = pgwire::kPgNumericTypeOid;
        cols[i].pg_type_length = -1;
        cols[i].pg_type_modifier = -1;
      }
      if ((cols[i].pg_type_oid == 0 || cols[i].pg_type_oid == 17) &&
          i < sample.values_.size() && sample[i].IsVector()) {
        cols[i].pg_type_oid = pgwire::kPgVectorTypeOid;
        cols[i].pg_type_length = -1;
        uint16_t dim = 0;
        cols[i].pg_type_modifier =
            (PeekVectorDimension(sample[i].value.varchar_value, &dim) ==
                 Status::kSuccess &&
             dim > 0)
                ? static_cast<int32_t>(dim)
                : -1;
      }
      if (param_col_oids.size() == col_count && param_col_oids[i] != 0) {
        if (const auto* ov = std::ranges::find_if(
                kParamOidOverrides,
                [&](const auto& e) { return e.oid == param_col_oids[i]; });
            ov != kParamOidOverrides.end()) {
          cols[i].pg_type_oid = ov->oid;
          cols[i].pg_type_length = ov->len;
          if (ov->oid != pgwire::kPgVectorTypeOid ||
              cols[i].pg_type_modifier == 0) {
            cols[i].pg_type_modifier = -1;
          }
          cols[i].type = ov->type;
        }
      }
    }
    return cols;
  }

  static Status EnsureStreamHeader(SelectStream* stream, const Row& sample_row,
                                   std::string* wire_out) {
    if (stream->header_sent) {
      return Status::kSuccess;
    }
    stream->col_descs = BuildColumnDescriptions(
        stream->column_names, sample_row, stream->column_names.size(),
        stream->column_types, stream->columns, stream->select_param_oids);
    if (stream->emit_desc) {
      ASSIGN_OR_RETURN(
          std::string, row_desc,
          pgwire::TryRowDescription(stream->col_descs, stream->result_formats));
      *wire_out += row_desc;
    }
    stream->header_sent = true;
    return Status::kSuccess;
  }

  static Status FinalizeStreamPullEof(SelectStream* stream,
                                      std::string* wire_out, bool* eof_out) {
    Status st = StreamResultStatus(*stream);
    if (st != Status::kSuccess) {
      return st;
    }
    RETURN_IF_FAIL(EnsureStreamHeader(stream, Row(), wire_out));
    *wire_out +=
        pgwire::CommandComplete("SELECT " + std::to_string(stream->row_count));
    *eof_out = true;
    return Status::kSuccess;
  }

  static Status PullSelectWireChunk(
      SelectStream* stream, size_t max_bytes, std::string* wire_out,
      bool* eof_out, const ReplySocket* cancel_socket = nullptr) {
    wire_out->clear();
    *eof_out = false;
    if (stream->column_names.size() > std::numeric_limits<uint16_t>::max()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "too many columns for PostgreSQL protocol");
    }
    static const bool disable_chunked_wire =
        ::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_CHUNKED_PGWIRE");
    if (!disable_chunked_wire) {
      if (max_bytes > 0) {
        wire_out->reserve(std::min<size_t>(max_bytes + 4096, 262144));
      }
      while (wire_out->size() < max_bytes) {
        if (cancel_socket != nullptr && cancel_socket->IsCancelled()) {
          return StatusError(StatusCode::kQueryCanceled,
                             "canceling statement due to user request");
        }
        if (stream->chunk_off >= stream->chunk_cnt) {
          stream->chunk_off = 0;
          stream->chunk_cnt = PullNextStreamBatch(stream);
          if (stream->chunk_cnt == 0) {
            return FinalizeStreamPullEof(stream, wire_out, eof_out);
          }
          if (stream->chunk.ColumnCount() >
              std::numeric_limits<uint16_t>::max()) {
            return StatusError(StatusCode::kInvalidArgument,
                               "too many columns for PostgreSQL protocol");
          }
          RETURN_IF_FAIL(EnsureStreamHeader(
              stream, BuildSampleRowFromChunk(stream->chunk, stream->chunk_cnt),
              wire_out));
          if (stream->chunk.ColumnCount() != stream->column_names.size()) {
            return StatusError(
                StatusCode::kCorrupt,
                "SELECT row width disagrees with RowDescription");
          }
        }
        size_t rows_written = 0;
        RETURN_IF_FAIL(pgwire::AppendDataRowsFromChunk(
            wire_out, stream->chunk, stream->chunk_off, stream->chunk_cnt,
            max_bytes, stream->result_formats, &rows_written,
            stream->col_descs));
        stream->chunk_off += rows_written;
        stream->row_count += rows_written;
      }
      return Status::kSuccess;
    }
    Row row;
    while (wire_out->size() < max_bytes) {
      if (cancel_socket != nullptr && cancel_socket->IsCancelled()) {
        return StatusError(StatusCode::kQueryCanceled,
                           "canceling statement due to user request");
      }
      if (!PullNextStreamRow(stream, &row)) {
        return FinalizeStreamPullEof(stream, wire_out, eof_out);
      }
      ++stream->row_count;
      if (row.values_.size() > std::numeric_limits<uint16_t>::max()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "too many columns for PostgreSQL protocol");
      }
      RETURN_IF_FAIL(EnsureStreamHeader(stream, row, wire_out));
      if (row.values_.size() != stream->column_names.size()) {
        return StatusError(StatusCode::kCorrupt,
                           "SELECT row width disagrees with RowDescription");
      }
      ASSIGN_OR_RETURN(
          std::string, encoded,
          pgwire::TryDataRow(row, stream->result_formats, stream->col_descs));
      *wire_out += encoded;
    }
    return Status::kSuccess;
  }

  static void AbortStream(Client& client,
                          std::unique_ptr<SelectStream>& stream) {
    if (!stream) {
      return;
    }
    stream->result.reset();
    AbortAndRelease(client, stream->owned_txn);
    AbortAndRelease(client, stream->implicit_txn);
    stream.reset();
  }

  static void CleanupActiveStream(Client& client) {
    AbortStream(client, client.cur_stream);
  }

  void CancelActiveStream(Client& target,
                          std::unique_ptr<SelectStream> stream) {
    if (!stream) {
      return;
    }
    AbortFailedActiveStream(target, std::move(stream),
                            "canceling statement due to user request", "57014",
                            /*abort_implicit_on_ext=*/true);
  }

  void HandleCancelRequest(platform::SocketFd sender_fd,
                           uint32_t target_secret) {
    const auto secret_it = secret_to_fd_.find(target_secret);
    if (secret_it == secret_to_fd_.end()) {
      return;
    }
    const platform::SocketFd fd = secret_it->second;
    if (fd == sender_fd) {
      return;
    }
    const auto client_it = clients_.find(fd);
    if (client_it == clients_.end() || !client_it->second.ready) {
      return;
    }
    Client& target = client_it->second;
    if (target.cur_stream != nullptr) {
      target.cancel_requested = false;
      CancelActiveStream(target, std::move(target.cur_stream));
      if (target.overflow || !WriteClient(fd)) {
        CloseClient(fd);
      }
    } else if (target.in_flight) {
      target.cancel_requested = true;
      if (target.reply_socket) {
        target.reply_socket->Cancel();
      }
    }
    // Per PostgreSQL §54.2.8, CancelRequest only cancels a currently
    // executing query; when the backend is idle (including between bounded
    // Execute fetches on a suspended portal), it has no effect.
  }

  bool EnqueueDurWait(Client& c, lsn_t target, std::string* response,
                      std::unique_ptr<SelectStream>* cur_stream,
                      bool in_client_txn, bool emit_rfq, bool ro_err,
                      bool abort_open_txn_on_fail, bool prior_failed = false,
                      bool suspend_portal = false,
                      std::string portal_name = {}) {
    if (!defer_on_.load(kMoAcq)) {
      return false;
    }
    {
      std::scoped_lock lock(durability_mutex_);
      if (durability_stopping_) {
        return false;
      }
      WorkComp comp;
      comp.client_fd = c.fd;
      comp.client_id = c.id;
      if (response != nullptr) {
        comp.response = std::move(*response);
      }
      if (cur_stream != nullptr) {
        comp.cur_stream = std::move(*cur_stream);
      }
      comp.dur.active = true;
      comp.dur.target = target;
      comp.dur.in_client_txn = in_client_txn;
      comp.dur.emit_rfq = emit_rfq;
      comp.dur.read_only_error = ro_err;
      comp.dur.abort_open_txn_on_fail = abort_open_txn_on_fail;
      comp.dur.prior_failed = prior_failed;
      comp.dur.suspend_portal = suspend_portal;
      comp.dur.portal_name = std::move(portal_name);
      if (in_client_txn && c.transaction) {
        comp.dur.client_txn = std::move(c.transaction);
      }
      comp.committed = std::exchange(c.did_commit, false);
      pending_.fetch_add(1, kMoRel);
      c.in_flight = true;
      durability_tasks_.push_back(std::move(comp));
    }
    durability_ready_.notify_one();
    return true;
  }

  static bool CommitFinishedStreamTxn(Client& client, TxCtx& txn,
                                      bool defer_durability, bool should_commit,
                                      lsn_t* dep) {
    *dep = std::max(*dep, txn.txn_.DurabilityDependence());
    if (txn.IsFinished()) {
      return should_commit;
    }
    if (!should_commit) {
      AbortContext(client, txn);
      return false;
    }
    Status commit = Status::kSuccess;
    if (defer_durability) {
      auto prepared = txn.PrepareCommitForDurableReply();
      if (prepared.HasValue()) {
        *dep = std::max(*dep, prepared.Value());
        client.did_commit = true;
      } else {
        commit = prepared.GetStatus();
      }
    } else {
      commit = txn.PreCommit();
      if (commit == Status::kSuccess) {
        client.did_commit = true;
      }
    }
    if (commit != Status::kSuccess) {
      // PreCommit failure does not finish the context; abort it explicitly
      // instead of letting the unique_ptr destructor drop a transaction that
      // still holds write intents.
      AbortContext(client, txn);
      Queue(client, pgwire::ErrorResponse(
                        "transaction commit failed: " + StatusMessage(commit),
                        SqlStateForStatus(commit, "40001")));
      return false;
    }
    return true;
  }

  void PumpActiveStream(Client& c) {
    if (!c.cur_stream) {
      return;
    }
    c.last_activity = std::chrono::steady_clock::now();
    std::string chunk;
    bool eof = false;
    if (!c.cur_stream->eof_sent) {
      Status chunk_st = Status::kSuccess;
      if (!c.cur_stream->pending_wire.empty()) {
        chunk = std::move(c.cur_stream->pending_wire);
        eof = c.cur_stream->pending_eof;
        c.cur_stream->pending_eof = false;
      } else {
        try {
          chunk_st = PullSelectWireChunk(c.cur_stream.get(),
                                         kClientStreamChunkBytes, &chunk, &eof);
        } catch (...) {
          chunk_st = StatusFromCurrentException("stream chunk failed");
        }
      }
      if (chunk_st == Status::kSuccess && !chunk.empty() &&
          c.output.size() - c.out_off + chunk.size() > kMaxQueuedOutputBytes) {
        if (c.output.size() == c.out_off) {
          chunk_st =
              StatusError(StatusCode::kMemoryLimitExceeded,
                          "result exceeds the server's queued-output limit");
        } else {
          c.cur_stream->pending_wire = std::move(chunk);
          c.cur_stream->pending_eof = eof;
          return;
        }
      }
      if (chunk_st == Status::kSuccess) {
        const auto& s = *c.cur_stream;
        if (const auto* ctx = ResolveStreamTxnContext(c, s); ctx != nullptr) {
          const lsn_t target = ctx->txn_.DurabilityDependence();
          const bool prev_eof = c.cur_stream->eof_sent;
          if (eof && target > database_->DurableWalLSN()) {
            c.cur_stream->eof_sent = true;
          }
          Status dur_st;
          const DurOutcome out = AwaitOrOffloadDurability(
              c, target, &chunk, &c.cur_stream, s.in_client_txn, s.emit_rfq,
              !s.in_blk, false, false, false, {}, true, &dur_st);
          if (out == DurOutcome::kOffloaded) {
            return;
          }
          if (target > database_->DurableWalLSN()) {
            c.cur_stream->eof_sent = prev_eof;
            chunk_st = dur_st;
          }
        }
      }
      if (chunk_st != Status::kSuccess) {
        AbortFailedActiveStream(
            c, std::move(c.cur_stream), chunk_st.GetMessage(),
            ServerSqlStateForStatus(chunk_st, {}, "XX000"), false);
        return;
      }
      Queue(c, chunk);
      if (!eof) {
        return;
      }
      c.cur_stream->eof_sent = true;
    }

    auto finished = std::move(c.cur_stream);
    finished->result.reset();
    if (finished->in_blk) {
      bool ok = true;
      lsn_t dep = finished->dur_lsn;
      const bool defer = defer_on_.load(kMoAcq);
      if (finished->owned_txn) {
        ok = CommitFinishedStreamTxn(c, *finished->owned_txn, defer, ok, &dep);
      }
      if (ok && finished->next_idx < finished->statements->size()) {
        ExecuteStatements(c, *finished->statements, false, nullptr,
                          finished->next_idx, std::move(finished->implicit_txn),
                          dep, nullptr, true);
        return;
      }
      if (finished->implicit_txn) {
        ok = CommitFinishedStreamTxn(c, *finished->implicit_txn, defer, ok,
                                     &dep);
      }
      if (c.transaction) {
        dep = std::max(dep, c.transaction->txn_.DurabilityDependence());
      }
      Status dur_st;
      const DurOutcome out = AwaitOrOffloadDurability(
          c, dep, nullptr, nullptr, false, finished->emit_rfq, false, true, !ok,
          false, {}, true, &dur_st);
      if (out == DurOutcome::kOffloaded) {
        return;
      }
      if (out == DurOutcome::kFailed) {
        ok = false;
        AbortDurFail(c, dur_st, std::nullopt);
      }
      if (finished->emit_rfq) {
        Rfq(c);
      } else if (!ok) {
        c.ext_failed = true;
      }
      return;
    }

    UdfScope udf_scope(c.id);
    std::unique_ptr<TxCtx> ctx = std::move(finished->owned_txn);
    bool ok = true;
    lsn_t dep = finished->dur_lsn;
    for (size_t idx = finished->next_idx; idx < finished->statements->size();
         ++idx) {
      std::unique_ptr<SelectStream> next_s;
      std::string next_wire, step_err;
      bool next_eof = false;
      if (!RunReadOnlySelectStep((*finished->statements)[idx], *ctx,
                                 c.output.size() - c.out_off, nullptr, nullptr,
                                 &next_s, &next_wire, &next_eof, nullptr, &dep,
                                 &step_err)) {
        Queue(c, step_err);
        ok = false;
        break;
      }
      if (next_eof) {
        next_s->result.reset();
        next_s->eof_sent = true;
      }
      next_s->owned_txn = std::move(ctx);
      next_s->in_blk = false;
      next_s->statements = finished->statements;
      next_s->next_idx = idx + 1;
      next_s->dur_lsn = dep;
      Status dur_st;
      const DurOutcome out = AwaitOrOffloadDurability(
          c, dep, &next_wire, &next_s, false, true, true, false, false, false,
          {}, true, &dur_st);
      if (out == DurOutcome::kOffloaded) {
        return;
      }
      if (out == DurOutcome::kFailed) {
        ctx = std::move(next_s->owned_txn);
        next_s->result.reset();
        Err(c, "read transaction durability failed: " + StatusMessage(dur_st),
            SqlStateForStatus(dur_st, "XX000"));
        ok = false;
        dep = 0;
        break;
      }
      Queue(c, next_wire);
      c.cur_stream = std::move(next_s);
      return;
    }
    if (std::string commit_err = FinalizeReadOnlyContext(
            &c, *ctx, ok, defer_on_.load(kMoAcq) ? &dep : nullptr);
        !commit_err.empty()) {
      Queue(c, commit_err);
    }
    Status dur_st;
    const DurOutcome out =
        AwaitOrOffloadDurability(c, dep, nullptr, nullptr, false, true, true,
                                 false, false, false, {}, true, &dur_st);
    if (out == DurOutcome::kOffloaded) {
      return;
    }
    if (out == DurOutcome::kFailed) {
      Err(c, "read transaction durability failed: " + StatusMessage(dur_st),
          SqlStateForStatus(dur_st, "XX000"));
    }
    Queue(c, pgwire::ReadyForQuery('I'));
  }

  struct Tok {
    size_t s, e;
    std::string u;
  };

  static std::vector<Tok> TokenizeForLockingScan(std::string_view sql) {
    std::vector<Tok> tokens;
    for (size_t i = 0; i < sql.size();) {
      static_cast<void>(pgwire::SkipSqlTrivia(sql, &i));
      if (i >= sql.size()) {
        break;
      }
      const char c = sql[i];
      const size_t start = i;
      if (c == '\'' || c == '"' || c == '`') {
        static_cast<void>(pgwire::SkipSqlQuoted(sql, &i, true));
        tokens.push_back(Tok{.s = start, .e = i, .u = "__lit__"});
      } else if (c == '$' && pgwire::TrySkipDollarQuotedString(sql, &i)) {
        tokens.push_back(Tok{.s = start, .e = i, .u = "__lit__"});
      } else if (pgwire::IsSqlWordStart(c)) {
        while (i < sql.size() && pgwire::IsSqlWordCont(sql[i])) {
          ++i;
        }
        tokens.push_back(Tok{.s = start,
                             .e = i,
                             .u = AsciiToUpper(sql.substr(start, i - start))});
      } else if (std::isdigit(static_cast<unsigned char>(c)) != 0) {
        while (i < sql.size() &&
               std::isdigit(static_cast<unsigned char>(sql[i])) != 0) {
          ++i;
        }
        tokens.push_back(Tok{.s = start, .e = i, .u = "__num__"});
      } else {
        tokens.push_back(Tok{.s = i, .e = i + 1, .u = std::string(1, c)});
        ++i;
      }
    }
    return tokens;
  }

  static size_t MatchForLockingEndToken(const std::vector<Tok>& t, size_t i,
                                        bool wait_mod) {
    if (t[i].u != "FOR" || i + 1 >= t.size()) {
      return 0;
    }
    size_t end = 0;
    if (t[i + 1].u == "UPDATE" || t[i + 1].u == "SHARE") {
      end = i + 1;
    } else if (i + 2 < t.size() && t[i + 1].u == "KEY" &&
               t[i + 2].u == "SHARE") {
      end = i + 2;
    } else if (i + 3 < t.size() && t[i + 1].u == "NO" && t[i + 2].u == "KEY" &&
               t[i + 3].u == "UPDATE") {
      end = i + 3;
    } else {
      return 0;
    }
    if (wait_mod) {
      if (end + 1 < t.size() && t[end + 1].u == "NOWAIT") {
        ++end;
      } else if (end + 2 < t.size() && t[end + 1].u == "SKIP" &&
                 t[end + 2].u == "LOCKED") {
        end += 2;
      }
    }
    return end;
  }

  static bool HasForLockingClause(std::string_view sql) {
    const auto tokens = TokenizeForLockingScan(sql);
    for (size_t i = 0; i + 1 < tokens.size(); ++i) {
      if (MatchForLockingEndToken(tokens, i, false) != 0) {
        return true;
      }
    }
    return false;
  }

  static std::string StripForLockingClause(std::string_view sql) {
    const auto tokens = TokenizeForLockingScan(sql);
    std::string out(sql);
    for (size_t i = 0; i + 1 < tokens.size(); ++i) {
      if (const size_t end = MatchForLockingEndToken(tokens, i, true);
          end != 0) {
        std::fill(out.begin() + static_cast<ptrdiff_t>(tokens[i].s),
                  out.begin() + static_cast<ptrdiff_t>(tokens[end].e), ' ');
        i = end;
      }
    }
    return out;
  }

  static std::string StripExplainAnalyze(std::string_view sql) {
    const auto tok = TokenizeForLockingScan(sql);
    if (tok.size() < 2 || tok[0].u != "EXPLAIN") {
      return std::string(sql);
    }
    if (tok[1].u == "(" && tok.size() >= 3 && tok[2].u != "(" &&
        tok[2].u != "SELECT" && tok[2].u != "WITH") {
      size_t close = tok.size();
      int depth = 1;
      for (size_t t = 2; t < tok.size() && depth > 0; ++t) {
        depth += (tok[t].u == "(") ? 1 : (tok[t].u == ")" ? -1 : 0);
        if (depth == 0) {
          close = t;
        }
      }
      if (close < tok.size()) {
        std::vector<std::pair<size_t, size_t>> spans;
        for (size_t t = 2; t < close; ++t) {
          if (tok[t].u != "ANALYZE") {
            continue;
          }
          if (t + 1 == close || tok[t + 1].u == ",") {
            spans.emplace_back(tok[t].s, tok[t].e);
          } else if (tok[t + 1].u == "TRUE" || tok[t + 1].u == "ON" ||
                     (tok[t + 1].u == "__num__" &&
                      sql.substr(tok[t + 1].s, tok[t + 1].e - tok[t + 1].s) ==
                          "1")) {
            spans.emplace_back(tok[t].s, tok[t + 1].e);
            ++t;
          }
        }
        if (!spans.empty()) {
          std::string out(sql);
          for (auto& sp : std::ranges::reverse_view(spans)) {
            out.replace(sp.first, sp.second - sp.first, "ANALYZE FALSE");
          }
          return out;
        }
      }
      return std::string(sql);
    }
    const size_t idx = tok[1].u == "ANALYZE"
                           ? 1
                           : (tok.size() >= 3 && tok[1].u == "PIPELINE" &&
                                      tok[2].u == "ANALYZE"
                                  ? 2
                                  : 0);
    if (idx == 0) {
      return std::string(sql);
    }
    std::string out(sql);
    std::fill(out.begin() + static_cast<ptrdiff_t>(tok[idx].s),
              out.begin() + static_cast<ptrdiff_t>(tok[idx].e), ' ');
    return out;
  }

  static std::string BuildDescribeProbeSql(std::string_view sql, bool ro) {
    return ro ? std::string(sql)
              : StripForLockingClause(StripExplainAnalyze(sql));
  }

  static bool HasOpenImplicitStreamTransaction(const Client& client) {
    const auto stream_has_open_txn = [](const SelectStream* stream) {
      if (stream == nullptr) {
        return false;
      }
      return (stream->owned_txn != nullptr &&
              !stream->owned_txn->IsFinished()) ||
             (stream->implicit_txn != nullptr &&
              !stream->implicit_txn->IsFinished());
    };
    if (stream_has_open_txn(client.cur_stream.get())) {
      return true;
    }
    return std::ranges::any_of(client.portals, [&](const auto& kv) {
      return stream_has_open_txn(kv.second.stream.get());
    });
  }

  bool HasUnquiescedSessionForCatalogChange(const Client& requester) const {
    // Load quiescent first so a concurrent worker entering
    // PublishReadCompletion cannot shrink `pending` without also appearing in
    // `quiescent`; `pending` is incremented only on this event-loop thread, and
    // decremented here for drained completions or directly on workers for tasks
    // that never publish to `quiescent` (`kSessionCleanup`, `kAutoAnalyze`, and
    // completion-delivery failure paths).
    const size_t quiescent = quiescent_.load(kMoAcq);
    const size_t pending = pending_.load(kMoAcq);
    if (pending > quiescent) {
      return true;
    }
    return std::ranges::any_of(clients_, [&](const auto& entry) {
      const Client& other = entry.second;
      if (other.id != requester.id &&
          (other.tx_st != 'I' || other.ext_txn != nullptr)) {
        return true;
      }
      return HasOpenImplicitStreamTransaction(other);
    });
  }

  // PostgreSQL Bind encodes parameter counts as uint16_t, so any $N above
  // uint16_t::max() cannot be bound. Saturate MaxUnquotedParamIndex() at
  // kBindParameterIndexOutOfRange instead of SIZE_MAX so diagnostics stay
  // clean.
  static constexpr size_t kMaxBindParameterIndex =
      std::numeric_limits<uint16_t>::max();
  static constexpr size_t kBindParameterIndexOutOfRange =
      kMaxBindParameterIndex + 1;

  static uint32_t PgTypeOidForColumn(const Column& col) {
    pgwire::ColumnDescription desc;
    desc.type = col.Type();
    ApplyDeclaredColumnMetadata(col, &desc, false);
    return desc.pg_type_oid != 0 ? desc.pg_type_oid
                                 : pgwire::ValueTypeToPgTypeOid(col.Type());
  }

  void InferPreparedParamTypes(Client& client, std::string_view stmt_sql,
                               size_t param_count,
                               std::vector<uint32_t>* param_types) const {
    if (param_types == nullptr || param_count == 0) {
      return;
    }
    const bool has_zero = std::ranges::any_of(
        *param_types, [](uint32_t oid) { return oid == 0U; });
    if (!has_zero && param_types->size() >= param_count) {
      return;
    }
    std::unique_ptr<TxCtx> owned_txn;
    TxCtx* ctx =
        client.transaction ? client.transaction.get() : client.ext_txn.get();
    auto lookup_table = [&](std::string_view table_name)
        -> std::vector<pgwire::TableColumnOid> {
      if (table_name.empty() ||
          table_name.find('`') != std::string_view::npos) {
        return {};
      }
      try {
        SqlCpuGuard sql_affinity;
        UdfScope udf_scope(client.id);
        PlanScope plan_cache_scope(client.plan_cache.get());
        if (ctx == nullptr) {
          owned_txn =
              std::make_unique<TxCtx>(database_->BeginReadOnlyContext());
          ctx = owned_txn.get();
        }
        const auto raw_cols = FetchTableSchemaColumns(*ctx, table_name);
        if (!raw_cols.has_value()) {
          return {};
        }
        std::vector<pgwire::TableColumnOid> cols;
        cols.reserve(raw_cols->size());
        for (const Column& col : *raw_cols) {
          cols.push_back(pgwire::TableColumnOid{
              .name = col.Name().name,
              .pg_type_oid = PgTypeOidForColumn(col),
          });
        }
        return cols;
      } catch (...) {  // NOLINT(bugprone-empty-catch): best-effort inference.
        return {};
      }
    };
    pgwire::InferSqlParameterTypes(stmt_sql, param_count, lookup_table,
                                   param_types);
  }

  static std::vector<Value> DummyDescribeParamValues(
      const std::vector<uint32_t>& oids, bool* has_untyped) {
    std::vector<Value> values;
    values.reserve(oids.size());
    for (const uint32_t oid : oids) {
      if (oid == 20 || oid == 21 || oid == 23) {
        values.emplace_back(int64_t{1});
      } else if (oid == 700 || oid == 701) {
        values.emplace_back(1.0);
      } else if (oid == 16) {
        values.emplace_back(int64_t{0});
      } else if (oid == 17) {
        values.push_back(Value::Bytes({}));
      } else if (oid == 1082) {
        values.push_back(Value::DateFromDays(0));
      } else if (oid == pgwire::kPgTimeTypeOid) {
        values.push_back(Value::TimeFromNanos(0));
      } else if (oid == pgwire::kPgTimestampTypeOid) {
        values.push_back(Value::Datetime({}));
      } else if (oid == pgwire::kPgTimestamptzTypeOid) {
        values.push_back(Value::Timestamp({}));
      } else if (oid == pgwire::kPgIntervalTypeOid) {
        values.push_back(Value::Interval({}));
      } else if (oid == pgwire::kPgNumericTypeOid) {
        values.push_back(Value::Numeric(Numeric128{}));
      } else if (oid == 25 || oid == 1042 || oid == 1043) {
        values.emplace_back(std::string());
      } else if (oid == pgwire::kPgVectorTypeOid) {
        if (has_untyped != nullptr) {
          *has_untyped = true;
        }
        const std::array<float, 1> elem = {0.0F};
        std::string payload;
        values.push_back(EncodeVectorPayload(elem, &payload) == Status::kSuccess
                             ? Value::VectorFromPayload(payload)
                             : Value{});
      } else {
        if (has_untyped != nullptr) {
          *has_untyped = true;
        }
        values.emplace_back();
      }
    }
    return values;
  }

  static size_t MaxUnquotedParamIndex(std::string_view text) {
    size_t max_param = 0;
    for (size_t i = 0; i < text.size();) {
      if (pgwire::SkipSqlLiteralOrComment(text, &i, true)) {
        continue;
      }
      if (text[i] == '$') {
        size_t idx = 0, j = 0;
        bool overflow = false;
        if (pgwire::TryParseBindParamDigits(text, i, kMaxBindParameterIndex,
                                            false, false, &idx, &j,
                                            &overflow)) {
          max_param = std::max(max_param,
                               overflow ? kBindParameterIndexOutOfRange : idx);
          i = j;
          continue;
        }
      }
      ++i;
    }
    return max_param;
  }

  static bool IsSelectStatement(
      const std::vector<pgwire::SqlStatement>& stmts) {
    return std::ranges::all_of(stmts, [](const pgwire::SqlStatement& s) {
      const auto tok = TokenizeForLockingScan(s.text);
      size_t i = 0;
      while (i < tok.size() && tok[i].u == "(") {
        ++i;
      }
      return i < tok.size() && (tok[i].u == "SELECT" || tok[i].u == "WITH" ||
                                (i == 0 && tok[i].u == "EXPLAIN"));
    });
  }

  static bool IsReadOnly(const std::vector<pgwire::SqlStatement>& stmts) {
    return std::ranges::all_of(stmts, [](const pgwire::SqlStatement& s) {
      return UppercaseCommand(s.text) == "SELECT" &&
             !HasForLockingClause(s.text);
    });
  }

  static bool StatementRequiresWrite(std::string_view sql,
                                     std::string_view cmd) {
    return TouchesCatalogOrUserTable(sql, cmd) ||
           ((cmd == "SELECT" || cmd == "WITH") && HasForLockingClause(sql));
  }

  bool ApplySetTransactionMode(Client& c, std::unique_ptr<TxCtx>& implicit,
                               std::string_view sql, std::string* err_msg,
                               std::string* err_state) {
    const SetTransactionModeResult p = ParseSetTransactionMode(sql);
    if (p.syntax_error || p.unsupported) {
      *err_msg = p.syntax_error ? "syntax error in SET TRANSACTION"
                                : p.unsupported_reason;
      *err_state = p.syntax_error ? "42601" : "0A000";
      return false;
    }
    if (p.is_session_characteristics) {
      if (p.mode == TransactionAccessMode::kReadOnly) {
        c.sess_ro = true;
      } else if (p.mode == TransactionAccessMode::kReadWrite) {
        c.sess_ro = false;
      }
      return true;
    }
    if (!p.is_set_transaction) {
      return true;
    }
    if (!c.transaction && !implicit) {
      Queue(c, pgwire::NoticeResponse(
                   "SET TRANSACTION can only be used in transaction blocks",
                   "25P01", "WARNING"));
      return true;
    }
    auto& target = c.transaction ? c.transaction : implicit;
    const bool currently_ro = c.tx_ro || target->txn_.IsReadOnly();
    if (p.mode == TransactionAccessMode::kReadOnly) {
      c.tx_ro = true;
    } else if (p.mode == TransactionAccessMode::kReadWrite && currently_ro) {
      if (c.tx_snap) {
        *err_msg = "transaction read-write mode must be set before any query";
        *err_state = "25001";
        return false;
      }
      if (target->txn_.IsReadOnly()) {
        CloseTxPortals(c);
        AbortContext(c, *target);
        target = std::make_unique<TxCtx>(database_->BeginContext());
      }
      c.tx_ro = false;
    }
    return true;
  }

  void TeardownOrphanSession(Client& s) {
    EndOpenBlockDdl(s);
    EndExtendedImplicitDdl(s);
    CleanupActiveStream(s);
    CloseImpPortals(s);
    AbortTx(s);
  }

  static void AttachOrphanedStreamState(WorkComp& comp) {
    if (!comp.dur.client_txn && comp.p_portals.empty() && !comp.p_cli_txn &&
        !comp.p_ext_txn) {
      return;
    }
    if (!comp.session) {
      comp.session =
          std::make_unique<Client>(comp.client_fd, comp.client_id, 0, false);
    }
    if (!comp.p_portals.empty()) {
      comp.session->portals = std::move(comp.p_portals);
    }
    if (comp.dur.client_txn) {
      comp.session->transaction = std::move(comp.dur.client_txn);
    }
    if (comp.p_cli_txn) {
      comp.session->transaction = std::move(comp.p_cli_txn);
    }
    if (comp.p_ext_txn) {
      comp.session->ext_txn = std::move(comp.p_ext_txn);
    }
  }

  static void CleanupOrphanedPortals(decltype(Client::portals)& portals) {
    for (auto& [name, portal] : portals) {
      (void)name;
      if (portal.stream == nullptr) {
        continue;
      }
      portal.stream->result.reset();
      AbortLog(portal.stream->owned_txn);
      AbortLog(portal.stream->implicit_txn);
      portal.stream.reset();
    }
    portals.clear();
  }

  void CleanupOrphanedTask(ReadTask& task) {
    task.pump_stream.reset();
    CleanupOrphanedPortals(task.p_portals);
    AbortLog(task.p_cli_txn);
    AbortLog(task.p_ext_txn);
    if (task.session) {
      TeardownOrphanSession(*task.session);
    }
  }

  void CleanupOrphanedCompletion(WorkComp& comp) {
    if (comp.quiescent_published) {
      quiescent_.fetch_sub(1, kMoAcqRel);
      comp.quiescent_published = false;
    }
    comp.cur_stream.reset();
    CleanupOrphanedPortals(comp.p_portals);
    AbortLog(comp.dur.client_txn);
    AbortLog(comp.p_cli_txn);
    AbortLog(comp.p_ext_txn);
    if (comp.session) {
      TeardownOrphanSession(*comp.session);
    }
  }

  void RetireOrphanedCompletion(WorkComp& comp, bool decr_pending) {
    if (comp.quiescent_published) {
      quiescent_.fetch_sub(1, kMoAcqRel);
      comp.quiescent_published = false;
    }
    if (decr_pending) {
      pending_.fetch_sub(1, kMoAcqRel);
    }
    comp.cur_stream.reset();
    AttachOrphanedStreamState(comp);
    if (comp.session) {
      CleanupActiveStream(*comp.session);
    }
    if (comp.client_id != 0) {
      UdfScope udf_scope(comp.client_id);
      ClearSessionRegistries();
    }
    ScheduleSessionCleanup(std::move(comp.session));
  }

  void EnqueueSqlTask(ReadTask task) {
    size_t chosen = 0;
    try {
      if (task.kind == TaskKind::kSimpleSession && task.session &&
          task.statements.size() == 1) {
        const auto cmd = UppercaseCommand(task.statements.front().text);
        task.potential_commit =
            cmd == "COMMIT" || cmd == "END" ||
            (task.session->tx_st == 'I' &&
             SvEqualsAny(cmd, {"INSERT", "UPDATE", "DELETE", "MERGE"}));
      }
      const size_t count = read_workers_.size();
      if (count == 0) {
        const bool is_background = task.kind == TaskKind::kSessionCleanup ||
                                   task.kind == TaskKind::kAutoAnalyze;
        const bool is_ext = task.kind == TaskKind::kExtendedBatch;
        const bool ext_sync = is_ext && !task.extended_frames.empty() &&
                              task.extended_frames.back().type == 'S';
        const bool emit_rfq =
            !is_ext ? (!task.pump_stream || task.pump_stream->emit_rfq)
                    : ext_sync;
        CleanupOrphanedTask(task);
        if (!is_background) {
          if (auto stray = clients_.find(task.client_fd);
              stray != clients_.end() && stray->second.id == task.client_id) {
            Client& sc = stray->second;
            sc.in_flight = false;
            if (is_ext) {
              lit_bytes_ -= std::min(lit_bytes_, sc.lit_bytes);
              sc.lit_bytes = 0;
              sc.lit_cache.clear();
            }
            if (sc.tx_st != 'I') {
              sc.tx_st = 'E';
            }
            Err(sc, "no read workers available", "53000");
            sc.ext_failed = !emit_rfq;
            if (emit_rfq) {
              Rfq(sc);
            }
          }
        }
        return;
      }
      auto slot_load = [](const WorkerSlot& s) noexcept {
        return s.queued.load(kMoRlx) + (s.running.load(kMoRlx) ? 1U : 0U);
      };
      const auto pref = static_cast<size_t>(task.client_id % count);
      chosen = pref;
      size_t best = slot_load(*slots_[pref]);
      for (size_t step = 1; best > 0 && step < count; ++step) {
        const size_t w = (pref + step) % count;
        if (const size_t l = slot_load(*slots_[w]); l < best) {
          best = l;
          chosen = w;
        }
      }
      const bool potential_commit = task.potential_commit;
      bool slot_busy = false;
      {
        WorkerSlot& slot = *slots_[chosen];
        std::scoped_lock lock(slot.mutex);
        slot.tasks.push_back(std::move(task));
        slot.queued.store(slot.tasks.size(), kMoSeq);
        slot_busy = slot.running.load(kMoRlx);
        pending_.fetch_add(1, kMoRel);
        if (potential_commit) {
          pot_commits_.fetch_add(1, kMoRlx);
        }
      }
      slots_[chosen]->ready.notify_one();
      if (slot_busy) {
        for (size_t step = 1; step < count; ++step) {
          WorkerSlot& peer = *slots_[(chosen + step) % count];
          if (peer.sleeping.load(kMoSeq)) {
            {
              std::scoped_lock lock(peer.mutex);
              peer.wake_for_steal = true;
            }
            peer.ready.notify_one();
            break;
          }
        }
      }
    } catch (...) {
      CleanupOrphanedTask(task);
      throw;
    }
  }

  bool CanOffloadStreamPump(const Client& c) const {
    return !read_workers_.empty() && !c.has_temp && !c.blk_ddl && !c.ext_ddl &&
           c.cur_stream && !c.cur_stream->eof_sent &&
           c.cur_stream->pending_wire.empty();
  }

  void SchedulePumpStream(Client& c) {
    ReadTask task;
    task.kind = TaskKind::kPumpStream;
    task.client_fd = c.fd;
    task.client_id = c.id;
    task.counts_as_read_query = !c.cur_stream->in_blk;
    task.pump_stream = std::move(c.cur_stream);
    task.p_portals = std::move(c.portals);
    task.p_cli_txn = std::move(c.transaction);
    task.p_ext_txn = std::move(c.ext_txn);
    task.plan_cache = std::move(c.plan_cache);
    task.cancel_socket = c.reply_socket;
    c.in_flight = true;
    EnqueueSqlTask(std::move(task));
  }

  static std::unique_ptr<Client> AcquireWorkerShell(Client& c) {
    auto s = std::move(c.worker_shell);
    if (!s) {
      s = std::make_unique<Client>(c.fd, c.id, c.secret, false);
    }
    s->output.clear();
    s->out_off = 0;
    s->overflow = false;
    s->closing = false;
    s->transaction = std::move(c.transaction);
    s->tx_st = c.tx_st;
    s->sess_ro = c.sess_ro;
    s->tx_ro = c.tx_ro;
    s->tx_snap = c.tx_snap;
    s->blk_ddl = std::exchange(c.blk_ddl, false);
    s->plan_cache = std::move(c.plan_cache);
    return s;
  }

  void DispatchClientTask(Client& c, ReadTask task) {
    c.in_flight = true;
    task.cancel_socket = c.reply_socket;
    if (c.output.empty() && !c.overflow) {
      task.reply_socket = c.reply_socket;
    }
    EnqueueSqlTask(std::move(task));
  }

  void ScheduleExtendedQuery(Client& c, std::vector<ExtendedFrame> frames,
                             bool ro, bool potential_commit) {
    auto s = AcquireWorkerShell(c);
    s->ext_queued = c.output.size() - c.out_off;
    s->fatal_sent = c.fatal_sent;
    s->did_commit = false;
    s->can_defer = false;
    s->dur_lsn = std::exchange(c.dur_lsn, 0);
    s->portal_bytes = c.portal_bytes;
    s->ext_txn = std::move(c.ext_txn);
    s->prepared_statements = std::move(c.prepared_statements);
    s->portals = std::move(c.portals);
    s->lit_cache = std::move(c.lit_cache);
    s->lit_bytes = c.lit_bytes;
    s->pending_ext_lit.reset();
    s->ext_ddl = std::exchange(c.ext_ddl, false);
    s->ext_failed = c.ext_failed;
    s->has_temp = c.has_temp;
    ReadTask task;
    task.kind = TaskKind::kExtendedBatch;
    task.client_fd = c.fd;
    task.client_id = c.id;
    task.extended_frames = std::move(frames);
    task.session = std::move(s);
    task.counts_as_read_query = ro;
    task.potential_commit = potential_commit;
    DispatchClientTask(c, std::move(task));
  }

  void ExecuteExtendedBatch(Client& session,
                            const std::vector<ExtendedFrame>& frames,
                            bool can_defer, SqlEngine* pooled_engine,
                            ReplySocket* cancel_socket,
                            std::string* unconsumed_input,
                            bool* ended_with_sync, bool* worker_cancelled) {
    UdfScope udf_scope(session.id);
    session.can_defer = can_defer;
    session.did_commit = false;
    *ended_with_sync = false;
    *worker_cancelled = false;
    for (size_t i = 0; i < frames.size(); ++i) {
      if (session.cur_stream || session.overflow || session.closing) {
        for (size_t j = i; j < frames.size(); ++j) {
          unconsumed_input->push_back(frames[j].type);
          pgwire::AppendUint32(
              unconsumed_input,
              static_cast<uint32_t>(frames[j].payload.size() + 4));
          unconsumed_input->append(frames[j].payload);
        }
        break;
      }
      const ExtendedFrame& f = frames[i];
      if (f.type == 'H') {
        continue;
      }
      if (cancel_socket != nullptr && cancel_socket->IsCancelled()) {
        if (f.type == 'S') {
          if (!session.ext_failed && !session.did_commit &&
              !session.transaction && session.ext_txn) {
            AbortExtTx(session);
            Err(session, "canceling statement due to user request", "57014");
            *worker_cancelled = true;
          }
          HandleSyncMessage(session, true);
          *ended_with_sync = true;
        } else if (!session.ext_failed) {
          *worker_cancelled = true;
          FailExt(session, "canceling statement due to user request", "57014");
        }
        continue;
      }
      if (f.type == 'S') {
        HandleSyncMessage(session, true);
        *ended_with_sync = true;
      } else if (!session.ext_failed) {
        if (f.type == 'P') {
          HandleParseMessage(session, f.payload, true, pooled_engine,
                             cancel_socket, worker_cancelled);
        } else if (f.type == 'B') {
          HandleBindMessage(session, f.payload, true, pooled_engine,
                            cancel_socket, worker_cancelled);
        } else if (f.type == 'D') {
          HandleDescribeMessage(session, f.payload, true, pooled_engine,
                                cancel_socket, worker_cancelled);
        } else if (f.type == 'E') {
          HandleExecuteMessage(
              session, f.payload, true, pooled_engine, cancel_socket,
              worker_cancelled,
              RemainingFramesEndInSyncWithoutExec(frames, i + 1));
        } else if (f.type == 'C') {
          HandleCloseMessage(session, f.payload);
        }
      }
    }
    if (session.transaction) {
      TrackDep(session, *session.transaction);
    }
    if (session.ext_txn) {
      TrackDep(session, *session.ext_txn);
    }
  }

  void ScheduleReadQuery(Client& c,
                         const std::vector<pgwire::SqlStatement>& stmts) {
    c.in_flight = true;
    if (read_workers_.empty()) {
      std::string response;
      std::unique_ptr<SelectStream> stream;
      try {
        auto res = ExecuteReadTask(stmts);
        response = std::move(res.first);
        stream = std::move(res.second);
      } catch (...) {
        const Status f = StatusFromCurrentException("read worker failed");
        response =
            pgwire::ErrorResponse("read worker failed: " + f.GetMessage(),
                                  SqlStateForStatus(f, "XX000")) +
            pgwire::ReadyForQuery('I');
      }
      c.in_flight = false;
      Queue(c, response);
      if (stream) {
        c.cur_stream = std::move(stream);
      }
      return;
    }
    ReadTask task;
    task.kind = TaskKind::kSimpleRead;
    task.client_fd = c.fd;
    task.client_id = c.id;
    task.statements = stmts;
    task.plan_cache = std::move(c.plan_cache);
    task.counts_as_read_query = true;
    DispatchClientTask(c, std::move(task));
  }

  void ScheduleSessionQuery(Client& c,
                            const std::vector<pgwire::SqlStatement>& stmts) {
    auto s = AcquireWorkerShell(c);
    s->ext_queued = 0;
    s->dur_lsn = 0;
    ReadTask task;
    task.kind = TaskKind::kSimpleSession;
    task.client_fd = c.fd;
    task.client_id = c.id;
    task.statements = stmts;
    task.session = std::move(s);
    DispatchClientTask(c, std::move(task));
  }

  void ScheduleSessionCleanup(std::unique_ptr<Client> session) {
    if (!session) {
      return;
    }
    EndOpenBlockDdl(*session);
    EndExtendedImplicitDdl(*session);
    CleanupActiveStream(*session);
    if (!session->transaction && !session->ext_txn &&
        session->portals.empty()) {
      return;
    }
    ReadTask task;
    task.kind = TaskKind::kSessionCleanup;
    task.session = std::move(session);
    EnqueueSqlTask(std::move(task));
  }

  void StartReadWorkers() {
    if (!read_workers_.empty()) {
      return;
    }
    if (durability_worker_.joinable()) {
      StopDurabilityWorker();
    }
    auto disable_defer = [&] {
      defer_on_.store(false, kMoRel);
      database_->SetCommitDrivenWalSync(false);
    };
    if (worker_cnt_ == 0) {
      disable_defer();
      return;
    }
    try {
      read_workers_.reserve(worker_cnt_);
      std::vector<std::unique_ptr<WorkerSlot>> slots;
      slots.reserve(worker_cnt_);
      for (size_t i = 0; i < worker_cnt_; ++i) {
        slots.push_back(std::make_unique<WorkerSlot>());
      }
      slots_ = std::move(slots);
    } catch (...) {
      worker_cnt_ = 0;
      disable_defer();
      LOG(WARN) << "read worker pool reserve failed; running inline";
      return;
    }
    {
      std::scoped_lock lock(durability_mutex_);
      durability_stopping_ = false;
    }
    try {
      durability_worker_ = std::thread([this] { DurabilityWorkerLoop(); });
      database_->SetCommitDrivenWalSync(true);
      defer_on_.store(true, kMoRel);
    } catch (...) {
      disable_defer();
      StopDurabilityWorker();
      LOG(WARN) << "durability worker start failed; commits stay synchronous";
    }
    const size_t requested = worker_cnt_;
    for (size_t i = 0; i < worker_cnt_; ++i) {
      try {
        read_workers_.emplace_back([this, i] { ReadWorkerLoop(i); });
      } catch (...) {
        worker_cnt_ = read_workers_.size();
        LOG(WARN) << "read worker pool degraded: started " << worker_cnt_
                  << " of " << requested << " workers";
        break;
      }
    }
    if (read_workers_.empty() && durability_worker_.joinable()) {
      LOG(WARN) << "durability coordinator stopped: no read workers";
      disable_defer();
      StopDurabilityWorker();
    }
  }

  void StopDurabilityWorker() {
    defer_on_.store(false, kMoRel);
    {
      std::scoped_lock lock(durability_mutex_);
      durability_stopping_ = true;
    }
    durability_ready_.notify_all();
    if (durability_worker_.joinable()) {
      durability_worker_.join();
    }
  }

  void StopReadWorkers() {
    RequestStop();
    defer_on_.store(false, kMoRel);
    if (platform::IsValidSocketFd(listener_fd_)) {
      static_cast<void>(poller_.Remove(listener_fd_));
      platform::CloseSocket(listener_fd_);
      listener_fd_ = platform::kInvalidSocketFd;
    }
#ifdef TINYLAMB_OS_POSIX
    if (reserve_fd_ >= 0) {
      platform::CloseFile(reserve_fd_);
      reserve_fd_ = -1;
    }
#endif
    const std::string admin_shutdown = pgwire::ErrorResponse(
        "terminating connection due to administrator command", "57P01",
        "FATAL");
    while (!clients_.empty()) {
      const auto it = clients_.begin();
      const platform::SocketFd fd = it->first;
      if (it->second.reply_socket) {
        it->second.reply_socket->CancelAndSendFatal(admin_shutdown);
      } else if (platform::IsValidSocketFd(fd)) {
        static_cast<void>(platform::SendNoSignal(
            fd, admin_shutdown.data(), admin_shutdown.size(), MSG_DONTWAIT));
      }
      CloseClient(fd);
    }
    std::deque<WorkComp> comps;
    {
      std::scoped_lock lock(read_completion_mutex_);
      comps.swap(read_completions_);
    }
    for (WorkComp& comp : comps) {
      RetireOrphanedCompletion(comp, true);
    }
    for (auto& slot : slots_) {
      {
        std::scoped_lock lock(slot->mutex);
        slot->stopping = true;
      }
      slot->ready.notify_all();
    }
    for (std::thread& w : read_workers_) {
      if (w.joinable()) {
        w.join();
      }
    }
    read_workers_.clear();
    {
      std::deque<WorkComp> tail;
      {
        std::scoped_lock lock(read_completion_mutex_);
        tail.swap(read_completions_);
      }
      for (WorkComp& comp : tail) {
        CleanupOrphanedCompletion(comp);
        if (comp.client_id != 0) {
          UdfScope udf_scope(comp.client_id);
          ClearSessionRegistries();
        }
      }
    }
    StopDurabilityWorker();
  }

  bool DequeueWorkerTask(size_t worker, ReadTask* out) {
    WorkerSlot& own = *slots_[worker];
    const size_t n = slots_.size();
    auto take = [&](WorkerSlot& slot) {
      own.running.store(true, kMoRel);
      *out = std::move(slot.tasks.front());
      slot.tasks.pop_front();
      slot.queued.store(slot.tasks.size(), kMoRel);
    };
    auto steal = [&]() -> bool {
      for (size_t step = 1; step < n; ++step) {
        WorkerSlot& peer = *slots_[(worker + step) % n];
        if (peer.queued.load(kMoAcq) == 0) {
          continue;
        }
        std::unique_lock lk(peer.mutex, std::try_to_lock);
        if (lk.owns_lock() && !peer.tasks.empty()) {
          take(peer);
          return true;
        }
      }
      return false;
    };
    while (true) {
      {
        std::unique_lock lk(own.mutex);
        if (!own.tasks.empty()) {
          take(own);
          return true;
        }
        if (own.stopping) {
          lk.unlock();
          return steal();
        }
      }
      if (steal()) {
        return true;
      }
      std::unique_lock lk(own.mutex);
      if (!own.tasks.empty() || own.stopping) {
        continue;
      }
      own.sleeping.store(true, kMoSeq);
      bool peer_has = false;
      for (size_t step = 1; step < n; ++step) {
        if (slots_[(worker + step) % n]->queued.load(kMoSeq) != 0) {
          peer_has = true;
          break;
        }
      }
      if (peer_has) {
        own.sleeping.store(false, kMoRlx);
        continue;
      }
      own.ready.wait(lk, [&] {
        return own.stopping || !own.tasks.empty() || own.wake_for_steal;
      });
      own.wake_for_steal = false;
      own.sleeping.store(false, kMoRlx);
    }
  }

  std::string RollBackFailedWorkerSession(ReadTask& task, std::string_view msg,
                                          std::string_view sqlstate,
                                          bool ext_sync, bool* ended_sync) {
    if (task.session) {
      TeardownOrphanSession(*task.session);
      if (task.session->tx_st == 'T') {
        task.session->tx_st = 'E';
      }
    }
    std::string resp = pgwire::ErrorResponse(msg, sqlstate);
    const char tx_st = task.session ? task.session->tx_st : 'I';
    if (task.kind == TaskKind::kExtendedBatch) {
      if (ext_sync) {
        if (task.session) {
          task.session->ext_failed = false;
        }
        if (ended_sync != nullptr) {
          *ended_sync = true;
        }
        resp += pgwire::ReadyForQuery(tx_st);
      } else if (task.session) {
        task.session->ext_failed = true;
      }
    } else {
      resp += pgwire::ReadyForQuery(tx_st);
    }
    return resp;
  }

  void ReadWorkerLoop(size_t worker) {
    SqlEngine pooled_engine(*database_);
    pooled_engine.SetCapturePipelineExplain(false);
    WorkerSlot& own = *slots_[worker];
    while (true) {
      ReadTask task;
      if (!DequeueWorkerTask(worker, &task)) {
        return;
      }
      if (task.kind == TaskKind::kAutoAnalyze) {
        if (!stopping_.load(kMoAcq) && ddl_sessions_.load(kMoAcq) == 0 &&
            database_->TransactionStats().active_transactions == 0) {
          RunIdleAutoAnalyze();
        }
        pending_.fetch_sub(1, kMoAcqRel);
        own.running.store(false, kMoRel);
        continue;
      }
      if (task.kind == TaskKind::kSessionCleanup) {
        if (task.session) {
          try {
            TeardownOrphanSession(*task.session);
          } catch (...) {
            LOG(WARN) << "orphan session cleanup failed: "
                      << StatusFromCurrentException("unknown").GetMessage();
            task.session->portals.clear();
            task.session->transaction.reset();
            task.session->ext_txn.reset();
            task.session->tx_st = 'I';
          }
        }
        pending_.fetch_sub(1, kMoAcqRel);
        own.running.store(false, kMoRel);
        continue;
      }
      ScopedQueryParallelismBudget budget(
          &pending_, std::max<size_t>(1, ParallelWorkerCount(kMaxReadWorkers)),
          &active_read_queries_);
      const auto exec_begin = metrics_enabled_
                                  ? std::chrono::steady_clock::now()
                                  : std::chrono::steady_clock::time_point{};
      if (metrics_enabled_) {
        queue_ns_.fetch_add(
            static_cast<uint64_t>(
                std::chrono::duration_cast<std::chrono::nanoseconds>(
                    exec_begin - task.enqueued_at)
                    .count()),
            kMoRlx);
      }
      const bool snapshot_read = task.counts_as_read_query;
      if (snapshot_read) {
        const size_t active = active_read_queries_.fetch_add(1, kMoRlx) + 1;
        size_t peak = peak_concurrent_reads_.load(kMoRlx);
        while (peak < active && !peak_concurrent_reads_.compare_exchange_weak(
                                    peak, active, kMoRel, kMoRlx)) {
        }
      }
      std::string resp, unconsumed;
      std::unique_ptr<SelectStream> stream;
      lsn_t read_target = 0;
      bool literal_const = false, ext_sync = false, worker_cancel = false,
           pump_eof = false;
      Status pump_st = Status::kSuccess;
      const bool cancelled_before_start =
          task.cancel_socket != nullptr && task.cancel_socket->IsCancelled();
      if (task.kind == TaskKind::kPumpStream) {
        stream = std::move(task.pump_stream);
        TxCtx* ctx = !stream                ? nullptr
                     : stream->owned_txn    ? stream->owned_txn.get()
                     : stream->implicit_txn ? stream->implicit_txn.get()
                     : task.p_cli_txn       ? task.p_cli_txn.get()
                                            : task.p_ext_txn.get();
        if (cancelled_before_start) {
          worker_cancel = true;
          pump_st = StatusError(StatusCode::kQueryCanceled,
                                "canceling statement due to user request");
          if (stream) {
            stream->result.reset();
          }
        } else if (stream) {
          try {
            SqlCpuGuard sql_affinity;
            UdfScope udf_scope(task.client_id);
            PlanScope plans(task.plan_cache.get());
            ActiveTxGuard txn_guard(task.cancel_socket.get(),
                                    ctx != nullptr ? &ctx->txn_ : nullptr);
            pump_st =
                PullSelectWireChunk(stream.get(), kClientStreamChunkBytes,
                                    &resp, &pump_eof, task.cancel_socket.get());
            txn_guard.Reset();
            if (pump_st == Status::kQueryCanceled && task.cancel_socket &&
                task.cancel_socket->IsCancelled()) {
              pump_st = StatusError(StatusCode::kQueryCanceled,
                                    "canceling statement due to user request");
              worker_cancel = true;
            }
            if (pump_st == Status::kSuccess && ctx != nullptr) {
              read_target = ctx->txn_.DurabilityDependence();
            }
          } catch (...) {
            pump_st = StatusFromCurrentException("stream chunk failed");
          }
          if (pump_st != Status::kSuccess) {
            stream->result.reset();
          }
        }
      } else if (cancelled_before_start) {
        if (task.kind == TaskKind::kExtendedBatch) {
          const bool has_sync = !task.extended_frames.empty() &&
                                task.extended_frames.back().type == 'S';
          if (task.session && task.session->ext_failed) {
            if (has_sync) {
              task.session->ext_failed = false;
              ext_sync = true;
              resp = pgwire::ReadyForQuery(task.session->tx_st);
            }
          } else {
            worker_cancel = true;
            resp = RollBackFailedWorkerSession(
                task, "canceling statement due to user request", "57014",
                has_sync, &ext_sync);
          }
        } else {
          worker_cancel = true;
          resp = RollBackFailedWorkerSession(
              task, "canceling statement due to user request", "57014", false,
              nullptr);
        }
      } else {
        const bool has_sync = task.kind == TaskKind::kExtendedBatch &&
                              !task.extended_frames.empty() &&
                              task.extended_frames.back().type == 'S';
        const bool defer = defer_on_.load(kMoAcq);
        try {
          PlanScope plans(task.session ? task.session->plan_cache.get()
                                       : task.plan_cache.get());
          if (task.kind == TaskKind::kExtendedBatch) {
            ExecuteExtendedBatch(*task.session, task.extended_frames, defer,
                                 &pooled_engine, task.cancel_socket.get(),
                                 &unconsumed, &ext_sync, &worker_cancel);
            resp = std::move(task.session->output);
            stream = std::move(task.session->cur_stream);
          } else if (task.session) {
            ExecuteStatements(*task.session, task.statements, defer,
                              &pooled_engine, 0, nullptr, 0,
                              task.cancel_socket.get());
            resp = std::move(task.session->output);
            stream = std::move(task.session->cur_stream);
          } else {
            auto r = ExecuteReadTask(
                task.statements, defer ? &read_target : nullptr, &literal_const,
                &pooled_engine, task.cancel_socket.get());
            resp = std::move(r.first);
            stream = std::move(r.second);
          }
        } catch (...) {
          const Status f = StatusFromCurrentException("read worker failed");
          stream.reset();
          unconsumed.clear();
          resp = RollBackFailedWorkerSession(
              task, "read worker failed: " + f.GetMessage(),
              SqlStateForStatus(f, "XX000"), has_sync,
              task.kind == TaskKind::kExtendedBatch ? &ext_sync : nullptr);
        }
      }
      if (metrics_enabled_) {
        execution_ns_.fetch_add(
            static_cast<uint64_t>(
                std::chrono::duration_cast<std::chrono::nanoseconds>(
                    std::chrono::steady_clock::now() - exec_begin)
                    .count()),
            kMoRlx);
        executed_tasks_.fetch_add(1, kMoRlx);
      }
      if (snapshot_read) {
        active_read_queries_.fetch_sub(1, kMoRlx);
      }
      own.running.store(false, kMoRel);
      auto release_pc = [&] {
        if (task.potential_commit) {
          {
            std::scoped_lock lock(durability_mutex_);
            pot_commits_.fetch_sub(1, kMoRlx);
          }
          durability_ready_.notify_one();
          task.potential_commit = false;
        }
      };
      ScopeExit commit_guard([&]() noexcept {
        try {
          release_pc();
        } catch (...) {
          LOG(ERROR)
              << StatusFromCurrentException("release_pc failed").GetMessage();
        }
      });
      try {
        const bool committed =
            task.session && std::exchange(task.session->did_commit, false);
        WorkComp comp;
        comp.kind = task.kind;
        comp.client_fd = task.client_fd;
        comp.client_id = task.client_id;
        comp.response = std::move(resp);
        comp.unconsumed_input = std::move(unconsumed);
        comp.session = std::move(task.session);
        comp.literal_constant_sql =
            (task.kind == TaskKind::kSimpleRead && literal_const &&
             read_target == 0 && !stream && task.statements.size() == 1)
                ? task.statements[0].text
                : std::string();
        comp.plan_cache = std::move(task.plan_cache);
        comp.reply_socket = std::move(task.reply_socket);
        comp.extended_ended_with_sync = ext_sync;
        comp.worker_cancelled = worker_cancel;
        comp.dur_lsn = read_target;
        comp.cur_stream = std::move(stream);
        comp.p_portals = std::move(task.p_portals);
        comp.p_cli_txn = std::move(task.p_cli_txn);
        comp.p_ext_txn = std::move(task.p_ext_txn);
        comp.pump_eof = pump_eof;
        comp.pump_status = pump_st;
        comp.committed = committed;
        const lsn_t target_lsn =
            comp.session ? comp.session->dur_lsn : comp.dur_lsn;
        if (target_lsn > database_->DurableWalLSN()) {
          {
            std::scoped_lock lock(durability_mutex_);
            durability_tasks_.push_back(std::move(comp));
            if (task.potential_commit) {
              pot_commits_.fetch_sub(1, kMoRlx);
              task.potential_commit = false;
            }
          }
          durability_ready_.notify_one();
        } else {
          if (comp.session) {
            comp.session->dur_lsn = 0;
          }
          comp.dur_lsn = 0;
          commit_guard.Release();
          release_pc();
          PublishReadCompletion(std::move(comp));
        }
      } catch (...) {
        const Status f =
            StatusFromCurrentException("read worker completion failed");
        LOG(ERROR) << "read worker failure: " << f.GetMessage();
        commit_guard.Release();
        release_pc();
        HandleReadWorkerFailure(
            task, stream, ext_sync,
            "read worker completion failed: " + f.GetMessage());
      }
    }
  }

  void HandleReadWorkerFailure(ReadTask& task,
                               std::unique_ptr<SelectStream>& stream,
                               bool ext_sync, const std::string& message) {
    stream.reset();
    CleanupOrphanedTask(task);
    try {
      WorkComp comp;
      comp.kind = task.kind;
      comp.client_fd = task.client_fd;
      comp.client_id = task.client_id;
      comp.plan_cache = std::move(task.plan_cache);
      if (task.kind == TaskKind::kPumpStream) {
        comp.pump_status = StatusError(StatusCode::kRuntimeError, message);
      } else {
        comp.response = pgwire::ErrorResponse(message, "53200");
        if (task.kind != TaskKind::kExtendedBatch || ext_sync) {
          comp.response += pgwire::ReadyForQuery('I');
          comp.extended_ended_with_sync = ext_sync;
        } else if (task.session) {
          task.session->ext_failed = true;
        }
      }
      comp.session = std::move(task.session);
      PublishReadCompletion(std::move(comp));
    } catch (...) {
      LOG(ERROR) << "failed to publish read worker error completion: "
                 << StatusFromCurrentException("unknown").GetMessage();
      pending_.fetch_sub(1, kMoAcqRel);
    }
  }

  static bool IsQuiescentCompletion(const WorkComp& comp) {
    if (comp.kind == TaskKind::kSessionCleanup ||
        comp.kind == TaskKind::kAutoAnalyze || comp.cur_stream ||
        !comp.p_portals.empty() || comp.dur.client_txn || comp.p_cli_txn ||
        comp.p_ext_txn) {
      return false;
    }
    if (!comp.session) {
      return comp.kind == TaskKind::kSimpleRead;
    }
    const Client& s = *comp.session;
    return !s.transaction && s.tx_st == 'I' && !s.ext_txn && !s.cur_stream &&
           !s.blk_ddl && !s.ext_ddl &&
           std::ranges::none_of(s.portals, [](const auto& kv) {
             return kv.second.stream != nullptr;
           });
  }

  void PublishReadCompletion(WorkComp comp) {
    // Publish quiescence BEFORE direct Send writes ReadyForQuery('I') so a peer
    // immediately sending DDL does not spuriously trip 55006.
    const bool mark_quiescent = IsQuiescentCompletion(comp);
    if (mark_quiescent) {
      comp.quiescent_published = true;
      quiescent_.fetch_add(1, kMoRel);
    }
    ScopeExit q_guard([&]() {
      if (mark_quiescent) {
        quiescent_.fetch_sub(1, kMoAcqRel);
        comp.quiescent_published = false;
      }
    });
    if (!stopping_.load(kMoAcq) && comp.reply_socket && !comp.cur_stream &&
        comp.unconsumed_input.empty() && !comp.response.empty() &&
        comp.response.size() <= 4096 && comp.literal_constant_sql.empty() &&
        (!comp.session || !comp.session->overflow)) {
      int err = 0;
      const ssize_t sent =
          comp.reply_socket->Send(comp.response, &err, &stopping_);
      if (sent > 0) {
        comp.response.erase(0, static_cast<size_t>(sent));
        if (comp.response.empty()) {
          direct_cnt_.fetch_add(1, kMoRlx);
        } else {
          comp.partial_direct_sent = true;
        }
      } else if (sent < 0 && err != EAGAIN && err != EWOULDBLOCK) {
        comp.reply_send_failed = true;
      }
    }
    bool queued = false, wake = false;
    {
      std::scoped_lock lock(read_completion_mutex_);
      if (!stopping_.load(kMoAcq)) {
        wake = read_completions_.empty();
        read_completions_.push_back(std::move(comp));
        q_guard.Release();
        queued = true;
      }
    }
    if (!queued) {
      q_guard.Release();
      CleanupOrphanedCompletion(comp);
      pending_.fetch_sub(1, kMoAcqRel);
    }
    if (wake) {
      waker_.Wake();
    }
  }

  void PublishFromDurabilityWorker(WorkComp& comp) {
    const auto ready = std::chrono::steady_clock::now();
    if (metrics_enabled_) {
      durability_wait_ns_.fetch_add(
          static_cast<uint64_t>(
              std::chrono::duration_cast<std::chrono::nanoseconds>(
                  ready - comp.ready_at)
                  .count()),
          kMoRlx);
      durability_commands_.fetch_add(1, kMoRlx);
    }
    comp.ready_at = ready;
    if (!comp.dur.active) {
      if (comp.session) {
        comp.session->dur_lsn = 0;
      } else {
        comp.dur_lsn = 0;
      }
    }
    PublishReadCompletion(std::move(comp));
  }

  void DurabilityWorkerLoop() {
    std::chrono::microseconds window{100};
    for (;;) {
      std::deque<WorkComp> batch;
      {
        std::unique_lock lock(durability_mutex_);
        durability_ready_.wait(lock, [&] {
          return durability_stopping_ || !durability_tasks_.empty();
        });
        if (durability_tasks_.empty() && durability_stopping_) {
          return;
        }
        auto has_open = [&] {
          return std::ranges::any_of(durability_tasks_, [](const WorkComp& c) {
            return (c.session &&
                    (c.session->transaction || c.session->ext_txn)) ||
                   c.p_cli_txn || c.p_ext_txn || c.dur.client_txn;
          });
        };
        if (pot_commits_.load(kMoRlx) != 0 && !durability_stopping_) {
          durability_ready_.wait_for(lock, window, [&] {
            return durability_stopping_ || pot_commits_.load(kMoRlx) == 0;
          });
        } else if (!durability_stopping_ && window.count() >= 150 &&
                   durability_tasks_.size() < 4 &&
                   pending_.load(kMoRlx) > durability_tasks_.size() &&
                   !has_open()) {
          durability_ready_.wait_for(lock, std::chrono::microseconds(150), [&] {
            return durability_stopping_ || durability_tasks_.size() >= 4 ||
                   has_open();
          });
        }
        batch.swap(durability_tasks_);
      }
      lsn_t target = 0;
      for (const auto& c : batch) {
        target = std::max(target, c.dur.active ? c.dur.target
                                  : c.session  ? c.session->dur_lsn
                                               : c.dur_lsn);
      }
      Status durable = Status::kSuccess;
      const auto sync_begin = std::chrono::steady_clock::now();
      if (!batch.empty() && target > database_->DurableWalLSN()) {
        try {
          durable = database_->WaitForCommitDurable(target);
        } catch (const std::exception& error) {
          durable = SafeStatusError(StatusCode::kIOError, error.what());
        } catch (...) {
          durable =
              SafeStatusError(StatusCode::kIOError, "durability worker failed");
        }
      }
      const auto sync_us =
          std::chrono::duration_cast<std::chrono::microseconds>(
              std::chrono::steady_clock::now() - sync_begin)
              .count();
      window = std::chrono::microseconds(
          std::clamp<int64_t>((window.count() * 3 + sync_us) / 4, 100, 1000));
      if (metrics_enabled_) {
        durability_batches_.fetch_add(1, kMoRlx);
      }
      for (auto& comp : batch) {
        try {
          if (comp.dur.active) {
            comp.dur.status = durable;
          } else if (comp.kind == TaskKind::kPumpStream) {
            if (durable != Status::kSuccess) {
              if (comp.cur_stream) {
                comp.cur_stream->result.reset();
              }
              comp.pump_status = durable;
              comp.pump_durability_failed = true;
              comp.response.clear();
            }
          } else if (!comp.session) {
            if (durable != Status::kSuccess) {
              comp.cur_stream.reset();
              comp.response =
                  pgwire::ErrorResponse("read transaction durability failed: " +
                                            StatusMessage(durable),
                                        SqlStateForStatus(durable, "XX000")) +
                  pgwire::ReadyForQuery('I');
            }
          } else if (durable != Status::kSuccess) {
            comp.cur_stream.reset();
            CleanupActiveStream(*comp.session);
            const bool block = comp.session->tx_st == 'T';
            AbortTx(*comp.session);
            comp.session->tx_st = block ? 'E' : 'I';
            comp.response = pgwire::ErrorResponse(
                "transaction durability failed: " + StatusMessage(durable),
                SqlStateForStatus(durable, "XX000"));
            if (comp.kind == TaskKind::kExtendedBatch &&
                !comp.extended_ended_with_sync) {
              comp.session->ext_failed = true;
            } else {
              if (comp.kind == TaskKind::kExtendedBatch) {
                comp.session->ext_failed = false;
              }
              comp.response += pgwire::ReadyForQuery(comp.session->tx_st);
            }
          }
          PublishFromDurabilityWorker(comp);
        } catch (...) {
          const Status err = StatusFromCurrentException("unknown exception");
          LOG(ERROR) << "durability worker completion delivery failed: "
                     << err.GetMessage();
          CleanupOrphanedCompletion(comp);
          pending_.fetch_sub(1, kMoAcqRel);
        }
      }
    }
  }

  std::unique_ptr<SelectStream> CreateSelectStreamFromResult(
      std::string_view metadata_sql, QueryResult result, TxCtx* ctx = nullptr,
      bool source_has_params = false,
      std::vector<uint32_t> select_param_oids = {},
      std::vector<uint16_t> result_formats = {},
      const std::vector<ValueType>* expected_types = nullptr,
      std::string* mismatch_err = nullptr) {
    auto stream = std::make_unique<SelectStream>();
    stream->column_names = ResolveResultColumnNames(metadata_sql, result);
    stream->column_types = result.ColumnTypes();
    stream->columns = result.Columns();
    stream->select_param_oids = std::move(select_param_oids);
    stream->result_formats = std::move(result_formats);
    if (ctx != nullptr) {
      ResolveDescribeMetadata(metadata_sql, *ctx, source_has_params,
                              &stream->column_names, &stream->column_types);
    }
    if (expected_types != nullptr) {
      if (!ResultTypesMatch(*expected_types, stream->column_types)) {
        if (mismatch_err != nullptr) {
          *mismatch_err = "cached plan must not change result type";
        }
        return nullptr;
      }
      FillNullTypesFromExpected(expected_types, &stream->column_types);
    }
    AnnotateBooleanColumnsFromSql(metadata_sql, stream->column_names,
                                  stream->column_types, &stream->columns);
    stream->result = std::make_unique<QueryResult>(std::move(result));
    return stream;
  }

  static std::string RoDurErr(const Status& d) {
    return pgwire::ErrorResponse(
        "read transaction durability failed: " + StatusMessage(d),
        SqlStateForStatus(d, "XX000"));
  }

  std::string BuildStatementErrorWire(
      const SqlEngine& engine, const Status& status,
      const pgwire::SqlStatement& stmt, std::string_view meta_sql, TxCtx* ctx,
      ReplySocket* cs, bool* cancelled_out, std::string* raw_err = nullptr,
      std::string_view* sqlstate_out = nullptr,
      std::optional<size_t>* pos_out = nullptr) const {
    if (status == Status::kQueryCanceled && cs != nullptr &&
        cs->IsCancelled()) {
      if (cancelled_out != nullptr) {
        *cancelled_out = true;
      }
      if (raw_err != nullptr) {
        *raw_err = "canceling statement due to user request";
      }
      if (sqlstate_out != nullptr) {
        *sqlstate_out = "57014";
      }
      return pgwire::ErrorResponse("canceling statement due to user request",
                                   "57014");
    }
    std::string err =
        engine.LastError().empty() ? StatusMessage(status) : engine.LastError();
    const std::string_view st = ServerSqlStateForStatus(
        status, err, "42601", engine.LastStatementType());
    std::optional<size_t> pos = StatementErrorPosition(engine, stmt, err);
    EnrichUndefinedColumnError(meta_sql, ctx,
                               stmt.position > 0 ? stmt.position - 1 : 0, st,
                               &err, &pos);
    std::string wire = pgwire::ErrorResponse(err, st, "ERROR", pos);
    if (raw_err != nullptr) {
      *raw_err = std::move(err);
    }
    if (sqlstate_out != nullptr) {
      *sqlstate_out = st;
    }
    if (pos_out != nullptr) {
      *pos_out = pos;
    }
    return wire;
  }

  static std::string BuildChunkPullErrorWire(const Status& st,
                                             const ReplySocket* cs,
                                             bool* cancelled_out = nullptr) {
    std::string msg;
    std::string_view state;
    static_cast<void>(
        CheckCancelOrPullError(st, cs, cancelled_out, &msg, &state));
    return pgwire::ErrorResponse(msg, state);
  }

  bool RunReadOnlySelectStep(const pgwire::SqlStatement& stmt, TxCtx& ctx,
                             size_t prior_queued, SqlEngine* pooled_engine,
                             ReplySocket* cs,
                             std::unique_ptr<SelectStream>* stream_out,
                             std::string* wire_out, bool* eof_out,
                             bool* lit_only, lsn_t* dep_inout,
                             std::string* err_wire) {
    try {
      std::optional<SqlEngine> local_engine;
      SqlEngine& engine = pooled_engine != nullptr
                              ? *pooled_engine
                              : local_engine.emplace(*database_);
      engine.SetCapturePipelineExplain(false);
      StatusOr<QueryResult> executed = ExecuteServerSql(engine, ctx, stmt.text);
      if (!executed.HasValue()) {
        *err_wire = BuildStatementErrorWire(engine, executed.GetStatus(), stmt,
                                            stmt.text, &ctx, cs, nullptr);
        return false;
      }
      if (lit_only != nullptr) {
        *lit_only = *lit_only && engine.LastQueryIsLiteralConstant();
      }
      QueryResult result = std::move(executed.Value());
      const auto st_type = result.Statement();
      if (!st_type.has_value() || *st_type != StatementType::kSelect) {
        *err_wire = pgwire::ErrorResponse(
            "only SELECT statements may use a read worker", "XX000");
        return false;
      }
      auto stream = CreateSelectStreamFromResult(stmt.text, std::move(result));
      std::string wire;
      bool eof = false;
      if (const Status st = PullSelectWireChunk(
              stream.get(), kClientStreamChunkBytes, &wire, &eof, cs);
          st != Status::kSuccess) {
        stream->result.reset();
        *err_wire = BuildChunkPullErrorWire(st, cs);
        return false;
      }
      if (prior_queued + wire.size() > kMaxQueuedOutputBytes) {
        stream->result.reset();
        *err_wire = pgwire::ErrorResponse(
            "result exceeds the server's queued-output limit", "53200");
        return false;
      }
      *dep_inout = std::max(*dep_inout, ctx.txn_.DurabilityDependence());
      *stream_out = std::move(stream);
      *wire_out = std::move(wire);
      *eof_out = eof;
      return true;
    } catch (...) {
      const Status f = StatusFromCurrentException("read task chunk failed");
      *err_wire =
          pgwire::ErrorResponse(f.GetMessage(), SqlStateForStatus(f, "XX000"));
      return false;
    }
  }

  static std::string FinalizeReadOnlyContext(Client* abort_c, TxCtx& ctx,
                                             bool ok, lsn_t* deferred_target) {
    if (ctx.IsFinished()) {
      return {};
    }
    if (!ok) {
      if (abort_c != nullptr) {
        AbortContext(*abort_c, ctx);
      } else {
        AbortCtxLog(ctx);
      }
      return {};
    }
    Status commit = Status::kSuccess;
    if (deferred_target != nullptr) {
      auto prep = ctx.PrepareCommitForDurableReply();
      if (prep.HasValue()) {
        *deferred_target = std::max(*deferred_target, prep.Value());
      } else {
        commit = prep.GetStatus();
      }
    } else {
      commit = ctx.PreCommit();
    }
    if (commit != Status::kSuccess) {
      if (abort_c != nullptr) {
        AbortContext(*abort_c, ctx);
      }
      return pgwire::ErrorResponse(
          "read transaction commit failed: " + StatusMessage(commit),
          SqlStateForStatus(commit, "40001"));
    }
    return {};
  }

  std::pair<std::string, std::unique_ptr<SelectStream>> ExecuteReadTask(
      const std::vector<pgwire::SqlStatement>& stmts,
      lsn_t* reply_target = nullptr, bool* literal_constant = nullptr,
      SqlEngine* pooled_engine = nullptr, ReplySocket* cs = nullptr) {
    SqlCpuGuard sql_affinity;
    if (literal_constant != nullptr) {
      *literal_constant = false;
    }
    bool lit_only = stmts.size() == 1, ok = true;
    std::string resp;
    auto ctx = std::make_unique<TxCtx>(database_->BeginReadOnlyContext());
    ActiveTxGuard txn_guard(cs, &ctx->txn_);
    lsn_t dep = 0;
    for (size_t idx = 0; idx < stmts.size(); ++idx) {
      if (cs != nullptr && cs->IsCancelled()) {
        resp += pgwire::ErrorResponse("canceling statement due to user request",
                                      "57014");
        ok = false;
        break;
      }
      std::unique_ptr<SelectStream> stream;
      std::string chunk_wire, step_err;
      bool eof = false;
      if (!RunReadOnlySelectStep(stmts[idx], *ctx, resp.size(), pooled_engine,
                                 cs, &stream, &chunk_wire, &eof, &lit_only,
                                 &dep, &step_err)) {
        resp += step_err;
        ok = false;
        break;
      }
      if (!eof) {
        if (reply_target != nullptr) {
          *reply_target = std::max(*reply_target, dep);
        } else if (dep != 0) {
          if (const Status dur = database_->WaitForCommitDurable(dep);
              dur != Status::kSuccess) {
            stream->result.reset();
            resp += RoDurErr(dur);
            ok = false;
            break;
          }
        }
        resp += chunk_wire;
        txn_guard.Reset();
        stream->owned_txn = std::move(ctx);
        stream->in_blk = false;
        stream->statements =
            std::make_shared<const std::vector<pgwire::SqlStatement>>(stmts);
        stream->next_idx = idx + 1;
        stream->dur_lsn = dep;
        if (literal_constant != nullptr) {
          *literal_constant = false;
        }
        return {std::move(resp), std::move(stream)};
      }
      stream->result.reset();
      resp += chunk_wire;
    }
    txn_guard.Reset();
    lsn_t deferred_dep = 0;
    if (std::string cerr = FinalizeReadOnlyContext(
            nullptr, *ctx, ok,
            reply_target != nullptr ? &deferred_dep : nullptr);
        !cerr.empty()) {
      ok = false;
      resp += cerr;
    }
    if (reply_target != nullptr) {
      *reply_target = deferred_dep;
    }
    if (!ok && dep != 0) {
      if (reply_target != nullptr) {
        *reply_target = std::max(*reply_target, dep);
      } else if (const Status dur = database_->WaitForCommitDurable(dep);
                 dur != Status::kSuccess) {
        resp = RoDurErr(dur);
      }
    }
    if (literal_constant != nullptr) {
      *literal_constant = ok && lit_only && dep == 0 &&
                          (reply_target == nullptr || *reply_target == 0);
    }
    resp += pgwire::ReadyForQuery('I');
    return {std::move(resp), nullptr};
  }

  void ClearLiteralConstantReplies() {
    for (auto& entry : clients_) {
      entry.second.lit_bytes = 0;
      entry.second.lit_cache.clear();
    }
    lit_bytes_ = 0;
  }

  void FileLiteralConstantReply(Client& client, const std::string& sql,
                                const std::string& response) {
    if (sql.size() + response.size() > 65536) {
      return;
    }
    if (lit_bytes_ + response.size() + sql.size() > size_t{4} * 1024 * 1024) {
      ClearLiteralConstantReplies();
    }
    if (client.lit_cache.size() >= 512) {
      lit_bytes_ -= client.lit_bytes;
      client.lit_cache.clear();
      client.lit_bytes = 0;
    }
    const auto [entry, inserted] = client.lit_cache.emplace(sql, response);
    if (inserted) {
      const size_t bytes = entry->first.size() + entry->second.size();
      client.lit_bytes += bytes;
      lit_bytes_ += bytes;
    } else {
      const size_t old_size = entry->second.size();
      entry->second = response;
      const size_t new_size = entry->second.size();
      if (new_size >= old_size) {
        client.lit_bytes += new_size - old_size;
        lit_bytes_ += new_size - old_size;
      } else {
        client.lit_bytes -= old_size - new_size;
        lit_bytes_ -= old_size - new_size;
      }
    }
  }

  void AbortFailedActiveStream(Client& client,
                               std::unique_ptr<SelectStream> stream,
                               std::string_view message,
                               std::string_view sqlstate,
                               bool abort_implicit_on_ext) {
    const bool emit_rfq = !stream || stream->emit_rfq;
    if (stream) {
      const bool in_client_txn = stream->in_client_txn;
      stream->result.reset();
      if (stream->owned_txn) {
        AbortContext(client, *stream->owned_txn);
      }
      if (stream->implicit_txn) {
        AbortContext(client, *stream->implicit_txn);
      }
      stream.reset();
      if (in_client_txn) {
        AbortTx(client);
        client.tx_st = 'E';
      } else if (abort_implicit_on_ext && !emit_rfq &&
                 client.transaction == nullptr) {
        AbortExtTx(client);
      }
    }
    Queue(client, pgwire::ErrorResponse(message, sqlstate));
    if (emit_rfq) {
      Queue(client, pgwire::ReadyForQuery(client.tx_st));
    } else {
      client.ext_failed = true;
    }
  }

  void HandlePumpStreamCompletion(Client& c, WorkComp& comp, bool cancelled) {
    if (comp.pump_status != Status::kSuccess) {
      const bool ro = comp.cur_stream && !comp.cur_stream->in_blk;
      const std::string err_msg =
          comp.pump_durability_failed
              ? std::string(ro ? "read transaction durability failed: "
                               : "transaction durability failed: ") +
                    StatusMessage(comp.pump_status)
              : comp.pump_status.GetMessage();
      const std::string_view st =
          comp.pump_durability_failed
              ? SqlStateForStatus(comp.pump_status, "XX000")
              : ServerSqlStateForStatus(comp.pump_status, {}, "XX000");
      AbortFailedActiveStream(c, std::move(comp.cur_stream), err_msg, st, true);
      return;
    }
    if (cancelled) {
      CancelActiveStream(c, std::move(comp.cur_stream));
      return;
    }
    if (!comp.cur_stream) {
      return;
    }
    const size_t queued_now = c.output.size() - c.out_off;
    if (!comp.response.empty() &&
        queued_now + comp.response.size() > kMaxQueuedOutputBytes) {
      if (queued_now == 0) {
        AbortFailedActiveStream(
            c, std::move(comp.cur_stream),
            "result exceeds the server's queued-output limit", "53200", true);
      } else {
        comp.cur_stream->pending_wire = std::move(comp.response);
        comp.cur_stream->pending_eof = comp.pump_eof;
        c.cur_stream = std::move(comp.cur_stream);
      }
      return;
    }
    Queue(c, comp.response);
    if (comp.pump_eof) {
      comp.cur_stream->eof_sent = true;
    }
    c.cur_stream = std::move(comp.cur_stream);
  }

  void HandleDurabilityWaitCompletion(Client& c, WorkComp& comp,
                                      bool cancelled) {
    auto mark_portal = [&] {
      if (comp.dur.suspend_portal) {
        if (auto pit = c.portals.find(comp.dur.portal_name);
            pit != c.portals.end()) {
          pit->second.completed = true;
        }
      }
    };
    auto finish_rfq = [&](bool set_failed) {
      if (comp.dur.emit_rfq) {
        Rfq(c);
      } else if (set_failed) {
        c.ext_failed = true;
      }
    };
    if (comp.dur.status != Status::kSuccess) {
      c.dur_lsn = 0;
      AbortStream(c, comp.cur_stream);
      mark_portal();
      if (comp.dur.in_client_txn || comp.dur.abort_open_txn_on_fail) {
        const bool block = comp.dur.in_client_txn || c.tx_st != 'I';
        AbortTx(c);
        c.tx_st = block ? 'E' : 'I';
      }
      Err(c,
          std::string(comp.dur.read_only_error
                          ? "read transaction durability failed: "
                          : "transaction durability failed: ") +
              StatusMessage(comp.dur.status),
          SqlStateForStatus(comp.dur.status, "XX000"));
      finish_rfq(true);
      return;
    }
    if (comp.cur_stream) {
      if (cancelled) {
        mark_portal();
        CancelActiveStream(c, std::move(comp.cur_stream));
      } else if (comp.dur.suspend_portal) {
        Queue(c, comp.response);
        if (auto pit = c.portals.find(comp.dur.portal_name);
            pit != c.portals.end()) {
          pit->second.stream = std::move(comp.cur_stream);
        } else {
          AbortStream(c, comp.cur_stream);
        }
      } else {
        Queue(c, comp.response);
        c.cur_stream = std::move(comp.cur_stream);
      }
      return;
    }
    c.dur_lsn = 0;
    if (cancelled && !comp.committed) {
      if (comp.dur.in_client_txn || c.transaction) {
        AbortTx(c);
        c.tx_st = 'E';
      }
      Err(c, "canceling statement due to user request", "57014");
      finish_rfq(true);
      return;
    }
    if (!comp.response.empty()) {
      Queue(c, comp.response);
    }
    finish_rfq(comp.dur.prior_failed);
  }

  static void ApplyWorkerCompletionToClient(Client& c, WorkComp& comp) {
    if (comp.plan_cache) {
      c.plan_cache = std::move(comp.plan_cache);
    }
    if (comp.session) {
      Client& src = *comp.session;
      const bool had_txn = c.transaction != nullptr || c.tx_st == 'T';
      if (src.plan_cache) {
        c.plan_cache = std::move(src.plan_cache);
      }
      c.transaction = std::move(src.transaction);
      c.tx_st = src.tx_st;
      c.sess_ro = src.sess_ro;
      c.tx_ro = src.tx_ro;
      c.tx_snap = src.tx_snap;
      if (comp.kind == TaskKind::kExtendedBatch) {
        c.prepared_statements = std::move(src.prepared_statements);
        c.portals = std::move(src.portals);
        c.ext_txn = std::move(src.ext_txn);
        if (c.lit_bytes == src.lit_bytes) {
          c.lit_cache = std::move(src.lit_cache);
        } else {
          src.lit_cache.clear();
          c.lit_cache.clear();
          src.lit_bytes = 0;
        }
        src.pending_ext_lit.reset();
        c.ext_ddl = std::exchange(src.ext_ddl, false);
        c.ext_failed = src.ext_failed;
        c.dur_lsn = std::exchange(src.dur_lsn, 0);
      } else if (had_txn && !c.transaction) {
        CloseTxPortals(c);
      }
      c.blk_ddl = std::exchange(src.blk_ddl, false);
      c.has_temp |= src.has_temp;
      c.overflow |= src.overflow;
      c.fatal_sent |= src.fatal_sent;
      c.closing |= src.closing;
      if (!comp.cur_stream && src.cur_stream) {
        comp.cur_stream = std::move(src.cur_stream);
      }
      src.ext_queued = 0;
      c.worker_shell = std::move(comp.session);
    }
    if (!comp.unconsumed_input.empty()) {
      c.input.insert(0, comp.unconsumed_input);
    }
    if (comp.dur.client_txn) {
      c.transaction = std::move(comp.dur.client_txn);
    }
    if (!comp.p_portals.empty()) {
      c.portals = std::move(comp.p_portals);
    }
    if (comp.p_cli_txn) {
      c.transaction = std::move(comp.p_cli_txn);
    }
    if (comp.p_ext_txn) {
      c.ext_txn = std::move(comp.p_ext_txn);
    }
    c.in_flight = false;
    c.did_commit = false;
    if (c.reply_socket) {
      c.reply_socket->cancel_in_flight.store(false, kMoRel);
    }
  }

  void ProcessReadCompletions() {
    std::deque<WorkComp> comps;
    {
      std::scoped_lock lock(read_completion_mutex_);
      comps.swap(read_completions_);
    }
    for (WorkComp& comp : comps) {
      if (metrics_enabled_) {
        completion_ns_.fetch_add(
            static_cast<uint64_t>(
                std::chrono::duration_cast<std::chrono::nanoseconds>(
                    std::chrono::steady_clock::now() - comp.ready_at)
                    .count()),
            kMoRlx);
      }
      const auto found = clients_.find(comp.client_fd);
      if (found == clients_.end() || found->second.id != comp.client_id ||
          comp.reply_send_failed) {
        RetireOrphanedCompletion(comp, true);
        if (comp.reply_send_failed && found != clients_.end() &&
            found->second.id == comp.client_id) {
          CloseClient(comp.client_fd);
        }
        continue;
      }
      if (comp.quiescent_published) {
        quiescent_.fetch_sub(1, kMoAcqRel);
        comp.quiescent_published = false;
      }
      pending_.fetch_sub(1, kMoAcqRel);
      Client& c = found->second;
      std::optional<std::pair<std::string, std::string>> pending_ext_lit;
      if (comp.session && comp.session->pending_ext_lit.has_value()) {
        pending_ext_lit = std::move(comp.session->pending_ext_lit);
        comp.session->pending_ext_lit.reset();
      }
      if (!comp.literal_constant_sql.empty() && !comp.cur_stream &&
          !c.has_temp && c.dur_lsn == 0 &&
          (!comp.session || comp.session->dur_lsn == 0)) {
        FileLiteralConstantReply(c, comp.literal_constant_sql, comp.response);
      }
      ApplyWorkerCompletionToClient(c, comp);
      const bool cancelled = std::exchange(c.cancel_requested, false);
      if (pending_ext_lit.has_value() && !comp.cur_stream && !comp.dur.active &&
          !comp.worker_cancelled && !cancelled && !c.has_temp && !c.closing &&
          !c.ext_failed && c.dur_lsn == 0 && c.tx_st == 'I') {
        FileLiteralConstantReply(c, pending_ext_lit->first,
                                 pending_ext_lit->second);
      }
      if (comp.kind == TaskKind::kPumpStream) {
        HandlePumpStreamCompletion(c, comp, cancelled);
      } else if (comp.dur.active) {
        HandleDurabilityWaitCompletion(c, comp, cancelled);
      } else if (comp.cur_stream) {
        if (cancelled) {
          CancelActiveStream(c, std::move(comp.cur_stream));
        } else {
          Queue(c, comp.response);
          c.cur_stream = std::move(comp.cur_stream);
        }
      } else if (cancelled && !comp.committed && !comp.partial_direct_sent &&
                 !comp.worker_cancelled && !comp.response.empty()) {
        if (c.transaction) {
          AbortTx(c);
          c.tx_st = 'E';
        } else if (comp.kind == TaskKind::kExtendedBatch) {
          AbortExtTx(c);
        }
        Err(c, "canceling statement due to user request", "57014");
        if (comp.kind == TaskKind::kExtendedBatch &&
            !comp.extended_ended_with_sync) {
          c.ext_failed = true;
        } else {
          if (comp.kind == TaskKind::kExtendedBatch) {
            c.ext_failed = false;
          }
          Rfq(c);
        }
      } else {
        Queue(c, comp.response);
      }
      auto overflow_close = [&] {
        if (!c.overflow) {
          return false;
        }
        SendBestEffortFatalToClient(c, "output buffer overflow", "53200");
        CloseClient(comp.client_fd);
        return true;
      };
      if (overflow_close()) {
        continue;
      }
      ProcessInput(c);
      if (overflow_close()) {
        continue;
      }
      if (c.peer_eof_seen && !c.in_flight && !c.cur_stream) {
        c.closing = true;
      }
      if (!WriteClient(comp.client_fd)) {
        CloseClient(comp.client_fd);
      }
    }
  }

  // Tear down connection on rollback failure to keep state trustworthy (P1908).
  static void AbortContext(Client& client, TxCtx& txn) {
    if (txn.IsFinished()) {
      return;
    }
    const Status status = txn.Abort();
    if (status != Status::kSuccess) {
      LOG(WARN) << "transaction rollback failed: " << StatusMessage(status)
                << "; terminating session";
      if (!client.fatal_sent) {
        Queue(client, pgwire::ErrorResponse("transaction rollback failed: " +
                                                StatusMessage(status),
                                            "XX000", "FATAL"));
        client.fatal_sent = true;
      }
      client.closing = true;
    }
  }

  static void AbortAndRelease(Client& client, std::unique_ptr<TxCtx>& txn) {
    if (txn) {
      AbortContext(client, *txn);
      txn.reset();
    }
  }

  static void AbortCtxLog(TxCtx& txn) {
    if (txn.IsFinished()) {
      return;
    }
    if (const Status status = txn.Abort(); status != Status::kSuccess) {
      LOG(WARN) << "transaction rollback failed: " << StatusMessage(status)
                << " during worker teardown";
    }
  }

  static void AbortLog(std::unique_ptr<TxCtx>& txn) {
    if (txn) {
      AbortCtxLog(*txn);
      txn.reset();
    }
  }

  static std::optional<size_t> FindSqlErrorPositionInLines(
      std::string_view message, const pgwire::SqlStatement& statement,
      size_t offset) {
    std::string_view rest = message;
    while (true) {
      const size_t newline = rest.find('\n');
      if (auto position = pgwire::SqlErrorPosition(rest.substr(0, newline),
                                                   statement, offset)) {
        return position;
      }
      if (newline == std::string_view::npos) {
        return std::nullopt;
      }
      rest.remove_prefix(newline + 1);
    }
  }

  static std::optional<size_t> StatementErrorPosition(
      const SqlEngine& engine, const pgwire::SqlStatement& statement,
      std::string_view message) {
    const auto offset = engine.LastParseInputOffset();
    return offset ? FindSqlErrorPositionInLines(message, statement, *offset)
                  : std::nullopt;
  }

  static void CloseTxPortals(Client& client) {
    std::erase_if(client.portals, [](auto& entry) {
      auto& portal = entry.second;
      if (portal.stream == nullptr || portal.stream->owned_txn == nullptr) {
        portal.stream.reset();
        return true;
      }
      return false;
    });
  }

  void FailStatement(Client& client, std::unique_ptr<TxCtx>& automatic,
                     std::unique_ptr<TxCtx>& implicit,
                     const std::string& message, std::string_view sqlstate,
                     std::optional<size_t> position = std::nullopt) {
    AbortAndRelease(client, automatic);
    AbortAndRelease(client, implicit);
    if (client.transaction) {
      CloseTxPortals(client);
      AbortContext(client, *client.transaction);
      client.transaction.reset();
      client.tx_ro = false;
      client.tx_snap = false;
      EndOpenBlockDdl(client);
      client.tx_st = 'E';
    }
    Queue(client, pgwire::ErrorResponse(message, sqlstate, "ERROR", position));
  }

  void AbortTx(Client& client) {
    CloseTxPortals(client);
    AbortAndRelease(client, client.transaction);
    client.tx_ro = false;
    client.tx_snap = false;
    EndOpenBlockDdl(client);
    AbortExtTx(client);
  }

  void AbortTxProto(Client& client) {
    if (client.tx_st == 'T') {
      EndOpenBlockDdl(client);
      AbortTx(client);
      client.tx_st = 'E';
    }
  }

  void CloseClient(platform::SocketFd fd) {
    const auto found = clients_.find(fd);
    if (found == clients_.end()) {
      return;
    }
    Client& c = found->second;
    EndOpenBlockDdl(c);
    EndExtendedImplicitDdl(c);
    CleanupActiveStream(c);
    CloseImpPortals(c);
    if (c.in_flight) {
      c.cancel_requested = true;
      if (c.reply_socket) {
        c.reply_socket->Cancel();
      }
    }
    if ((c.transaction || c.ext_txn) && !read_workers_.empty() && !c.has_temp) {
      CloseTxPortals(c);
      CloseImpPortals(c);
      auto session = std::make_unique<Client>(fd, c.id, 0, false);
      session->transaction = std::move(c.transaction);
      session->ext_txn = std::move(c.ext_txn);
      ScheduleSessionCleanup(std::move(session));
    } else if (!c.in_flight) {
      AbortTx(c);
    }
    {
      UdfScope udf_scope(c.id);
      if (database_) {
        std::vector<std::string> temp_tables =
            CollectAndClearSessionTempTables(database_->CatalogInstanceId());
        if (!temp_tables.empty()) {
          try {
            TxCtx ctx = database_->BeginContext();
            for (bool prog = true; !temp_tables.empty() && prog;) {
              prog = false;
              std::vector<std::string> rem;
              for (const std::string& phys : temp_tables) {
                const Status st = database_->DropTable(ctx, phys);
                if (st == Status::kSuccess || st == Status::kNotExists) {
                  prog = true;
                } else if (st == Status::kConflicts) {
                  rem.push_back(phys);
                } else {
                  LOG(WARN) << "failed to drop session temp table " << phys
                            << ": " << StatusMessage(st);
                }
              }
              temp_tables = std::move(rem);
            }
            if (const Status cst = ctx.PreCommit(); cst != Status::kSuccess) {
              LOG(WARN) << "failed to commit session temp table cleanup: "
                        << StatusMessage(cst);
            }
          } catch (...) {
            LOG(WARN) << "session temp table cleanup failed: "
                      << StatusFromCurrentException("unknown").GetMessage();
          }
        }
      }
      PurgeUdfSessionDefinitions(c.id);
      ClearSessionRegistries();
    }
    if (!poller_.Remove(fd)) {
      LOG(WARN) << ErrnoMessage("poller.Remove on client close");
    }
    secret_to_fd_.erase(c.secret);
#ifdef TINYLAMB_HAS_OPENSSL
    c.ssl.reset();
#endif
    if (c.reply_socket) {
      c.reply_socket->Close();
    } else if (platform::IsValidSocketFd(fd)) {
      platform::CloseSocket(fd);
    }
    lit_bytes_ -= std::min(lit_bytes_, c.lit_bytes);
    c.lit_bytes = 0;
    c.lit_cache.clear();
    clients_.erase(found);
  }

  std::string database_path_;
  std::unique_ptr<Database> database_;
  uint64_t next_client_id_{1};
  std::thread durability_worker_;
  // Counters sit on dedicated cache lines to avoid cross-worker false sharing.
  alignas(64) std::atomic<uint64_t> durability_commands_{0};
  alignas(64) std::atomic<uint64_t> durability_wait_ns_{0};
  alignas(64) std::atomic<uint64_t> durability_batches_{0};
  std::chrono::steady_clock::time_point last_metrics_{};
  std::chrono::steady_clock::time_point last_idle_sweep_{};
  std::chrono::steady_clock::time_point last_auto_analyze_check_{};
  std::chrono::steady_clock::time_point last_fd_pressure_warn_{};
  uint64_t fd_pressure_sheds_since_warn_{0};
  std::unordered_map<std::string, AuthThrottleState> auth_throttle_by_peer_;
  alignas(64) std::atomic<uint64_t> queue_ns_{0};
  alignas(64) std::atomic<uint64_t> execution_ns_{0};
  alignas(64) std::atomic<uint64_t> executed_tasks_{0};
  alignas(64) std::atomic<uint64_t> completion_ns_{0};
  size_t worker_cnt_{1};
  alignas(64) std::atomic<size_t> active_read_queries_{0};
  alignas(64) std::atomic<size_t> pending_{0};
  alignas(64) std::atomic<size_t> quiescent_{0};
  // Sessions holding uncommitted catalog DDL; blocks peer catalog ops (55006).
  alignas(64) std::atomic<size_t> ddl_sessions_{0};
  alignas(64) std::atomic<size_t> pot_commits_{0};
  alignas(64) std::atomic<size_t> peak_concurrent_reads_{0};
  size_t lit_bytes_{0};
  alignas(64) std::atomic<uint64_t> cached_cnt_{0};
  alignas(64) std::atomic<uint64_t> direct_cnt_{0};
  size_t server_tx_floor_bytes_{0};
  std::vector<std::thread> read_workers_;
  std::string startup_error_;
  // All server mutexes below are leaf locks under docs/lock_order.md.
  struct alignas(64) WorkerSlot {
    std::mutex mutex;
    std::condition_variable ready;
    std::deque<ReadTask> tasks;
    std::atomic<size_t> queued{0};
    std::atomic<bool> running{false};
    std::atomic<bool> sleeping{false};
    bool wake_for_steal{false};
    bool stopping{false};
  };
  alignas(64) std::mutex durability_mutex_;
  alignas(64) std::mutex read_completion_mutex_;
  std::condition_variable durability_ready_;
  std::unordered_map<platform::SocketFd, Client> clients_;
  ShardedFingerprintCache<uint8_t> validated_parse_cache_;
  std::unordered_map<uint32_t, platform::SocketFd> secret_to_fd_;
#ifdef TINYLAMB_HAS_OPENSSL
  std::unique_ptr<SSL_CTX, SslCtxDeleter> ssl_ctx_;
#endif
  std::deque<WorkComp> durability_tasks_;
  PostgresServerOptions options_;
  std::deque<WorkComp> read_completions_;
  std::vector<std::unique_ptr<WorkerSlot>> slots_;
  int io_cpu_{-1};
  platform::SocketFd listener_fd_{platform::kInvalidSocketFd};
  mutable platform::EventPoller poller_;
  int reserve_fd_{-1};
  bool waker_registered_{false};
  platform::Waker waker_;
  uint16_t bound_port_{0};
  std::atomic<bool> defer_on_{false};
  bool durability_stopping_{false};
  bool metrics_enabled_{false};
  [[maybe_unused]] bool listener_shed_due_to_fd_pressure_{false};
  std::atomic<bool> stopping_{false};
};

PostgresServer::PostgresServer(const std::string& database_path,
                               PostgresServerOptions options)
    : impl_(std::make_unique<Impl>(database_path, std::move(options))) {}

PostgresServer::~PostgresServer() = default;

bool PostgresServer::RegistersTempObject(std::string_view sql) {
  std::array<std::string_view, 8> words;
  size_t n = 0;
  while (n < words.size()) {
    sql = pgwire::StripLeadingSqlTrivia(sql);
    if (sql.empty()) {
      break;
    }
    size_t end = 0;
    while (end < sql.size() &&
           std::isspace(static_cast<unsigned char>(sql[end])) == 0 &&
           !pgwire::IsLineCommentStart(sql, end) &&
           (sql[end] != '/' || end + 1 >= sql.size() || sql[end + 1] != '*')) {
      ++end;
    }
    if (end == 0) {
      break;
    }
    words[n++] = sql.substr(0, end);
    sql.remove_prefix(end);
  }
  if (n == 0 || !IdentifierEquals(words[0], "CREATE")) {
    return false;
  }
  size_t i = 1;
  if (i < n && IdentifierEquals(words[i], "OR")) {
    if (i + 1 >= n || !IdentifierEquals(words[i + 1], "REPLACE")) {
      return false;
    }
    i += 2;
  }
  bool saw_temp = false;
  for (; i < n; ++i) {
    const bool temp = IdentifierEquals(words[i], "TEMP") ||
                      IdentifierEquals(words[i], "TEMPORARY");
    if (!temp && !IdentifierEquals(words[i], "PUBLIC") &&
        !IdentifierEquals(words[i], "PRIVATE")) {
      break;
    }
    saw_temp = saw_temp || temp;
  }
  if (i < n && IdentifierEquals(words[i], "AGGREGATE")) {
    ++i;
  }
  if (i >= n) {
    return false;
  }
  if (SvEqualsAny(
          words[i],
          {"VIEW", "FUNCTION", "CONSTANT", "PROCEDURE", "TRIGGER", "TYPE"},
          true)) {
    return true;
  }
  return IdentifierEquals(words[i], "TABLE") &&
         (saw_temp ||
          (i + 1 < n && IdentifierEquals(words[i + 1], "FUNCTION")));
}

bool PostgresServer::HasBooleanExpressionSqlHintForTest(std::string_view sql) {
  return HasBooleanExpressionSqlHint(sql);
}

bool PostgresServer::IsCopyFromForTest(std::string_view sql) {
  return IsCopyFrom(sql);
}

bool PostgresServer::Listen(std::string* error) { return impl_->Listen(error); }

int PostgresServer::Run(std::string* error) { return impl_->Run(error); }

void PostgresServer::RequestStop() { impl_->RequestStop(); }
void PostgresServer::RequestStopFromSignal() noexcept {
  impl_->RequestStopFromSignal();
}

uint16_t PostgresServer::BoundPort() const { return impl_->BoundPort(); }

size_t PostgresServer::ReadWorkerCount() const {
  return impl_->ReadWorkerCount();
}

uint64_t PostgresServer::CachedLiteralReplyCount() const {
  return impl_->CachedLiteralReplyCount();
}

uint64_t PostgresServer::DirectReplyCount() const {
  return impl_->DirectReplyCount();
}

size_t PostgresServer::PeakConcurrentReadQueries() const {
  return impl_->PeakConcurrentReadQueries();
}

}  // namespace tinylamb
