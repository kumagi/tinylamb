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
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/executor_base.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/rewrite.hpp"
#include "query/googlesql_ast.hpp"
#include "query/googlesql_ast_visitor.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/plan_cache.hpp"
#include "query/sql_engine.hpp"
#include "query/sql_engine_internal.hpp"
#include "query/sql_template.hpp"
#include "query/statement.hpp"
#include "recovery/recovery_manager.hpp"
#include "server/cli_util.hpp"
#include "server/postgres_protocol.hpp"
#include "server/select_result_names.hpp"
#include "server/sql_scanner.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"
#include "type/vector.hpp"

namespace tinylamb {
namespace {

bool FillCsprngBytes(uint8_t* dst, size_t len) noexcept {
#if defined(TINYLAMB_OS_MACOS)
  ::arc4random_buf(dst, len);
  return true;
#else
#if defined(TINYLAMB_OS_LINUX) && __has_include(<sys/random.h>)
  size_t filled = 0;
  while (filled < len) {
    const ssize_t n = ::getrandom(dst + filled, len - filled, 0);
    if (n > 0) {
      filled += static_cast<size_t>(n);
    } else if (n < 0 && errno == EINTR) {
      continue;
    } else {
      break;
    }
  }
  if (filled == len) {
    return true;
  }
#endif
#if defined(TINYLAMB_OS_POSIX)
  if (const int fd = platform::OpenFile("/dev/urandom", {}); fd >= 0) {
    size_t pos = 0;
    while (pos < len) {
      const ssize_t n = ::read(fd, dst + pos, len - pos);
      if (n > 0) {
        pos += static_cast<size_t>(n);
      } else if (n < 0 && errno == EINTR) {
        continue;
      } else {
        break;
      }
    }
    platform::ReleaseFile(fd);
    if (pos == len) {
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
constexpr size_t kMaxPreAuthInputBytes = 10000 + 4;
constexpr size_t kMaxQueuedOutputBytes = 4U << 20;
constexpr std::string_view kPgServerVersion = "16.0-tinylamb";

std::string PgTypeVirtualSubquery() {
  return "(SELECT 16 AS oid, 'bool' AS typname, 1 AS typlen, 'b' AS typtype, "
         "'B' AS typcategory, 1000 AS typarray, 0 AS typelem, "
         "11 AS typnamespace "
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
         "UNION ALL SELECT 1700, 'numeric', -1, 'b', 'N', 1231, 0, 11 "
         "UNION ALL SELECT " +
         std::to_string(pgwire::kPgVectorTypeOid) +
         ", 'vector', -1, 'b', 'U', 0, 0, 11)";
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
  if (std::ranges::any_of(kPrefixes, [&](std::string_view p) {
        return msg.find(p) != std::string_view::npos;
      })) {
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
  switch (s.GetCode()) {
    case StatusCode::kNotExists:
      if (IsUndefinedColumnMessage(msg) ||
          (stmt_type.has_value() && *stmt_type == StatementType::kSelect &&
           (msg.empty() || msg == "NotExists"))) {
        return "42703";
      }
      break;
    case StatusCode::kInvalidArgument:
      if (msg.find("NULL value in non-nullable column") !=
          std::string_view::npos) {
        return "23502";
      }
      if (msg.find("unsupported function") != std::string_view::npos ||
          msg.find("unknown function") != std::string_view::npos ||
          msg.find("unknown table function") != std::string_view::npos) {
        return "42883";
      }
      if (IsUndefinedColumnMessage(msg)) {
        return "42703";
      }
      break;
    default:
      break;
  }
  return SqlStateForStatus(s, fallback);
}

bool IsPgTypeAliasFollowup(std::string_view sql, size_t pos) {
  while (pos < sql.size() &&
         std::isspace(static_cast<unsigned char>(sql[pos])) != 0) {
    ++pos;
  }
  if (pos >= sql.size() || !pgwire::IsSqlWordStart(sql[pos])) {
    return false;
  }
  size_t end = pos + 1;
  while (end < sql.size() && pgwire::IsSqlWordCont(sql[end])) {
    ++end;
  }
  const std::string word = AsciiToUpper(sql.substr(pos, end - pos));
  static constexpr auto kNonAliasKeywords = std::to_array<std::string_view>({
      "WHERE",  "ORDER",     "GROUP",  "HAVING",  "LIMIT", "OFFSET",
      "UNION",  "INTERSECT", "EXCEPT", "JOIN",    "INNER", "LEFT",
      "RIGHT",  "FULL",      "CROSS",  "NATURAL", "ON",    "USING",
      "WINDOW", "QUALIFY",   "FOR",    "FETCH",   "SET",   "VALUES",
  });
  return std::ranges::find(kNonAliasKeywords, word) == kNonAliasKeywords.end();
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
  static constexpr auto kEndFromKeywords = std::to_array<std::string_view>({
      "WHERE",
      "GROUP",
      "HAVING",
      "ORDER",
      "LIMIT",
      "OFFSET",
      "UNION",
      "INTERSECT",
      "EXCEPT",
      "SELECT",
      "SET",
      "VALUES",
      "RETURNING",
      "WINDOW",
      "QUALIFY",
      "FETCH",
      "FOR",
  });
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
    if (ch == '\'' || ch == '"' || ch == '`') {
      static_cast<void>(pgwire::SkipSqlQuoted(sql, &i, true));
      out.append(sql.substr(span_start, i - span_start));
      prev_word.clear();
      continue;
    }
    if (ch == '$' && pgwire::TrySkipDollarQuotedString(sql, &i)) {
      out.append(sql.substr(span_start, i - span_start));
      prev_word.clear();
      continue;
    }
    if (pgwire::IsSqlWordStart(ch)) {
      size_t end = i + 1;
      while (end < sql.size() && pgwire::IsSqlWordCont(sql[end])) {
        ++end;
      }
      std::string upper = AsciiToUpper(sql.substr(i, end - i));
      if (upper == "PG_CATALOG" && end < sql.size() && sql[end] == '.') {
        size_t e2 = end + 1;
        while (e2 < sql.size() && pgwire::IsSqlWordCont(sql[e2])) {
          ++e2;
        }
        if (IdentifierEquals(sql.substr(end + 1, e2 - (end + 1)), "PG_TYPE") &&
            (e2 == sql.size() || sql[e2] != '.')) {
          append_pg_type(e2);
          i = e2;
          continue;
        }
      }
      if (upper == "PG_TYPE" &&
          (prev_word == "FROM" || prev_word == "JOIN" || prev_word == ",") &&
          (end == sql.size() || sql[end] != '.')) {
        append_pg_type(end);
        i = end;
        continue;
      }
      if (upper == "FROM") {
        in_from_stack.back() = true;
      } else if (std::ranges::find(kEndFromKeywords, upper) !=
                 kEndFromKeywords.end()) {
        in_from_stack.back() = false;
      }
      out.append(sql.substr(i, end - i));
      prev_word = std::move(upper);
      i = end;
      continue;
    }
    if (ch == '(') {
      in_from_stack.push_back(false);
      prev_word.clear();
    } else if (ch == ')') {
      if (in_from_stack.size() > 1) {
        in_from_stack.pop_back();
      }
      prev_word.clear();
    } else if (ch == ';') {
      in_from_stack.assign(1, false);
      prev_word.clear();
    } else if (ch == ',') {
      if (in_from_stack.back()) {
        prev_word = ",";
      } else {
        prev_word.clear();
      }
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
  if (node.kind == "Script") {
    for (const auto& child : node.children) {
      if (const GoogleSqlAstNode* found = FindTopLevelSelectNode(*child)) {
        return found;
      }
    }
    return nullptr;
  }
  if (node.kind == "QueryStatement") {
    if (const GoogleSqlAstNode* query = node.Child("Query")) {
      return FindTopLevelSelectNode(*query);
    }
    return nullptr;
  }
  if (node.kind == "Query") {
    if (const GoogleSqlAstNode* select = node.Child("Select")) {
      return select;
    }
    if (const GoogleSqlAstNode* set_op = node.Child("SetOperation")) {
      return FindTopLevelSelectNode(*set_op);
    }
    if (const GoogleSqlAstNode* inner = node.Child("Query")) {
      return FindTopLevelSelectNode(*inner);
    }
    return nullptr;
  }
  if (node.kind == "SetOperation") {
    for (const auto& child : node.children) {
      if (child->kind == "Select" || child->kind == "Query" ||
          child->kind == "SetOperation") {
        if (const GoogleSqlAstNode* found = FindTopLevelSelectNode(*child)) {
          return found;
        }
      }
    }
  }
  return nullptr;
}

bool IsBooleanAstExpression(const GoogleSqlAstNode& node) {
  if (node.kind == "BooleanLiteral") {
    return true;
  }
  if (node.kind == "BinaryExpression") {
    if (node.detail == "=" || node.detail == "!=" || node.detail == "<>" ||
        node.detail == "<" || node.detail == "<=" || node.detail == ">" ||
        node.detail == ">=" || node.detail == "LIKE" ||
        node.detail == "NOT LIKE" || node.detail == "IS" ||
        node.detail == "IS NOT" || node.detail == "IS DISTINCT FROM" ||
        node.detail == "IS NOT DISTINCT FROM") {
      return true;
    }
  }
  if (node.kind == "UnaryExpression" && node.detail == "NOT") {
    return true;
  }
  if (node.kind == "AndExpr" || node.kind == "OrExpr" ||
      node.kind == "InExpression" || node.kind == "LikeExpression" ||
      node.kind == "BetweenExpression" ||
      node.kind == "QuantifiedComparisonExpression" ||
      node.kind == "ExistsSubquery") {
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
        std::string upper;
        upper.reserve(ident->detail.size());
        for (const char ch : ident->detail) {
          if (ch != '`') {
            upper.push_back(AsciiToUpper(ch));
          }
        }
        if (upper == "BOOL" || upper == "BOOLEAN") {
          return true;
        }
      }
    }
  }
  return false;
}

// Returns the slice of `sql` containing the top-level SELECT list when `sql`
// begins directly with `SELECT`, or std::nullopt for `WITH` / parenthesized
// queries so callers can conservatively scan the full text.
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
      ++i;
      continue;
    }
    if (ch == ')') {
      if (paren_depth > 0) {
        --paren_depth;
      }
      ++i;
      continue;
    }
    if (paren_depth == 0) {
      if (ch == ';') {
        return sql.substr(start, i - start);
      }
      if (std::isalpha(static_cast<unsigned char>(ch)) != 0) {
        for (const std::string_view kw : kTerminators) {
          if (pgwire::MatchAsciiKeyword(sql, i, kw)) {
            return sql.substr(start, i - start);
          }
        }
        while (i < sql.size() &&
               pgwire::IsSqlIdentChar(static_cast<unsigned char>(sql[i]))) {
          ++i;
        }
        continue;
      }
    }
    ++i;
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
  size_t i = 0;
  while (i < scan.size()) {
    if (pgwire::SkipSqlLiteralOrComment(scan, &i, /*allow_triple=*/true)) {
      continue;
    }
    const char ch = scan[i];
    if (ch == '=' || ch == '<' || ch == '>' || ch == '!') {
      return true;
    }
    if (pgwire::IsSqlWordStart(ch)) {
      const size_t word_start = i;
      while (i < scan.size() &&
             pgwire::IsSqlIdentChar(static_cast<unsigned char>(scan[i]))) {
        ++i;
      }
      const std::string_view word = scan.substr(word_start, i - word_start);
      if (std::ranges::any_of(kKeywords, [&](std::string_view kw) {
            return IdentifierEquals(word, kw);
          })) {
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
          if (pgwire::SkipSqlLiteralOrComment(slice, &pos,
                                              /*allow_triple=*/true)) {
            continue;
          }
          const char ch = slice[pos++];
          if (ch == '(') {
            ++depth;
          } else if (ch == ')') {
            --depth;
          }
        }
      }
    }
  } else if (pgwire::MatchAsciiKeyword(slice, pos, "ALL")) {
    pos += 3;
  }

  std::vector<std::string_view> items;
  size_t item_start = pos;
  int paren_depth = 0;
  while (pos < slice.size()) {
    if (pgwire::SkipSqlLiteralOrComment(slice, &pos, /*allow_triple=*/true)) {
      continue;
    }
    const char ch = slice[pos];
    if (ch == '(') {
      ++paren_depth;
      ++pos;
      continue;
    }
    if (ch == ')') {
      if (paren_depth > 0) {
        --paren_depth;
      }
      ++pos;
      continue;
    }
    if (paren_depth == 0 && ch == ',') {
      items.push_back(slice.substr(item_start, pos - item_start));
      ++pos;
      item_start = pos;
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
    if (!pgwire::TryParseBindParamDigits(
            item, i, param_types.size(), /*allow_zero=*/false,
            /*require_ident_boundary=*/false, &param_idx, &i, &overflow) ||
        overflow || param_idx == 0 || param_idx > param_types.size()) {
      return 0;
    }
    if (i < item.size() &&
        pgwire::IsSqlIdentChar(static_cast<unsigned char>(item[i]))) {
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
      static_cast<void>(pgwire::SkipSqlQuoted(item, &i, /*allow_triple=*/true));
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
        shard.entries.find(key) == shard.entries.end()) {
      auto oldest = shard.entries.begin();
      for (auto it = std::next(oldest); it != shard.entries.end(); ++it) {
        if (it->second.last_used < oldest->second.last_used) {
          oldest = it;
        }
      }
      shard.entries.erase(oldest);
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
  // Process-lifetime cache used by server threads.
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory)
  static auto* cache = new ShardedFingerprintCache<std::vector<uint8_t>>();
  return *cache;
}

ShardedFingerprintCache<std::vector<std::string>>& ResultColumnNameCache() {
  // Process-lifetime cache used by server threads.
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory)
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
      break;
  }
  return std::ranges::any_of(ExpressionChildren(expr),
                             ExpressionDependsOnLiteral);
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
    const bool already_bool = i < columns->size() && (*columns)[i].IsBool();
    if (already_bool) {
      continue;
    }
    const ValueType declared =
        i < column_types.size() ? column_types[i] : ValueType::kNull;
    const ValueType col_type =
        i < columns->size() ? (*columns)[i].Type() : ValueType::kNull;
    if ((declared == ValueType::kInt64 || declared == ValueType::kNull) &&
        (col_type == ValueType::kInt64 || col_type == ValueType::kNull)) {
      if (i < columns->size() &&
          ((*columns)[i].IsUnsigned() || (*columns)[i].IntegerBits() != 64)) {
        continue;
      }
      has_candidate = true;
      break;
    }
  }
  if (!has_candidate || !HasBooleanExpressionSqlHint(sql)) {
    return;
  }
  const std::string fingerprint = TrySqlFingerprint(sql);
  std::vector<uint8_t> bool_mask;
  if (std::optional<std::vector<uint8_t>> cached =
          BoolMaskCache().Find(fingerprint);
      cached.has_value()) {
    bool_mask = std::move(*cached);
  } else {
    const GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(sql);
    if (!parsed.ok) {
      return;
    }
    auto ast = GoogleSqlAstParser::Parse(parsed.ast);
    if (!ast.HasValue() || ast.Value() == nullptr) {
      return;
    }
    if (const GoogleSqlAstNode* select = FindTopLevelSelectNode(*ast.Value())) {
      if (const GoogleSqlAstNode* select_list = select->Child("SelectList")) {
        const std::vector<const GoogleSqlAstNode*> select_cols =
            select_list->Children("SelectColumn");
        bool_mask.resize(select_cols.size(), 0);
        for (size_t i = 0; i < select_cols.size(); ++i) {
          const GoogleSqlAstNode* expr_node = nullptr;
          for (const auto& child : select_cols[i]->children) {
            if (child->kind != "Alias" && child->kind != "Location") {
              expr_node = child.get();
              break;
            }
          }
          if (expr_node != nullptr && expr_node->kind != "Star" &&
              expr_node->kind != "DotStar" &&
              IsBooleanAstExpression(*expr_node)) {
            bool_mask[i] = 1;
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
        const std::string name =
            k < column_names.size() ? column_names[k] : std::string();
        const ValueType vt =
            k < column_types.size() ? column_types[k] : ValueType::kNull;
        columns->emplace_back(name, vt);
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

// Keep the socket working set on one CPU while SQL workers and background
// storage threads retain the caller's entire allowed CPU set. Changing the
// calling thread's affinity never enlarges that set. SQL executed on the I/O
// thread temporarily restores it so newly spawned query threads can use it.
// Thread pinning is Linux-only; elsewhere platform::CpuSet::CurrentThread()
// is nullopt and both scopes below are no-ops.
struct IoCpuMasks {
  platform::CpuSet available;
  platform::CpuSet io;
  mutable bool widened{false};
};
thread_local const IoCpuMasks* current_io_masks = nullptr;
thread_local std::optional<platform::CpuSet> current_applied_affinity;

bool ApplyThreadAffinityIfChanged(const platform::CpuSet& target) {
  if (current_applied_affinity.has_value() &&
      *current_applied_affinity == target) {
    return true;
  }
  if (!target.ApplyToCurrentThread()) {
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
    const std::optional<platform::CpuSet> available =
        platform::CpuSet::CurrentThread();
    if (!available.has_value() || available->Count() < 2) {
      return;
    }
    masks_.available = *available;
    current_applied_affinity = masks_.available;
    const int cpu = masks_.available.First();
    if (cpu < 0) {
      return;
    }
    masks_.io = platform::CpuSet::Single(cpu);
    if (ApplyThreadAffinityIfChanged(masks_.io)) {
      previous_ = current_io_masks;
      current_io_masks = &masks_;
      cpu_ = cpu;
    }
  }
  ~ScopedIoCpuAffinity() {
    if (cpu_ < 0) {
      return;
    }
    current_io_masks = previous_;
    if (!ApplyThreadAffinityIfChanged(masks_.available)) {
      const int restore_errno = errno;
      LOG(WARN) << "could not restore I/O thread CPU affinity: "
                << ::tinylamb::platform::StrError(restore_errno);
    }
    if (previous_ == nullptr) {
      current_applied_affinity.reset();
    }
  }
  // Restores single-CPU I/O pinning once before blocking in epoll/kqueue when
  // one or more inline SQL statements widened the event-loop thread during the
  // preceding event batch (avoids 2x sched_setaffinity per pipelined message).
  void RestoreIoAffinityIfDeferred() {
    if (cpu_ < 0 || !masks_.widened) {
      return;
    }
    masks_.widened = false;
    if (!ApplyThreadAffinityIfChanged(masks_.io)) {
      const int restore_errno = errno;
      LOG(WARN) << "could not restore I/O thread CPU affinity: "
                << ::tinylamb::platform::StrError(restore_errno);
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

class ScopedSqlCpuAffinity {
 public:
  ScopedSqlCpuAffinity() {
    const IoCpuMasks* masks = current_io_masks;
    if (masks == nullptr || masks->widened) {
      return;
    }
    if (ApplyThreadAffinityIfChanged(masks->available)) {
      masks->widened = true;
    }
  }
  ~ScopedSqlCpuAffinity() = default;
  ScopedSqlCpuAffinity(const ScopedSqlCpuAffinity&) = delete;
  ScopedSqlCpuAffinity& operator=(const ScopedSqlCpuAffinity&) = delete;
  ScopedSqlCpuAffinity(ScopedSqlCpuAffinity&&) = delete;
  ScopedSqlCpuAffinity& operator=(ScopedSqlCpuAffinity&&) = delete;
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
  if (peer.ss_family == AF_INET) {
    const auto* in4 = reinterpret_cast<const sockaddr_in*>(&peer);
    if (inet_ntop(AF_INET, static_cast<const void*>(&in4->sin_addr), buf.data(),
                  buf.size()) != nullptr) {
      return buf.data();
    }
  } else if (peer.ss_family == AF_INET6) {
    const auto* in6 = reinterpret_cast<const sockaddr_in6*>(&peer);
    // Normalize IPv4-mapped IPv6 addresses (::ffff:a.b.c.d) to IPv4 so
    // dual-stack listeners share one throttle bucket per client host.
    std::array<uint8_t, 16> raw{};
    std::memcpy(raw.data(), &in6->sin6_addr, raw.size());
    bool is_v4_mapped = (raw[10] == 0xffU && raw[11] == 0xffU);
    for (size_t i = 0; is_v4_mapped && i < 10; ++i) {
      if (raw[i] != 0U) {
        is_v4_mapped = false;
      }
    }
    if (is_v4_mapped) {
      in_addr v4{};
      std::memcpy(&v4, raw.data() + 12, sizeof(v4));
      if (inet_ntop(AF_INET, static_cast<const void*>(&v4), buf.data(),
                    buf.size()) != nullptr) {
        return buf.data();
      }
    }
    if (inet_ntop(AF_INET6, static_cast<const void*>(&in6->sin6_addr),
                  buf.data(), buf.size()) != nullptr) {
      return buf.data();
    }
  }
  return {};
}

// Listen addresses that keep the unauthenticated server private: complete
// dotted-quad 127.0.0.0/8 literals (abbreviated numeric inet_aton forms are
// rejected), ::1 with or without IPv6 literal brackets, and "localhost". A DNS
// name is never trusted here: it may resolve to a public address. An empty
// address resolves to the wildcard via AI_PASSIVE and must still warn.
bool IsLoopbackListenAddress(std::string_view address) {
  if (address == "localhost") {
    return true;
  }
  // Only a numeric 127.0.0.0/8 literal is loopback. A DNS name such as
  // "127.0.0.1.evil.example" also starts with "127." but getaddrinfo (called
  // without AI_NUMERICHOST) can resolve it to a public address; accepting the
  // prefix would suppress the exposure warning for a publicly reachable
  // listener.
  if (address.starts_with("127.")) {
    size_t pos = 4;  // skip the leading "127."
    for (int octet = 0; octet < 3; ++octet) {
      const size_t begin = pos;
      int value = 0;
      while (pos < address.size() && address[pos] >= '0' &&
             address[pos] <= '9') {
        value = (value * 10) + (address[pos] - '0');
        if (value > 255) {
          break;
        }
        ++pos;
      }
      if (begin == pos || value > 255) {
        return false;
      }
      if (octet == 2) {
        return pos == address.size();
      }
      if (pos == address.size()) {
        // Only a complete dotted-quad literal is trusted. Resolver behavior
        // for abbreviated numeric names can vary and may involve DNS.
        return false;
      }
      if (address[pos] != '.') {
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
  if (!status.GetMessage().empty()) {
    return status.GetMessage();
  }
  return ToString(status);
}

bool IsVersionSelect(std::string_view sql) {
  sql = pgwire::StripLeadingSqlTrivia(sql);
  if (!pgwire::MatchAsciiKeyword(sql, 0, "SELECT")) {
    return false;
  }
  sql = pgwire::StripLeadingSqlTrivia(sql.substr(6));
  if (!pgwire::MatchAsciiKeyword(sql, 0, "VERSION")) {
    return false;
  }
  sql = pgwire::StripLeadingSqlTrivia(sql.substr(7));
  if (!sql.starts_with('(')) {
    return false;
  }
  sql = pgwire::StripLeadingSqlTrivia(sql.substr(1));
  return sql.starts_with(')') &&
         pgwire::StripLeadingSqlTrivia(sql.substr(1)).empty();
}

StatusOr<QueryResult> ExecuteServerSql(
    SqlEngine& engine, TransactionContext& ctx, std::string_view sql,
    const std::vector<Value>* bound_params = nullptr) {
  if (bound_params != nullptr && !bound_params->empty()) {
    if (const std::optional<std::string> rewritten =
            RewritePgCatalogQueries(sql);
        rewritten.has_value()) {
      return engine.ExecuteParameterized(ctx, *rewritten, *bound_params);
    }
    return engine.ExecuteParameterized(ctx, sql, *bound_params);
  }
  if (IsVersionSelect(sql)) {
    // PostgreSQL clients use this probe in addition to Startup ParameterStatus.
    const std::string query = "SELECT 'PostgreSQL " +
                              std::string(kPgServerVersion) +
                              " (TinyLamb)' AS version";
    return engine.Execute(ctx, query);
  }
  if (const std::optional<std::string> rewritten = RewritePgCatalogQueries(sql);
      rewritten.has_value()) {
    return engine.Execute(ctx, *rewritten);
  }
  return engine.Execute(ctx, sql);
}

std::string ExpandParameterizedMetadataSql(
    std::string_view sql, const std::vector<Value>* bound_params) {
  if (bound_params == nullptr || bound_params->empty()) {
    return std::string(sql);
  }
  const StatusOr<ParameterizedTemplatePlan> expanded =
      ExpandDollarParameters(sql, *bound_params);
  if (expanded.HasValue() && !expanded.Value().expanded_sql.empty()) {
    return expanded.Value().expanded_sql;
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
         (std::isalnum(static_cast<unsigned char>(sql[end])) != 0 ||
          sql[end] == '_')) {
    ++end;
  }
  return sql.substr(0, end == 0 ? 1U : end);
}

std::string UppercaseCommand(std::string_view sql) {
  const std::string_view span = LeadingKeywordSpan(sql);
  std::string command(span);
  for (char& c : command) {
    c = AsciiToUpper(c);
  }
  return command;
}

// COPY FROM mutates a user table and must be mirrored by the open-DDL gate;
// COPY TO is a read and does not participate in the table-image race. Find
// the direction keyword at top-level so FROM inside a query, literal, comment,
// or quoted identifier does not make COPY TO look like a write.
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
  size_t depth = 0;
  while (pos < sql.size()) {
    static_cast<void>(pgwire::SkipSqlTrivia(sql, &pos));
    if (pos >= sql.size()) {
      break;
    }
    const char c = sql[pos];
    if (c == '\'' || c == '"' || c == '`') {
      static_cast<void>(
          pgwire::SkipSqlQuoted(sql, &pos, /*allow_triple=*/true));
      continue;
    }
    if (c == '$' && pgwire::TrySkipDollarQuotedString(sql, &pos)) {
      continue;
    }
    if (c == '(') {
      ++depth;
      ++pos;
      continue;
    }
    if (c == ')') {
      if (depth > 0) {
        --depth;
      }
      ++pos;
      continue;
    }
    if (depth == 0 && pgwire::IsSqlWordStart(c)) {
      const size_t begin = pos++;
      while (pos < sql.size() && pgwire::IsSqlWordCont(sql[pos])) {
        ++pos;
      }
      const std::string_view word = sql.substr(begin, pos - begin);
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

// PostgreSQL starts a transaction with "BEGIN" or "START TRANSACTION" only:
// a bare "START" (or "START foo") is a syntax error. UppercaseCommand looks
// at the first word alone, so inspect the next word for the START spelling.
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
  const size_t after = static_cast<size_t>(kw.data() - rest.data()) + kw.size();
  return UppercaseCommand(rest.substr(after)) == "TRANSACTION";
}

enum class TransactionAccessMode : uint8_t {
  kDefault,
  kReadOnly,
  kReadWrite,
};

std::vector<std::string> TokenizeSqlWords(std::string_view sql) {
  std::vector<std::string> words;
  size_t pos = 0;
  while (pos < sql.size()) {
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
          if (pos + 1 < sql.size() && sql[pos + 1] == '\'') {
            lit.push_back('\'');
            pos += 2;
            continue;
          }
          ++pos;
          break;
        }
        lit.push_back(AsciiToUpper(sql[pos]));
        ++pos;
      }
      words.push_back(std::move(lit));
      continue;
    }
    if (std::isalnum(static_cast<unsigned char>(c)) != 0 || c == '_') {
      const size_t begin = pos;
      while (pos < sql.size() &&
             (std::isalnum(static_cast<unsigned char>(sql[pos])) != 0 ||
              sql[pos] == '_')) {
        ++pos;
      }
      words.push_back(AsciiToUpper(sql.substr(begin, pos - begin)));
      continue;
    }
    words.emplace_back(1, c);
    ++pos;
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
  if (require_at_least_one && start_idx >= words.size()) {
    out.ok = false;
    return out;
  }
  size_t i = start_idx;
  while (i < words.size()) {
    if (words[i] == "READ") {
      if (i + 1 >= words.size()) {
        out.ok = false;
        return out;
      }
      if (words[i + 1] == "ONLY") {
        out.mode = TransactionAccessMode::kReadOnly;
        i += 2;
      } else if (words[i + 1] == "WRITE") {
        out.mode = TransactionAccessMode::kReadWrite;
        i += 2;
      } else {
        out.ok = false;
        return out;
      }
    } else if (words[i] == "ISOLATION") {
      if (i + 2 >= words.size() || words[i + 1] != "LEVEL") {
        out.ok = false;
        return out;
      }
      if (words[i + 2] == "SERIALIZABLE") {
        out.unsupported = true;
        if (out.unsupported_reason.empty()) {
          out.unsupported_reason =
              "ISOLATION LEVEL SERIALIZABLE is not supported (only REPEATABLE "
              "READ snapshot isolation is supported)";
        }
        i += 3;
      } else if (i + 3 < words.size() && words[i + 2] == "REPEATABLE" &&
                 words[i + 3] == "READ") {
        // Tinylamb's MVCC transactions implement Repeatable Read (snapshot
        // isolation).
        i += 4;
      } else if (i + 3 < words.size() && words[i + 2] == "READ" &&
                 (words[i + 3] == "COMMITTED" ||
                  words[i + 3] == "UNCOMMITTED")) {
        out.unsupported = true;
        if (out.unsupported_reason.empty()) {
          out.unsupported_reason =
              "ISOLATION LEVEL READ " + words[i + 3] +
              " is not supported (only REPEATABLE READ snapshot isolation is "
              "supported)";
        }
        i += 4;
      } else {
        out.ok = false;
        return out;
      }
    } else if (words[i] == "DEFERRABLE") {
      out.unsupported = true;
      if (out.unsupported_reason.empty()) {
        out.unsupported_reason = "DEFERRABLE transaction mode is not supported";
      }
      ++i;
    } else if (words[i] == "NOT") {
      if (i + 1 >= words.size() || words[i + 1] != "DEFERRABLE") {
        out.ok = false;
        return out;
      }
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
  return ParseTransactionModeKeywords(words, start,
                                      /*require_at_least_one=*/false);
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
  bool is_local = false;
  if (words[idx] == "SESSION") {
    ++idx;
  } else if (words[idx] == "LOCAL") {
    is_local = true;
    ++idx;
  }
  if (idx < words.size() && words[idx] == "DEFAULT_TRANSACTION_READ_ONLY") {
    ++idx;
    if (idx < words.size() && words[idx] == "TO") {
      ++idx;
    }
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
  struct TagSpec {
    StatementType type;
    std::string_view prefix;
    bool append_count;
  };
  static constexpr auto kTags = std::to_array<TagSpec>({
      {.type = StatementType::kCreateTable,
       .prefix = "CREATE TABLE",
       .append_count = false},
      {.type = StatementType::kCreateIndex,
       .prefix = "CREATE INDEX",
       .append_count = false},
      {.type = StatementType::kDropIndex,
       .prefix = "DROP INDEX",
       .append_count = false},
      {.type = StatementType::kDropTable,
       .prefix = "DROP TABLE",
       .append_count = false},
      {.type = StatementType::kAlterTable,
       .prefix = "ALTER TABLE",
       .append_count = false},
      {.type = StatementType::kSelect,
       .prefix = "SELECT ",
       .append_count = true},
      {.type = StatementType::kInsert,
       .prefix = "INSERT 0 ",
       .append_count = true},
      {.type = StatementType::kUpdate,
       .prefix = "UPDATE ",
       .append_count = true},
      {.type = StatementType::kDelete,
       .prefix = "DELETE ",
       .append_count = true},
      {.type = StatementType::kMerge, .prefix = "MERGE ", .append_count = true},
      {.type = StatementType::kAnalyze,
       .prefix = "ANALYZE",
       .append_count = false},
      {.type = StatementType::kCreateMaterializedView,
       .prefix = "CREATE MATERIALIZED VIEW",
       .append_count = false},
      {.type = StatementType::kDropMaterializedView,
       .prefix = "DROP MATERIALIZED VIEW",
       .append_count = false},
      {.type = StatementType::kCreateView,
       .prefix = "CREATE VIEW",
       .append_count = false},
      {.type = StatementType::kDropView,
       .prefix = "DROP VIEW",
       .append_count = false},
      {.type = StatementType::kCreateFunction,
       .prefix = "CREATE FUNCTION",
       .append_count = false},
      {.type = StatementType::kCreateConstant,
       .prefix = "CREATE CONSTANT",
       .append_count = false},
  });
  for (const auto& entry : kTags) {
    if (entry.type == type) {
      return entry.append_count
                 ? std::string(entry.prefix) + std::to_string(affected_rows)
                 : std::string(entry.prefix);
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
class ScopedUdfSessionScope {
 public:
  explicit ScopedUdfSessionScope(uint64_t session_id)
      : previous_(UdfSessionScope()) {
    SetUdfSessionScope(session_id);
  }
  ~ScopedUdfSessionScope() { SetUdfSessionScope(previous_); }
  ScopedUdfSessionScope(const ScopedUdfSessionScope&) = delete;
  ScopedUdfSessionScope& operator=(const ScopedUdfSessionScope&) = delete;
  ScopedUdfSessionScope(ScopedUdfSessionScope&&) = delete;
  ScopedUdfSessionScope& operator=(ScopedUdfSessionScope&&) = delete;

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

// NOLINTNEXTLINE(clang-analyzer-optin.performance.Padding) field order is
// logical, not size-packed
class PostgresServer::
    Impl {  // NOLINT(clang-analyzer-optin.performance.Padding)
 public:
  Impl(std::string database_path, PostgresServerOptions options)
      : database_path_(cli::NormalizeDatabasePrefix(std::move(database_path))),
        options_(std::move(options)) {
    if (options_.max_connections >
        std::numeric_limits<size_t>::max() / kClientTxBufferFloorBytes) {
      startup_error_ = "max_connections exceeds the server buffer limit";
      read_worker_count_ = 0;
      return;
    }
    if (options_.read_worker_threads.has_value()) {
      read_worker_count_ =
          std::min(*options_.read_worker_threads, kMaxReadWorkers);
      if (*options_.read_worker_threads > kMaxReadWorkers) {
        LOG(WARN) << "read_worker_threads " << *options_.read_worker_threads
                  << " exceeds the server cap of " << kMaxReadWorkers
                  << "; using " << kMaxReadWorkers;
      }
    } else {
      read_worker_count_ = std::clamp<size_t>(
          ParallelWorkerCount(kMaxReadWorkers), size_t{1}, kMaxReadWorkers);
    }
    const size_t floor = options_.max_connections * kClientTxBufferFloorBytes;
    if (!ProcessMemoryBudget::Global().TryAddServerBufferFloorBytes(floor)) {
      startup_error_ = "combined server buffer floor exceeds the byte limit";
      read_worker_count_ = 0;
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
      AbortOpenTransaction(client);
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
    stopping_.store(false, std::memory_order_release);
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
    if (const int lookup = getaddrinfo(options_.listen_address.c_str(),
                                       port.c_str(), &hints, &addresses);
        lookup != 0) {
      *error = std::string("getaddrinfo: ") + gai_strerror(lookup);
      return false;
    }
    std::string effective_cert = options_.tls_cert_path;
    std::string effective_key = options_.tls_key_path;
    auto fill_env = [](const char* name, std::string* dst) {
      if (dst->empty()) {
        if (const char* v = ::tinylamb::platform::GetEnv(name);
            v != nullptr && v[0] != '\0') {
          *dst = v;
        }
      }
    };
    fill_env("TINYLAMB_SSL_CERT_FILE", &effective_cert);
    fill_env("TINYLAMB_SSL_KEY_FILE", &effective_key);
    {
      ScopeExit free_addrs([&]() { freeaddrinfo(addresses); });
      if (effective_cert.empty() != effective_key.empty()) {
        *error =
            "both tls_cert_path and tls_key_path must be specified for TLS";
        return false;
      }
      const bool has_tls = !effective_cert.empty();
      const bool is_loopback = IsLoopbackListenAddress(options_.listen_address);
      const auto check_remote_guard = [&](bool configured, bool allowed,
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
      if (!check_remote_guard(
              !options_.password.empty(), options_.allow_unauthenticated_remote,
              "refusing to listen on non-loopback address without "
              "authentication (set TINYLAMB_SERVER_PASSWORD or pass "
              "--allow-unauthenticated-remote)",
              "tinylamb is listening beyond loopback without authentication "
              "(--allow-unauthenticated-remote); every connecting user is "
              "trusted.") ||
          !check_remote_guard(
              has_tls, options_.allow_insecure_remote,
              "refusing to listen on non-loopback address without TLS "
              "(set TINYLAMB_SSL_CERT_FILE / TINYLAMB_SSL_KEY_FILE or pass "
              "--allow-insecure-remote)",
              "tinylamb is listening beyond loopback without TLS "
              "(--allow-insecure-remote); wire traffic is unencrypted.")) {
        return false;
      }
      if (has_tls && !InitSslContext(effective_cert, effective_key, error)) {
        return false;
      }
      for (addrinfo* address = addresses; address != nullptr;
           address = address->ai_next) {
        const platform::SocketFd candidate = platform::OpenSocket(
            address->ai_family, address->ai_socktype, address->ai_protocol,
            {.nonblocking = true, .close_on_exec = true});
        if (!platform::IsValidSocketFd(candidate)) {
          continue;
        }
        if (platform::SetSocketOptInt(candidate, SOL_SOCKET, SO_REUSEADDR, 1) !=
            0) {
          LOG(WARN) << ErrnoMessage("setsockopt(SO_REUSEADDR)");
        }
        if (bind(candidate, address->ai_addr, address->ai_addrlen) == 0 &&
            listen(candidate, options_.backlog) == 0) {
          listener_fd_ = candidate;
          break;
        }
        platform::CloseSocket(candidate);
      }
    }
    if (!platform::IsValidSocketFd(listener_fd_)) {
      *error = ErrnoMessage("could not bind PostgreSQL listener");
      return false;
    }
    ScopeExit listener_cleanup([&]() {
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
    if (database_ == nullptr) {
      RecoveryManager::SetTornTailTruncationAllowed(options_.force_recovery);
      StatusOr<std::unique_ptr<Database>> created =
          Database::Create(database_path_, 1, true);
      if (!created.HasValue()) {
        *error = "failed to open database " + database_path_ + ": " +
                 ToString(created.GetStatus());
        return false;
      }
      database_ = created.MoveValue();
      metrics_enabled_ =
          ::tinylamb::platform::EnvTruthy("TINYLAMB_SERVER_METRICS");
      database_->SetTransactionMetricsEnabled(metrics_enabled_);
      if (read_worker_count_ >= 2) {
        database_->SetDeadlockPolicy(Database::DeadlockPolicy::kDeadlockDetect);
        if (options_.write_intent_wait_limit.has_value()) {
          database_->SetWriteIntentWaitLimit(*options_.write_intent_wait_limit);
        }
        database_->SetMaxConcurrentIntentWaiters(
            std::max<size_t>(1, read_worker_count_ - 2));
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
      const int64_t half_auth_ms =
          std::max<int64_t>(10, options_.authentication_timeout.count() / 2);
      if (half_auth_ms < poll_wait_ms) {
        poll_wait_ms = static_cast<int>(half_auth_ms);
      }
    }
    auto run_socket_io = [&](auto&& fn) -> bool {
      try {
        return fn();
      } catch (const std::bad_alloc&) {
        return false;
      }
    };
    while (!stopping_.load(std::memory_order_acquire)) {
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
        if (fd == waker_.ReadFd()) {
          continue;
        }
        const auto client_it = clients_.find(fd);
        if (client_it == clients_.end()) {
          continue;
        }
        bool alive = true;
        if (client_it->second.tls_handshake_in_progress) {
          if ((flags & (platform::kPollReadable | platform::kPollWritable |
                        platform::kPollPeerClosed)) != 0U) {
            if (!TryAdvanceTlsHandshake(client_it->second)) {
              alive = false;
            } else if (client_it->second.tls_handshake_in_progress) {
              UpdateClientInterest(client_it->second);
            } else {
              alive = run_socket_io([&] { return ReadClient(fd); });
            }
          }
        } else {
          const bool tls_read_on_write = client_it->second.tls_read_wants_write;
          const bool tls_write_on_read = client_it->second.tls_write_wants_read;
          if ((flags & platform::kPollReadable) != 0U ||
              ((flags & platform::kPollPeerClosed) != 0U &&
               !client_it->second.read_query_in_flight) ||
              ((flags & platform::kPollWritable) != 0U && tls_read_on_write)) {
            alive = run_socket_io([&] { return ReadClient(fd); });
          }
          if (alive && clients_.contains(fd) &&
              ((flags & platform::kPollWritable) != 0U ||
               ((flags & platform::kPollReadable) != 0U &&
                tls_write_on_read))) {
            alive = run_socket_io([&] { return WriteClient(fd); });
          }
        }
        if ((flags & platform::kPollError) != 0U) {
          alive = false;
        }
        if ((flags & platform::kPollHangup) != 0U) {
          if (alive && clients_.contains(fd)) {
            static_cast<void>(run_socket_io([&] { return WriteClient(fd); }));
          }
          alive = false;
        }
        if (!alive) {
          CloseClient(fd);
        }
      }
      SweepIdleClients();
      if (listener_shed_due_to_fd_pressure_) {
        const auto now = std::chrono::steady_clock::now();
        if (now >= listener_retry_at) {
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
    // std::cerr is unit-buffered: each `<<` may flush independently, so a
    // 50-segment line would be dozens of write syscalls interleaving with
    // other threads' logs. Build the record first and emit one write.
    std::ostringstream line;
    line << "TINYLAMB_METRICS {\"time_ns\":"
         << std::chrono::duration_cast<std::chrono::nanoseconds>(
                now.time_since_epoch())
                .count()
         << ",\"fixed_size_wal\":"
         << (database_->FixedSizeWal() ? "true" : "false")
         << ",\"io_cpu\":" << io_cpu_
         << ",\"tasks\":" << executed_tasks_.load(std::memory_order_relaxed)
         << ",\"queue_ns\":" << queue_ns_.load(std::memory_order_relaxed)
         << ",\"execution_ns\":"
         << execution_ns_.load(std::memory_order_relaxed)
         << ",\"completion_ns\":"
         << completion_ns_.load(std::memory_order_relaxed)
         << ",\"direct_replies\":"
         << direct_reply_count_.load(std::memory_order_relaxed)
         << ",\"durability_commands\":"
         << durability_commands_.load(std::memory_order_relaxed)
         << ",\"durability_wait_ns\":"
         << durability_wait_ns_.load(std::memory_order_relaxed)
         << ",\"durability_batches\":"
         << durability_batches_.load(std::memory_order_relaxed)
         << ",\"commit_driven_wal_sync\":"
         << (deferred_commits_enabled_.load(std::memory_order_relaxed)
                 ? "true"
                 : "false")
         << ",\"pending_tasks\":"
         << pending_worker_tasks_.load(std::memory_order_relaxed)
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
      stopping_.store(true, std::memory_order_release);
    }
    waker_.Wake();
  }

  void RequestStopFromSignal() noexcept {
    // Must remain async-signal-safe (invoked from SIGINT/SIGTERM handler):
    // only an atomic store and non-blocking waker write, no mutex lock.
    stopping_.store(true, std::memory_order_release);
    waker_.Wake();
  }

  uint16_t BoundPort() const { return bound_port_; }
  size_t ReadWorkerCount() const { return read_worker_count_; }
  uint64_t CachedLiteralReplyCount() const {
    return cached_literal_reply_count_.load(std::memory_order_relaxed);
  }
  uint64_t DirectReplyCount() const {
    return direct_reply_count_.load(std::memory_order_relaxed);
  }
  size_t PeakConcurrentReadQueries() const {
    return peak_concurrent_reads_.load(std::memory_order_acquire);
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

  // Epoll owns socket lifetime. A completed worker may borrow it for one
  // nonblocking send; close and send share this lock so an old completion
  // can never write to a recycled descriptor belonging to another client.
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
    void Cancel() {
      cancel_in_flight.store(true, std::memory_order_release);
      std::scoped_lock lock(mutex);
      if (active_txn != nullptr) {
        active_txn->Cancel();
      }
    }
    void CancelAndSendFatal(std::string_view fatal) {
      cancel_in_flight.store(true, std::memory_order_release);
      std::scoped_lock lock(mutex);
      if (active_txn != nullptr) {
        active_txn->Cancel();
      }
      if (!tls_enabled.load(std::memory_order_acquire) &&
          platform::IsValidSocketFd(fd) && !fatal.empty()) {
        (void)platform::SendNoSignal(fd, fatal.data(), fatal.size(),
                                     MSG_DONTWAIT);
      }
    }
    void MarkTlsEnabled() noexcept {
      tls_enabled.store(true, std::memory_order_release);
    }
    [[nodiscard]] bool IsCancelled() const noexcept {
      return cancel_in_flight.load(std::memory_order_acquire);
    }
    void SetActiveTransaction(Transaction* txn) {
      std::scoped_lock lock(mutex);
      active_txn = txn;
      if (txn != nullptr && cancel_in_flight.load(std::memory_order_acquire)) {
        txn->Cancel();
      }
    }
    ssize_t Send(std::string_view response, int* failure,
                 const std::atomic<bool>* stopping = nullptr) {
      if (tls_enabled.load(std::memory_order_acquire)) {
        *failure = EAGAIN;
        return -1;
      }
      std::scoped_lock lock(mutex);
      if (closed ||
          (stopping != nullptr && stopping->load(std::memory_order_acquire))) {
        *failure = EAGAIN;
        return -1;
      }
      if (cancel_in_flight.load(std::memory_order_acquire)) {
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

  struct ScopedActiveTransaction {
    ScopedActiveTransaction(ReplySocket* socket, Transaction* txn)
        : socket_(socket) {
      if (socket_ != nullptr) {
        socket_->SetActiveTransaction(txn);
      }
    }
    ScopedActiveTransaction(const ScopedActiveTransaction&) = delete;
    ScopedActiveTransaction& operator=(const ScopedActiveTransaction&) = delete;
    ScopedActiveTransaction(ScopedActiveTransaction&&) = delete;
    ScopedActiveTransaction& operator=(ScopedActiveTransaction&&) = delete;
    ~ScopedActiveTransaction() { Reset(); }
    void Reset() {
      if (socket_ != nullptr) {
        socket_->SetActiveTransaction(nullptr);
        socket_ = nullptr;
      }
    }
    ReplySocket* socket_{nullptr};
  };

  struct ActiveSelectStream {
    ActiveSelectStream() = default;
    ActiveSelectStream(const ActiveSelectStream&) = delete;
    ActiveSelectStream& operator=(const ActiveSelectStream&) = delete;
    ActiveSelectStream(ActiveSelectStream&&) = delete;
    ActiveSelectStream& operator=(ActiveSelectStream&&) = delete;
    struct SuspendedPortalChunk {
      DataChunk chunk;
      size_t reserved_bytes{0};
    };

    void ReleaseSuspendedBytes(size_t bytes) noexcept {
      if (bytes == 0) {
        return;
      }
      buffered_charge.Release(bytes);
      if (client_suspended_bytes != nullptr) {
        size_t cur = client_suspended_bytes->load(std::memory_order_acquire);
        while (!client_suspended_bytes->compare_exchange_weak(
            cur, cur >= bytes ? cur - bytes : 0, std::memory_order_release,
            std::memory_order_acquire)) {
        }
      }
    }

    void ReleaseAllSuspendedBytes() noexcept {
      size_t total = active_chunk_reserved_bytes;
      active_chunk_reserved_bytes = 0;
      for (const SuspendedPortalChunk& entry : buffered_chunks) {
        total += entry.reserved_bytes;
      }
      buffered_chunks.clear();
      ReleaseSuspendedBytes(total);
      buffered_charge.ReleaseAll();
    }

    ~ActiveSelectStream() {
      ReleaseAllSuspendedBytes();
      result.reset();
      auto abort_if_open =
          [](std::unique_ptr<TransactionContext>& txn) noexcept {
            if (!txn || txn->IsFinished()) {
              return;
            }
            try {
              const Status status = txn->Abort();
              if (status != Status::kSuccess) {
                LOG(WARN) << "transaction rollback failed: "
                          << StatusMessage(status) << " during stream teardown";
              }
            } catch (...) {
              LOG(WARN) << "transaction rollback threw during stream teardown";
            }
          };
      abort_if_open(owned_txn);
      abort_if_open(implicit_txn);
    }
    // Declared BEFORE `result` so C++ reverse member destruction destroys
    // `result` (and its executor) before any owned `TransactionContext`.
    std::unique_ptr<TransactionContext> owned_txn;
    std::unique_ptr<TransactionContext> implicit_txn;
    std::unique_ptr<QueryResult> result;
    std::deque<SuspendedPortalChunk> buffered_chunks;
    ProcessMemoryCharge buffered_charge{MemoryPoolKind::kTx};
    std::shared_ptr<std::atomic<size_t>> client_suspended_bytes;
    size_t active_chunk_reserved_bytes{0};
    bool buffered_complete{false};
    Status buffered_error{Status::kSuccess};
    DataChunk chunk;
    size_t chunk_row_offset{0};
    size_t chunk_row_count{0};
    std::vector<std::string> column_names;
    std::vector<ValueType> column_types;
    std::vector<Column> columns;
    std::vector<uint32_t> select_param_oids;
    std::vector<pgwire::ColumnDescription> column_descriptions;
    std::vector<uint16_t> result_formats;
    size_t row_count{0};
    bool header_sent{false};
    bool emit_row_description{true};
    bool emit_ready_for_query_on_finish{true};
    // Set when the wire chunk for the final (exhausted) result has been
    // queued: PumpActiveStream skips the pull and runs the continuation, so
    // the stream object can also serve as the per-turn re-arm marker for
    // multi-statement messages.
    bool eof_sent{false};
    bool in_client_txn{false};
    bool in_statement_block{false};
    // P693: statement vector shared immutably between the installing
    // message and every stream continuation. Copying it per (re)install
    // made a multi-statement message with streamed results re-allocate
    // the whole text block for every continuation hop.
    std::shared_ptr<const std::vector<pgwire::SqlStatement>> statements;
    size_t next_statement_idx{0};
    lsn_t reply_durability_target{0};
    bool permit_deferred_commit{false};
    // P4601: a single indivisible row can overshoot the chunk budget; when
    // such a chunk (or its EOF tail) no longer fits the queued-output cap,
    // PumpActiveStream parks it here and retries on the next writability
    // turn instead of letting Queue() drop it and close silently.
    std::string pending_wire;
    bool pending_eof{false};
  };

  // Hash for the exact-SQL reply caches. Transparent so a lookup by
  // string_view (the SQL text of an incoming packet) never allocates.
  struct SqlTextHash {
    using is_transparent = void;
    size_t operator()(std::string_view text) const noexcept {
      return std::hash<std::string_view>{}(text);
    }
  };

  struct Client {
    // PostgreSQL v3 Extended Query Protocol per-session state.
    struct PreparedStatementState {
      std::string query;
      std::vector<uint32_t> param_types;
      std::optional<std::vector<ValueType>> result_column_types;
    };
    struct PortalState {
      std::string statement_name;
      std::string query;
      std::vector<Value> bound_params;
      bool has_bound_params{false};
      std::vector<uint16_t> result_formats;
      std::optional<std::vector<ValueType>> result_column_types;
      std::vector<uint32_t> select_param_oids;
      bool source_has_params{false};
      bool described{false};
      bool is_select{false};
      bool completed{false};
      bool completed_empty_query{false};
      bool cancelled{false};
      std::string completed_tag;
      std::unique_ptr<ActiveSelectStream> stream;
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
    size_t output_offset{0};
    std::unique_ptr<TransactionContext> transaction;
    std::unique_ptr<PreparedPlanSessionCache> plan_cache;
    // The socket owner retains one empty worker shell between requests.
    // Its transaction/cache have already moved back before it is recycled.
    std::unique_ptr<Client> worker_shell;
    std::chrono::steady_clock::time_point connected_at{
        std::chrono::steady_clock::now()};
    std::chrono::steady_clock::time_point last_activity{
        std::chrono::steady_clock::now()};
    lsn_t reply_durability_target{0};
    std::unique_ptr<ActiveSelectStream> active_stream;
    std::shared_ptr<std::atomic<size_t>> suspended_portal_bytes{
        std::make_shared<std::atomic<size_t>>(0)};
    size_t literal_constant_reply_bytes{0};
    // Implicit transaction spanning an Extended Query pipeline (between the
    // first Execute without BEGIN and the next Sync). Rolled back on error and
    // committed on Sync (PostgreSQL §54.2.4 Pipelining).
    std::unique_ptr<TransactionContext> extended_implicit_txn;
    std::shared_ptr<ReplySocket> reply_socket{};
    std::string input;
    std::string output;
    std::string user;
    std::string database;
    std::string peer_addr;
    std::string application_name;
    // Cached wire frames for exact-SQL literal queries. The cache belongs to
    // the connection that produced it: a literal reply can embed session
    // state (a session constant's value), so it must never be handed to
    // another connection. The process-wide byte budget in Impl keeps the
    // per-connection caches from multiplying the resident memory.
    std::unordered_map<std::string, std::string, SqlTextHash, std::equal_to<>>
        literal_constant_replies;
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

    uint32_t registered_events{platform::kPollReadable |
                               platform::kPollPeerClosed};
    AuthStage auth_stage{AuthStage::kNone};
    std::unique_ptr<pgwire::ScramSha256Session> scram_session;
#ifdef TINYLAMB_HAS_OPENSSL
    std::unique_ptr<SSL, SslDeleter> ssl;
#endif
    bool tls_upgrade_pending{false};
    bool tls_handshake_in_progress{false};
    bool tls_active{false};
    bool tls_want_read{false};
    bool tls_want_write{false};
    bool tls_read_wants_write{false};
    bool tls_write_wants_read{false};
    bool startup_complete{false};
    bool close_after_write{false};
    bool cancel_requested{false};
    // True once this session's open block executed a catalog DDL statement.
    bool open_block_has_ddl{false};
    // A FIN does not discard complete messages buffered behind a worker.
    bool peer_eof_seen{false};
    char transaction_status{'I'};
    bool session_default_read_only{false};
    bool transaction_read_only{false};
    bool transaction_has_snapshot{false};
    bool read_query_in_flight{false};
    // CREATE VIEW / CREATE FUNCTION register into thread-local frontend
    // registries on the event-loop thread; a read query offloaded to a
    // worker would not see those session objects. Once a session created
    // one, every later query stays on the loop thread.
    bool session_has_temp_objects{false};
    size_t external_queued_output_bytes{0};
    bool output_overflow = false;
    bool fatal_error_queued = false;
    bool permit_deferred_commit{false};
    bool committed_in_flight{false};
    bool extended_implicit_has_ddl{false};
    // Set after an error in an Extended Query message; subsequent P/B/D/E/C
    // messages are ignored until Sync ('S') clears it.
    bool extended_query_failed{false};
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
  };

  struct ReadTask {
    TaskKind kind{TaskKind::kSimpleRead};
    platform::SocketFd client_fd{platform::kInvalidSocketFd};
    uint64_t client_id{};
    std::vector<pgwire::SqlStatement> statements;
    std::vector<ExtendedFrame> extended_frames;
    std::unique_ptr<Client> session;
    std::unique_ptr<ActiveSelectStream> pump_stream;
    decltype(Client::portals) pump_portals;
    std::unique_ptr<TransactionContext> pump_client_txn;
    std::unique_ptr<TransactionContext> pump_extended_implicit_txn;
    std::unique_ptr<PreparedPlanSessionCache> plan_cache{};
    std::chrono::steady_clock::time_point enqueued_at{
        std::chrono::steady_clock::now()};
    bool counts_as_read_query{false};
    bool potential_commit{false};
    std::shared_ptr<ReplySocket> reply_socket{};
    std::shared_ptr<ReplySocket> cancel_socket{};
  };

  struct ReadCompletion {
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
    lsn_t reply_durability_target{0};
    std::unique_ptr<ActiveSelectStream> active_stream;
    decltype(Client::portals) pump_portals;
    std::unique_ptr<TransactionContext> stream_durability_client_txn{};
    std::unique_ptr<TransactionContext> pump_client_txn{};
    std::unique_ptr<TransactionContext> pump_extended_implicit_txn{};
    bool pump_eof{false};
    Status pump_status{Status::kSuccess};
    bool pump_durability_failed{false};
    // Stream durability wait offloaded from PumpActiveStream / Sync / COMMIT so
    // the event loop never blocks on WaitForCommitDurable. Connection state
    // stays owned by the event loop (session remains null);
    // DurabilityWorkerLoop waits for stream_durability_target and records
    // stream_durability_status.
    bool stream_durability_wait{false};
    lsn_t stream_durability_target{0};
    Status stream_durability_status{Status::kSuccess};
    bool stream_durability_in_client_txn{false};
    bool stream_durability_emit_rfq{true};
    bool stream_durability_read_only_error{false};
    bool stream_durability_abort_open_txn_on_fail{false};
    bool stream_durability_prior_failed{false};
    bool stream_durability_suspend_portal{false};
    std::string stream_durability_portal_name{};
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
    // A previous EMFILE shed removed the listener from epoll; try to restore
    // the reserve descriptor (and the epoll registration) before accepting.
    if (listener_shed_due_to_fd_pressure_) {
      reserve_fd_ = platform::OpenFile("/dev/null", {});
      if (reserve_fd_ >= 0) {
        std::string error;
        if (AddPollFd(listener_fd_, platform::kPollReadable, &error)) {
          listener_shed_due_to_fd_pressure_ = false;
        } else {
          LOG(WARN) << error;
          platform::CloseFile(reserve_fd_);
          reserve_fd_ = -1;
          return;
        }
      } else {
        return;
      }
    }
#endif
    while (true) {
      const platform::SocketFd fd = platform::AcceptSocket(
          listener_fd_, {.nonblocking = true, .close_on_exec = true});
      if (!platform::IsValidSocketFd(fd)) {
#ifdef TINYLAMB_OS_POSIX
        if ((errno == EMFILE || errno == ENFILE) && reserve_fd_ >= 0) {
          // Descriptor exhaustion: the level-triggered listener stays
          // readable and would spin forever. Consume (and shed) one pending
          // connection via the reserved descriptor, then restore it.
          const std::string reason = ErrnoMessage("accept");
          platform::CloseFile(reserve_fd_);
          reserve_fd_ = -1;
          const platform::SocketFd shed = platform::AcceptSocket(
              listener_fd_, {.nonblocking = true, .close_on_exec = true});
          if (platform::IsValidSocketFd(shed)) {
            RefuseAndClose(shed, "too many connections", "53300");
          }
          ++fd_pressure_sheds_since_warn_;
          // During a sustained descriptor outage this fires on every
          // readable listener event; throttle it like the other failure
          // warnings and report the shed count so the outage duration is
          // still reconstructable from the log.
          const auto warn_now = std::chrono::steady_clock::now();
          if (warn_now - last_fd_pressure_warn_ >= std::chrono::seconds(60)) {
            last_fd_pressure_warn_ = warn_now;
            LOG(WARN) << "descriptor limit hit (" << reason
                      << "); shed one pending connection ("
                      << fd_pressure_sheds_since_warn_
                      << " sheds since previous notice)";
            fd_pressure_sheds_since_warn_ = 0;
          }
          reserve_fd_ = platform::OpenFile("/dev/null", {});
          if (reserve_fd_ < 0) {
            // Without a reserve descriptor the next EMFILE accept would spin
            // the level-triggered loop. Shed the listener from epoll until a
            // timed event-loop retry restores the reserve. The retry must
            // not depend on readability of the now-unregistered listener.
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
      // Disable Nagle so small responses are not delayed waiting for ACKs.
      if (platform::SetSocketOptInt(fd, IPPROTO_TCP, TCP_NODELAY, 1) != 0) {
        LOG(WARN) << ErrnoMessage("setsockopt(TCP_NODELAY)");
      }
      if (clients_.size() >= options_.max_connections) {
        RefuseAndClose(fd, "too many connections", "53300");
        continue;
      }
      // Register the client before adding the fd to epoll: if the map insert
      // throws, the fd is still ours to close; registered the other way
      // around, an epoll-enrolled fd with no client entry would be ignored
      // by the event loop until shutdown.
      std::optional<uint32_t> secret;
      for (int attempt = 0; attempt < 16; ++attempt) {
        const std::optional<uint32_t> candidate = NextSecret();
        if (!candidate.has_value()) {
          break;
        }
        if (!secret_to_fd_.contains(*candidate)) {
          secret = candidate;
          break;
        }
      }
      if (!secret.has_value()) {
        LOG(WARN) << "failed to generate cancel key secret from OS CSPRNG";
        RefuseAndClose(fd, "entropy source unavailable", "53000");
        continue;
      }
      try {
        auto [it, inserted] =
            clients_.try_emplace(fd, fd, next_client_id_++, *secret);
        if (inserted) {
          it->second.peer_addr = PeerIpKey(fd);
          secret_to_fd_[*secret] = fd;
        }
      } catch (const std::exception& error) {
        // bad_alloc from the node allocation or the Client ctor's
        // plan-cache/ReplySocket members: the promise above only holds
        // because the fd is closed right here; letting the exception
        // escape would terminate the process through Run().
        LOG(WARN) << "failed to register connection: " << error.what();
        platform::CloseSocket(fd);
        continue;
      }
      std::string error;
      if (!AddPollFd(fd, platform::kPollReadable | platform::kPollPeerClosed,
                     &error)) {
        LOG(WARN) << error;
        CloseClient(fd);
        continue;
      }
    }
  }

  static void SendBestEffortFatal(platform::SocketFd fd,
                                  std::string_view message,
                                  std::string_view sqlstate) {
    const std::string fatal = pgwire::ErrorResponse(message, sqlstate, "FATAL");
    (void)platform::SendNoSignal(fd, fatal.data(), fatal.size());
  }

  static void SendBestEffortFatalToClient(Client& client,
                                          std::string_view message,
                                          std::string_view sqlstate) {
    if (!client.tls_active) {
      if (!client.tls_upgrade_pending) {
        SendBestEffortFatal(client.fd, message, sqlstate);
      }
      return;
    }
#ifdef TINYLAMB_HAS_OPENSSL
    if (client.ssl != nullptr && !client.tls_handshake_in_progress) {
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
      client.tls_handshake_in_progress = false;
      client.tls_want_read = false;
      client.tls_want_write = false;
      return true;
    }
    const int err = ::SSL_get_error(client.ssl.get(), rc);
    if (err == SSL_ERROR_WANT_READ) {
      client.tls_want_read = true;
      client.tls_want_write = false;
      return true;
    }
    if (err == SSL_ERROR_WANT_WRITE) {
      client.tls_want_write = true;
      client.tls_want_read = false;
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
      case TypeTag::kBytes:
        return ValueType::kBytes;
      case TypeTag::kArray:
        return ValueType::kArray;
      default:
        return ValueType::kNull;
    }
  }

  // Fills unresolved (kNull) expression column types from the parsed SELECT
  // list's static expression types, and prevents dummy/bound parameter literals
  // from leaking into unaliased column names.
  std::optional<std::vector<Column>> FetchTableSchemaColumns(
      TransactionContext& ctx, std::string_view table_name) const {
    if (table_name.empty() || table_name.find('`') != std::string_view::npos) {
      return std::nullopt;
    }
    SqlEngine schema_engine(*database_);
    schema_engine.SetCapturePipelineExplain(false);
    StatusOr<QueryResult> tbl_res = ExecuteServerSql(
        schema_engine, ctx,
        "SELECT * FROM `" + std::string(table_name) + "` LIMIT 0");
    if (!tbl_res.HasValue()) {
      return std::nullopt;
    }
    return tbl_res.Value().Columns();
  }

  void ResolveDescribeMetadata(std::string_view sql, TransactionContext& ctx,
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
    const bool has_star = std::ranges::any_of(
        select.SelectList(), [](const NamedExpression& item) {
          return item.expression &&
                 item.expression->Type() == TypeTag::kColumnValue &&
                 item.expression->AsColumnValue().GetColumnName().name == "*";
        });
    if (has_star) {
      return;
    }
    if (need_names && select.SelectList().size() == column_names->size()) {
      for (size_t i = 0; i < column_names->size(); ++i) {
        const NamedExpression& item = select.SelectList()[i];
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
      const std::string qualifier = src.alias.empty() ? src.table : src.alias;
      for (Column col : *cols) {
        col.Name().schema = qualifier;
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
        if (inferred == ValueType::kInt64 &&
            (expr->Type() == TypeTag::kFunctionCallExp ||
             expr->Type() == TypeTag::kBinaryExp) &&
            std::ranges::any_of(
                expr->TouchedColumns(), [&](const ColumnName& cn) {
                  return cn.name != "*" && input_schema.Offset(cn) < 0;
                })) {
          continue;
        }
        if (inferred != ValueType::kNull) {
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
      bytes += cv.NullBitmap().capacity() * sizeof(uint64_t);
      bytes += cv.IntegerData().capacity() * sizeof(int64_t);
      bytes += cv.DoubleData().capacity() * sizeof(double);
      bytes += cv.StringData().capacity() * sizeof(std::string);
      for (const std::string& s : cv.StringData()) {
        bytes += s.capacity();
      }
      bytes += cv.NestedData().capacity() * sizeof(Value);
      for (const Value& v : cv.NestedData()) {
        bytes += v.owned_data.RetainedHeapBytes();
      }
      bytes += 64;
    }
    return bytes;
  }

  static size_t PullNextStreamBatch(ActiveSelectStream* stream) {
    stream->ReleaseSuspendedBytes(stream->active_chunk_reserved_bytes);
    stream->active_chunk_reserved_bytes = 0;
    if (!stream->buffered_chunks.empty()) {
      stream->chunk = std::move(stream->buffered_chunks.front().chunk);
      stream->active_chunk_reserved_bytes =
          stream->buffered_chunks.front().reserved_bytes;
      stream->buffered_chunks.pop_front();
      return stream->chunk.Size();
    }
    if (stream->buffered_complete || stream->result == nullptr) {
      return 0;
    }
    return stream->result->NextBatch(&stream->chunk);
  }

  static bool PullNextStreamRow(ActiveSelectStream* stream, Row* row) {
    if (stream->chunk_row_offset < stream->chunk_row_count) {
      *row = stream->chunk.RowAt(stream->chunk_row_offset++);
      return true;
    }
    while (!stream->buffered_chunks.empty()) {
      stream->ReleaseSuspendedBytes(stream->active_chunk_reserved_bytes);
      stream->active_chunk_reserved_bytes = 0;
      stream->chunk = std::move(stream->buffered_chunks.front().chunk);
      stream->active_chunk_reserved_bytes =
          stream->buffered_chunks.front().reserved_bytes;
      stream->buffered_chunks.pop_front();
      stream->chunk_row_offset = 0;
      stream->chunk_row_count = stream->chunk.Size();
      if (stream->chunk_row_count > 0) {
        *row = stream->chunk.RowAt(stream->chunk_row_offset++);
        return true;
      }
    }
    stream->ReleaseSuspendedBytes(stream->active_chunk_reserved_bytes);
    stream->active_chunk_reserved_bytes = 0;
    if (stream->buffered_complete || stream->result == nullptr) {
      return false;
    }
    return stream->result->Next(row);
  }

  static Status StreamResultStatus(const ActiveSelectStream& stream) {
    if (stream.buffered_complete) {
      return stream.buffered_error;
    }
    if (stream.result != nullptr) {
      return stream.result->GetStatus();
    }
    return Status::kSuccess;
  }

  // Drains remaining result batches into memory (up to the per-connection
  // `max_suspended_portal_buffer_bytes` cap and ProcessMemoryBudget's kTx
  // pool) and destroys `stream->result` before returning PortalSuspended.
  // This releases executor resources (notably IndexScanIterator's shared index
  // mutation gate) so concurrent sessions' DML on the same or hash-colliding
  // index shards is not blocked while a client pauses between Execute calls
  // (issue #39138), without allowing a single connection to accumulate
  // unbounded memory across multiple suspended portals.
  Status DetachResultForSuspend(Client& client,
                                ActiveSelectStream* stream) const {
    if (stream == nullptr) {
      return Status::kSuccess;
    }
    if (!stream->client_suspended_bytes) {
      stream->client_suspended_bytes = client.suspended_portal_bytes;
    }
    if (stream->chunk_row_offset >= stream->chunk_row_count) {
      stream->ReleaseSuspendedBytes(stream->active_chunk_reserved_bytes);
      stream->active_chunk_reserved_bytes = 0;
    }
    const size_t conn_limit = options_.max_suspended_portal_buffer_bytes;
    if (stream->chunk_row_offset < stream->chunk_row_count &&
        stream->active_chunk_reserved_bytes == 0) {
      const size_t chunk_bytes = EstimateChunkBytes(stream->chunk);
      if (chunk_bytes > 0) {
        const size_t cur_conn =
            client.suspended_portal_bytes->load(std::memory_order_acquire);
        if (conn_limit > 0 &&
            (chunk_bytes > conn_limit || cur_conn > conn_limit - chunk_bytes)) {
          return StatusError(
              StatusCode::kMemoryLimitExceeded,
              "suspended portal buffer exceeds per-connection limit");
        }
        if (!stream->buffered_charge.TryAddWithReclaim(chunk_bytes)) {
          return StatusError(
              StatusCode::kMemoryLimitExceeded,
              "suspended portal buffer exceeds process memory limit");
        }
        stream->active_chunk_reserved_bytes = chunk_bytes;
        client.suspended_portal_bytes->fetch_add(chunk_bytes,
                                                 std::memory_order_acq_rel);
      }
    }
    if (stream->result == nullptr || stream->buffered_complete ||
        conn_limit == 0) {
      return Status::kSuccess;
    }
    while (true) {
      const size_t cur_conn =
          client.suspended_portal_bytes->load(std::memory_order_acquire);
      if (cur_conn >= conn_limit) {
        return Status::kSuccess;
      }
      if (!ProcessMemoryBudget::Global().CanReserve(MemoryPoolKind::kTx,
                                                    4096)) {
        return Status::kSuccess;
      }
      DataChunk next;
      const size_t rows = stream->result->NextBatch(&next);
      if (rows == 0) {
        stream->buffered_error = stream->result->GetStatus();
        stream->buffered_complete = true;
        stream->result.reset();
        return Status::kSuccess;
      }
      const size_t chunk_bytes = EstimateChunkBytes(next);
      if (chunk_bytes > 0 &&
          !stream->buffered_charge.TryAddWithReclaim(chunk_bytes)) {
        return StatusError(
            StatusCode::kMemoryLimitExceeded,
            "suspended portal buffer exceeds process memory limit");
      }
      if (chunk_bytes > 0) {
        client.suspended_portal_bytes->fetch_add(chunk_bytes,
                                                 std::memory_order_acq_rel);
      }
      stream->buffered_chunks.push_back(
          ActiveSelectStream::SuspendedPortalChunk{
              .chunk = std::move(next), .reserved_bytes = chunk_bytes});
    }
  }

  static std::vector<std::string> ResolveResultColumnNames(
      std::string_view sql, const QueryResult& result) {
    std::vector<std::string> names = result.ColumnNames();
    const std::vector<Column>& cols = result.Columns();
    const auto is_unresolved = [](const std::string& n) {
      return n.empty() || n == "*";
    };
    const bool had_star = std::ranges::any_of(
        names, [](const std::string& n) { return n == "*"; });
    const bool has_unresolved = std::ranges::any_of(names, is_unresolved);
    const bool width_mismatch = !cols.empty() && names.size() != cols.size();
    if (!has_unresolved && !width_mismatch) {
      return names;
    }
    if (!cols.empty()) {
      if (names.size() != cols.size() || had_star) {
        std::vector<std::string> resolved;
        resolved.reserve(cols.size());
        for (size_t i = 0; i < cols.size(); ++i) {
          const std::string& col_name = cols[i].Name().name;
          if (!col_name.empty() && col_name != "*") {
            resolved.push_back(col_name);
          } else if (i < names.size() && !is_unresolved(names[i])) {
            resolved.push_back(names[i]);
          } else {
            resolved.emplace_back();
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
      const std::string fingerprint = TrySqlFingerprint(sql);
      std::vector<std::string> ast_names;
      if (std::optional<std::vector<std::string>> cached =
              ResultColumnNameCache().Find(fingerprint);
          cached.has_value()) {
        ast_names = std::move(*cached);
      } else {
        std::unique_ptr<Statement> stmt_owner;
        if (const SelectStatement* select_stmt =
                ParseSelectStatementAst(sql, &stmt_owner);
            select_stmt != nullptr) {
          ExpandSelectListNamesFromAst(*select_stmt, {}, &ast_names);
          if (!ast_names.empty() &&
              !SelectNamesDependOnLiterals(*select_stmt)) {
            ResultColumnNameCache().Store(fingerprint, ast_names);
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
    const auto is_ident_char = [](unsigned char c) {
      return std::isalnum(c) != 0 || c == '_';
    };
    bool in_single = false;
    bool in_double = false;
    for (size_t i = 0; i < sql.size(); ++i) {
      const char ch = sql[i];
      if (in_single) {
        if (ch == '\'' && i + 1 < sql.size() && sql[i + 1] == '\'') {
          ++i;
        } else if (ch == '\'') {
          in_single = false;
        }
        continue;
      }
      if (in_double) {
        if (ch == '"') {
          in_double = false;
        }
        continue;
      }
      if (ch == '\'') {
        in_single = true;
        continue;
      }
      if (ch == '"') {
        in_double = true;
        continue;
      }
      if (i + needle.size() <= sql.size()) {
        const bool left_ok =
            i == 0 || !is_ident_char(static_cast<unsigned char>(sql[i - 1]));
        const bool right_ok =
            i + needle.size() == sql.size() ||
            !is_ident_char(static_cast<unsigned char>(sql[i + needle.size()]));
        if (left_ok && right_ok &&
            AsciiToLower(sql.substr(i, needle.size())) == needle) {
          return stmt_byte_offset + i + 1;  // 1-based PostgreSQL position
        }
      }
    }
    return std::nullopt;
  }

  void EnrichUndefinedColumnError(std::string_view sql, TransactionContext* ctx,
                                  size_t stmt_byte_offset,
                                  std::string_view sqlstate,
                                  std::string* message,
                                  std::optional<size_t>* position) const {
    if (sqlstate != "42703" || message == nullptr) {
      return;
    }
    if (!message->empty() && *message != "NotExists" &&
        !message->starts_with("column not found:")) {
      return;
    }
    std::unique_ptr<Statement> stmt_owner;
    const SelectStatement* select_stmt =
        (!sql.empty() && ctx != nullptr)
            ? ParseSelectStatementAst(sql, &stmt_owner)
            : nullptr;
    if (select_stmt != nullptr) {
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
      bool all_sources_known = !select.Sources().empty();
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
            if (!cn.schema.empty()) {
              if (!known_qualified.contains(AsciiToLower(cn.schema) + "." +
                                            lower_name)) {
                missing = cn;
                return;
              }
            } else if (!known_unqualified.contains(lower_name)) {
              missing = cn;
              return;
            }
          }
        };
        for (const NamedExpression& item : select.SelectList()) {
          check_expr(item.expression);
        }
        check_expr(select.WhereClause());
        for (const NamedExpression& item : select.SelectList()) {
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
          const std::string display =
              missing->schema.empty() ? missing->name
                                      : (missing->schema + "." + missing->name);
          *message = "column \"" + display + "\" does not exist";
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
    if (status == Status::kNotExists) {
      return true;
    }
    return error.find("does not exist") != std::string_view::npos ||
           error.find("not found") != std::string_view::npos ||
           error.find("Not found") != std::string_view::npos ||
           error.find("Unrecognized name") != std::string_view::npos ||
           error.find("Syntax error") != std::string_view::npos ||
           error.find("syntax error") != std::string_view::npos;
  }

  void EndExtendedImplicitDdl(Client& client) {
    if (client.extended_implicit_has_ddl) {
      client.extended_implicit_has_ddl = false;
      open_block_ddl_sessions_.fetch_sub(1, std::memory_order_acq_rel);
    }
  }

  static void CloseImplicitPortals(Client& client) {
    for (auto& [name, portal] : client.portals) {
      (void)name;
      AbortStream(client, portal.stream);
    }
    client.portals.clear();
  }

  void AbortExtendedImplicitTransaction(Client& client) {
    if (client.transaction == nullptr) {
      CloseImplicitPortals(client);
    }
    AbortAndRelease(client, client.extended_implicit_txn);
    EndExtendedImplicitDdl(client);
  }

  static std::string_view BindErrorSqlState(std::string_view message) {
    if (message.find("exceeds maximum size") != std::string_view::npos) {
      return "54000";
    }
    if (message.find("out of range") != std::string_view::npos) {
      return "22003";
    }
    if (message.find("invalid byte sequence") != std::string_view::npos) {
      return "22021";
    }
    if (message.find("invalid input syntax") != std::string_view::npos ||
        message.find("invalid binary") != std::string_view::npos ||
        message.find("infinite DATE") != std::string_view::npos ||
        message.find("infinite TIMESTAMP") != std::string_view::npos) {
      return "22P02";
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
    const auto sweep_interval = check_auth && options_.authentication_timeout <
                                                  std::chrono::milliseconds(200)
                                    ? std::chrono::milliseconds(10)
                                    : std::chrono::milliseconds(100);
    if (now - last_idle_sweep_ < sweep_interval) {
      return;
    }
    last_idle_sweep_ = now;
    for (auto it = clients_.begin(); it != clients_.end();) {
      Client& client = it->second;
      if (check_auth && !client.startup_complete &&
          now - client.connected_at > options_.authentication_timeout) {
        const platform::SocketFd fd = it->first;
        ++it;
        SendBestEffortFatalToClient(
            client, "canceling authentication due to timeout", "57014");
        CloseClient(fd);
        continue;
      }
      // A running statement or a pending durability barrier can legitimately
      // produce no socket traffic for hours. Only an explicit statement
      // timeout or cancellation should limit execution. Once a reply is
      // queued, Queue and successful writes refresh the idle clock, so a
      // peer that stops draining its results is still subject to the sweep.
      if (check_idle && !client.read_query_in_flight &&
          now - client.last_activity > options_.idle_timeout) {
        const platform::SocketFd fd = it->first;
        ++it;
        SendBestEffortFatalToClient(
            client, "terminating connection due to idle timeout", "57P05");
        CloseClient(fd);
      } else {
        ++it;  // NOLINT(cppcoreguidelines-pro-type-member-init)
      }
    }
  }

  enum class IoStep : uint8_t { kOk, kEof, kBlocked, kYield, kError };

  bool HandlePendingTlsHandshake(Client& client, bool* keep_waiting_out) {
    *keep_waiting_out = false;
    if (!client.tls_handshake_in_progress) {
      return true;
    }
    if (!TryAdvanceTlsHandshake(client)) {
      return false;
    }
    if (client.tls_handshake_in_progress) {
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
        client.tls_read_wants_write = false;
        *bytes_out = static_cast<size_t>(n);
        *ssl_pending_out = ::SSL_pending(client.ssl.get()) > 0;
        return IoStep::kOk;
      }
      const int err = ::SSL_get_error(client.ssl.get(), n);
      if (err == SSL_ERROR_ZERO_RETURN) {
        client.tls_read_wants_write = false;
        return IoStep::kEof;
      }
      if (err == SSL_ERROR_WANT_READ) {
        client.tls_read_wants_write = false;
        return IoStep::kBlocked;
      }
      if (err == SSL_ERROR_WANT_WRITE) {
        client.tls_read_wants_write = true;
        return IoStep::kYield;
      }
      LOG(WARN) << "TLS read failed: " << OpenSslErrorString(err);
      return IoStep::kError;
#else
      return IoStep::kError;
#endif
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
        client.tls_write_wants_read = false;
        *sent_out = static_cast<size_t>(written);
        return IoStep::kOk;
      }
      const int err = ::SSL_get_error(client.ssl.get(), written);
      if (err == SSL_ERROR_WANT_WRITE || err == SSL_ERROR_WANT_READ) {
        client.tls_write_wants_read = (err == SSL_ERROR_WANT_READ);
        return IoStep::kBlocked;
      }
      LOG(WARN) << "TLS write failed: " << OpenSslErrorString(err);
      return IoStep::kError;
#else
      return IoStep::kError;
#endif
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
    client.tls_upgrade_pending = false;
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
    client.tls_handshake_in_progress = true;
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
    if (client.tls_upgrade_pending) {
      return client.output_offset < client.output.size() ? WriteClient(fd)
                                                         : true;
    }
    bool wait_handshake = false;
    if (!HandlePendingTlsHandshake(client, &wait_handshake)) {
      return false;
    }
    if (wait_handshake) {
      return true;
    }
    // Uninitialized on purpose: RecvClientChunk fills `size` valid bytes.
    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-member-init)
    std::array<char, 8192> buffer;
    bool eof_seen = false;
    bool read_blocked = false;
    constexpr size_t kMaxCachedPacketsPerRead = 32;
    size_t cached_packets = 0;
    while (true) {
      const size_t input_limit = client.startup_complete
                                     ? options_.max_message_bytes + 5
                                     : kMaxPreAuthInputBytes;
      if (client.input.size() >= input_limit) {
        break;
      }
      const size_t receive_limit =
          std::min(buffer.size(), input_limit - client.input.size());
      size_t size = 0;
      bool has_ssl_pending = false;
      const IoStep step = RecvClientChunk(client, buffer.data(), receive_limit,
                                          &size, &has_ssl_pending);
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
        if (client.tls_read_wants_write) {
          break;
        }
        continue;
      }
      client.last_activity = std::chrono::steady_clock::now();
      if (client.input.empty() &&
          TryCachedQueryPacket(client, std::string_view(buffer.data(), size))) {
        if (client.output_overflow ||
            (size < buffer.size() && !has_ssl_pending) ||
            ++cached_packets == kMaxCachedPacketsPerRead) {
          break;
        }
        continue;
      }
      client.input.append(buffer.data(), size);
      if (client.input.size() > input_limit) {
        Queue(client, pgwire::ErrorResponse("message exceeds server limit",
                                            "54000", "FATAL"));
        client.close_after_write = true;
        break;
      }
      if (size < receive_limit && !has_ssl_pending) {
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
    if (client.peer_eof_seen && !client.read_query_in_flight &&
        client.active_stream == nullptr) {
      client.close_after_write = true;
    }
    if (client.output_overflow) {
      SendBestEffortFatalToClient(client, "output buffer overflow", "53200");
      CloseClient(fd);
      return false;
    }
    if (client.output_offset < client.output.size() ||
        client.active_stream != nullptr) {
      return WriteClient(fd);
    }
    UpdateClientInterest(client);
    return client.read_query_in_flight || client.active_stream != nullptr ||
           !client.close_after_write || !client.output.empty();
  }

  bool WriteClient(platform::SocketFd fd) {
    auto found = clients_.find(fd);
    if (found == clients_.end()) {
      return false;
    }
    Client& client = found->second;
    if (client.output_overflow) {
      return false;
    }
    bool wait_handshake = false;
    if (!HandlePendingTlsHandshake(client, &wait_handshake)) {
      return false;
    }
    if (wait_handshake) {
      return true;
    }
    size_t bytes_sent_this_turn = 0;
    while (true) {
      while (client.output_offset < client.output.size()) {
        size_t sent = 0;
        const IoStep step =
            SendClientChunk(client, client.output.data() + client.output_offset,
                            client.output.size() - client.output_offset, &sent);
        if (step == IoStep::kOk) {
          client.output_offset += sent;
          bytes_sent_this_turn += sent;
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
      if (client.output_offset == client.output.size()) {
        client.output.clear();
        client.output_offset = 0;
        const size_t retain_cap =
            client.active_stream != nullptr ? kClientStreamChunkBytes : 4096;
        if (client.output.capacity() > 4 * retain_cap) {
          client.output.shrink_to_fit();
        }
        if (client.tls_upgrade_pending) {
          if (!BeginTlsUpgrade(client, &wait_handshake)) {
            return false;
          }
          if (wait_handshake) {
            return true;
          }
        }
      }
      if (client.active_stream != nullptr) {
        if (!client.read_query_in_flight && CanOffloadStreamPump(client)) {
          SchedulePumpStream(client);
          break;
        }
        if (bytes_sent_this_turn >= kMaxStreamBytesPerWriteTurn) {
          break;
        }
        const bool eof_marker = client.active_stream->eof_sent;
        PumpActiveStream(client);
        if (client.output_overflow) {
          return false;
        }
        if (eof_marker &&
            (client.output_offset < client.output.size() ||
             client.active_stream != nullptr || client.read_query_in_flight)) {
          break;
        }
        if (client.output_offset < client.output.size() ||
            client.active_stream != nullptr) {
          continue;
        }
      }
      if (!client.read_query_in_flight && client.active_stream == nullptr &&
          !client.input.empty() && !client.close_after_write) {
        ProcessInput(client);
        if (client.output_overflow) {
          return false;
        }
        if (client.peer_eof_seen && !client.read_query_in_flight &&
            client.active_stream == nullptr) {
          client.close_after_write = true;
        }
        if (client.output_offset < client.output.size() ||
            client.active_stream != nullptr) {
          continue;
        }
      }
      if (client.close_after_write && !client.read_query_in_flight &&
          client.active_stream == nullptr &&
          client.output_offset == client.output.size()) {
        return false;
      }
      break;
    }
    UpdateClientInterest(client);
    return true;
  }

  void UpdateClientInterest(Client& client) const {
    uint32_t interest = 0;
    if (client.tls_handshake_in_progress) {
      if (client.tls_want_read) {
        interest |= platform::kPollReadable | platform::kPollPeerClosed;
      }
      if (client.tls_want_write) {
        interest |= platform::kPollWritable;
      }
    } else if (client.tls_upgrade_pending) {
      interest |= platform::kPollPeerClosed;
      if (client.output_offset < client.output.size()) {
        interest |= platform::kPollWritable;
      }
    } else {
      if (client.tls_write_wants_read ||
          ((!client.read_query_in_flight || client.input.size() < 65536) &&
           client.active_stream == nullptr && !client.peer_eof_seen &&
           !client.close_after_write)) {
        interest |= platform::kPollReadable | platform::kPollPeerClosed;
      }
      if (client.tls_read_wants_write ||
          client.output_offset < client.output.size() ||
          client.active_stream != nullptr) {
        interest |= platform::kPollWritable;
      }
    }
    if (interest == client.registered_events) {
      return;
    }
    if (poller_.Modify(client.fd, interest)) {
      client.registered_events = interest;
    }
  }

  void MaybeOffloadStreamPump(Client& client) {
    if (client.output.size() - client.output_offset <=
            kClientStreamChunkBytes &&
        !client.read_query_in_flight && CanOffloadStreamPump(client)) {
      SchedulePumpStream(client);
    }
  }

  static void Queue(Client& client, std::string_view message) {
    if (client.fatal_error_queued) {
      return;
    }
    client.last_activity = std::chrono::steady_clock::now();
    if (client.output_offset != 0) {
      client.output.erase(0, client.output_offset);
      client.output_offset = 0;
    }
    if (client.output.size() + message.size() > kMaxQueuedOutputBytes) {
      client.output_overflow = true;
      return;
    }
    client.output.append(message);
  }

  void HandleSyncMessage(Client& client, bool in_worker,
                         size_t earlier_pending = 0) {
    const bool prev_defer = client.permit_deferred_commit;
    if (!in_worker &&
        deferred_commits_enabled_.load(std::memory_order_acquire)) {
      client.permit_deferred_commit = true;
    }
    if (client.transaction == nullptr) {
      CloseImplicitPortals(client);
      if (client.extended_implicit_txn != nullptr) {
        if (client.extended_query_failed) {
          AbortAndRelease(client, client.extended_implicit_txn);
        } else {
          RecordReplyDependency(client, *client.extended_implicit_txn);
          const Status commit_status =
              CommitForReply(client, *client.extended_implicit_txn);
          if (commit_status != Status::kSuccess) {
            AbortAndRelease(client, client.extended_implicit_txn);
            Queue(client, pgwire::ErrorResponse(
                              "transaction commit failed: " +
                                  StatusMessage(commit_status),
                              SqlStateForStatus(commit_status, "40001")));
          } else {
            client.extended_implicit_txn.reset();
          }
        }
        EndExtendedImplicitDdl(client);
      }
    } else {
      RecordReplyDependency(client, *client.transaction);
    }
    if (!in_worker) {
      client.permit_deferred_commit = prev_defer;
    }
    const auto fail_durability = [&](const Status& dur_st) {
      if (client.transaction) {
        AbortOnDurabilitySyncFailure(client, dur_st, std::nullopt);
      } else {
        Queue(client,
              pgwire::ErrorResponse(
                  "transaction durability failed: " + StatusMessage(dur_st),
                  SqlStateForStatus(dur_st, "XX000")));
      }
    };
    if (client.reply_durability_target > database_->DurableWalLSN()) {
      if (in_worker) {
        if (!client.permit_deferred_commit) {
          if (const Status dur_st =
                  WaitForCommitDurableSafe(client.reply_durability_target);
              dur_st != Status::kSuccess) {
            fail_durability(dur_st);
          }
          client.reply_durability_target = 0;
        }
      } else {
        const size_t current_pending =
            client.output.size() - client.output_offset;
        std::string held_reply;
        if (current_pending > earlier_pending) {
          const size_t keep_end = client.output_offset + earlier_pending;
          held_reply.assign(client.output, keep_end,
                            client.output.size() - keep_end);
          client.output.resize(keep_end);
        }
        const bool in_client_txn = client.transaction != nullptr;
        client.extended_query_failed = false;
        if (EnqueueStreamDurabilityWait(client, client.reply_durability_target,
                                        &held_reply, nullptr, in_client_txn,
                                        true, false, in_client_txn)) {
          return;
        }
        if (const Status dur_st =
                WaitForCommitDurableSafe(client.reply_durability_target);
            dur_st != Status::kSuccess) {
          fail_durability(dur_st);
        } else if (!held_reply.empty()) {
          Queue(client, held_reply);
        }
        client.reply_durability_target = 0;
        Queue(client, pgwire::ReadyForQuery(client.transaction_status));
        return;
      }
    } else if (!in_worker) {
      client.reply_durability_target = 0;
    }
    client.extended_query_failed = false;
    Queue(client, pgwire::ReadyForQuery(client.transaction_status));
  }

  bool TryScheduleExtendedQueryBatch(Client& client, size_t start_offset,
                                     size_t* batch_end) {
    struct FrameSpan {
      char type{'\0'};
      std::string_view payload;
    };
    struct SqlClass {
      bool inline_only{false};
      bool is_ro_select{false};
      bool is_commit{false};
      bool is_dml{false};
    };
    const auto classify_sql = [](std::string_view sql) -> SqlClass {
      SqlClass out;
      if (PostgresServer::RegistersTempObject(sql)) {
        out.inline_only = true;
        return out;
      }
      auto split = pgwire::SplitSqlStatementsWithPositions(sql);
      if (!split.HasValue() || split.Value().size() > 1) {
        out.inline_only = true;
        return out;
      }
      if (split.Value().empty()) {
        return out;
      }
      const std::string& stmt_sql = split.Value()[0].text;
      const std::string cmd = UppercaseCommand(stmt_sql);
      if (IsCatalogCommand(cmd) || cmd == "COPY") {
        out.inline_only = true;
        return out;
      }
      static constexpr auto kWorkerSafeCmds = std::to_array<std::string_view>(
          {"SELECT", "WITH", "VALUES", "EXPLAIN", "SHOW", "INSERT", "UPDATE",
           "DELETE", "MERGE", "BEGIN", "START", "COMMIT", "END", "ROLLBACK",
           "ABORT", "SET"});
      if (std::ranges::find(kWorkerSafeCmds, cmd) == kWorkerSafeCmds.end()) {
        out.inline_only = true;
        return out;
      }
      out.is_ro_select = (cmd == "SELECT" && !HasForLockingClause(stmt_sql));
      out.is_commit = (cmd == "COMMIT" || cmd == "END");
      out.is_dml = (cmd == "INSERT" || cmd == "UPDATE" || cmd == "DELETE" ||
                    cmd == "MERGE");
      return out;
    };

    std::vector<FrameSpan> spans;
    std::unordered_map<std::string, std::optional<std::string>> batch_stmts;
    std::unordered_map<std::string,
                       std::optional<std::pair<std::string, std::string>>>
        batch_portals;
    auto lookup_stmt_sql =
        [&](const std::string& name) -> std::optional<std::string_view> {
      if (const auto bit = batch_stmts.find(name); bit != batch_stmts.end()) {
        return bit->second ? std::optional<std::string_view>(*bit->second)
                           : std::nullopt;
      }
      const auto cit = client.prepared_statements.find(name);
      return cit != client.prepared_statements.end()
                 ? std::optional<std::string_view>(cit->second.query)
                 : std::nullopt;
    };
    auto lookup_portal_sql =
        [&](const std::string& name) -> std::optional<std::string_view> {
      if (const auto bit = batch_portals.find(name);
          bit != batch_portals.end()) {
        return bit->second
                   ? std::optional<std::string_view>(bit->second->second)
                   : std::nullopt;
      }
      const auto cit = client.portals.find(name);
      return cit != client.portals.end()
                 ? std::optional<std::string_view>(cit->second.query)
                 : std::nullopt;
    };
    auto portal_has_live_stream = [&](const std::string& portal_name) -> bool {
      if (batch_portals.contains(portal_name)) {
        return false;
      }
      const auto cit = client.portals.find(portal_name);
      return cit != client.portals.end() && cit->second.stream != nullptr;
    };

    bool all_read_only = (client.transaction_status == 'I' &&
                          client.extended_implicit_txn == nullptr);
    bool has_read_op = false;
    bool has_commit = false;
    bool has_dml = false;
    bool has_exec_work = false;
    size_t pos = start_offset;
    auto check_inline = [&](std::optional<std::string_view> sql, bool count_ro,
                            bool count_exec_flags) -> int {
      // Returns: 1 = ok, 0 = break loop, -1 = abort schedule (return false).
      if (!sql.has_value()) {
        all_read_only = false;
        return 1;
      }
      const SqlClass sc = classify_sql(*sql);
      if (sc.inline_only) {
        return (!spans.empty() && has_exec_work) ? 0 : -1;
      }
      if (sc.is_ro_select) {
        if (count_ro) {
          has_read_op = true;
        }
      } else {
        all_read_only = false;
      }
      if (count_exec_flags) {
        has_commit = has_commit || sc.is_commit;
        has_dml = has_dml || sc.is_dml;
      }
      return 1;
    };
    const int stop_or_abort = (!spans.empty() && has_exec_work) ? 0 : -1;
    while (pos < client.input.size()) {
      const size_t rem = client.input.size() - pos;
      if (rem < 5) {
        break;
      }
      const StatusOr<uint32_t> len_field =
          pgwire::ReadUint32(client.input, pos + 1);
      if (!len_field.HasValue()) {
        break;
      }
      const uint32_t len = len_field.Value();
      if (len < 4 || len > options_.max_message_bytes) {
        break;
      }
      const size_t total = static_cast<size_t>(len) + 1;
      if (rem < total) {
        break;
      }
      const char ftype = client.input[pos];
      if (std::string_view("PBDECHS").find(ftype) == std::string_view::npos) {
        break;
      }
      const std::string_view fpayload(client.input.data() + pos + 5, len - 4);
      int verdict = 1;
      if (ftype == 'P') {
        if (auto parsed = pgwire::ParseParseMessage(fpayload);
            !parsed.HasValue()) {
          verdict = stop_or_abort;
        } else {
          verdict = check_inline(parsed.Value().query, false, false);
          if (verdict == 1) {
            has_exec_work = true;
            if (parsed.Value().statement_name.empty()) {
              batch_portals[""] = std::nullopt;
            }
            batch_stmts[parsed.Value().statement_name] =
                std::move(parsed.Value().query);
          }
        }
      } else if (ftype == 'B') {
        if (auto parsed = pgwire::ParseBindMessage(fpayload);
            !parsed.HasValue()) {
          verdict = stop_or_abort;
        } else {
          const auto stmt_sql = lookup_stmt_sql(parsed.Value().statement_name);
          verdict = check_inline(stmt_sql, false, false);
          if (verdict == 1) {
            if (stmt_sql.has_value()) {
              batch_portals[parsed.Value().portal_name] = std::make_pair(
                  parsed.Value().statement_name, std::string(*stmt_sql));
            }
            has_exec_work = true;
          }
        }
      } else if (ftype == 'D') {
        if (auto parsed = pgwire::ParseDescribeMessage(fpayload);
            !parsed.HasValue()) {
          verdict = stop_or_abort;
        } else {
          const auto target_sql = parsed.Value().target == 'S'
                                      ? lookup_stmt_sql(parsed.Value().name)
                                      : lookup_portal_sql(parsed.Value().name);
          verdict = check_inline(target_sql, true, false);
          has_exec_work = has_exec_work || verdict == 1;
        }
      } else if (ftype == 'E') {
        if (auto parsed = pgwire::ParseExecuteMessage(fpayload);
            !parsed.HasValue()) {
          verdict = stop_or_abort;
        } else {
          verdict = check_inline(lookup_portal_sql(parsed.Value().portal_name),
                                 true, true);
          has_exec_work = has_exec_work || verdict == 1;
        }
      } else if (ftype == 'C') {
        if (auto parsed = pgwire::ParseCloseMessage(fpayload);
            !parsed.HasValue()) {
          verdict = stop_or_abort;
        } else if (parsed.Value().target == 'S') {
          batch_stmts[parsed.Value().name] = std::nullopt;
          for (auto& [pname, pval] : batch_portals) {
            (void)pname;
            if (pval.has_value() && pval->first == parsed.Value().name) {
              pval = std::nullopt;
            }
          }
          for (const auto& [pname, pstate] : client.portals) {
            if (pstate.statement_name == parsed.Value().name) {
              has_exec_work = has_exec_work || portal_has_live_stream(pname);
              batch_portals.try_emplace(pname, std::nullopt);
            }
          }
        } else {
          has_exec_work =
              has_exec_work || portal_has_live_stream(parsed.Value().name);
          batch_portals[parsed.Value().name] = std::nullopt;
        }
      } else if (ftype == 'S' && client.extended_implicit_txn != nullptr) {
        has_exec_work = true;
      }
      if (verdict < 0) {
        return false;
      }
      if (verdict == 0) {
        break;
      }
      spans.push_back(FrameSpan{.type = ftype, .payload = fpayload});
      pos += total;
      if (ftype == 'S' || ftype == 'H') {
        break;
      }
    }
    if (spans.empty() || !has_exec_work) {
      return false;
    }
    std::vector<ExtendedFrame> frames;
    frames.reserve(spans.size());
    for (const FrameSpan& span : spans) {
      frames.push_back(ExtendedFrame{.type = span.type,
                                     .payload = std::string(span.payload)});
    }
    const bool ended_with_sync = spans.back().type == 'S';
    const bool potential_commit =
        has_commit || (client.transaction_status == 'I' && ended_with_sync &&
                       (has_dml || client.extended_implicit_txn != nullptr));
    ScheduleExtendedQuery(client, std::move(frames),
                          all_read_only && has_read_op, potential_commit);
    *batch_end = pos;
    return true;
  }

  void ProcessInput(Client& client) {
    // Consume pipelined frames by advancing `consumed` rather than
    // erase(0, total) per message: every front erase memmoves the whole
    // remaining backlog (up to 16 MiB), so a burst of N frames cost
    // O(N^2) bytes of copying. The buffer is compacted once at loop exit.
    size_t consumed = 0;
    size_t earlier_pending_base = client.output.size() - client.output_offset;
    while (!client.close_after_write && !client.output_overflow) {
      if (client.read_query_in_flight || client.active_stream != nullptr) {
        break;
      }
      if (!client.startup_complete) {
        if (!ProcessStartup(client)) {
          break;
        }
        earlier_pending_base = client.output.size() - client.output_offset;
        continue;
      }
      const size_t remaining = client.input.size() - consumed;
      if (remaining < 5) {
        break;
      }
      const StatusOr<uint32_t> length_field =
          pgwire::ReadUint32(client.input, consumed + 1);
      if (!length_field.HasValue()) {
        break;
      }
      const uint32_t length = length_field.Value();
      if (length < 4) {
        Queue(client, pgwire::ErrorResponse("invalid frontend message length",
                                            "08P01", "FATAL"));
        client.close_after_write = true;
        break;
      }
      if (length > options_.max_message_bytes) {
        Queue(client, pgwire::ErrorResponse("message exceeds server limit",
                                            "54000", "FATAL"));
        client.close_after_write = true;
        break;
      }
      const size_t total = static_cast<size_t>(length) + 1;
      if (remaining < total) {
        break;
      }
      const char type = client.input[consumed];
      if ((!client.extended_query_failed ||
           (type == 'S' && client.extended_implicit_txn != nullptr)) &&
          (type == 'P' || type == 'B' || type == 'D' || type == 'E' ||
           type == 'C' || type == 'H' || type == 'S') &&
          !read_workers_.empty() && !client.session_has_temp_objects) {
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
        client.close_after_write = true;
        break;
      }
      if (type == 'H') {
        continue;
      }
      if (type == 'S') {
        HandleSyncMessage(client, false, earlier_pending_base);
        if (!client.read_query_in_flight && client.active_stream == nullptr) {
          earlier_pending_base = client.output.size() - client.output_offset;
        }
        continue;
      }
      if (client.extended_query_failed) {
        continue;
      }
      switch (type) {
        case 'Q':
          DestroyUnnamedPreparedAndPortal(client);
          if (payload.empty() || payload.back() != '\0') {
            Queue(client, pgwire::ErrorResponse(
                              "unterminated simple query message", "08P01"));
            AbortTransactionForProtocolViolation(client);
            Queue(client, pgwire::ReadyForQuery(client.transaction_status));
          } else {
            ExecuteSimpleQuery(client, payload.substr(0, payload.find('\0')));
          }
          if (!client.read_query_in_flight && client.active_stream == nullptr) {
            earlier_pending_base = client.output.size() - client.output_offset;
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
          HandleExecuteMessage(client, payload);
          break;
        case 'C':
          HandleCloseMessage(client, payload);
          break;
        case 'd':
        case 'c':
        case 'f':
          FailExtendedProtocol(client, "COPY is not in progress", "08P01");
          break;
        default:
          FailExtendedProtocol(client, "frontend message type is not supported",
                               "0A000");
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
      ScopedUdfSessionScope udf_scope(client.id);
      ClearSessionRegistries();
    }
    client.startup_complete = true;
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
    for (const auto& [raw_name, raw_value] : params) {
      const std::string name = AsciiToLower(raw_name);
      const std::string_view trimmed = pgwire::TrimSqlAscii(raw_value);
      const std::string lower_val = AsciiToLower(trimmed);
      const bool is_false_lit =
          lower_val == "off" || lower_val == "false" || lower_val == "0";
      if (name == "client_encoding" &&
          std::ranges::find(kEncodings, lower_val) == kEncodings.end()) {
        *err_msg = R"(invalid value for parameter "client_encoding": ")" +
                   raw_value + "\"";
        *sqlstate = "28000";
        return false;
      }
      if (name == "default_transaction_read_only" && !is_false_lit) {
        *err_msg =
            "unsupported value for parameter "
            "\"default_transaction_read_only\": \"" +
            raw_value + "\"";
        *sqlstate = "0A000";
        return false;
      }
      if (name == "timezone" &&
          std::ranges::find(kUtcZones, lower_val) == kUtcZones.end()) {
        *err_msg = R"(unsupported value for parameter "TimeZone": ")" +
                   raw_value + "\"";
        *sqlstate = "0A000";
        return false;
      }
      if (name == "datestyle") {
        bool has_iso = false;
        bool valid_tokens = !trimmed.empty();
        size_t pos = 0;
        while (valid_tokens && pos <= trimmed.size()) {
          const size_t comma = trimmed.find(',', pos);
          const std::string_view part = comma == std::string_view::npos
                                            ? trimmed.substr(pos)
                                            : trimmed.substr(pos, comma - pos);
          const std::string token = AsciiToLower(pgwire::TrimSqlAscii(part));
          if (token == "iso") {
            has_iso = true;
          } else if (token != "mdy" && token != "dmy" && token != "ymd") {
            valid_tokens = false;
          }
          if (comma == std::string_view::npos) {
            break;
          }
          pos = comma + 1;
        }
        if (!has_iso || !valid_tokens) {
          *err_msg = R"(unsupported value for parameter "DateStyle": ")" +
                     raw_value + "\"";
          *sqlstate = "0A000";
          return false;
        }
      } else if (name == "options" && !trimmed.empty()) {
        *err_msg =
            "unsupported startup parameter \"options\": command-line options "
            "are not supported";
        *sqlstate = "0A000";
        return false;
      } else if (name == "standard_conforming_strings" && !is_false_lit) {
        *err_msg =
            "unsupported value for parameter \"standard_conforming_strings\": "
            "\"" +
            raw_value + "\"";
        *sqlstate = "0A000";
        return false;
      }
    }
    return true;
  }

  bool ProcessStartup(Client& client) {
    auto fail_startup = [&](std::string_view msg, std::string_view sqlstate,
                            size_t consume = 0) {
      if (consume > 0) {
        client.input.erase(0, consume);
      }
      Queue(client, pgwire::ErrorResponse(msg, sqlstate, "FATAL"));
      client.close_after_write = true;
      return false;
    };
    if (client.auth_stage != Client::AuthStage::kNone) {
      if (client.input.size() < 5) {
        return false;
      }
      const char msg_type = client.input[0];
      const StatusOr<uint32_t> pw_length_field =
          pgwire::ReadUint32(client.input, 1);
      if (!pw_length_field.HasValue()) {
        return false;
      }
      const uint32_t pw_length = pw_length_field.Value();
      if (pw_length < 4 || pw_length > kMaxPreAuthInputBytes - 1) {
        return fail_startup("invalid password message", "08P01");
      }
      const size_t total = static_cast<size_t>(pw_length) + 1;
      if (client.input.size() < total) {
        return false;
      }
      const std::string_view payload(client.input.data() + 5, pw_length - 4);
      if (msg_type != 'p') {
        return fail_startup("invalid password message", "08P01", total);
      }
      if (client.auth_stage == Client::AuthStage::kCleartextPassword) {
        const bool valid_format = !payload.empty() && payload.back() == '\0' &&
                                  payload.find('\0') == payload.size() - 1;
        if (!valid_format) {
          return fail_startup("invalid password message", "08P01", total);
        }
        const auto now = std::chrono::steady_clock::now();
        if (IsAuthLockedOut(client.peer_addr, now)) {
          return fail_startup(
              "too many failed authentication attempts; retry later", "28P01",
              total);
        }
        const bool ok = pgwire::ConstantTimeBytesEqual(
            payload.substr(0, payload.size() - 1), options_.password);
        client.input.erase(0, total);
        if (!ok) {
          RecordAuthFailure(client.peer_addr, now);
          return fail_startup("password authentication failed", "28P01");
        }
        ResetAuthFailures(client.peer_addr);
        client.auth_stage = Client::AuthStage::kNone;
        CompleteStartup(client);
        return true;
      }
      if (client.scram_session == nullptr) {
        return fail_startup("SCRAM session uninitialized", "XX000", total);
      }
      if (client.auth_stage == Client::AuthStage::kScramInitial) {
        std::array<uint8_t, 18> nonce_raw{};
        std::array<uint8_t, 16> salt_raw{};
        if (!FillCsprngBytes(nonce_raw.data(), nonce_raw.size()) ||
            !FillCsprngBytes(salt_raw.data(), salt_raw.size())) {
          return fail_startup("entropy source unavailable", "53000", total);
        }
        const StatusOr<std::string> server_first =
            client.scram_session->HandleClientFirst(
                payload, pgwire::Base64Encode(nonce_raw), salt_raw, 4096);
        client.input.erase(0, total);
        if (!server_first.HasValue()) {
          const std::string_view code =
              server_first.GetStatus().GetCode() == StatusCode::kNotImplemented
                  ? "28P01"
                  : "08P01";
          return fail_startup(server_first.GetStatus().GetMessage(), code);
        }
        Queue(client, pgwire::AuthenticationSASLContinue(server_first.Value()));
        client.auth_stage = Client::AuthStage::kScramFinal;
        return true;
      }
      if (client.auth_stage == Client::AuthStage::kScramFinal) {
        const auto now = std::chrono::steady_clock::now();
        if (IsAuthLockedOut(client.peer_addr, now)) {
          return fail_startup(
              "too many failed authentication attempts; retry later", "28P01",
              total);
        }
        const pgwire::ScramSha256Session::VerifyResult verified =
            client.scram_session->VerifyClientFinal(payload, options_.password);
        client.input.erase(0, total);
        client.scram_session.reset();
        if (verified.status ==
            pgwire::ScramSha256Session::VerifyStatus::kProtocolError) {
          return fail_startup(verified.payload, "08P01");
        }
        if (verified.status ==
            pgwire::ScramSha256Session::VerifyStatus::kAuthFailed) {
          RecordAuthFailure(client.peer_addr, now);
          return fail_startup(verified.payload, "28P01");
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
    const StatusOr<uint32_t> length_field = pgwire::ReadUint32(client.input, 0);
    if (!length_field.HasValue()) {
      return false;
    }
    const uint32_t length = length_field.Value();
    if (length < 8 || length > kMaxPreAuthInputBytes) {
      return fail_startup("invalid startup packet", "08P01");
    }
    if (client.input.size() >= 8) {
      const StatusOr<uint32_t> early_code = pgwire::ReadUint32(client.input, 4);
      if (early_code.HasValue() &&
          (early_code.Value() == pgwire::kSSLRequestCode ||
           early_code.Value() == pgwire::kGSSEncRequestCode)) {
        const bool is_ssl = early_code.Value() == pgwire::kSSLRequestCode;
        client.input.erase(0, 8);
        if (is_ssl && HasTlsConfigured() && !client.tls_active &&
            !client.tls_upgrade_pending && !client.tls_handshake_in_progress) {
          if (client.reply_socket) {
            client.reply_socket->MarkTlsEnabled();
          }
          client.tls_upgrade_pending = true;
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
    const StatusOr<uint32_t> code_field = pgwire::ReadUint32(packet, 4);
    if (!code_field.HasValue()) {
      return fail_startup("invalid startup packet", "08P01");
    }
    const uint32_t code = code_field.Value();
    if (code == pgwire::kCancelRequestCode) {
      if (length == 16) {
        const StatusOr<uint32_t> target_pid = pgwire::ReadUint32(packet, 8);
        const StatusOr<uint32_t> target_secret = pgwire::ReadUint32(packet, 12);
        if (target_pid.HasValue() && target_secret.HasValue() &&
            std::cmp_equal(target_pid.Value(), platform::GetPid())) {
          HandleCancelRequest(client.fd, target_secret.Value());
        }
      }
      client.input.erase(0, length);
      client.close_after_write = true;
      return false;
    }
    std::string parse_error;
    std::optional<pgwire::StartupPacket> startup =
        pgwire::ParseStartupPacket(packet, &parse_error);
    client.input.erase(0, length);
    if (!startup) {
      return fail_startup(parse_error, "08P01");
    }
    const uint32_t major = startup->protocol_version >> 16U;
    const uint32_t minor = startup->protocol_version & 0xffffU;
    if (major != pgwire::kProtocolVersion30 >> 16U) {
      return fail_startup("only PostgreSQL protocol v3 is supported", "0A000");
    }
    const auto user = startup->parameters.find("user");
    if (user == startup->parameters.end() || user->second.empty()) {
      return fail_startup("startup packet must include a user", "28000");
    }
    const bool enforce_remote_tls =
        !IsLoopbackListenAddress(options_.listen_address) &&
        HasTlsConfigured() && !options_.allow_insecure_remote;
    if (!client.tls_active && (options_.require_tls || enforce_remote_tls)) {
      return fail_startup("TLS encryption is required for this connection",
                          "28000");
    }
    if (minor > (pgwire::kProtocolVersion30 & 0xffffU)) {
      std::vector<std::string> unsupported;
      for (const auto& [name, value] : startup->parameters) {
        (void)value;
        if (name.starts_with("_pq_.")) {
          unsupported.push_back(name);
        }
      }
      Queue(client, pgwire::NegotiateProtocolVersion(pgwire::kProtocolVersion30,
                                                     unsupported));
    }
    for (const auto& [name, value] : startup->parameters) {
      if (!IsValidUtf8Text(name) || !IsValidUtf8Text(value)) {
        return fail_startup("invalid byte sequence for encoding \"UTF8\"",
                            "22021");
      }
    }
    client.user = user->second;
    const auto database = startup->parameters.find("database");
    client.database =
        database == startup->parameters.end() ? client.user : database->second;
    if (const auto app_name = startup->parameters.find("application_name");
        app_name != startup->parameters.end()) {
      client.application_name = app_name->second;
    }
    std::string param_err;
    std::string_view param_sqlstate;
    if (!ValidateStartupParameters(startup->parameters, &param_err,
                                   &param_sqlstate)) {
      return fail_startup(param_err, param_sqlstate);
    }
    if (!options_.password.empty()) {
      if (IsAuthLockedOut(client.peer_addr, std::chrono::steady_clock::now())) {
        return fail_startup(
            "too many failed authentication attempts; retry later", "28P01");
      }
      if (options_.auth_method == PostgresAuthMethod::kScramSha256) {
        client.scram_session = std::make_unique<pgwire::ScramSha256Session>();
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

  static void SendCachedLiteralReply(Client& client,
                                     const std::string& response) {
    if (client.output_overflow) {
      return;
    }
    if (client.tls_active || client.tls_upgrade_pending ||
        client.tls_handshake_in_progress || !client.output.empty()) {
      Queue(client, response);
      return;
    }
    ssize_t sent = 0;
    do {
      sent =
          platform::SendNoSignal(client.fd, response.data(), response.size());
    } while (sent < 0 && errno == EINTR);
    if (std::cmp_equal(sent, response.size())) {
      return;
    }
    if (sent > 0) {
      // Queue the whole response and advance the send cursor past the
      // prefix this call already flushed: copying the tail into a fresh
      // string re-allocated and memcpy'd the unsent remainder on every
      // partial flush. Cached replies are capped at 64 KiB when filed
      // (ProcessReadCompletions), well below the 4 MiB queue cap; if the
      // queue is already full, Queue() latches output_overflow and the
      // caller closes, which is the shared backpressure contract.
      Queue(client, response);
      if (!client.output_overflow) {
        client.output_offset = static_cast<size_t>(sent);
      }
    } else if (sent < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
      Queue(client, response);
    } else {
      client.output_overflow = true;
      client.close_after_write = true;
    }
  }

  bool TryCachedQueryPacket(Client& client, std::string_view packet) {
    if (!client.startup_complete || client.close_after_write ||
        client.cancel_requested || client.output_overflow ||
        client.read_query_in_flight || client.active_stream != nullptr ||
        client.extended_query_failed || client.transaction_status != 'I' ||
        client.transaction != nullptr || client.reply_durability_target != 0 ||
        client.session_has_temp_objects || packet.size() < 6 ||
        packet[0] != 'Q' || packet.back() != '\0') {
      return false;
    }
    const auto length = pgwire::ReadUint32(packet, 1);
    if (!length.HasValue() || length.Value() < 5 ||
        length.Value() > options_.max_message_bytes ||
        static_cast<size_t>(length.Value()) + 1 != packet.size()) {
      return false;
    }
    // The reply cache belongs to the connection that produced it: a literal
    // reply can embed session state, so another connection never reuses it.
    const auto found = client.literal_constant_replies.find(
        packet.substr(5, packet.size() - 6));
    if (found == client.literal_constant_replies.end()) {
      return false;
    }
    // The same exact-SQL, idle-state certificate as ExecuteSimpleQuery.
    // Partial frames and multiple frames in one recv keep the general path.
    DestroyUnnamedPreparedAndPortal(client);
    cached_literal_reply_count_.fetch_add(1, std::memory_order_relaxed);
    SendCachedLiteralReply(client, found->second);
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

  void AbortSimpleQuery(Client& client, std::string_view message,
                        std::string_view sqlstate,
                        std::optional<size_t> position = std::nullopt) {
    if (client.transaction) {
      AbortOpenTransaction(client);
      client.transaction_status = 'E';
    }
    Queue(client, pgwire::ErrorResponse(message, sqlstate, "ERROR", position));
    Queue(client, pgwire::ReadyForQuery(client.transaction_status));
  }

  static bool TouchesCatalogOrUserTable(std::string_view sql,
                                        std::string_view command) {
    return IsCatalogCommand(command) || command == "INSERT" ||
           command == "UPDATE" || command == "DELETE" || command == "MERGE" ||
           (command == "COPY" && IsCopyFrom(sql)) || command == "TRUNCATE" ||
           command == "REPLACE";
  }

  void ExecuteSimpleQuery(Client& client, std::string_view sql) {
    if (client.cancel_requested) {
      client.cancel_requested = false;
      AbortSimpleQuery(client, "canceling statement due to user request",
                       "57014");
      return;
    }
    auto split = pgwire::SplitSqlStatementsWithPositions(sql);
    if (!split.HasValue()) {
      Queue(client,
            pgwire::ErrorResponse(StatusMessage(split.GetStatus()), "54000"));
      Queue(client, pgwire::ReadyForQuery(client.transaction_status));
      return;
    }
    const auto statements = std::move(split).MoveValue();
    if (statements.empty()) {
      Queue(client, pgwire::EmptyQueryResponse());
      Queue(client, pgwire::ReadyForQuery(client.transaction_status));
      return;
    }
    // Syntax-check multi-statement messages up front so a trailing error never
    // leaves an earlier BEGIN ... COMMIT committed (PostgreSQL §54.2.2.1).
    if (statements.size() > 1 && client.transaction_status != 'E') {
      std::unordered_set<std::string> validated_fingerprints;
      for (const pgwire::SqlStatement& stmt : statements) {
        const std::string cmd = UppercaseCommand(stmt.text);
        if (IsBeginStatement(stmt.text)) {
          if (!ParseBeginAccessMode(stmt.text).ok) {
            AbortSimpleQuery(client,
                             "syntax error at or near \"" + stmt.text + "\"",
                             "42601");
            return;
          }
          continue;
        }
        if (cmd == "COMMIT" || cmd == "END" || cmd == "ROLLBACK" ||
            cmd == "ABORT" || cmd == "SET" || cmd == "COPY") {
          continue;
        }
        std::string_view parse_target = stmt.text;
        pgwire::SqlStatement position_stmt = stmt;
        if (cmd == "EXPLAIN") {
          if (const auto explain = ParseExplain(stmt.text);
              explain.has_value()) {
            if (!explain->error.empty()) {
              AbortSimpleQuery(client, explain->error, "42601");
              return;
            }
            parse_target = explain->query;
            position_stmt.text = std::string(explain->query);
            position_stmt.position +=
                static_cast<size_t>(explain->query.data() - stmt.text.data());
          }
        }
        const SqlTemplate templated = ExtractSqlTemplate(parse_target);
        if (templated.templatable &&
            validated_fingerprints.contains(templated.fingerprint)) {
          continue;
        }
        const GoogleSqlParseResult syntax_check =
            GoogleSqlFrontend::Parse(parse_target);
        if (!syntax_check.ok && !syntax_check.retryable) {
          const std::string err_msg =
              syntax_check.error.empty() ? "syntax error" : syntax_check.error;
          AbortSimpleQuery(
              client, err_msg, "42601",
              FindSqlErrorPositionInLines(err_msg, position_stmt, 0));
          return;
        }
        if (syntax_check.ok && templated.templatable) {
          validated_fingerprints.insert(templated.fingerprint);
        }
      }
    }
    if (open_block_ddl_sessions_.load(std::memory_order_acquire) != 0 &&
        !client.open_block_has_ddl &&
        std::ranges::any_of(statements, [](const pgwire::SqlStatement& s) {
          return TouchesCatalogOrUserTable(s.text, UppercaseCommand(s.text));
        })) {
      AbortSimpleQuery(client,
                       "catalog change in progress in another session; retry",
                       "55006");
      return;
    }
    if (statements.size() == 1) {
      const std::string command = UppercaseCommand(statements[0].text);
      if (client.transaction == nullptr &&
          (IsBeginStatement(statements[0].text) || command == "ROLLBACK" ||
           command == "ABORT")) {
        ExecuteStatements(client, statements, /*permit_deferred_commit=*/false,
                          nullptr, 0, nullptr, 0, nullptr,
                          /*offload_durability_on_loop=*/true);
        return;
      }
    }
    if (client.transaction_status == 'I' && client.transaction == nullptr &&
        client.reply_durability_target == 0 &&
        !client.session_has_temp_objects && statements.size() == 1) {
      if (auto found = client.literal_constant_replies.find(statements[0].text);
          found != client.literal_constant_replies.end()) {
        cached_literal_reply_count_.fetch_add(1, std::memory_order_relaxed);
        SendCachedLiteralReply(client, found->second);
        return;
      }
    }
    if (client.transaction_status == 'I' && IsReadOnly(statements) &&
        !client.session_has_temp_objects) {
      ScheduleReadQuery(client, statements);
      return;
    }
    const bool has_open_txn_portal =
        std::ranges::any_of(client.portals, [](const auto& kv) {
          return kv.second.stream != nullptr && kv.second.stream->in_client_txn;
        });
    if (!client.session_has_temp_objects && !has_open_txn_portal &&
        !read_workers_.empty() &&
        std::ranges::all_of(
            statements, [](const pgwire::SqlStatement& statement) {
              const std::string cmd = UppercaseCommand(statement.text);
              return cmd == "SELECT" || cmd == "INSERT" || cmd == "UPDATE" ||
                     cmd == "DELETE" || cmd == "MERGE" || cmd == "BEGIN" ||
                     cmd == "START" || cmd == "COMMIT" || cmd == "END" ||
                     cmd == "ROLLBACK" || cmd == "ABORT" || cmd == "SET";
            })) {
      ScheduleSessionQuery(client, statements);
      return;
    }
    const bool catalog_change = std::ranges::any_of(
        statements, [](const pgwire::SqlStatement& statement) {
          return IsCatalogCommand(UppercaseCommand(statement.text));
        });
    if (catalog_change && HasUnquiescedSessionForCatalogChange(client)) {
      if (client.transaction) {
        EndOpenBlockDdl(client);
      }
      AbortSimpleQuery(
          client, "catalog change requires quiescent sessions; retry", "55006");
      return;
    }
    ExecuteStatements(client, statements, /*permit_deferred_commit=*/false,
                      nullptr, 0, nullptr, 0, nullptr,
                      /*offload_durability_on_loop=*/true);
  }

  void FailExtendedProtocol(Client& client, std::string_view message,
                            std::string_view sqlstate,
                            bool abort_tx_block = true,
                            std::optional<size_t> position = std::nullopt) {
    client.extended_query_failed = true;
    Queue(client, pgwire::ErrorResponse(message, sqlstate, "ERROR", position));
    if (abort_tx_block) {
      AbortExtendedImplicitTransaction(client);
      AbortTransactionForProtocolViolation(client);
    }
  }

  bool CheckNotAbortedExtended(Client& client, std::string_view sql,
                               bool stream_live = false) {
    if (client.transaction_status == 'E' &&
        (stream_live ||
         !IsSingleTransactionControlAllowedInAbortedBlock(sql))) {
      FailExtendedProtocol(
          client,
          "current transaction is aborted, commands ignored until end of "
          "transaction block",
          "25P02");
      return false;
    }
    return true;
  }

  void FailMissingPreparedOrPortal(Client& client, char target,
                                   std::string_view name) {
    if (client.transaction_status == 'E') {
      FailExtendedProtocol(
          client,
          "current transaction is aborted, commands ignored until end of "
          "transaction block",
          "25P02");
      return;
    }
    FailExtendedProtocol(
        client,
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
    const std::string command = UppercaseCommand(text);
    const ParsedTransactionModes begin_modes =
        IsBeginStatement(text) ? ParseBeginAccessMode(text)
                               : ParsedTransactionModes{.ok = false};
    return (begin_modes.ok && !begin_modes.unsupported) ||
           command == "ROLLBACK" || command == "ABORT" || command == "COMMIT" ||
           command == "END";
  }

  void ReportExtendedProbeError(Client& client, const Status& st,
                                const SqlEngine& engine,
                                TransactionContext* ctx,
                                std::string_view metadata_sql,
                                std::string error = {}) {
    if (error.empty()) {
      error =
          engine.LastError().empty() ? StatusMessage(st) : engine.LastError();
    }
    const std::string_view sqlstate =
        ServerSqlStateForStatus(st, error, "42601", engine.LastStatementType());
    std::optional<size_t> position;
    EnrichUndefinedColumnError(metadata_sql, ctx, 0, sqlstate, &error,
                               &position);
    FailExtendedProtocol(client, error, sqlstate, /*abort_tx_block=*/true,
                         position);
  }

  template <typename OnSuccess, typename OnError>
  bool ExecuteExtendedProbe(Client& client, std::string_view probe_sql,
                            const std::vector<Value>* exec_params,
                            bool include_extended_implicit_txn,
                            std::string_view exception_context,
                            bool suppress_exceptions, SqlEngine* pooled_engine,
                            ReplySocket* cancel_socket, bool* cancelled_out,
                            OnSuccess&& on_success, OnError&& on_error,
                            bool* probe_cancelled_out = nullptr) {
    try {
      ScopedSqlCpuAffinity sql_affinity;
      ScopedUdfSessionScope udf_scope(client.id);
      ScopedPreparedPlanSession plan_cache_scope(client.plan_cache.get());
      std::unique_ptr<TransactionContext> owned_txn;
      TransactionContext* ctx = client.transaction.get();
      if (ctx == nullptr && include_extended_implicit_txn) {
        ctx = client.extended_implicit_txn.get();
      }
      if (ctx == nullptr) {
        owned_txn = std::make_unique<TransactionContext>(
            database_->BeginReadOnlyContext());
        ctx = owned_txn.get();
      }
      ScopedActiveTransaction active_txn_guard(cancel_socket, &ctx->txn_);
      std::optional<SqlEngine> local_engine;
      SqlEngine& engine = pooled_engine != nullptr
                              ? *pooled_engine
                              : local_engine.emplace(*database_);
      engine.SetCapturePipelineExplain(false);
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
          FailExtendedProtocol(
              client, "canceling statement due to user request", "57014");
          return false;
        }
        return on_error(executed.GetStatus(), engine, *ctx);
      }
      return on_success(executed.Value(), *ctx);
    } catch (...) {
      if (!suppress_exceptions) {
        const Status failure =
            StatusFromCurrentException(std::string(exception_context));
        FailExtendedProtocol(client, failure.GetMessage(),
                             SqlStateForStatus(failure, "XX000"));
      }
      return false;
    }
  }

  void HandleParseMessage(Client& client, std::string_view payload,
                          bool in_worker = false,
                          SqlEngine* pooled_engine = nullptr,
                          ReplySocket* cancel_socket = nullptr,
                          bool* cancelled_out = nullptr) {
    (void)in_worker;
    auto parsed = pgwire::ParseParseMessage(payload);
    if (!parsed.HasValue()) {
      FailExtendedProtocol(client, StatusMessage(parsed.GetStatus()), "08P01");
      return;
    }
    pgwire::ParseMessage msg = std::move(parsed).MoveValue();
    if (!CheckNotAbortedExtended(client, msg.query)) {
      return;
    }
    if (msg.statement_name.empty()) {
      DestroyUnnamedPreparedAndPortal(client);
    } else if (client.prepared_statements.contains(msg.statement_name)) {
      FailExtendedProtocol(
          client,
          "prepared statement \"" + msg.statement_name + "\" already exists",
          "42P05");
      return;
    }
    auto split = pgwire::SplitSqlStatementsWithPositions(msg.query);
    if (!split.HasValue()) {
      FailExtendedProtocol(client, StatusMessage(split.GetStatus()), "54000");
      return;
    }
    if (split.Value().size() > 1) {
      FailExtendedProtocol(
          client, "cannot insert multiple commands into a prepared statement",
          "42601");
      return;
    }
    if (options_.max_prepared_statements > 0 &&
        !client.prepared_statements.contains(msg.statement_name) &&
        client.prepared_statements.size() >= options_.max_prepared_statements) {
      FailExtendedProtocol(client, "too many prepared statements in session",
                           "53200");
      return;
    }
    for (const uint32_t oid : msg.param_types) {
      if (!pgwire::IsSupportedPgTypeOid(oid)) {
        FailExtendedProtocol(
            client, "type with OID " + std::to_string(oid) + " does not exist",
            "42704");
        return;
      }
    }
    const size_t max_inferred = MaxUnquotedParamIndex(msg.query);
    if (max_inferred > kMaxBindParameterIndex) {
      FailExtendedProtocol(client, "bind parameter index out of range",
                           "08P01");
      return;
    }
    msg.param_types.resize(max_inferred, 0U);
    std::optional<std::vector<ValueType>> result_column_types;
    if (split.Value().size() == 1) {
      const std::string& stmt_sql = split.Value()[0].text;
      const std::string command = UppercaseCommand(stmt_sql);
      const bool is_txn_or_set = IsBeginStatement(stmt_sql) ||
                                 command == "COMMIT" || command == "END" ||
                                 command == "ROLLBACK" || command == "ABORT" ||
                                 command == "SET";
      if (!is_txn_or_set) {
        const size_t param_count = msg.param_types.size();
        if (param_count > 0) {
          InferPreparedParamTypes(client, stmt_sql, param_count,
                                  &msg.param_types);
        }
        bool has_untyped_param = false;
        const std::vector<Value> dummy_params =
            param_count > 0
                ? DummyDescribeParamValues(msg.param_types, &has_untyped_param)
                : std::vector<Value>{};
        const std::string check_sql =
            ExpandParameterizedMetadataSql(stmt_sql, &dummy_params);
        if (command == "COPY") {
          FailExtendedProtocol(client, "COPY is not supported", "0A000");
          return;
        }
        if (command != "EXPLAIN") {
          const GoogleSqlParseResult syntax_check =
              GoogleSqlFrontend::Parse(check_sql);
          if (!syntax_check.ok && !syntax_check.retryable) {
            FailExtendedProtocol(client,
                                 syntax_check.error.empty()
                                     ? "syntax error"
                                     : syntax_check.error,
                                 "42601");
            return;
          }
        }
        if (IsSelectStatement(split.Value())) {
          const bool is_read_only = IsReadOnly(split.Value());
          const std::string probe_sql =
              BuildDescribeProbeSql(stmt_sql, is_read_only);
          const std::string metadata_sql =
              BuildDescribeProbeSql(check_sql, is_read_only);
          if (!ExecuteExtendedProbe(
                  client, probe_sql, &dummy_params, true,
                  "statement parse probe failed", false, pooled_engine,
                  cancel_socket, cancelled_out,
                  [&](QueryResult& res, TransactionContext& ctx) {
                    if (const auto st = res.Statement();
                        st.has_value() && *st == StatementType::kSelect) {
                      std::vector<ValueType> probed = res.ColumnTypes();
                      ResolveDescribeMetadata(metadata_sql, ctx, false, nullptr,
                                              &probed);
                      result_column_types = std::move(probed);
                    }
                    return true;
                  },
                  [&](const Status& st, const SqlEngine& engine,
                      TransactionContext& ctx) {
                    std::string error = engine.LastError().empty()
                                            ? StatusMessage(st)
                                            : engine.LastError();
                    if (!has_untyped_param ||
                        IsSchemaOrSyntaxError(st, error)) {
                      ReportExtendedProbeError(client, st, engine, &ctx,
                                               metadata_sql, std::move(error));
                      return false;
                    }
                    return true;
                  })) {
            return;
          }
        }
      }
    }
    client.prepared_statements.insert_or_assign(
        std::move(msg.statement_name),
        Client::PreparedStatementState{
            .query = std::move(msg.query),
            .param_types = std::move(msg.param_types),
            .result_column_types = std::move(result_column_types),
        });
    Queue(client, pgwire::ParseComplete());
  }

  void HandleBindMessage(Client& client, std::string_view payload,
                         bool in_worker = false,
                         SqlEngine* pooled_engine = nullptr,
                         ReplySocket* cancel_socket = nullptr,
                         bool* cancelled_out = nullptr) {
    (void)in_worker;
    auto parsed = pgwire::ParseBindMessage(payload);
    if (!parsed.HasValue()) {
      FailExtendedProtocol(client, StatusMessage(parsed.GetStatus()), "08P01");
      return;
    }
    pgwire::BindMessage msg = std::move(parsed).MoveValue();
    const auto it = client.prepared_statements.find(msg.statement_name);
    if (it == client.prepared_statements.end()) {
      FailMissingPreparedOrPortal(client, 'S', msg.statement_name);
      return;
    }
    if (!CheckNotAbortedExtended(client, it->second.query)) {
      return;
    }
    if (!msg.portal_name.empty() && client.portals.contains(msg.portal_name)) {
      FailExtendedProtocol(
          client, "cursor \"" + msg.portal_name + "\" already exists", "42P03");
      return;
    }
    if (options_.max_portals > 0 && !client.portals.contains(msg.portal_name) &&
        client.portals.size() >= options_.max_portals) {
      FailExtendedProtocol(client, "too many portals in session", "53200");
      return;
    }
    const size_t expected_params = it->second.param_types.size();
    if (expected_params > kMaxBindParameterIndex) {
      FailExtendedProtocol(client, "bind parameter index out of range",
                           "08P01");
      return;
    }
    if (msg.params.size() != expected_params) {
      FailExtendedProtocol(
          client,
          "bind message supplies " + std::to_string(msg.params.size()) +
              " parameters, but prepared statement \"" + msg.statement_name +
              "\" requires " + std::to_string(expected_params),
          "08P01");
      return;
    }
    StatusOr<std::vector<Value>> bound_or =
        pgwire::DecodeAndValidateBoundSqlParameters(
            it->second.query, it->second.param_types, msg.param_formats,
            msg.params, MaxBoundSqlBytes());
    if (!bound_or.HasValue()) {
      const std::string err_msg = StatusMessage(bound_or.GetStatus());
      FailExtendedProtocol(client, err_msg, BindErrorSqlState(err_msg));
      return;
    }
    std::vector<Value> bound_params = std::move(bound_or).MoveValue();
    if (msg.result_formats.size() > 1) {
      auto split = pgwire::SplitSqlStatementsWithPositions(it->second.query);
      if (!split.HasValue()) {
        FailExtendedProtocol(client, StatusMessage(split.GetStatus()), "54000");
        return;
      }
      if (split.Value().size() == 1 && IsSelectStatement(split.Value())) {
        const std::string probe_sql = BuildDescribeProbeSql(
            split.Value()[0].text, IsReadOnly(split.Value()));
        const std::string metadata_sql =
            ExpandParameterizedMetadataSql(probe_sql, &bound_params);
        bool format_mismatch = false;
        bool probe_cancelled = false;
        size_t col_count = 0;
        if (!ExecuteExtendedProbe(
                client, probe_sql, &bound_params, false, "statement bind probe",
                true, pooled_engine, cancel_socket, cancelled_out,
                [&](QueryResult& result, TransactionContext&) {
                  if (result.Statement() &&
                      *result.Statement() == StatementType::kSelect) {
                    const size_t resolved_cols =
                        ResolveResultColumnNames(metadata_sql, result).size();
                    if (msg.result_formats.size() != resolved_cols) {
                      format_mismatch = true;
                      col_count = resolved_cols;
                      return false;
                    }
                  }
                  return true;
                },
                [](const Status&, const SqlEngine&, TransactionContext&) {
                  return true;
                },
                &probe_cancelled)) {
          if (probe_cancelled) {
            return;
          }
          if (format_mismatch) {
            FailExtendedProtocol(client,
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
    Client::PortalState portal;
    portal.statement_name = msg.statement_name;
    portal.query = it->second.query;
    portal.bound_params = std::move(bound_params);
    portal.has_bound_params = (expected_params > 0);
    portal.result_formats = std::move(msg.result_formats);
    portal.result_column_types = it->second.result_column_types;
    portal.select_param_oids = ExtractBareParamSelectColumnOids(
        it->second.query, it->second.param_types);
    portal.source_has_params = (expected_params > 0);
    if (auto existing = client.portals.find(msg.portal_name);
        existing != client.portals.end()) {
      AbortStream(client, existing->second.stream);
    }
    client.portals.insert_or_assign(std::move(msg.portal_name),
                                    std::move(portal));
    Queue(client, pgwire::BindComplete());
  }

  void HandleCloseMessage(Client& client, std::string_view payload) {
    auto parsed = pgwire::ParseCloseMessage(payload);
    if (!parsed.HasValue()) {
      FailExtendedProtocol(client, StatusMessage(parsed.GetStatus()), "08P01");
      return;
    }
    const pgwire::CloseMessage msg = std::move(parsed).MoveValue();
    if (msg.target == 'S') {
      client.prepared_statements.erase(msg.name);
      for (auto it = client.portals.begin(); it != client.portals.end();) {
        if (it->second.statement_name == msg.name) {
          AbortStream(client, it->second.stream);
          it = client.portals.erase(it);
        } else {
          ++it;
        }
      }
    } else if (auto it = client.portals.find(msg.name);
               it != client.portals.end()) {
      AbortStream(client, it->second.stream);
      client.portals.erase(it);
    }
    Queue(client, pgwire::CloseComplete());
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

  static void MarkTempObjectStatementType(Client& client, StatementType type) {
    if (type == StatementType::kCreateView ||
        type == StatementType::kCreateFunction ||
        type == StatementType::kCreateConstant) {
      client.session_has_temp_objects = true;
    }
  }

  bool ValidateStatementContext(Client& client, const TransactionContext& ctx,
                                bool is_session_txn, bool extended_mode,
                                std::string_view sql, std::string_view command,
                                std::string* err_msg,
                                std::string_view* err_state) {
    const bool is_ro = ctx.txn_.IsReadOnly() ||
                       (is_session_txn && client.transaction_read_only);
    if (is_ro && StatementRequiresWrite(sql, command)) {
      *err_msg = "cannot execute " + std::string(command) +
                 " in a read-only transaction";
      *err_state = "25006";
      return false;
    }
    if (command == "COPY") {
      *err_msg = "COPY is not supported";
      *err_state = "0A000";
      return false;
    }
    if (is_session_txn) {
      client.transaction_has_snapshot = true;
    }
    if (IsCatalogCommand(command)) {
      if (client.transaction && !client.open_block_has_ddl) {
        client.open_block_has_ddl = true;
        open_block_ddl_sessions_.fetch_add(1, std::memory_order_acq_rel);
      } else if (extended_mode && !client.transaction &&
                 client.extended_implicit_txn &&
                 !client.extended_implicit_has_ddl) {
        client.extended_implicit_has_ddl = true;
        open_block_ddl_sessions_.fetch_add(1, std::memory_order_acq_rel);
      }
    }
    if (PostgresServer::RegistersTempObject(sql)) {
      client.session_has_temp_objects = true;
    }
    return true;
  }

  void AbortOnDurabilitySyncFailure(Client& client, const Status& durable,
                                    std::optional<size_t> discard_earlier) {
    const bool block = client.transaction_status != 'I';
    AbortOpenTransaction(client);
    client.transaction_status = block ? 'E' : 'I';
    if (discard_earlier.has_value()) {
      pgwire::DiscardQueuedReply(client.output, client.output_offset,
                                 *discard_earlier);
    }
    Queue(client, pgwire::ErrorResponse("transaction durability failed: " +
                                            StatusMessage(durable),
                                        SqlStateForStatus(durable, "XX000")));
  }

  static void RecordActiveTxnDependencies(Client& client,
                                          TransactionContext* auto_txn,
                                          TransactionContext* implicit_txn) {
    if (auto_txn != nullptr) {
      RecordReplyDependency(client, *auto_txn);
    }
    if (implicit_txn != nullptr) {
      RecordReplyDependency(client, *implicit_txn);
    }
    if (client.transaction) {
      RecordReplyDependency(client, *client.transaction);
    }
  }

  bool ProbeDescribeRowDescription(
      Client& client, QueryResult& result, TransactionContext& ctx,
      std::string_view metadata_sql, bool source_has_params,
      const std::vector<uint32_t>& param_col_oids,
      const std::vector<uint16_t>& result_formats,
      const std::optional<std::vector<ValueType>>& expected_types,
      bool enforce_type_match, std::vector<ValueType>* probed_types_out,
      std::string* row_desc_wire_out, bool* is_select_out) {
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
      FailExtendedProtocol(client, "cached plan must not change result type",
                           "XX000");
      return false;
    }
    if (result_formats.size() > 1 && result_formats.size() != col_count) {
      FailExtendedProtocol(
          client, "result format count does not match column count", "08P01");
      return false;
    }
    if (col_count > std::numeric_limits<uint16_t>::max()) {
      FailExtendedProtocol(client, "too many columns for PostgreSQL protocol",
                           "54001");
      return false;
    }
    std::vector<Column> probed_columns = result.Columns();
    AnnotateBooleanColumnsFromSql(metadata_sql, col_names, probed_types,
                                  &probed_columns);
    *row_desc_wire_out = pgwire::RowDescription(
        BuildColumnDescriptions(col_names, Row(), col_count, probed_types,
                                probed_columns, param_col_oids),
        result_formats);
    *probed_types_out = std::move(probed_types);
    return true;
  }

  void HandleDescribeMessage(Client& client, std::string_view payload,
                             bool in_worker = false,
                             SqlEngine* pooled_engine = nullptr,
                             ReplySocket* cancel_socket = nullptr,
                             bool* cancelled_out = nullptr) {
    (void)in_worker;
    auto parsed = pgwire::ParseDescribeMessage(payload);
    if (!parsed.HasValue()) {
      FailExtendedProtocol(client, StatusMessage(parsed.GetStatus()), "08P01");
      return;
    }
    const pgwire::DescribeMessage msg = std::move(parsed).MoveValue();
    if (msg.target == 'S') {
      const auto it = client.prepared_statements.find(msg.name);
      if (it == client.prepared_statements.end()) {
        FailMissingPreparedOrPortal(client, 'S', msg.name);
        return;
      }
      if (!CheckNotAbortedExtended(client, it->second.query)) {
        return;
      }
      const std::vector<uint32_t>& param_oids = it->second.param_types;
      const size_t param_count = param_oids.size();
      if (param_count > kMaxBindParameterIndex) {
        FailExtendedProtocol(client, "bind parameter index out of range",
                             "08P01");
        return;
      }
      auto split = pgwire::SplitSqlStatementsWithPositions(it->second.query);
      if (!split.HasValue() || split.Value().empty() ||
          !IsSelectStatement(split.Value())) {
        Queue(client, pgwire::ParameterDescription(param_oids));
        Queue(client, pgwire::NoData());
        return;
      }
      bool has_untyped_param = false;
      const std::vector<Value> dummy_params =
          param_count > 0 ? DummyDescribeParamValues(it->second.param_types,
                                                     &has_untyped_param)
                          : std::vector<Value>{};
      const std::string probe_sql = BuildDescribeProbeSql(
          split.Value()[0].text, IsReadOnly(split.Value()));
      const std::string metadata_sql =
          ExpandParameterizedMetadataSql(probe_sql, &dummy_params);
      static_cast<void>(ExecuteExtendedProbe(
          client, probe_sql, &dummy_params, true, "statement describe failed",
          false, pooled_engine, cancel_socket, cancelled_out,
          [&](QueryResult& result, TransactionContext& ctx) {
            bool is_select = false;
            std::string row_desc_wire;
            std::vector<ValueType> probed_types;
            const std::vector<uint32_t> param_col_oids =
                ExtractBareParamSelectColumnOids(it->second.query,
                                                 it->second.param_types);
            if (!ProbeDescribeRowDescription(
                    client, result, ctx, metadata_sql, param_count > 0,
                    param_col_oids, {}, std::nullopt, false, &probed_types,
                    &row_desc_wire, &is_select)) {
              return false;
            }
            Queue(client, pgwire::ParameterDescription(param_oids));
            if (!is_select) {
              Queue(client, pgwire::NoData());
              return true;
            }
            if (!it->second.result_column_types.has_value()) {
              it->second.result_column_types = std::move(probed_types);
            }
            Queue(client, row_desc_wire);
            return true;
          },
          [&](const Status& st, const SqlEngine& engine,
              TransactionContext& ctx) {
            std::string error = engine.LastError().empty() ? StatusMessage(st)
                                                           : engine.LastError();
            if (param_count > 0 && has_untyped_param &&
                !IsSchemaOrSyntaxError(st, error)) {
              Queue(client, pgwire::ParameterDescription(param_oids));
              Queue(client, pgwire::NoData());
              return false;
            }
            ReportExtendedProbeError(client, st, engine, &ctx, metadata_sql,
                                     std::move(error));
            return false;
          }));
      return;
    }

    const auto it = client.portals.find(msg.name);
    if (it == client.portals.end()) {
      FailMissingPreparedOrPortal(client, 'P', msg.name);
      return;
    }
    Client::PortalState& portal = it->second;
    if (!CheckNotAbortedExtended(client, portal.query)) {
      return;
    }
    auto split = pgwire::SplitSqlStatementsWithPositions(portal.query);
    if (!split.HasValue()) {
      FailExtendedProtocol(client, StatusMessage(split.GetStatus()), "54000");
      return;
    }
    if (split.Value().empty() || !IsSelectStatement(split.Value())) {
      portal.described = true;
      portal.is_select = false;
      Queue(client, pgwire::NoData());
      return;
    }
    const std::string probe_sql =
        BuildDescribeProbeSql(split.Value()[0].text, IsReadOnly(split.Value()));
    const std::vector<Value>* exec_params =
        portal.has_bound_params ? &portal.bound_params : nullptr;
    const std::string metadata_sql =
        ExpandParameterizedMetadataSql(probe_sql, exec_params);
    static_cast<void>(ExecuteExtendedProbe(
        client, probe_sql, exec_params, true, "portal describe failed", false,
        pooled_engine, cancel_socket, cancelled_out,
        [&](QueryResult& result, TransactionContext& ctx) {
          bool is_select = false;
          std::string row_desc_wire;
          std::vector<ValueType> probed_types;
          if (!ProbeDescribeRowDescription(
                  client, result, ctx, metadata_sql, portal.source_has_params,
                  portal.select_param_oids, portal.result_formats,
                  portal.result_column_types, /*enforce_type_match=*/true,
                  &probed_types, &row_desc_wire, &is_select)) {
            return false;
          }
          portal.described = true;
          portal.is_select = is_select;
          if (!is_select) {
            Queue(client, pgwire::NoData());
            return true;
          }
          portal.result_column_types = std::move(probed_types);
          Queue(client, row_desc_wire);
          return true;
        },
        [&](const Status& st, const SqlEngine& engine,
            TransactionContext& ctx) {
          ReportExtendedProbeError(client, st, engine, &ctx, metadata_sql);
          return false;
        }));
  }

  void StreamPortalSelect(Client& client, Client::PortalState& portal,
                          std::string_view portal_name, uint32_t max_rows,
                          bool in_worker, ReplySocket* cancel_socket,
                          bool* cancelled_out,
                          std::unique_ptr<ActiveSelectStream> stream) {
    auto fail_stream = [&](std::string_view message,
                           std::string_view sqlstate) {
      AbortStream(client, stream);
      portal.completed = true;
      AbortStream(client, portal.stream);
      FailExtendedProtocol(client, message, sqlstate, true);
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
    auto check_queue_limit = [&](size_t queued_total, bool strict_ge,
                                 size_t base_queued) -> bool {
      const bool over = strict_ge ? (queued_total >= kMaxQueuedOutputBytes)
                                  : (queued_total > kMaxQueuedOutputBytes);
      if (!over) {
        return false;
      }
      fail_stream(base_queued > 0
                      ? "result exceeds the server's queued-output limit "
                        "(pending unread output)"
                      : "result exceeds the server's queued-output limit",
                  "53200");
      return true;
    };
    auto handle_durability = [&](std::string& wire,
                                 std::unique_ptr<ActiveSelectStream>* st_ptr,
                                 bool emit_rfq, bool ro_err, bool abort_open,
                                 bool suspend_portal, bool mark_done) -> bool {
      if (client.reply_durability_target <= database_->DurableWalLSN()) {
        return true;
      }
      if (mark_done) {
        portal.completed = true;
        portal.completed_tag = "SELECT 0";
      }
      if (in_worker && client.permit_deferred_commit) {
        Queue(client, wire);
        if (suspend_portal) {
          portal.stream = std::move(*st_ptr);
        } else if (st_ptr != nullptr && *st_ptr != nullptr) {
          client.active_stream = std::move(*st_ptr);
        }
        return false;
      }
      if (!in_worker) {
        const bool in_client_txn = stream->in_client_txn;
        if (EnqueueStreamDurabilityWait(
                client, client.reply_durability_target, &wire, st_ptr,
                in_client_txn, emit_rfq, ro_err, abort_open, false,
                suspend_portal,
                suspend_portal ? std::string(portal_name) : std::string())) {
          return false;
        }
      }
      const Status dur_st =
          WaitForCommitDurableSafe(client.reply_durability_target);
      if (dur_st != Status::kSuccess) {
        fail_stream(dur_st.GetMessage(), SqlStateForStatus(dur_st, "XX000"));
        return false;
      }
      return true;
    };
    auto finish_completed_stream = [&](std::string& wire, bool append_complete,
                                       size_t already_queued) {
      if (append_complete) {
        wire += pgwire::CommandComplete("SELECT " +
                                        std::to_string(stream->row_count));
        if (check_queue_limit(already_queued + wire.size(), false, 0)) {
          return;
        }
      }
      stream->result.reset();
      if (stream->owned_txn && !stream->owned_txn->IsFinished()) {
        RecordReplyDependency(client, *stream->owned_txn);
        const Status commit = CommitForReply(client, *stream->owned_txn);
        if (commit != Status::kSuccess) {
          fail_stream("transaction commit failed: " + StatusMessage(commit),
                      SqlStateForStatus(commit, "40001"));
          return;
        }
      } else if (client.transaction) {
        RecordReplyDependency(client, *client.transaction);
      } else if (client.extended_implicit_txn) {
        RecordReplyDependency(client, *client.extended_implicit_txn);
      }
      if (!handle_durability(wire, nullptr, false, !stream->in_client_txn,
                             stream->in_client_txn, false, true)) {
        return;
      }
      if (!in_worker || !client.permit_deferred_commit) {
        client.reply_durability_target = 0;
      }
      portal.completed = true;
      portal.completed_tag = "SELECT 0";
      Queue(client, wire);
    };

    stream->emit_ready_for_query_on_finish = false;
    stream->in_statement_block = true;
    stream->row_count = 0;
    if (!stream->statements) {
      stream->statements =
          std::make_shared<const std::vector<pgwire::SqlStatement>>();
      stream->next_statement_idx = 0;
    }
    if (max_rows > 0) {
      const size_t already_queued =
          client.external_queued_output_bytes +
          (client.output.size() - client.output_offset);
      std::string wire;
      size_t sent_this_call = 0;
      const auto pull_batch_safe = [&]() -> bool {
        if (cancel_socket != nullptr && cancel_socket->IsCancelled()) {
          if (cancelled_out != nullptr) {
            *cancelled_out = true;
          }
          fail_stream("canceling statement due to user request", "57014");
          return false;
        }
        stream->chunk_row_offset = 0;
        {
          TransactionContext* pull_ctx =
              ResolveStreamTxnContext(client, *stream);
          ScopedActiveTransaction pull_txn_guard(
              cancel_socket, pull_ctx ? &pull_ctx->txn_ : nullptr);
          stream->chunk_row_count = PullNextStreamBatch(stream.get());
        }
        return stream->chunk_row_count > 0 ||
               !fail_if_pull_err(StreamResultStatus(*stream));
      };
      while (sent_this_call < max_rows) {
        if (stream->chunk_row_offset >= stream->chunk_row_count) {
          if (!pull_batch_safe()) {
            return;
          }
          const Row sample = stream->chunk_row_count > 0
                                 ? BuildSampleRowFromChunk(
                                       stream->chunk, stream->chunk_row_count)
                                 : Row();
          if (const Status hdr_st =
                  EnsureStreamHeader(stream.get(), sample, &wire);
              hdr_st != Status::kSuccess) {
            fail_stream(hdr_st.GetMessage(), "54001");
            return;
          }
          if (stream->chunk_row_count == 0) {
            finish_completed_stream(wire, true, already_queued);
            return;
          }
        }
        if (check_queue_limit(already_queued + wire.size(), true, 0)) {
          return;
        }
        const size_t want =
            std::min(stream->chunk_row_count - stream->chunk_row_offset,
                     static_cast<size_t>(max_rows) - sent_this_call);
        size_t written = 0;
        const Status row_st = pgwire::AppendDataRowsFromChunk(
            &wire, stream->chunk, stream->chunk_row_offset,
            stream->chunk_row_offset + want,
            kMaxQueuedOutputBytes - already_queued, stream->result_formats,
            &written, stream->column_descriptions);
        if (row_st != Status::kSuccess) {
          fail_stream(row_st.GetMessage(), SqlStateForStatus(row_st, "XX000"));
          return;
        }
        if (written == 0) {
          fail_stream(already_queued > 0
                          ? "result exceeds the server's queued-output limit "
                            "(pending unread output)"
                          : "result exceeds the server's queued-output limit",
                      "53200");
          return;
        }
        if (check_queue_limit(already_queued + wire.size(), false,
                              already_queued)) {
          return;
        }
        stream->chunk_row_offset += written;
        stream->row_count += written;
        sent_this_call += written;
      }
      if (stream->chunk_row_offset >= stream->chunk_row_count) {
        if (!pull_batch_safe()) {
          return;
        }
        if (stream->chunk_row_count == 0) {
          finish_completed_stream(wire, true, already_queued);
          return;
        }
      }
      const Status detach_st = DetachResultForSuspend(client, stream.get());
      if (detach_st != Status::kSuccess) {
        fail_stream(detach_st.GetMessage(),
                    ServerSqlStateForStatus(detach_st, {}, "53200"));
        return;
      }
      wire += pgwire::PortalSuspended();
      RecordStreamReplyDependencies(client, *stream);
      if (check_queue_limit(already_queued + wire.size(), false, 0) ||
          !handle_durability(wire, &stream, false, false, false, true, false)) {
        return;
      }
      Queue(client, wire);
      portal.stream = std::move(stream);
      return;
    }

    std::string wire;
    bool eof = false;
    Status chunk_st = Status::kSuccess;
    {
      TransactionContext* pull_ctx = ResolveStreamTxnContext(client, *stream);
      ScopedActiveTransaction pull_txn_guard(
          cancel_socket, pull_ctx != nullptr ? &pull_ctx->txn_ : nullptr);
      chunk_st = PullSelectWireChunk(stream.get(), kClientStreamChunkBytes,
                                     &wire, &eof, cancel_socket);
    }
    if (fail_if_pull_err(chunk_st)) {
      return;
    }
    if (!eof) {
      RecordStreamReplyDependencies(client, *stream);
      const size_t queued = client.external_queued_output_bytes +
                            (client.output.size() - client.output_offset);
      if (check_queue_limit(queued + wire.size(), false, 0)) {
        return;
      }
      stream->reply_durability_target = client.reply_durability_target;
      if (!handle_durability(wire, &stream, false, false, false, false, true)) {
        return;
      }
      portal.completed = true;
      portal.completed_tag = "SELECT 0";
      Queue(client, wire);
      client.active_stream = std::move(stream);
      return;
    }
    finish_completed_stream(wire, false, 0);
  }

  bool ExecBeginShared(Client& client, std::string_view sql,
                       std::unique_ptr<TransactionContext>* implicit,
                       bool adopt_extended_implicit, std::string* fail_msg,
                       std::string* fail_sqlstate) {
    const ParsedTransactionModes parsed = ParseBeginAccessMode(sql);
    if (!parsed.ok) {
      *fail_msg = "syntax error at or near \"" + std::string(sql) + "\"";
      *fail_sqlstate = "42601";
      return false;
    }
    if (parsed.unsupported) {
      *fail_msg = parsed.unsupported_reason;
      *fail_sqlstate = "0A000";
      return false;
    }
    if (client.transaction_status == 'E') {
      Queue(client,
            pgwire::NoticeResponse("there is already a transaction in progress",
                                   "25001", "WARNING"));
      Queue(client, pgwire::CommandComplete("BEGIN"));
      return true;
    }
    if (!client.transaction) {
      const bool read_only =
          (parsed.mode == TransactionAccessMode::kReadOnly) ||
          (parsed.mode == TransactionAccessMode::kDefault &&
           client.session_default_read_only);
      if (adopt_extended_implicit && client.extended_implicit_txn) {
        client.transaction = std::move(client.extended_implicit_txn);
        client.transaction_read_only =
            read_only || client.transaction->txn_.IsReadOnly();
        client.transaction_has_snapshot = true;
        if (client.extended_implicit_has_ddl) {
          client.extended_implicit_has_ddl = false;
          client.open_block_has_ddl = true;
        }
      } else if (!adopt_extended_implicit && implicit != nullptr && *implicit) {
        const bool implicit_ro =
            client.transaction_read_only || (*implicit)->txn_.IsReadOnly();
        if (read_only && !implicit_ro) {
          client.transaction = std::move(*implicit);
          client.transaction_read_only = true;
        } else if (!read_only && implicit_ro) {
          if (client.transaction_has_snapshot) {
            *fail_msg =
                "transaction read-write mode must be set before any query";
            *fail_sqlstate = "25001";
            return false;
          }
          AbortAndRelease(client, *implicit);
          client.transaction =
              std::make_unique<TransactionContext>(database_->BeginContext());
          client.transaction_read_only = false;
          client.transaction_has_snapshot = false;
        } else {
          client.transaction = std::move(*implicit);
          client.transaction_read_only = implicit_ro;
        }
      } else {
        client.transaction = std::make_unique<TransactionContext>(
            read_only ? database_->BeginReadOnlyContext()
                      : database_->BeginContext());
        client.transaction_read_only = read_only;
        client.transaction_has_snapshot = false;
      }
    } else {
      Queue(client,
            pgwire::NoticeResponse("there is already a transaction in progress",
                                   "25001", "WARNING"));
    }
    client.transaction_status = 'T';
    Queue(client, pgwire::CommandComplete("BEGIN"));
    return true;
  }

  void ExecRollbackShared(Client& client,
                          std::unique_ptr<TransactionContext>* implicit,
                          bool extended_mode) {
    const bool no_open_block =
        client.transaction == nullptr &&
        (extended_mode ? client.extended_implicit_txn == nullptr
                       : (implicit == nullptr || *implicit == nullptr)) &&
        client.transaction_status != 'E';
    AbortOpenTransaction(client);
    if (implicit != nullptr) {
      AbortAndRelease(client, *implicit);
    }
    EndOpenBlockDdl(client);
    client.transaction_status = 'I';
    if (no_open_block) {
      Queue(client,
            pgwire::NoticeResponse("there is no transaction in progress",
                                   "25P01", "WARNING"));
    }
    Queue(client, pgwire::CommandComplete("ROLLBACK"));
  }

  bool ExecCommitShared(Client& client,
                        std::unique_ptr<TransactionContext>* implicit,
                        bool in_worker, bool extended_mode,
                        bool* async_wait_started, std::string* fail_msg,
                        std::string* fail_state) {
    *async_wait_started = false;
    if (client.transaction_status == 'E') {
      if (implicit != nullptr) {
        AbortAndRelease(client, *implicit);
      }
      EndOpenBlockDdl(client);
      client.transaction_status = 'I';
      Queue(client, pgwire::CommandComplete("ROLLBACK"));
      return true;
    }
    const bool no_open_block =
        client.transaction == nullptr &&
        (extended_mode ? client.extended_implicit_txn == nullptr
                       : (implicit == nullptr || *implicit == nullptr));
    auto fail_commit = [&](std::string msg, std::string_view state) {
      EndOpenBlockDdl(client);
      if (extended_mode) {
        EndExtendedImplicitDdl(client);
      }
      client.transaction_status = 'I';
      *fail_msg = std::move(msg);
      *fail_state = std::string(state);
      return false;
    };
    if (extended_mode) {
      std::unique_ptr<TransactionContext>& active_txn =
          client.transaction ? client.transaction
                             : client.extended_implicit_txn;
      if (active_txn) {
        if (client.transaction) {
          CloseTransactionPortals(client);
        } else {
          CloseImplicitPortals(client);
        }
        const bool prev_defer = client.permit_deferred_commit;
        if (!in_worker &&
            deferred_commits_enabled_.load(std::memory_order_acquire)) {
          client.permit_deferred_commit = true;
        }
        RecordReplyDependency(client, *active_txn);
        const Status status = CommitForReply(client, *active_txn);
        if (!in_worker) {
          client.permit_deferred_commit = prev_defer;
        }
        if (status != Status::kSuccess) {
          AbortContext(client, *active_txn);
          active_txn.reset();
          client.transaction_read_only = false;
          client.transaction_has_snapshot = false;
          return fail_commit(
              "transaction commit failed: " + StatusMessage(status),
              SqlStateForStatus(status, "40001"));
        }
        active_txn.reset();
        client.transaction_read_only = false;
        client.transaction_has_snapshot = false;
        EndOpenBlockDdl(client);
        EndExtendedImplicitDdl(client);
        client.transaction_status = 'I';
        if (client.reply_durability_target > database_->DurableWalLSN()) {
          if (in_worker && client.permit_deferred_commit) {
            Queue(client, pgwire::CommandComplete("COMMIT"));
            return true;
          }
          if (!in_worker) {
            std::string commit_wire = pgwire::CommandComplete("COMMIT");
            if (EnqueueStreamDurabilityWait(
                    client, client.reply_durability_target, &commit_wire,
                    nullptr, false, false, false, false)) {
              *async_wait_started = true;
              return true;
            }
          }
          const Status dur_st =
              WaitForCommitDurableSafe(client.reply_durability_target);
          if (dur_st != Status::kSuccess) {
            return fail_commit(
                "transaction durability failed: " + StatusMessage(dur_st),
                SqlStateForStatus(dur_st, "XX000"));
          }
          client.reply_durability_target = 0;
        }
        Queue(client, pgwire::CommandComplete("COMMIT"));
        return true;
      }
      EndExtendedImplicitDdl(client);
    } else {
      if (client.transaction) {
        CloseTransactionPortals(client);
        const Status status = CommitForReply(client, *client.transaction);
        client.transaction.reset();
        client.transaction_read_only = false;
        client.transaction_has_snapshot = false;
        if (status != Status::kSuccess) {
          return fail_commit(
              "transaction commit failed: " + StatusMessage(status),
              SqlStateForStatus(status, "40001"));
        }
      }
      if (implicit != nullptr && *implicit) {
        const bool finished = (*implicit)->IsFinished();
        const Status status =
            finished ? Status::kSuccess : CommitForReply(client, **implicit);
        implicit->reset();
        if (!finished && status != Status::kSuccess) {
          return fail_commit(
              "transaction commit failed: " + StatusMessage(status),
              SqlStateForStatus(status, "40001"));
        }
      }
    }
    EndOpenBlockDdl(client);
    client.transaction_status = 'I';
    if (no_open_block) {
      Queue(client,
            pgwire::NoticeResponse("there is no transaction in progress",
                                   "25P01", "WARNING"));
    }
    Queue(client, pgwire::CommandComplete("COMMIT"));
    return true;
  }

  static bool DrainNonSelectCommand(QueryResult& result,
                                    ReplySocket* cancel_socket,
                                    bool* cancelled_out, int64_t* affected_out,
                                    std::string* err_msg,
                                    std::string_view* sqlstate) {
    const Status drain_status = DrainCommandResult(result, affected_out);
    if (drain_status != Status::kSuccess) {
      const bool cancelled = drain_status == Status::kQueryCanceled &&
                             cancel_socket != nullptr &&
                             cancel_socket->IsCancelled();
      if (cancelled && cancelled_out != nullptr) {
        *cancelled_out = true;
      }
      *err_msg = cancelled ? "canceling statement due to user request"
                           : "statement execution failed: " +
                                 StatusMessage(drain_status);
      *sqlstate = cancelled
                      ? "57014"
                      : ServerSqlStateForStatus(drain_status, {}, "XX000");
      return false;
    }
    if (cancel_socket != nullptr && cancel_socket->IsCancelled()) {
      if (cancelled_out != nullptr) {
        *cancelled_out = true;
      }
      *err_msg = "canceling statement due to user request";
      *sqlstate = "57014";
      return false;
    }
    return true;
  }

  void HandleExecuteMessage(Client& client, std::string_view payload,
                            bool in_worker = false,
                            SqlEngine* pooled_engine = nullptr,
                            ReplySocket* cancel_socket = nullptr,
                            bool* cancelled_out = nullptr) {
    auto parsed = pgwire::ParseExecuteMessage(payload);
    if (!parsed.HasValue()) {
      FailExtendedProtocol(client, StatusMessage(parsed.GetStatus()), "08P01");
      return;
    }
    const pgwire::ExecuteMessage msg = std::move(parsed).MoveValue();
    const auto it = client.portals.find(msg.portal_name);
    if (it == client.portals.end()) {
      FailMissingPreparedOrPortal(client, 'P', msg.portal_name);
      return;
    }
    Client::PortalState& portal = it->second;
    if (!CheckNotAbortedExtended(client, portal.query,
                                 portal.stream != nullptr)) {
      return;
    }
    if (portal.completed) {
      if (portal.completed_empty_query) {
        Queue(client, pgwire::EmptyQueryResponse());
      } else {
        Queue(client, pgwire::CommandComplete(
                          portal.completed_tag.empty()
                              ? std::string_view("SELECT 0")
                              : std::string_view(portal.completed_tag)));
      }
      return;
    }
    auto fail_portal = [&](std::string_view message, std::string_view sqlstate,
                           std::optional<size_t> position = std::nullopt) {
      portal.completed = true;
      AbortStream(client, portal.stream);
      FailExtendedProtocol(client, message, sqlstate, true, position);
    };
    if (portal.cancelled || client.cancel_requested) {
      portal.cancelled = false;
      client.cancel_requested = false;
      fail_portal("canceling statement due to user request", "57014");
      return;
    }
    if (portal.stream != nullptr) {
      std::unique_ptr<ActiveSelectStream> cached = std::move(portal.stream);
      try {
        StreamPortalSelect(client, portal, msg.portal_name, msg.max_rows,
                           in_worker, cancel_socket, cancelled_out,
                           std::move(cached));
      } catch (...) {
        const Status failure =
            StatusFromCurrentException("portal execution failed");
        fail_portal(failure.GetMessage(), SqlStateForStatus(failure, "XX000"));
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
      Queue(client, pgwire::EmptyQueryResponse());
      return;
    }
    if (split.Value().size() > 1) {
      fail_portal("cannot insert multiple commands into a prepared statement",
                  "42601");
      return;
    }
    const pgwire::SqlStatement& stmt = split.Value()[0];
    const std::string command = UppercaseCommand(stmt.text);
    if (IsBeginStatement(stmt.text)) {
      std::string err_msg;
      std::string err_state;
      if (!ExecBeginShared(client, stmt.text, nullptr, true, &err_msg,
                           &err_state)) {
        fail_portal(err_msg, err_state);
        return;
      }
      portal.completed = true;
      portal.completed_tag = "BEGIN";
      return;
    }
    if (command == "ROLLBACK" || command == "ABORT") {
      portal.completed = true;
      portal.completed_tag = "ROLLBACK";
      ExecRollbackShared(client, nullptr, /*extended_mode=*/true);
      return;
    }
    if (command == "COMMIT" || command == "END") {
      portal.completed = true;
      portal.completed_tag =
          client.transaction_status == 'E' ? "ROLLBACK" : "COMMIT";
      bool async_started = false;
      std::string err_msg;
      std::string err_state;
      if (!ExecCommitShared(client, nullptr, in_worker, true, &async_started,
                            &err_msg, &err_state)) {
        FailExtendedProtocol(client, err_msg, err_state, false);
      }
      return;
    }
    if (command == "SET") {
      portal.completed = true;
      portal.completed_tag = "SET";
      std::unique_ptr<TransactionContext> no_implicit;
      std::string set_error;
      std::string set_sqlstate;
      if (!ApplySetTransactionMode(client, no_implicit, stmt.text, &set_error,
                                   &set_sqlstate)) {
        fail_portal(set_error, set_sqlstate);
        return;
      }
      Queue(client, pgwire::CommandComplete("SET"));
      return;
    }
    const bool is_catalog_cmd = IsCatalogCommand(command);
    if (open_block_ddl_sessions_.load(std::memory_order_acquire) != 0 &&
        !client.open_block_has_ddl && !client.extended_implicit_has_ddl &&
        TouchesCatalogOrUserTable(stmt.text, command)) {
      fail_portal("catalog change in progress in another session; retry",
                  "55006");
      return;
    }
    if (is_catalog_cmd &&
        (in_worker || HasUnquiescedSessionForCatalogChange(client))) {
      fail_portal("catalog change requires quiescent sessions; retry", "55006");
      return;
    }
    TransactionContext* context = client.transaction.get();
    if (context == nullptr) {
      if (client.extended_implicit_txn == nullptr) {
        client.extended_implicit_txn = std::make_unique<TransactionContext>(
            client.session_default_read_only ? database_->BeginReadOnlyContext()
                                             : database_->BeginContext());
      }
      context = client.extended_implicit_txn.get();
    }
    std::string err_msg;
    std::string_view err_state;
    if (!ValidateStatementContext(
            client, *context, context == client.transaction.get(),
            /*extended_mode=*/true, stmt.text, command, &err_msg, &err_state)) {
      fail_portal(err_msg, err_state);
      return;
    }
    std::optional<QueryResult> result;
    auto fail_exec = [&](std::string_view message, std::string_view sqlstate,
                         std::optional<size_t> position = std::nullopt) {
      result.reset();
      fail_portal(message, sqlstate, position);
    };
    try {
      ScopedSqlCpuAffinity sql_affinity;
      ScopedUdfSessionScope udf_scope(client.id);
      ScopedPreparedPlanSession plan_cache_scope(client.plan_cache.get());
      ScopedActiveTransaction active_txn_guard(cancel_socket, &context->txn_);
      std::optional<SqlEngine> local_engine;
      SqlEngine& engine = pooled_engine != nullptr
                              ? *pooled_engine
                              : local_engine.emplace(*database_);
      engine.SetCapturePipelineExplain(false);
      const std::vector<Value>* exec_params =
          portal.has_bound_params ? &portal.bound_params : nullptr;
      StatusOr<QueryResult> executed =
          ExecuteServerSql(engine, *context, stmt.text, exec_params);
      if (!executed.HasValue()) {
        active_txn_guard.Reset();
        std::string error;
        std::string_view sqlstate;
        std::optional<size_t> position;
        const std::string metadata_sql =
            ExpandParameterizedMetadataSql(stmt.text, exec_params);
        static_cast<void>(BuildStatementErrorWire(
            engine, executed.GetStatus(), stmt, metadata_sql, context,
            cancel_socket, cancelled_out, &error, &sqlstate, &position));
        fail_exec(error, sqlstate, position);
        return;
      }
      result.emplace(std::move(executed.Value()));
      const auto stmt_type_opt = result->Statement();
      if (!stmt_type_opt.has_value()) {
        active_txn_guard.Reset();
        fail_exec("SQL statement type is unavailable", "XX000");
        return;
      }
      const StatementType type = *stmt_type_opt;
      MarkTempObjectStatementType(client, type);
      if (type == StatementType::kSelect) {
        active_txn_guard.Reset();
        const std::vector<ValueType>* expected_types = nullptr;
        if (portal.result_column_types.has_value()) {
          expected_types = &*portal.result_column_types;
        } else if (const auto stmt_it =
                       client.prepared_statements.find(portal.statement_name);
                   stmt_it != client.prepared_statements.end()) {
          if (const auto& stmt_types = stmt_it->second.result_column_types;
              stmt_types.has_value()) {
            expected_types = &*stmt_types;
          }
        }
        const std::string metadata_sql =
            ExpandParameterizedMetadataSql(stmt.text, exec_params);
        std::string mismatch_err;
        auto stream = CreateSelectStreamFromResult(
            metadata_sql, std::move(*result), context, portal.source_has_params,
            portal.select_param_oids, portal.result_formats, expected_types,
            &mismatch_err);
        result.reset();
        if (!stream) {
          fail_portal(mismatch_err, "XX000");
          return;
        }
        stream->emit_row_description = !(portal.described && portal.is_select);
        stream->in_client_txn = (client.transaction != nullptr);
        if (stream->result_formats.size() > 1 &&
            stream->result_formats.size() != stream->column_names.size()) {
          AbortStream(client, stream);
          fail_portal("result format count does not match column count",
                      "08P01");
          return;
        }
        StreamPortalSelect(client, portal, msg.portal_name, msg.max_rows,
                           in_worker, cancel_socket, cancelled_out,
                           std::move(stream));
        return;
      }
      int64_t affected_rows = 0;
      std::string drain_err_msg;
      std::string_view drain_err_state;
      const bool drained = DrainNonSelectCommand(
          *result, cancel_socket, cancelled_out, &affected_rows, &drain_err_msg,
          &drain_err_state);
      active_txn_guard.Reset();
      result.reset();
      if (!drained) {
        fail_exec(drain_err_msg, drain_err_state);
        return;
      }
      portal.completed = true;
      portal.completed_tag = CommandTag(type, 0);
      Queue(client, pgwire::CommandComplete(CommandTag(type, affected_rows)));
    } catch (...) {
      const Status failure =
          StatusFromCurrentException("statement execution failed");
      fail_exec(failure.GetMessage(), SqlStateForStatus(failure, "XX000"));
    }
  }

  void EndOpenBlockDdl(Client& client) {
    if (client.open_block_has_ddl) {
      client.open_block_has_ddl = false;
      open_block_ddl_sessions_.fetch_sub(1, std::memory_order_acq_rel);
    }
  }

  static void RecordReplyDependency(Client& client,
                                    const TransactionContext& context) {
    client.reply_durability_target = std::max(
        client.reply_durability_target, context.txn_.DurabilityDependence());
  }

  static TransactionContext* ResolveStreamTxnContext(
      const Client& client, const ActiveSelectStream& stream) noexcept {
    if (stream.owned_txn) {
      return stream.owned_txn.get();
    }
    if (stream.implicit_txn) {
      return stream.implicit_txn.get();
    }
    return client.transaction ? client.transaction.get()
                              : client.extended_implicit_txn.get();
  }

  static void RecordStreamReplyDependencies(Client& client,
                                            const ActiveSelectStream& stream) {
    if (stream.owned_txn) {
      RecordReplyDependency(client, *stream.owned_txn);
    }
    if (client.transaction) {
      RecordReplyDependency(client, *client.transaction);
    }
    if (client.extended_implicit_txn) {
      RecordReplyDependency(client, *client.extended_implicit_txn);
    }
  }

  Status WaitForCommitDurableSafe(lsn_t target) noexcept {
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

  static Status CommitForReply(Client& client, TransactionContext& context) {
    try {
      if (!client.permit_deferred_commit) {
        const Status status = context.PreCommit();
        if (status == Status::kSuccess) {
          client.committed_in_flight = true;
        }
        return status;
      }
      ASSIGN_OR_RETURN(lsn_t, target, context.PrepareCommitForDurableReply());
      client.reply_durability_target =
          std::max(client.reply_durability_target, target);
      client.committed_in_flight = true;
      return Status::kSuccess;
    } catch (const std::exception&) {
      return StatusFromCurrentException("transaction commit failed");
    } catch (...) {
      return StatusError(StatusCode::kRuntimeError,
                         "transaction commit failed: unknown exception");
    }
  }

  void ExecuteStatements(
      Client& client, const std::vector<pgwire::SqlStatement>& statements,
      bool permit_deferred_commit = false, SqlEngine* pooled_engine = nullptr,
      size_t start_idx = 0,
      std::unique_ptr<TransactionContext> resumed_implicit = nullptr,
      lsn_t initial_durability_target = 0, ReplySocket* cancel_socket = nullptr,
      bool offload_durability_on_loop = false) {
    ScopedUdfSessionScope udf_scope(client.id);
    const bool allow_loop_defer =
        offload_durability_on_loop &&
        deferred_commits_enabled_.load(std::memory_order_acquire);
    client.permit_deferred_commit =
        (permit_deferred_commit || allow_loop_defer) &&
        statements.size() == 1 && start_idx == 0;
    client.committed_in_flight = false;
    client.reply_durability_target = initial_durability_target;
    const size_t earlier_pending = client.output.size() - client.output_offset;
    std::unique_ptr<TransactionContext> implicit = std::move(resumed_implicit);
    bool ok = true;
    const auto abort_on_overflow = [&]() {
      if (!client.output_overflow) {
        return false;
      }
      if (client.transaction) {
        EndOpenBlockDdl(client);
        AbortOpenTransaction(client);
        if (client.transaction_status == 'T') {
          client.transaction_status = 'E';
        }
      }
      ok = false;
      return true;
    };
    for (size_t idx = start_idx; idx < statements.size(); ++idx) {
      if (abort_on_overflow()) {
        break;
      }
      if (cancel_socket != nullptr && cancel_socket->IsCancelled()) {
        if (client.transaction) {
          EndOpenBlockDdl(client);
          AbortOpenTransaction(client);
          if (client.transaction_status == 'T') {
            client.transaction_status = 'E';
          }
        }
        Queue(client, pgwire::ErrorResponse(
                          "canceling statement due to user request", "57014"));
        ok = false;
        break;
      }
      const pgwire::SqlStatement& statement = statements[idx];
      const std::string opening_command = UppercaseCommand(statement.text);
      const bool closes_only =
          opening_command == "COMMIT" || opening_command == "END" ||
          opening_command == "ROLLBACK" || opening_command == "ABORT";
      const bool needs_no_context = closes_only || opening_command == "SET" ||
                                    IsBeginStatement(statement.text);
      if (!implicit && client.transaction == nullptr &&
          client.transaction_status != 'E' && !needs_no_context) {
        implicit = std::make_unique<TransactionContext>(
            client.session_default_read_only ? database_->BeginReadOnlyContext()
                                             : database_->BeginContext());
        client.transaction_read_only = client.session_default_read_only;
        client.transaction_has_snapshot = false;
      }
      if (PostgresServer::RegistersTempObject(statement.text)) {
        client.session_has_temp_objects = true;
      }
      if (allow_loop_defer && idx + 1 == statements.size() &&
          (opening_command == "COMMIT" || opening_command == "END")) {
        client.permit_deferred_commit = true;
      }
      if (!ExecuteStatement(client, statement, implicit, pooled_engine,
                            statements, idx + 1, earlier_pending, cancel_socket,
                            allow_loop_defer)) {
        ok = false;
        break;
      }
      if (abort_on_overflow()) {
        break;
      }
      if (client.active_stream != nullptr || client.read_query_in_flight) {
        return;
      }
      if (statements.size() > 1) {
        if (client.transaction) {
          RecordReplyDependency(client, *client.transaction);
        }
        if (implicit) {
          RecordReplyDependency(client, *implicit);
        }
      }
    }
    if (implicit != nullptr) {
      if (ok && cancel_socket != nullptr && cancel_socket->IsCancelled()) {
        AbortContext(client, *implicit);
        pgwire::DiscardQueuedReply(client.output, client.output_offset,
                                   earlier_pending);
        client.reply_durability_target = 0;
        Queue(client, pgwire::ErrorResponse(
                          "canceling statement due to user request", "57014"));
      } else if (ok) {
        if (allow_loop_defer) {
          client.permit_deferred_commit = true;
        }
        const Status commit = CommitForReply(client, *implicit);
        if (commit != Status::kSuccess) {
          AbortContext(client, *implicit);
          pgwire::DiscardQueuedReply(client.output, client.output_offset,
                                     earlier_pending);
          client.reply_durability_target = 0;
          Queue(client,
                pgwire::ErrorResponse(
                    "transaction commit failed: " + StatusMessage(commit),
                    SqlStateForStatus(commit, "40001")));
        } else {
          RecordReplyDependency(client, *implicit);
        }
      } else {
        AbortContext(client, *implicit);
      }
    }
    if (client.transaction) {
      RecordReplyDependency(client, *client.transaction);
    }
    std::string held_response;
    bool stripped_held_response = false;
    if (allow_loop_defer &&
        client.reply_durability_target > database_->DurableWalLSN()) {
      const size_t current_pending =
          client.output.size() - client.output_offset;
      if (current_pending > earlier_pending) {
        const size_t keep_end = client.output_offset + earlier_pending;
        held_response.assign(client.output, keep_end,
                             client.output.size() - keep_end);
        client.output.resize(keep_end);
        stripped_held_response = true;
      }
      const bool in_client_txn = client.transaction != nullptr;
      if (EnqueueStreamDurabilityWait(client, client.reply_durability_target,
                                      &held_response, nullptr, in_client_txn,
                                      true, false, true)) {
        client.permit_deferred_commit = false;
        return;
      }
    }
    if (!permit_deferred_commit &&
        client.reply_durability_target > database_->DurableWalLSN()) {
      const Status durable =
          WaitForCommitDurableSafe(client.reply_durability_target);
      if (durable != Status::kSuccess) {
        held_response.clear();
        AbortOnDurabilitySyncFailure(
            client, durable,
            stripped_held_response ? std::nullopt
                                   : std::optional<size_t>(earlier_pending));
      } else if (!held_response.empty()) {
        Queue(client, held_response);
      }
      client.reply_durability_target = 0;
    } else {
      if (!held_response.empty()) {
        Queue(client, held_response);
      }
      if (!permit_deferred_commit) {
        client.reply_durability_target = 0;
      }
    }
    client.permit_deferred_commit = false;
    Queue(client, pgwire::ReadyForQuery(client.transaction_status));
  }

  bool ExecuteStatement(
      Client& client, const pgwire::SqlStatement& statement,
      std::unique_ptr<TransactionContext>& implicit,
      SqlEngine* pooled_engine = nullptr,
      const std::vector<pgwire::SqlStatement>& statements = {},
      size_t next_statement_idx = 0, size_t earlier_pending = 0,
      ReplySocket* cancel_socket = nullptr, bool allow_loop_defer = false) {
    const std::string& sql = statement.text;
    const std::string command = UppercaseCommand(sql);
    if (IsBeginStatement(sql)) {
      std::string err_msg;
      std::string err_state;
      if (!ExecBeginShared(client, sql, &implicit, false, &err_msg,
                           &err_state)) {
        std::unique_ptr<TransactionContext> no_auto;
        FailStatement(client, no_auto, implicit, err_msg, err_state);
        return false;
      }
      return true;
    }
    if (command == "ROLLBACK" || command == "ABORT") {
      ExecRollbackShared(client, &implicit, /*extended_mode=*/false);
      return true;
    }
    if (command == "COMMIT" || command == "END") {
      bool async_started = false;
      std::string err_msg;
      std::string err_state;
      if (!ExecCommitShared(client, &implicit, false, false, &async_started,
                            &err_msg, &err_state)) {
        Queue(client, pgwire::ErrorResponse(err_msg, err_state));
        return false;
      }
      return true;
    }
    if (client.transaction_status == 'E') {
      Queue(client,
            pgwire::ErrorResponse(
                "current transaction is aborted, commands ignored until "
                "end of transaction block",
                "25P02"));
      return false;
    }
    if (command == "SET") {
      std::string set_error;
      std::string set_sqlstate;
      if (!ApplySetTransactionMode(client, implicit, sql, &set_error,
                                   &set_sqlstate)) {
        std::unique_ptr<TransactionContext> no_auto;
        FailStatement(client, no_auto, implicit, set_error, set_sqlstate);
        return false;
      }
      Queue(client, pgwire::CommandComplete("SET"));
      return true;
    }

    std::unique_ptr<TransactionContext> automatic;
    TransactionContext* context = client.transaction.get();
    if (context == nullptr) {
      if (implicit != nullptr) {
        context = implicit.get();
      } else {
        automatic = std::make_unique<TransactionContext>(
            client.session_default_read_only ? database_->BeginReadOnlyContext()
                                             : database_->BeginContext());
        context = automatic.get();
      }
    }
    std::string val_err;
    std::string_view val_state;
    const bool is_session_txn =
        (context == client.transaction.get() || context == implicit.get());
    if (!ValidateStatementContext(client, *context, is_session_txn,
                                  /*extended_mode=*/false, sql, command,
                                  &val_err, &val_state)) {
      FailStatement(client, automatic, implicit, val_err, val_state);
      return false;
    }

    try {
      ScopedSqlCpuAffinity sql_affinity;
      ScopedActiveTransaction active_txn_guard(cancel_socket, &context->txn_);
      std::optional<SqlEngine> local_engine;
      SqlEngine& engine = (pooled_engine != nullptr)
                              ? *pooled_engine
                              : local_engine.emplace(*database_);
      engine.SetCapturePipelineExplain(false);
      StatusOr<QueryResult> executed = ExecuteServerSql(engine, *context, sql);
      if (!executed.HasValue()) {
        active_txn_guard.Reset();
        std::string error;
        std::string_view sqlstate;
        std::optional<size_t> position;
        static_cast<void>(BuildStatementErrorWire(
            engine, executed.GetStatus(), statement, sql, context,
            cancel_socket, nullptr, &error, &sqlstate, &position));
        FailStatement(client, automatic, implicit, error, sqlstate, position);
        return false;
      }
      // Executor inside `result` references `context`: destroy `result`
      // before any FailStatement/PreCommit path frees `context`.
      std::optional<QueryResult> result;
      result.emplace(std::move(executed.Value()));
      const auto stmt_type_opt = result->Statement();
      if (!stmt_type_opt.has_value()) {
        active_txn_guard.Reset();
        result.reset();
        FailStatement(client, automatic, implicit,
                      "SQL statement type is unavailable", "XX000");
        return false;
      }
      const StatementType type = *stmt_type_opt;
      MarkTempObjectStatementType(client, type);
      if (type == StatementType::kSelect) {
        auto stream = CreateSelectStreamFromResult(sql, std::move(*result));
        result.reset();
        std::string wire;
        bool eof = false;
        const Status chunk_st = PullSelectWireChunk(
            stream.get(), kClientStreamChunkBytes, &wire, &eof, cancel_socket);
        if (chunk_st != Status::kSuccess) {
          active_txn_guard.Reset();
          stream->result.reset();
          stream.reset();
          std::string pull_err;
          std::string_view pull_state;
          static_cast<void>(CheckCancelOrPullError(
              chunk_st, cancel_socket, nullptr, &pull_err, &pull_state));
          FailStatement(client, automatic, implicit, pull_err, pull_state);
          return false;
        }
        if (!eof) {
          active_txn_guard.Reset();
          RecordActiveTxnDependencies(client, automatic.get(), implicit.get());
          if (client.output.size() - client.output_offset + wire.size() >
              kMaxQueuedOutputBytes) {
            stream->result.reset();
            stream.reset();
            FailStatement(client, automatic, implicit,
                          "result exceeds the server's queued-output limit",
                          "53200");
            return false;
          }
          stream->owned_txn = std::move(automatic);
          stream->implicit_txn = std::move(implicit);
          stream->in_client_txn = (client.transaction != nullptr);
          stream->in_statement_block = true;
          stream->statements =
              std::make_shared<const std::vector<pgwire::SqlStatement>>(
                  statements);
          stream->next_statement_idx = next_statement_idx;
          stream->permit_deferred_commit = client.permit_deferred_commit;
          stream->reply_durability_target = client.reply_durability_target;
          if (allow_loop_defer &&
              client.reply_durability_target > database_->DurableWalLSN()) {
            const bool in_client_txn = stream->in_client_txn;
            if (EnqueueStreamDurabilityWait(
                    client, client.reply_durability_target, &wire, &stream,
                    in_client_txn, true, false, in_client_txn)) {
              client.reply_durability_target = 0;
              return true;
            }
          }
          if ((!client.permit_deferred_commit || allow_loop_defer) &&
              client.reply_durability_target > database_->DurableWalLSN()) {
            const Status durable =
                WaitForCommitDurableSafe(client.reply_durability_target);
            if (durable != Status::kSuccess) {
              automatic = std::move(stream->owned_txn);
              implicit = std::move(stream->implicit_txn);
              stream->result.reset();
              stream.reset();
              AbortAndRelease(client, automatic);
              AbortAndRelease(client, implicit);
              AbortOnDurabilitySyncFailure(client, durable, earlier_pending);
              client.reply_durability_target = 0;
              return false;
            }
            client.reply_durability_target = 0;
          }
          Queue(client, wire);
          client.active_stream = std::move(stream);
          return true;
        }
        stream->result.reset();
        stream.reset();
        Queue(client, wire);
      } else {
        int64_t affected_rows = 0;
        std::string err_msg;
        std::string_view err_state;
        if (!DrainNonSelectCommand(*result, cancel_socket, nullptr,
                                   &affected_rows, &err_msg, &err_state)) {
          active_txn_guard.Reset();
          result.reset();
          FailStatement(client, automatic, implicit, err_msg, err_state);
          return false;
        }
        Queue(client, pgwire::CommandComplete(CommandTag(type, affected_rows)));
      }
      result.reset();
      active_txn_guard.Reset();
      if (client.output_overflow) {
        if (automatic) {
          AbortContext(client, *automatic);
        }
        return false;
      }
      if (automatic) {
        RecordReplyDependency(client, *automatic);
        const Status commit = CommitForReply(client, *automatic);
        if (commit != Status::kSuccess) {
          FailStatement(client, automatic, implicit,
                        "transaction commit failed: " + StatusMessage(commit),
                        SqlStateForStatus(commit, "40001"));
          return false;
        }
      }
      return true;
    } catch (...) {
      const Status failure =
          StatusFromCurrentException("statement execution failed");
      FailStatement(client, automatic, implicit, failure.GetMessage(),
                    SqlStateForStatus(failure, "XX000"));
      return false;
    }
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
    size_t column_count = names.empty() ? fallback_count : names.size();
    if (!sample.values_.empty()) {
      column_count = sample.values_.size();
    }
    const bool have_declared =
        declared_types.size() == column_count &&
        std::ranges::any_of(declared_types,
                            [](ValueType t) { return t != ValueType::kNull; });
    const bool have_columns = declared_columns.size() == column_count;
    struct PgParamColOverride {
      uint32_t oid;
      int16_t type_len;
      ValueType type;
    };
    static constexpr auto kParamOidOverrides =
        std::to_array<PgParamColOverride>({
            {.oid = pgwire::kPgBoolTypeOid,
             .type_len = 1,
             .type = ValueType::kInt64},
            {.oid = 21, .type_len = 2, .type = ValueType::kInt64},
            {.oid = 23, .type_len = 4, .type = ValueType::kInt64},
            {.oid = 20, .type_len = 8, .type = ValueType::kInt64},
            {.oid = 700, .type_len = 4, .type = ValueType::kDouble},
            {.oid = 701, .type_len = 8, .type = ValueType::kDouble},
            {.oid = 1082, .type_len = 4, .type = ValueType::kDate},
            {.oid = pgwire::kPgNumericTypeOid,
             .type_len = -1,
             .type = ValueType::kNumeric},
            {.oid = 17, .type_len = -1, .type = ValueType::kBytes},
            {.oid = pgwire::kPgVectorTypeOid,
             .type_len = -1,
             .type = ValueType::kBytes},
            {.oid = 25, .type_len = -1, .type = ValueType::kVarChar},
            {.oid = 114, .type_len = -1, .type = ValueType::kVarChar},
            {.oid = 1042, .type_len = -1, .type = ValueType::kVarChar},
            {.oid = 1043, .type_len = -1, .type = ValueType::kVarChar},
        });
    std::vector<pgwire::ColumnDescription> columns(column_count);
    for (size_t i = 0; i < column_count; ++i) {
      columns[i].name =
          i < names.size() && !names[i].empty() ? names[i] : "?column?";
      // Declared plan type wins over empty/NULL samples; fallback is text.
      columns[i].type = (have_declared && declared_types[i] != ValueType::kNull)
                            ? declared_types[i]
                        : (i < sample.values_.size() && !sample[i].IsNull())
                            ? sample[i].type
                            : ValueType::kVarChar;
      if (have_columns) {
        ApplyDeclaredColumnMetadata(declared_columns[i], &columns[i], true);
      }
      if (columns[i].pg_type_oid == 0 &&
          columns[i].type == ValueType::kNumeric) {
        columns[i].pg_type_oid = pgwire::kPgNumericTypeOid;
        columns[i].pg_type_length = -1;
        columns[i].pg_type_modifier = -1;
      }
      if ((columns[i].pg_type_oid == 0 || columns[i].pg_type_oid == 17) &&
          i < sample.values_.size() && sample[i].IsVector()) {
        columns[i].pg_type_oid = pgwire::kPgVectorTypeOid;
        columns[i].pg_type_length = -1;
        uint16_t dim = 0;
        columns[i].pg_type_modifier =
            (PeekVectorDimension(sample[i].value.varchar_value, &dim) ==
                 Status::kSuccess &&
             dim > 0)
                ? static_cast<int32_t>(dim)
                : -1;
      }
      if (param_col_oids.size() == column_count && param_col_oids[i] != 0) {
        if (const auto* const ov = std::ranges::find_if(
                kParamOidOverrides,
                [&](const auto& e) { return e.oid == param_col_oids[i]; });
            ov != kParamOidOverrides.end()) {
          columns[i].pg_type_oid = ov->oid;
          columns[i].pg_type_length = ov->type_len;
          if (ov->oid != pgwire::kPgVectorTypeOid ||
              columns[i].pg_type_modifier == 0) {
            columns[i].pg_type_modifier = -1;
          }
          columns[i].type = ov->type;
        }
      }
    }
    return columns;
  }

  static StatusOr<std::string> BuildRowDescriptionWire(
      const std::vector<std::string>& names, const Row& sample,
      size_t fallback_count, const std::vector<ValueType>& declared_types,
      const std::vector<uint16_t>& result_formats = {},
      const std::vector<Column>& declared_columns = {}) {
    return pgwire::TryRowDescription(
        BuildColumnDescriptions(names, sample, fallback_count, declared_types,
                                declared_columns),
        result_formats);
  }

  static Status EnsureStreamHeader(ActiveSelectStream* stream,
                                   const Row& sample_row,
                                   std::string* wire_out) {
    if (stream->header_sent) {
      return Status::kSuccess;
    }
    stream->column_descriptions = BuildColumnDescriptions(
        stream->column_names, sample_row, stream->column_names.size(),
        stream->column_types, stream->columns, stream->select_param_oids);
    if (stream->emit_row_description) {
      ASSIGN_OR_RETURN(std::string, row_desc,
                       pgwire::TryRowDescription(stream->column_descriptions,
                                                 stream->result_formats));
      *wire_out += row_desc;
    }
    stream->header_sent = true;
    return Status::kSuccess;
  }

  static Status FinalizeStreamPullEof(ActiveSelectStream* stream,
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
      ActiveSelectStream* stream, size_t max_bytes, std::string* wire_out,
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
        if (stream->chunk_row_offset >= stream->chunk_row_count) {
          stream->chunk_row_offset = 0;
          stream->chunk_row_count = PullNextStreamBatch(stream);
          if (stream->chunk_row_count == 0) {
            return FinalizeStreamPullEof(stream, wire_out, eof_out);
          }
          if (stream->chunk.ColumnCount() >
              std::numeric_limits<uint16_t>::max()) {
            return StatusError(StatusCode::kInvalidArgument,
                               "too many columns for PostgreSQL protocol");
          }
          RETURN_IF_FAIL(EnsureStreamHeader(
              stream,
              BuildSampleRowFromChunk(stream->chunk, stream->chunk_row_count),
              wire_out));
          if (stream->chunk.ColumnCount() != stream->column_names.size()) {
            return StatusError(
                StatusCode::kCorrupt,
                "SELECT row width disagrees with RowDescription");
          }
        }
        size_t rows_written = 0;
        RETURN_IF_FAIL(pgwire::AppendDataRowsFromChunk(
            wire_out, stream->chunk, stream->chunk_row_offset,
            stream->chunk_row_count, max_bytes, stream->result_formats,
            &rows_written, stream->column_descriptions));
        stream->chunk_row_offset += rows_written;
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
      ASSIGN_OR_RETURN(std::string, encoded,
                       pgwire::TryDataRow(row, stream->result_formats,
                                          stream->column_descriptions));
      *wire_out += encoded;
    }
    return Status::kSuccess;
  }

  static void AbortStream(Client& client,
                          std::unique_ptr<ActiveSelectStream>& stream) {
    if (!stream) {
      return;
    }
    stream->result.reset();
    AbortAndRelease(client, stream->owned_txn);
    AbortAndRelease(client, stream->implicit_txn);
    stream.reset();
  }

  static void CleanupActiveStream(Client& client) {
    AbortStream(client, client.active_stream);
  }

  void CancelActiveStream(Client& target,
                          std::unique_ptr<ActiveSelectStream> stream) {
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
    if (client_it == clients_.end() || !client_it->second.startup_complete) {
      return;
    }
    Client& target = client_it->second;
    if (target.active_stream != nullptr) {
      target.cancel_requested = false;
      CancelActiveStream(target, std::move(target.active_stream));
      if (target.output_overflow || !WriteClient(fd)) {
        CloseClient(fd);
      }
    } else if (target.read_query_in_flight) {
      target.cancel_requested = true;
      if (target.reply_socket) {
        target.reply_socket->Cancel();
      }
    }
    // Per PostgreSQL §54.2.8, CancelRequest only cancels a currently
    // executing query; when the backend is idle (including between bounded
    // Execute fetches on a suspended portal), it has no effect.
  }

  bool EnqueueStreamDurabilityWait(
      Client& client, lsn_t target, std::string* response,
      std::unique_ptr<ActiveSelectStream>* active_stream, bool in_client_txn,
      bool emit_rfq, bool read_only_error, bool abort_open_txn_on_fail,
      bool prior_failed = false, bool suspend_portal = false,
      std::string portal_name = {}) {
    if (!deferred_commits_enabled_.load(std::memory_order_acquire)) {
      return false;
    }
    {
      std::scoped_lock lock(durability_mutex_);
      if (durability_stopping_) {
        return false;
      }
      std::unique_ptr<TransactionContext> client_txn;
      if (in_client_txn && client.transaction) {
        client_txn = std::move(client.transaction);
      }
      const bool committed = std::exchange(client.committed_in_flight, false);
      ReadCompletion completion;
      completion.client_fd = client.fd;
      completion.client_id = client.id;
      if (response != nullptr) {
        completion.response = std::move(*response);
      }
      if (active_stream != nullptr) {
        completion.active_stream = std::move(*active_stream);
      }
      completion.stream_durability_client_txn = std::move(client_txn);
      completion.stream_durability_wait = true;
      completion.stream_durability_target = target;
      completion.stream_durability_in_client_txn = in_client_txn;
      completion.stream_durability_emit_rfq = emit_rfq;
      completion.stream_durability_read_only_error = read_only_error;
      completion.stream_durability_abort_open_txn_on_fail =
          abort_open_txn_on_fail;
      completion.stream_durability_prior_failed = prior_failed;
      completion.stream_durability_suspend_portal = suspend_portal;
      completion.stream_durability_portal_name = std::move(portal_name);
      completion.committed = committed;
      pending_worker_tasks_.fetch_add(1, std::memory_order_release);
      client.read_query_in_flight = true;
      durability_tasks_.push_back(std::move(completion));
    }
    durability_ready_.notify_one();
    return true;
  }

  static bool CommitFinishedStreamTxn(Client& client, TransactionContext& txn,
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
        client.committed_in_flight = true;
      } else {
        commit = prepared.GetStatus();
      }
    } else {
      commit = txn.PreCommit();
      if (commit == Status::kSuccess) {
        client.committed_in_flight = true;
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

  void PumpActiveStream(Client& client) {
    if (!client.active_stream) {
      return;
    }
    client.last_activity = std::chrono::steady_clock::now();
    std::string chunk;
    bool eof = false;
    if (!client.active_stream->eof_sent) {
      Status chunk_st = Status::kSuccess;
      if (!client.active_stream->pending_wire.empty()) {
        chunk = std::move(client.active_stream->pending_wire);
        eof = client.active_stream->pending_eof;
        client.active_stream->pending_eof = false;
      } else {
        try {
          chunk_st = PullSelectWireChunk(client.active_stream.get(),
                                         kClientStreamChunkBytes, &chunk, &eof);
        } catch (...) {
          chunk_st = StatusFromCurrentException("stream chunk failed");
        }
      }
      if (chunk_st == Status::kSuccess && !chunk.empty() &&
          client.output.size() - client.output_offset + chunk.size() >
              kMaxQueuedOutputBytes) {
        if (client.output.size() == client.output_offset) {
          chunk_st =
              StatusError(StatusCode::kMemoryLimitExceeded,
                          "result exceeds the server's queued-output limit");
        } else {
          client.active_stream->pending_wire = std::move(chunk);
          client.active_stream->pending_eof = eof;
          return;
        }
      }
      if (chunk_st == Status::kSuccess) {
        const auto& stream = *client.active_stream;
        if (const auto* context = ResolveStreamTxnContext(client, stream);
            context != nullptr) {
          const lsn_t target = context->txn_.DurabilityDependence();
          if (target > database_->DurableWalLSN()) {
            const bool prev_eof_sent = client.active_stream->eof_sent;
            if (eof) {
              client.active_stream->eof_sent = true;
            }
            if (EnqueueStreamDurabilityWait(
                    client, target, &chunk, &client.active_stream,
                    stream.in_client_txn, stream.emit_ready_for_query_on_finish,
                    !stream.in_statement_block, false)) {
              return;
            }
            client.active_stream->eof_sent = prev_eof_sent;
            chunk_st = WaitForCommitDurableSafe(target);
          }
        }
      }
      if (chunk_st != Status::kSuccess) {
        AbortFailedActiveStream(client, std::move(client.active_stream),
                                chunk_st.GetMessage(),
                                ServerSqlStateForStatus(chunk_st, {}, "XX000"),
                                /*abort_implicit_on_ext=*/false);
        return;
      }
      Queue(client, chunk);
      if (!eof) {
        return;
      }
      client.active_stream->eof_sent = true;
    }

    auto finished = std::move(client.active_stream);
    finished->result.reset();
    if (finished->in_statement_block) {
      bool ok = true;
      lsn_t dep = finished->reply_durability_target;
      const bool defer_durability =
          deferred_commits_enabled_.load(std::memory_order_acquire);
      if (finished->owned_txn) {
        ok = CommitFinishedStreamTxn(client, *finished->owned_txn,
                                     defer_durability, ok, &dep);
      }
      if (ok && finished->next_statement_idx < finished->statements->size()) {
        ExecuteStatements(client, *finished->statements,
                          /*permit_deferred_commit=*/false, nullptr,
                          finished->next_statement_idx,
                          std::move(finished->implicit_txn), dep, nullptr,
                          /*offload_durability_on_loop=*/true);
        return;
      }
      if (finished->implicit_txn) {
        ok = CommitFinishedStreamTxn(client, *finished->implicit_txn,
                                     defer_durability, ok, &dep);
      }
      if (client.transaction) {
        dep = std::max(dep, client.transaction->txn_.DurabilityDependence());
      }
      if (dep > database_->DurableWalLSN()) {
        if (EnqueueStreamDurabilityWait(
                client, dep, nullptr, nullptr, /*in_client_txn=*/false,
                finished->emit_ready_for_query_on_finish,
                /*read_only_error=*/false, /*abort_open_txn_on_fail=*/true,
                /*prior_failed=*/!ok)) {
          return;
        }
        if (const Status durable = WaitForCommitDurableSafe(dep);
            durable != Status::kSuccess) {
          ok = false;
          AbortOnDurabilitySyncFailure(client, durable, std::nullopt);
        }
      }
      if (finished->emit_ready_for_query_on_finish) {
        Queue(client, pgwire::ReadyForQuery(client.transaction_status));
      } else if (!ok) {
        client.extended_query_failed = true;
      }
      return;
    }

    ScopedUdfSessionScope udf_scope(client.id);
    std::unique_ptr<TransactionContext> context =
        std::move(finished->owned_txn);
    bool ok = true;
    lsn_t observed_dependency = finished->reply_durability_target;
    for (size_t idx = finished->next_statement_idx;
         idx < finished->statements->size(); ++idx) {
      std::unique_ptr<ActiveSelectStream> next_stream;
      std::string next_wire;
      bool next_eof = false;
      std::string step_err;
      if (!RunReadOnlySelectStep((*finished->statements)[idx], *context,
                                 client.output.size() - client.output_offset,
                                 nullptr, nullptr, &next_stream, &next_wire,
                                 &next_eof, nullptr, &observed_dependency,
                                 &step_err)) {
        Queue(client, step_err);
        ok = false;
        break;
      }
      if (next_eof) {
        next_stream->result.reset();
        next_stream->eof_sent = true;
      }
      next_stream->owned_txn = std::move(context);
      next_stream->in_statement_block = false;
      next_stream->statements = finished->statements;
      next_stream->next_statement_idx = idx + 1;
      next_stream->reply_durability_target = observed_dependency;
      if (observed_dependency > database_->DurableWalLSN()) {
        if (EnqueueStreamDurabilityWait(
                client, observed_dependency, &next_wire, &next_stream,
                /*in_client_txn=*/false, /*emit_rfq=*/true,
                /*read_only_error=*/true, /*abort_open_txn_on_fail=*/false)) {
          return;
        }
        const Status durable = WaitForCommitDurableSafe(observed_dependency);
        if (durable != Status::kSuccess) {
          context = std::move(next_stream->owned_txn);
          next_stream->result.reset();
          Queue(client,
                pgwire::ErrorResponse("read transaction durability failed: " +
                                          StatusMessage(durable),
                                      SqlStateForStatus(durable, "XX000")));
          ok = false;
          observed_dependency = 0;
          break;
        }
      }
      Queue(client, next_wire);
      client.active_stream = std::move(next_stream);
      return;
    }
    if (std::string commit_err = FinalizeReadOnlyContext(
            &client, *context, ok,
            deferred_commits_enabled_.load(std::memory_order_acquire)
                ? &observed_dependency
                : nullptr);
        !commit_err.empty()) {
      ok = false;
      Queue(client, commit_err);
    }
    if (observed_dependency > database_->DurableWalLSN()) {
      if (EnqueueStreamDurabilityWait(
              client, observed_dependency, nullptr, nullptr,
              /*in_client_txn=*/false, /*emit_rfq=*/true,
              /*read_only_error=*/true, /*abort_open_txn_on_fail=*/false)) {
        return;
      }
      if (const Status durable = WaitForCommitDurableSafe(observed_dependency);
          durable != Status::kSuccess) {
        Queue(client,
              pgwire::ErrorResponse("read transaction durability failed: " +
                                        StatusMessage(durable),
                                    SqlStateForStatus(durable, "XX000")));
      }
    }
    Queue(client, pgwire::ReadyForQuery('I'));
  }

  struct LockingTokenSpan {
    size_t start;
    size_t end;
    std::string upper;
  };

  static std::vector<LockingTokenSpan> TokenizeForLockingScan(
      std::string_view sql) {
    std::vector<LockingTokenSpan> tokens;
    size_t i = 0;
    while (i < sql.size()) {
      static_cast<void>(pgwire::SkipSqlTrivia(sql, &i));
      if (i >= sql.size()) {
        break;
      }
      const char c = sql[i];
      if (c == '\'' || c == '"' || c == '`') {
        const size_t start = i;
        static_cast<void>(
            pgwire::SkipSqlQuoted(sql, &i, /*allow_triple=*/true));
        tokens.push_back(
            LockingTokenSpan{.start = start, .end = i, .upper = "__lit__"});
        continue;
      }
      if (c == '$') {
        const size_t start = i;
        if (pgwire::TrySkipDollarQuotedString(sql, &i)) {
          tokens.push_back(
              LockingTokenSpan{.start = start, .end = i, .upper = "__lit__"});
          continue;
        }
      }
      if (pgwire::IsSqlWordStart(c)) {
        const size_t start = i;
        while (i < sql.size() && pgwire::IsSqlWordCont(sql[i])) {
          ++i;
        }
        tokens.push_back(LockingTokenSpan{
            .start = start,
            .end = i,
            .upper = AsciiToUpper(sql.substr(start, i - start))});
        continue;
      }
      if (std::isdigit(static_cast<unsigned char>(c)) != 0) {
        const size_t start = i;
        while (i < sql.size() &&
               std::isdigit(static_cast<unsigned char>(sql[i])) != 0) {
          ++i;
        }
        tokens.push_back(
            LockingTokenSpan{.start = start, .end = i, .upper = "__num__"});
        continue;
      }
      tokens.push_back(LockingTokenSpan{
          .start = i, .end = i + 1, .upper = std::string(1, c)});
      ++i;
    }
    return tokens;
  }

  static size_t MatchForLockingEndToken(
      const std::vector<LockingTokenSpan>& tokens, size_t t,
      bool include_wait_modifier) {
    if (tokens[t].upper != "FOR" || t + 1 >= tokens.size()) {
      return 0;
    }
    size_t end_tok = 0;
    if (tokens[t + 1].upper == "UPDATE" || tokens[t + 1].upper == "SHARE") {
      end_tok = t + 1;
    } else if (t + 2 < tokens.size() && tokens[t + 1].upper == "KEY" &&
               tokens[t + 2].upper == "SHARE") {
      end_tok = t + 2;
    } else if (t + 3 < tokens.size() && tokens[t + 1].upper == "NO" &&
               tokens[t + 2].upper == "KEY" &&
               tokens[t + 3].upper == "UPDATE") {
      end_tok = t + 3;
    } else {
      return 0;
    }
    if (include_wait_modifier) {
      if (end_tok + 1 < tokens.size() &&
          tokens[end_tok + 1].upper == "NOWAIT") {
        ++end_tok;
      } else if (end_tok + 2 < tokens.size() &&
                 tokens[end_tok + 1].upper == "SKIP" &&
                 tokens[end_tok + 2].upper == "LOCKED") {
        end_tok += 2;
      }
    }
    return end_tok;
  }

  static bool HasForLockingClause(std::string_view sql) {
    const std::vector<LockingTokenSpan> tokens = TokenizeForLockingScan(sql);
    for (size_t t = 0; t + 1 < tokens.size(); ++t) {
      if (MatchForLockingEndToken(tokens, t, false) != 0) {
        return true;
      }
    }
    return false;
  }

  static std::string StripForLockingClause(std::string_view sql) {
    const std::vector<LockingTokenSpan> tokens = TokenizeForLockingScan(sql);
    std::string out(sql);
    for (size_t t = 0; t + 1 < tokens.size(); ++t) {
      const size_t end_tok = MatchForLockingEndToken(tokens, t, true);
      if (end_tok == 0) {
        continue;
      }
      for (size_t pos = tokens[t].start; pos < tokens[end_tok].end; ++pos) {
        out[pos] = ' ';
      }
      t = end_tok;
    }
    return out;
  }

  // Strip `ANALYZE` from `EXPLAIN [PIPELINE] ANALYZE ...` and disable
  // `ANALYZE` inside `EXPLAIN (ANALYZE [TRUE|ON|1], ...)` so metadata-only
  // Describe/Bind probes plan without executing the query.
  static std::string StripExplainAnalyze(std::string_view sql) {
    const std::vector<LockingTokenSpan> tokens = TokenizeForLockingScan(sql);
    if (tokens.size() < 2 || tokens[0].upper != "EXPLAIN") {
      return std::string(sql);
    }
    if (tokens[1].upper == "(" && tokens.size() >= 3 &&
        tokens[2].upper != "(" && tokens[2].upper != "SELECT" &&
        tokens[2].upper != "WITH") {
      size_t close_idx = tokens.size();
      int depth = 1;
      for (size_t t = 2; t < tokens.size(); ++t) {
        if (tokens[t].upper == "(") {
          ++depth;
        } else if (tokens[t].upper == ")") {
          --depth;
          if (depth == 0) {
            close_idx = t;
            break;
          }
        }
      }
      if (close_idx < tokens.size()) {
        std::vector<std::pair<size_t, size_t>> analyze_spans;
        for (size_t t = 2; t < close_idx; ++t) {
          if (tokens[t].upper != "ANALYZE") {
            continue;
          }
          if (t + 1 == close_idx || tokens[t + 1].upper == ",") {
            analyze_spans.emplace_back(tokens[t].start, tokens[t].end);
          } else if (tokens[t + 1].upper == "TRUE" ||
                     tokens[t + 1].upper == "ON" ||
                     (tokens[t + 1].upper == "__num__" &&
                      sql.substr(tokens[t + 1].start,
                                 tokens[t + 1].end - tokens[t + 1].start) ==
                          "1")) {
            analyze_spans.emplace_back(tokens[t].start, tokens[t + 1].end);
            ++t;
          }
        }
        if (!analyze_spans.empty()) {
          std::string out(sql);
          for (auto& analyze_span : std::ranges::reverse_view(analyze_spans)) {
            out.replace(analyze_span.first,
                        analyze_span.second - analyze_span.first,
                        "ANALYZE FALSE");
          }
          return out;
        }
      }
      return std::string(sql);
    }
    size_t analyze_idx = 0;
    if (tokens[1].upper == "ANALYZE") {
      analyze_idx = 1;
    } else if (tokens.size() >= 3 && tokens[1].upper == "PIPELINE" &&
               tokens[2].upper == "ANALYZE") {
      analyze_idx = 2;
    }
    if (analyze_idx == 0) {
      return std::string(sql);
    }
    std::string out(sql);
    for (size_t pos = tokens[analyze_idx].start; pos < tokens[analyze_idx].end;
         ++pos) {
      out[pos] = ' ';
    }
    return out;
  }

  static std::string BuildDescribeProbeSql(std::string_view sql,
                                           bool is_read_only) {
    if (is_read_only) {
      return std::string(sql);
    }
    return StripForLockingClause(StripExplainAnalyze(sql));
  }

  static bool HasOpenImplicitStreamTransaction(const Client& client) {
    const auto stream_has_open_txn = [](const ActiveSelectStream* stream) {
      if (stream == nullptr) {
        return false;
      }
      return (stream->owned_txn != nullptr &&
              !stream->owned_txn->IsFinished()) ||
             (stream->implicit_txn != nullptr &&
              !stream->implicit_txn->IsFinished());
    };
    if (stream_has_open_txn(client.active_stream.get())) {
      return true;
    }
    return std::ranges::any_of(client.portals, [&](const auto& kv) {
      return stream_has_open_txn(kv.second.stream.get());
    });
  }

  bool HasUnquiescedSessionForCatalogChange(const Client& requester) const {
    // Load quiescent first so a concurrent worker entering
    // PublishReadCompletion cannot shrink `pending` without also appearing in
    // `quiescent`; `pending` is incremented/decremented only on this event-loop
    // thread during Run().
    const size_t quiescent =
        quiescent_published_tasks_.load(std::memory_order_acquire);
    const size_t pending =
        pending_worker_tasks_.load(std::memory_order_acquire);
    if (pending > quiescent) {
      return true;
    }
    return std::ranges::any_of(clients_, [&](const auto& entry) {
      const Client& other = entry.second;
      if (other.id != requester.id &&
          (other.transaction_status != 'I' ||
           other.extended_implicit_txn != nullptr)) {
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
    std::unique_ptr<TransactionContext> owned_txn;
    TransactionContext* ctx = client.transaction
                                  ? client.transaction.get()
                                  : client.extended_implicit_txn.get();
    auto lookup_table = [&](std::string_view table_name)
        -> std::vector<pgwire::TableColumnOid> {
      if (table_name.empty() ||
          table_name.find('`') != std::string_view::npos) {
        return {};
      }
      try {
        ScopedSqlCpuAffinity sql_affinity;
        ScopedUdfSessionScope udf_scope(client.id);
        ScopedPreparedPlanSession plan_cache_scope(client.plan_cache.get());
        if (ctx == nullptr) {
          owned_txn = std::make_unique<TransactionContext>(
              database_->BeginReadOnlyContext());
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
      const std::vector<uint32_t>& param_types, bool* has_untyped) {
    std::vector<Value> values;
    values.reserve(param_types.size());
    for (const uint32_t oid : param_types) {
      switch (oid) {
        case 20:
        case 21:
        case 23:
          values.emplace_back(int64_t{1});
          break;
        case 700:
        case 701:
          values.emplace_back(1.0);
          break;
        case 16:
          values.emplace_back(int64_t{0});
          break;
        case 17:
          values.push_back(Value::Bytes(std::string()));
          break;
        case 1082:
          values.push_back(Value::DateFromDays(0));
          break;
        case pgwire::kPgNumericTypeOid:
          values.push_back(Value::Numeric(Numeric128{}));
          break;
        case 25:
        case 1042:
        case 1043:
          values.emplace_back(std::string());
          break;
        case pgwire::kPgVectorTypeOid: {
          // Wire OID lacks vector dimension: mark unresolved so schema/syntax
          // errors still fail while runtime dim mismatch is deferred to Bind.
          if (has_untyped != nullptr) {
            *has_untyped = true;
          }
          const std::array<float, 1> elem = {0.0F};
          std::string payload;
          if (EncodeVectorPayload(elem, &payload) == Status::kSuccess) {
            values.push_back(Value::VectorFromPayload(payload));
          } else {
            values.emplace_back();
          }
          break;
        }
        default:
          if (has_untyped != nullptr) {
            *has_untyped = true;
          }
          values.emplace_back();
          break;
      }
    }
    return values;
  }

  // Returns the highest $N (1-based) bind parameter index appearing outside
  // quotes (single, double, triple-single, triple-double, backtick,
  // dollar-quoted) and comments (--, #, /*), saturated at
  // kBindParameterIndexOutOfRange.
  static size_t MaxUnquotedParamIndex(std::string_view text) {
    size_t max_param = 0;
    size_t i = 0;
    while (i < text.size()) {
      if (pgwire::SkipSqlLiteralOrComment(text, &i, /*allow_triple=*/true)) {
        continue;
      }
      if (text[i] == '$') {
        size_t idx = 0;
        size_t j = 0;
        bool overflow = false;
        if (pgwire::TryParseBindParamDigits(
                text, i, kMaxBindParameterIndex, /*allow_zero=*/false,
                /*require_ident_boundary=*/false, &idx, &j, &overflow)) {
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

  // Row-returning statements (SELECT, WITH, EXPLAIN, and parenthesized SELECT
  // set operations), including locking SELECT ... FOR UPDATE / FOR SHARE, which
  // still return a RowDescription on Describe.
  static bool IsSelectStatement(
      const std::vector<pgwire::SqlStatement>& statements) {
    return std::ranges::all_of(
        statements, [](const pgwire::SqlStatement& statement) {
          const std::vector<LockingTokenSpan> tokens =
              TokenizeForLockingScan(statement.text);
          size_t first_idx = 0;
          while (first_idx < tokens.size() && tokens[first_idx].upper == "(") {
            ++first_idx;
          }
          if (first_idx >= tokens.size()) {
            return false;
          }
          const std::string& first = tokens[first_idx].upper;
          return first == "SELECT" || first == "WITH" ||
                 (first_idx == 0 && first == "EXPLAIN");
        });
  }

  // Only bare non-locking SELECT statements may use the snapshot read worker.
  // WITH and EXPLAIN may wrap writes, and SELECT ... FOR UPDATE/SHARE acquires
  // MVCC write intents which require a read-write transaction context.
  static bool IsReadOnly(const std::vector<pgwire::SqlStatement>& statements) {
    return std::ranges::all_of(
        statements, [](const pgwire::SqlStatement& statement) {
          return UppercaseCommand(statement.text) == "SELECT" &&
                 !HasForLockingClause(statement.text);
        });
  }

  static bool StatementRequiresWrite(std::string_view sql,
                                     std::string_view command) {
    if (IsCatalogCommand(command) || command == "INSERT" ||
        command == "UPDATE" || command == "DELETE" || command == "MERGE" ||
        command == "TRUNCATE" || command == "REPLACE") {
      return true;
    }
    if (command == "COPY" && IsCopyFrom(sql)) {
      return true;
    }
    if ((command == "SELECT" || command == "WITH") &&
        HasForLockingClause(sql)) {
      return true;
    }
    return false;
  }

  // Applies SET TRANSACTION / SET SESSION CHARACTERISTICS read-only modifiers.
  // Returns false (with an error message and sqlstate) if the mode change is
  // invalid in the current transaction state; returns true when handled.
  bool ApplySetTransactionMode(Client& client,
                               std::unique_ptr<TransactionContext>& implicit,
                               std::string_view sql, std::string* error_msg,
                               std::string* error_sqlstate) {
    const SetTransactionModeResult parsed = ParseSetTransactionMode(sql);
    if (parsed.syntax_error) {
      *error_msg = "syntax error in SET TRANSACTION";
      *error_sqlstate = "42601";
      return false;
    }
    if (parsed.unsupported) {
      *error_msg = parsed.unsupported_reason;
      *error_sqlstate = "0A000";
      return false;
    }
    if (parsed.is_session_characteristics) {
      if (parsed.mode == TransactionAccessMode::kReadOnly) {
        client.session_default_read_only = true;
      } else if (parsed.mode == TransactionAccessMode::kReadWrite) {
        client.session_default_read_only = false;
      }
      return true;
    }
    if (!parsed.is_set_transaction) {
      return true;
    }
    if (client.transaction == nullptr && implicit == nullptr) {
      Queue(client,
            pgwire::NoticeResponse(
                "SET TRANSACTION can only be used in transaction blocks",
                "25P01", "WARNING"));
      return true;
    }
    auto& target = client.transaction ? client.transaction : implicit;
    const bool currently_read_only =
        client.transaction_read_only || target->txn_.IsReadOnly();
    if (parsed.mode == TransactionAccessMode::kReadOnly) {
      // PostgreSQL allows RW -> RO at any point in a transaction (including
      // after queries or writes) while keeping the existing snapshot, write
      // set, and open portals intact.
      client.transaction_read_only = true;
    } else if (parsed.mode == TransactionAccessMode::kReadWrite &&
               currently_read_only) {
      if (client.transaction_has_snapshot) {
        *error_msg = "transaction read-write mode must be set before any query";
        *error_sqlstate = "25001";
        return false;
      }
      if (target->txn_.IsReadOnly()) {
        CloseTransactionPortals(client);
        AbortContext(client, *target);
        target =
            std::make_unique<TransactionContext>(database_->BeginContext());
      }
      client.transaction_read_only = false;
    }
    return true;
  }

  void TeardownOrphanSession(Client& session) {
    EndOpenBlockDdl(session);
    EndExtendedImplicitDdl(session);
    CleanupActiveStream(session);
    CloseImplicitPortals(session);
    AbortOpenTransaction(session);
  }

  static void AttachOrphanedStreamState(ReadCompletion& completion) {
    if (!completion.stream_durability_client_txn &&
        completion.pump_portals.empty() && !completion.pump_client_txn &&
        !completion.pump_extended_implicit_txn) {
      return;
    }
    if (!completion.session) {
      completion.session = std::make_unique<Client>(
          completion.client_fd, completion.client_id, 0, false);
    }
    if (!completion.pump_portals.empty()) {
      completion.session->portals = std::move(completion.pump_portals);
    }
    if (completion.stream_durability_client_txn) {
      completion.session->transaction =
          std::move(completion.stream_durability_client_txn);
    }
    if (completion.pump_client_txn) {
      completion.session->transaction = std::move(completion.pump_client_txn);
    }
    if (completion.pump_extended_implicit_txn) {
      completion.session->extended_implicit_txn =
          std::move(completion.pump_extended_implicit_txn);
    }
  }

  static void CleanupOrphanedPortals(decltype(Client::portals)& portals) {
    for (auto& [name, portal] : portals) {
      (void)name;
      if (portal.stream == nullptr) {
        continue;
      }
      portal.stream->result.reset();
      AbortAndResetLoggingOnly(portal.stream->owned_txn);
      AbortAndResetLoggingOnly(portal.stream->implicit_txn);
      portal.stream.reset();
    }
    portals.clear();
  }

  void CleanupOrphanedTask(ReadTask& task) {
    task.pump_stream.reset();
    CleanupOrphanedPortals(task.pump_portals);
    AbortAndResetLoggingOnly(task.pump_client_txn);
    AbortAndResetLoggingOnly(task.pump_extended_implicit_txn);
    if (task.session) {
      TeardownOrphanSession(*task.session);
    }
  }

  void CleanupOrphanedCompletion(ReadCompletion& completion) {
    if (completion.quiescent_published) {
      quiescent_published_tasks_.fetch_sub(1, std::memory_order_acq_rel);
      completion.quiescent_published = false;
    }
    completion.active_stream.reset();
    CleanupOrphanedPortals(completion.pump_portals);
    AbortAndResetLoggingOnly(completion.stream_durability_client_txn);
    AbortAndResetLoggingOnly(completion.pump_client_txn);
    AbortAndResetLoggingOnly(completion.pump_extended_implicit_txn);
    if (completion.session) {
      TeardownOrphanSession(*completion.session);
    }
  }

  void RetireOrphanedCompletion(ReadCompletion& completion, bool decr_pending) {
    if (completion.quiescent_published) {
      quiescent_published_tasks_.fetch_sub(1, std::memory_order_acq_rel);
      completion.quiescent_published = false;
    }
    if (decr_pending) {
      pending_worker_tasks_.fetch_sub(1, std::memory_order_acq_rel);
    }
    completion.active_stream.reset();
    AttachOrphanedStreamState(completion);
    if (completion.session) {
      CleanupActiveStream(*completion.session);
    }
    if (completion.client_id != 0) {
      ScopedUdfSessionScope udf_scope(completion.client_id);
      ClearSessionRegistries();
    }
    ScheduleSessionCleanup(std::move(completion.session));
  }

  void EnqueueSqlTask(ReadTask task) {
    size_t chosen = 0;
    try {
      // Only these tasks can publish a new commit record in this message.
      // Reads and DML inside an explicit block may have dependency barriers,
      // but waiting for their future COMMIT would add a useless batch delay.
      if (task.kind == TaskKind::kSimpleSession && task.session &&
          task.statements.size() == 1) {
        const auto command = UppercaseCommand(task.statements.front().text);
        task.potential_commit = command == "COMMIT" || command == "END" ||
                                (task.session->transaction_status == 'I' &&
                                 (command == "INSERT" || command == "UPDATE" ||
                                  command == "DELETE" || command == "MERGE"));
      }
      const size_t count = read_workers_.size();
      if (count == 0) {
        // Degraded pool (all spawns failed or an explicit zero-worker
        // start): no queue consumer exists and `client_id % count` below
        // would be a deterministic SIGFPE. The schedulers already route
        // regular queries through their inline paths; finish any session
        // state the task carries and answer stray tasks explicitly
        // instead of letting them sit unconsumed.
        const bool is_cleanup = task.kind == TaskKind::kSessionCleanup;
        const bool is_extended = task.kind == TaskKind::kExtendedBatch;
        const bool extended_has_sync = is_extended &&
                                       !task.extended_frames.empty() &&
                                       task.extended_frames.back().type == 'S';
        const bool emit_rfq =
            !is_extended ? (task.pump_stream == nullptr ||
                            task.pump_stream->emit_ready_for_query_on_finish)
                         : extended_has_sync;
        CleanupOrphanedTask(task);
        if (!is_cleanup) {
          const auto stray = clients_.find(task.client_fd);
          if (stray != clients_.end() && stray->second.id == task.client_id) {
            // The scheduler latched the in-flight gate before handing us this
            // task. With no worker there is no completion to clear it, so
            // release it here or ProcessInput stays blocked forever.
            stray->second.read_query_in_flight = false;
            if (stray->second.transaction_status != 'I') {
              stray->second.transaction_status = 'E';
            }
            std::string response =
                pgwire::ErrorResponse("no read workers available", "53000");
            if (emit_rfq) {
              response +=
                  pgwire::ReadyForQuery(stray->second.transaction_status);
              stray->second.extended_query_failed = false;
            } else {
              stray->second.extended_query_failed = true;
            }
            Queue(stray->second, response);
          }
        }
        return;
      }
      const auto slot_load = [](const ReadWorkerSlot& slot) noexcept -> size_t {
        return slot.queued.load(std::memory_order_relaxed) +
               (slot.running.load(std::memory_order_relaxed) ? 1U : 0U);
      };
      const auto preferred = static_cast<size_t>(task.client_id % count);
      chosen = preferred;
      size_t best = slot_load(*read_worker_slots_[preferred]);
      if (best > 0) {
        for (size_t step = 1; step < count; ++step) {
          const size_t worker = (preferred + step) % count;
          const size_t load = slot_load(*read_worker_slots_[worker]);
          if (load < best) {
            best = load;
            chosen = worker;
            if (best == 0) {
              break;
            }
          }
        }
      }
      const bool potential_commit = task.potential_commit;
      bool slot_busy = false;
      {
        ReadWorkerSlot& slot = *read_worker_slots_[chosen];
        std::scoped_lock lock(slot.mutex);
        slot.tasks.push_back(std::move(task));
        slot.queued.store(slot.tasks.size(), std::memory_order_seq_cst);
        slot_busy = slot.running.load(std::memory_order_relaxed);
        pending_worker_tasks_.fetch_add(1, std::memory_order_release);
        if (potential_commit) {
          potential_commit_tasks_.fetch_add(1, std::memory_order_relaxed);
        }
      }
      // Quiet connections reuse a recently active worker. Busy workers steal
      // pending work after finishing, so a long query cannot pin an idle pool.
      read_worker_slots_[chosen]->ready.notify_one();
      if (slot_busy) {
        for (size_t step = 1; step < count; ++step) {
          const size_t peer_idx = (chosen + step) % count;
          ReadWorkerSlot& peer = *read_worker_slots_[peer_idx];
          if (peer.sleeping.load(std::memory_order_seq_cst)) {
            {
              std::scoped_lock peer_lock(peer.mutex);
              peer.wake_for_steal = true;
            }
            peer.ready.notify_one();
            break;
          }
        }
      }
    } catch (...) {
      // If UppercaseCommand or deque::push_back throws (e.g. std::bad_alloc),
      // task was not enqueued and will be destroyed on unwind. Release any
      // carried DDL claims and abort open transactions so global admission
      // counters never leak.
      CleanupOrphanedTask(task);
      throw;
    }
  }

  bool CanOffloadStreamPump(const Client& client) const {
    return !read_workers_.empty() && !client.session_has_temp_objects &&
           !client.open_block_has_ddl && !client.extended_implicit_has_ddl &&
           client.active_stream != nullptr && !client.active_stream->eof_sent &&
           client.active_stream->pending_wire.empty();
  }

  void SchedulePumpStream(Client& client) {
    ReadTask task;
    task.kind = TaskKind::kPumpStream;
    task.client_fd = client.fd;
    task.client_id = client.id;
    task.counts_as_read_query = !client.active_stream->in_statement_block;
    task.pump_stream = std::move(client.active_stream);
    task.pump_portals = std::move(client.portals);
    task.pump_client_txn = std::move(client.transaction);
    task.pump_extended_implicit_txn = std::move(client.extended_implicit_txn);
    task.plan_cache = std::move(client.plan_cache);
    task.cancel_socket = client.reply_socket;
    // Never direct-send from a pump stream: epoll owns output ordering and
    // may still be flushing buffered chunks while this task produces the next.
    task.reply_socket = nullptr;
    client.read_query_in_flight = true;
    EnqueueSqlTask(std::move(task));
  }

  static std::unique_ptr<Client> AcquireWorkerShell(Client& client) {
    auto session = std::move(client.worker_shell);
    if (!session) {
      session =
          std::make_unique<Client>(client.fd, client.id, client.secret, false);
    }
    session->output.clear();
    session->output_offset = 0;
    session->output_overflow = false;
    session->close_after_write = false;
    session->transaction = std::move(client.transaction);
    session->transaction_status = client.transaction_status;
    session->session_default_read_only = client.session_default_read_only;
    session->transaction_read_only = client.transaction_read_only;
    session->transaction_has_snapshot = client.transaction_has_snapshot;
    session->open_block_has_ddl =
        std::exchange(client.open_block_has_ddl, false);
    session->plan_cache = std::move(client.plan_cache);
    return session;
  }

  void DispatchClientTask(Client& client, ReadTask task) {
    client.read_query_in_flight = true;
    task.cancel_socket = client.reply_socket;
    if (client.output.empty() && !client.output_overflow) {
      task.reply_socket = client.reply_socket;
    }
    EnqueueSqlTask(std::move(task));
  }

  void ScheduleExtendedQuery(Client& client, std::vector<ExtendedFrame> frames,
                             bool counts_as_read_query, bool potential_commit) {
    auto session = AcquireWorkerShell(client);
    ReadTask task;
    task.kind = TaskKind::kExtendedBatch;
    task.client_fd = client.fd;
    task.client_id = client.id;
    task.extended_frames = std::move(frames);
    task.counts_as_read_query = counts_as_read_query;
    task.potential_commit = potential_commit;

    session->external_queued_output_bytes =
        client.output.size() - client.output_offset;
    session->fatal_error_queued = client.fatal_error_queued;
    session->committed_in_flight = false;
    session->permit_deferred_commit = false;
    session->reply_durability_target =
        std::exchange(client.reply_durability_target, 0);
    session->suspended_portal_bytes = client.suspended_portal_bytes;
    session->extended_implicit_txn = std::move(client.extended_implicit_txn);
    session->prepared_statements = std::move(client.prepared_statements);
    session->portals = std::move(client.portals);
    session->extended_implicit_has_ddl =
        std::exchange(client.extended_implicit_has_ddl, false);
    session->extended_query_failed = client.extended_query_failed;
    session->session_has_temp_objects = client.session_has_temp_objects;
    task.session = std::move(session);
    DispatchClientTask(client, std::move(task));
  }

  void ExecuteExtendedBatch(Client& session,
                            const std::vector<ExtendedFrame>& frames,
                            bool permit_deferred_commit,
                            SqlEngine* pooled_engine,
                            ReplySocket* cancel_socket,
                            std::string* unconsumed_input,
                            bool* ended_with_sync, bool* worker_cancelled) {
    ScopedUdfSessionScope udf_scope(session.id);
    session.permit_deferred_commit = permit_deferred_commit;
    session.committed_in_flight = false;
    *ended_with_sync = false;
    *worker_cancelled = false;
    const auto append_unconsumed = [&](size_t from_idx) {
      for (size_t j = from_idx; j < frames.size(); ++j) {
        unconsumed_input->push_back(frames[j].type);
        pgwire::AppendUint32(
            unconsumed_input,
            static_cast<uint32_t>(frames[j].payload.size() + 4));
        unconsumed_input->append(frames[j].payload);
      }
    };
    for (size_t i = 0; i < frames.size(); ++i) {
      if (session.active_stream != nullptr || session.output_overflow ||
          session.close_after_write) {
        append_unconsumed(i);
        break;
      }
      const ExtendedFrame& frame = frames[i];
      if (cancel_socket != nullptr && cancel_socket->IsCancelled()) {
        if (frame.type == 'S') {
          if (!session.extended_query_failed && !session.committed_in_flight &&
              session.transaction == nullptr &&
              session.extended_implicit_txn != nullptr) {
            AbortExtendedImplicitTransaction(session);
            Queue(session,
                  pgwire::ErrorResponse(
                      "canceling statement due to user request", "57014"));
            *worker_cancelled = true;
          }
          HandleSyncMessage(session, /*in_worker=*/true);
          *ended_with_sync = true;
          continue;
        }
        if (frame.type == 'H') {
          continue;
        }
        if (!session.extended_query_failed) {
          *worker_cancelled = true;
          FailExtendedProtocol(
              session, "canceling statement due to user request", "57014");
        }
        continue;
      }
      if (frame.type == 'H') {
        continue;
      }
      if (frame.type == 'S') {
        HandleSyncMessage(session, /*in_worker=*/true);
        *ended_with_sync = true;
        continue;
      }
      if (session.extended_query_failed) {
        continue;
      }
      if (frame.type == 'P') {
        HandleParseMessage(session, frame.payload, /*in_worker=*/true,
                           pooled_engine, cancel_socket, worker_cancelled);
      } else if (frame.type == 'B') {
        HandleBindMessage(session, frame.payload, /*in_worker=*/true,
                          pooled_engine, cancel_socket, worker_cancelled);
      } else if (frame.type == 'D') {
        HandleDescribeMessage(session, frame.payload, /*in_worker=*/true,
                              pooled_engine, cancel_socket, worker_cancelled);
      } else if (frame.type == 'E') {
        HandleExecuteMessage(session, frame.payload, /*in_worker=*/true,
                             pooled_engine, cancel_socket, worker_cancelled);
      } else if (frame.type == 'C') {
        HandleCloseMessage(session, frame.payload);
      }
    }
    if (session.transaction) {
      RecordReplyDependency(session, *session.transaction);
    }
    if (session.extended_implicit_txn) {
      RecordReplyDependency(session, *session.extended_implicit_txn);
    }
  }

  void ScheduleReadQuery(Client& client,
                         const std::vector<pgwire::SqlStatement>& statements) {
    client.read_query_in_flight = true;
    if (read_workers_.empty()) {
      std::string response;
      std::unique_ptr<ActiveSelectStream> stream;
      try {
        auto res = ExecuteReadTask(statements);
        response = std::move(res.first);
        stream = std::move(res.second);
      } catch (...) {
        const Status failure = StatusFromCurrentException("read worker failed");
        response = pgwire::ErrorResponse(std::string("read worker failed: ") +
                                             failure.GetMessage(),
                                         SqlStateForStatus(failure, "XX000")) +
                   pgwire::ReadyForQuery('I');
      }
      client.read_query_in_flight = false;
      Queue(client, response);
      if (stream != nullptr) {
        client.active_stream = std::move(stream);
      }
      return;
    }
    ReadTask task;
    task.kind = TaskKind::kSimpleRead;
    task.client_fd = client.fd;
    task.client_id = client.id;
    task.statements = statements;
    task.counts_as_read_query = true;
    task.plan_cache = std::move(client.plan_cache);
    DispatchClientTask(client, std::move(task));
  }

  void ScheduleSessionQuery(
      Client& client, const std::vector<pgwire::SqlStatement>& statements) {
    auto session = AcquireWorkerShell(client);
    ReadTask task;
    task.kind = TaskKind::kSimpleSession;
    task.client_fd = client.fd;
    task.client_id = client.id;
    task.statements = statements;
    session->external_queued_output_bytes = 0;
    session->reply_durability_target = 0;
    task.session = std::move(session);
    DispatchClientTask(client, std::move(task));
  }

  void ScheduleSessionCleanup(std::unique_ptr<Client> session) {
    if (!session) {
      return;
    }
    EndOpenBlockDdl(*session);
    EndExtendedImplicitDdl(*session);
    CleanupActiveStream(*session);
    if (!session->transaction && !session->extended_implicit_txn &&
        session->portals.empty()) {
      return;
    }
    ReadTask task;
    task.kind = TaskKind::kSessionCleanup;
    task.client_fd = platform::kInvalidSocketFd;
    task.client_id = 0;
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
    if (read_worker_count_ == 0) {
      deferred_commits_enabled_.store(false, std::memory_order_release);
      database_->SetCommitDrivenWalSync(false);
      return;
    }
    try {
      read_workers_.reserve(read_worker_count_);
      std::vector<std::unique_ptr<ReadWorkerSlot>> slots;
      slots.reserve(read_worker_count_);
      for (size_t i = 0; i < read_worker_count_; ++i) {
        slots.push_back(std::make_unique<ReadWorkerSlot>());
      }
      read_worker_slots_ = std::move(slots);
    } catch (...) {
      read_worker_count_ = 0;
      deferred_commits_enabled_.store(false, std::memory_order_release);
      database_->SetCommitDrivenWalSync(false);
      LOG(WARN) << "read worker pool could not reserve thread storage; "
                   "queries run on the event loop and commits stay synchronous";
      return;
    }
    {
      std::scoped_lock lock(durability_mutex_);
      durability_stopping_ = false;
    }
    try {
      durability_worker_ = std::thread([this] { DurabilityWorkerLoop(); });
      database_->SetCommitDrivenWalSync(true);
      deferred_commits_enabled_.store(true, std::memory_order_release);
    } catch (...) {
      deferred_commits_enabled_.store(false, std::memory_order_release);
      database_->SetCommitDrivenWalSync(false);
      StopDurabilityWorker();
      LOG(WARN) << "durability worker could not start; commits stay "
                   "synchronous";
    }
    const size_t requested_workers = read_worker_count_;
    for (size_t i = 0; i < read_worker_count_; ++i) {
      try {
        read_workers_.emplace_back([this, i] { ReadWorkerLoop(i); });
      } catch (...) {
        read_worker_count_ = read_workers_.size();
        LOG(WARN) << "read worker pool degraded: started " << read_worker_count_
                  << " of " << requested_workers
                  << " workers; remaining work runs on the event loop";
        break;
      }
    }
    if (read_workers_.empty() && durability_worker_.joinable()) {
      LOG(WARN) << "durability coordinator stopped: no read workers "
                   "survived; commits stay synchronous";
      database_->SetCommitDrivenWalSync(false);
      StopDurabilityWorker();
    }
  }

  // P1483/P2084: park and join the durability worker (idempotent; tolerates
  // a never-started thread). deferred_commits_enabled_ gates the producer,
  // so flip it BEFORE signaling to strand nothing in the queue.
  void StopDurabilityWorker() {
    deferred_commits_enabled_.store(false, std::memory_order_release);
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
    deferred_commits_enabled_.store(false, std::memory_order_release);
    // Close the listening socket immediately on shutdown drain so new TCP
    // connections get prompt ECONNREFUSED instead of hanging in the listen
    // backlog while in-flight workers drain.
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
    // Notify every active client with FATAL 57P01 (admin_shutdown) before
    // closing its socket, and cancel any in-flight worker query cleanly.
    const std::string admin_shutdown = pgwire::ErrorResponse(
        "terminating connection due to administrator command", "57P01",
        "FATAL");
    // Drain accepted messages and abort unfinished blocks on workers before
    // the database is destroyed. No worker references a map-owned Client.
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
    std::deque<ReadCompletion> completions;
    {
      std::scoped_lock lock(read_completion_mutex_);
      completions.swap(read_completions_);
    }
    for (ReadCompletion& completion : completions) {
      RetireOrphanedCompletion(completion, /*decr_pending=*/true);
    }
    for (auto& slot : read_worker_slots_) {
      {
        std::scoped_lock lock(slot->mutex);
        slot->stopping = true;
      }
      slot->ready.notify_all();
    }
    for (std::thread& worker : read_workers_) {
      if (worker.joinable()) {
        worker.join();
      }
    }
    read_workers_.clear();
    {
      // Any worker that finished a task while CloseClient ran may have
      // populated the shared session view registry before exiting; sweep those
      // tail completions once all worker threads have joined.
      std::deque<ReadCompletion> tail_completions;
      {
        std::scoped_lock lock(read_completion_mutex_);
        tail_completions.swap(read_completions_);
      }
      for (ReadCompletion& completion : tail_completions) {
        CleanupOrphanedCompletion(completion);
        if (completion.client_id != 0) {
          ScopedUdfSessionScope udf_scope(completion.client_id);
          ClearSessionRegistries();
        }
      }
    }
    // Use the shared helper rather than duplicating the durability stop
    // sequence here, so both shutdown paths stay in lockstep.
    StopDurabilityWorker();
  }

  bool DequeueWorkerTask(size_t worker, ReadTask* out) {
    ReadWorkerSlot& own_slot = *read_worker_slots_[worker];
    const size_t slot_count = read_worker_slots_.size();
    const auto take_task = [&](ReadWorkerSlot& slot) {
      own_slot.running.store(true, std::memory_order_release);
      *out = std::move(slot.tasks.front());
      slot.tasks.pop_front();
      slot.queued.store(slot.tasks.size(), std::memory_order_release);
    };
    const auto try_steal = [&]() -> bool {
      for (size_t step = 1; step < slot_count; ++step) {
        ReadWorkerSlot& peer =
            *read_worker_slots_[(worker + step) % slot_count];
        if (peer.queued.load(std::memory_order_acquire) == 0) {
          continue;
        }
        std::unique_lock peer_lock(peer.mutex, std::try_to_lock);
        if (!peer_lock.owns_lock() || peer.tasks.empty()) {
          continue;
        }
        take_task(peer);
        return true;
      }
      return false;
    };
    while (true) {
      {
        std::unique_lock own_lock(own_slot.mutex);
        if (!own_slot.tasks.empty()) {
          take_task(own_slot);
          return true;
        }
        if (own_slot.stopping) {
          own_lock.unlock();
          return try_steal();
        }
      }
      if (try_steal()) {
        return true;
      }
      std::unique_lock own_lock(own_slot.mutex);
      if (!own_slot.tasks.empty() || own_slot.stopping) {
        continue;
      }
      own_slot.sleeping.store(true, std::memory_order_seq_cst);
      bool peer_has_work = false;
      for (size_t step = 1; step < slot_count; ++step) {
        if (read_worker_slots_[(worker + step) % slot_count]->queued.load(
                std::memory_order_seq_cst) != 0) {
          peer_has_work = true;
          break;
        }
      }
      if (peer_has_work) {
        own_slot.sleeping.store(false, std::memory_order_relaxed);
        continue;
      }
      own_slot.ready.wait(own_lock, [&] {
        return own_slot.stopping || !own_slot.tasks.empty() ||
               own_slot.wake_for_steal;
      });
      own_slot.wake_for_steal = false;
      own_slot.sleeping.store(false, std::memory_order_relaxed);
    }
  }

  std::string RollBackFailedWorkerSession(ReadTask& task,
                                          std::string_view message,
                                          std::string_view sqlstate,
                                          bool extended_has_sync,
                                          bool* extended_ended_with_sync) {
    if (task.session) {
      EndOpenBlockDdl(*task.session);
      EndExtendedImplicitDdl(*task.session);
      CleanupActiveStream(*task.session);
      AbortOpenTransaction(*task.session);
      if (task.session->transaction_status == 'T') {
        task.session->transaction_status = 'E';
      }
    }
    std::string response = pgwire::ErrorResponse(message, sqlstate);
    const char tx_status =
        task.session ? task.session->transaction_status : 'I';
    if (task.kind == TaskKind::kExtendedBatch) {
      if (extended_has_sync) {
        if (task.session) {
          task.session->extended_query_failed = false;
        }
        if (extended_ended_with_sync != nullptr) {
          *extended_ended_with_sync = true;
        }
        response += pgwire::ReadyForQuery(tx_status);
      } else if (task.session) {
        task.session->extended_query_failed = true;
      }
    } else {
      response += pgwire::ReadyForQuery(tx_status);
    }
    return response;
  }

  void ReadWorkerLoop(size_t worker) {
    SqlEngine pooled_engine(*database_);
    pooled_engine.SetCapturePipelineExplain(false);
    ReadWorkerSlot& own_slot = *read_worker_slots_[worker];
    while (true) {
      ReadTask task;
      if (!DequeueWorkerTask(worker, &task)) {
        return;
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
            task.session->extended_implicit_txn.reset();
            task.session->transaction_status = 'I';
          }
        }
        pending_worker_tasks_.fetch_sub(1, std::memory_order_acq_rel);
        own_slot.running.store(false, std::memory_order_release);
        continue;
      }
      const size_t cpu_slots =
          std::max<size_t>(1, ParallelWorkerCount(kMaxReadWorkers));
      ScopedQueryParallelismBudget parallelism(
          &pending_worker_tasks_, cpu_slots, &active_read_queries_);
      const auto execution_begin =
          metrics_enabled_ ? std::chrono::steady_clock::now()
                           : std::chrono::steady_clock::time_point{};
      if (metrics_enabled_) {
        queue_ns_.fetch_add(
            static_cast<uint64_t>(
                std::chrono::duration_cast<std::chrono::nanoseconds>(
                    execution_begin - task.enqueued_at)
                    .count()),
            std::memory_order_relaxed);
      }
      const bool snapshot_read = task.counts_as_read_query;
      if (snapshot_read) {
        const size_t active =
            active_read_queries_.fetch_add(1, std::memory_order_relaxed) + 1;
        size_t peak = peak_concurrent_reads_.load(std::memory_order_relaxed);
        while (peak < active && !peak_concurrent_reads_.compare_exchange_weak(
                                    peak, active, std::memory_order_release,
                                    std::memory_order_relaxed)) {
        }
      }
      std::string response;
      std::string unconsumed_input;
      std::unique_ptr<ActiveSelectStream> active_stream;
      lsn_t read_target = 0;
      bool literal_constant = false;
      bool extended_ended_with_sync = false;
      bool worker_cancelled = false;
      bool pump_eof = false;
      Status pump_status = Status::kSuccess;
      const bool cancelled_before_start =
          task.cancel_socket != nullptr && task.cancel_socket->IsCancelled();
      if (task.kind == TaskKind::kPumpStream) {
        std::unique_ptr<ActiveSelectStream> stream =
            std::move(task.pump_stream);
        TransactionContext* context =
            stream == nullptr      ? nullptr
            : stream->owned_txn    ? stream->owned_txn.get()
            : stream->implicit_txn ? stream->implicit_txn.get()
            : task.pump_client_txn ? task.pump_client_txn.get()
                                   : task.pump_extended_implicit_txn.get();
        if (cancelled_before_start) {
          worker_cancelled = true;
          pump_status = StatusError(StatusCode::kQueryCanceled,
                                    "canceling statement due to user request");
          if (stream) {
            stream->result.reset();
          }
        } else if (stream != nullptr) {
          try {
            ScopedSqlCpuAffinity sql_affinity;
            ScopedUdfSessionScope udf_scope(task.client_id);
            ScopedPreparedPlanSession plans(task.plan_cache.get());
            ScopedActiveTransaction txn_guard(
                task.cancel_socket.get(),
                context != nullptr ? &context->txn_ : nullptr);
            pump_status = PullSelectWireChunk(
                stream.get(), kClientStreamChunkBytes, &response, &pump_eof,
                task.cancel_socket.get());
            txn_guard.Reset();
            if (pump_status == Status::kQueryCanceled &&
                task.cancel_socket != nullptr &&
                task.cancel_socket->IsCancelled()) {
              pump_status =
                  StatusError(StatusCode::kQueryCanceled,
                              "canceling statement due to user request");
              worker_cancelled = true;
            }
            if (pump_status == Status::kSuccess && context != nullptr) {
              read_target = context->txn_.DurabilityDependence();
            }
          } catch (...) {
            pump_status = StatusFromCurrentException("stream chunk failed");
          }
          if (pump_status != Status::kSuccess) {
            stream->result.reset();
          }
        }
        active_stream = std::move(stream);
      } else if (cancelled_before_start) {
        if (task.kind == TaskKind::kExtendedBatch) {
          const bool batch_has_sync = !task.extended_frames.empty() &&
                                      task.extended_frames.back().type == 'S';
          if (task.session && task.session->extended_query_failed) {
            if (batch_has_sync) {
              task.session->extended_query_failed = false;
              extended_ended_with_sync = true;
              response =
                  pgwire::ReadyForQuery(task.session->transaction_status);
            }
          } else {
            worker_cancelled = true;
            response = RollBackFailedWorkerSession(
                task, "canceling statement due to user request", "57014",
                batch_has_sync, &extended_ended_with_sync);
          }
        } else {
          worker_cancelled = true;
          response = RollBackFailedWorkerSession(
              task, "canceling statement due to user request", "57014", false,
              nullptr);
        }
      } else {
        const bool batch_has_sync = task.kind == TaskKind::kExtendedBatch &&
                                    !task.extended_frames.empty() &&
                                    task.extended_frames.back().type == 'S';
        try {
          ScopedPreparedPlanSession plans(task.session
                                              ? task.session->plan_cache.get()
                                              : task.plan_cache.get());
          if (task.kind == TaskKind::kExtendedBatch) {
            ExecuteExtendedBatch(
                *task.session, task.extended_frames,
                deferred_commits_enabled_.load(std::memory_order_acquire),
                &pooled_engine, task.cancel_socket.get(), &unconsumed_input,
                &extended_ended_with_sync, &worker_cancelled);
            response = std::move(task.session->output);
            active_stream = std::move(task.session->active_stream);
          } else if (task.session) {
            ExecuteStatements(
                *task.session, task.statements,
                deferred_commits_enabled_.load(std::memory_order_acquire),
                &pooled_engine, 0, nullptr, 0, task.cancel_socket.get());
            response = std::move(task.session->output);
            active_stream = std::move(task.session->active_stream);
          } else {
            auto read_res = ExecuteReadTask(
                task.statements,
                deferred_commits_enabled_.load(std::memory_order_acquire)
                    ? &read_target
                    : nullptr,
                &literal_constant, &pooled_engine, task.cancel_socket.get());
            response = std::move(read_res.first);
            active_stream = std::move(read_res.second);
          }
        } catch (...) {
          const Status failure =
              StatusFromCurrentException("read worker failed");
          active_stream.reset();
          unconsumed_input.clear();
          response = RollBackFailedWorkerSession(
              task, std::string("read worker failed: ") + failure.GetMessage(),
              SqlStateForStatus(failure, "XX000"), batch_has_sync,
              task.kind == TaskKind::kExtendedBatch ? &extended_ended_with_sync
                                                    : nullptr);
        }
      }
      if (metrics_enabled_) {
        execution_ns_.fetch_add(
            static_cast<uint64_t>(
                std::chrono::duration_cast<std::chrono::nanoseconds>(
                    std::chrono::steady_clock::now() - execution_begin)
                    .count()),
            std::memory_order_relaxed);
        executed_tasks_.fetch_add(1, std::memory_order_relaxed);
      }
      if (snapshot_read) {
        active_read_queries_.fetch_sub(1, std::memory_order_relaxed);
      }
      own_slot.running.store(false, std::memory_order_release);
      auto release_potential_commit = [&] {
        if (task.potential_commit) {
          {
            std::scoped_lock lock(durability_mutex_);
            potential_commit_tasks_.fetch_sub(1, std::memory_order_relaxed);
          }
          durability_ready_.notify_one();
          task.potential_commit = false;
        }
      };
      ScopeExit commit_guard([&]() noexcept {
        try {
          release_potential_commit();
        } catch (...) {
          LOG(ERROR) << StatusFromCurrentException(
                            "release_potential_commit failed")
                            .GetMessage();
        }
      });
      try {
        const bool committed =
            task.session != nullptr &&
            std::exchange(task.session->committed_in_flight, false);
        ReadCompletion completion;
        completion.kind = task.kind;
        completion.client_fd = task.client_fd;
        completion.client_id = task.client_id;
        completion.response = std::move(response);
        completion.unconsumed_input = std::move(unconsumed_input);
        completion.session = std::move(task.session);
        completion.reply_durability_target = read_target;
        completion.active_stream = std::move(active_stream);
        completion.pump_portals = std::move(task.pump_portals);
        completion.pump_client_txn = std::move(task.pump_client_txn);
        completion.pump_extended_implicit_txn =
            std::move(task.pump_extended_implicit_txn);
        completion.pump_eof = pump_eof;
        completion.pump_status = pump_status;
        completion.extended_ended_with_sync = extended_ended_with_sync;
        completion.worker_cancelled = worker_cancelled;
        completion.committed = committed;
        completion.plan_cache = std::move(task.plan_cache);
        completion.reply_socket = std::move(task.reply_socket);
        if (task.kind == TaskKind::kSimpleRead && literal_constant &&
            read_target == 0 && !completion.active_stream &&
            task.statements.size() == 1) {
          completion.literal_constant_sql = task.statements[0].text;
        }
        const lsn_t target_lsn =
            completion.session ? completion.session->reply_durability_target
                               : completion.reply_durability_target;
        if (target_lsn > database_->DurableWalLSN()) {
          {
            std::scoped_lock lock(durability_mutex_);
            durability_tasks_.push_back(std::move(completion));
            if (task.potential_commit) {
              potential_commit_tasks_.fetch_sub(1, std::memory_order_relaxed);
              task.potential_commit = false;
            }
          }
          durability_ready_.notify_one();
        } else {
          if (completion.session) {
            completion.session->reply_durability_target = 0;
          }
          completion.reply_durability_target = 0;
          commit_guard.Release();
          release_potential_commit();
          PublishReadCompletion(std::move(completion));
        }
      } catch (...) {
        const Status failure =
            StatusFromCurrentException("read worker completion failed");
        LOG(ERROR) << "read worker failure: " << failure.GetMessage();
        commit_guard.Release();
        release_potential_commit();
        HandleReadWorkerFailure(task, active_stream, extended_ended_with_sync,
                                std::string("read worker completion failed: ") +
                                    failure.GetMessage());
      }
    }
  }

  void HandleReadWorkerFailure(
      ReadTask& task, std::unique_ptr<ActiveSelectStream>& active_stream,
      bool extended_ended_with_sync, const std::string& message) {
    active_stream.reset();
    CleanupOrphanedTask(task);
    try {
      ReadCompletion err_completion;
      err_completion.kind = task.kind;
      err_completion.client_fd = task.client_fd;
      err_completion.client_id = task.client_id;
      if (task.kind == TaskKind::kPumpStream) {
        err_completion.pump_status =
            StatusError(StatusCode::kRuntimeError, message);
      } else {
        err_completion.response = pgwire::ErrorResponse(message, "53200");
        if (task.kind != TaskKind::kExtendedBatch || extended_ended_with_sync) {
          err_completion.response += pgwire::ReadyForQuery('I');
          err_completion.extended_ended_with_sync = extended_ended_with_sync;
        } else if (task.session) {
          task.session->extended_query_failed = true;
        }
      }
      err_completion.session = std::move(task.session);
      err_completion.plan_cache = std::move(task.plan_cache);
      PublishReadCompletion(std::move(err_completion));
    } catch (...) {
      LOG(ERROR) << "failed to publish read worker error completion: "
                 << StatusFromCurrentException("unknown").GetMessage();
      pending_worker_tasks_.fetch_sub(1, std::memory_order_acq_rel);
    }
  }

  static bool IsQuiescentCompletion(const ReadCompletion& completion) {
    if (completion.kind == TaskKind::kSessionCleanup ||
        completion.active_stream != nullptr ||
        !completion.pump_portals.empty() ||
        completion.stream_durability_client_txn != nullptr ||
        completion.pump_client_txn != nullptr ||
        completion.pump_extended_implicit_txn != nullptr) {
      return false;
    }
    if (!completion.session) {
      return completion.kind == TaskKind::kSimpleRead;
    }
    const Client& s = *completion.session;
    if (s.transaction != nullptr || s.transaction_status != 'I' ||
        s.extended_implicit_txn != nullptr || s.active_stream != nullptr ||
        s.open_block_has_ddl || s.extended_implicit_has_ddl) {
      return false;
    }
    return std::ranges::none_of(
        s.portals, [](const auto& kv) { return kv.second.stream != nullptr; });
  }

  void PublishReadCompletion(ReadCompletion completion) {
    // One SQL task remains in flight until epoll processes this completion.
    // There was no earlier queued output at admission, so a short ready
    // reply may go directly to the socket. Durability callers reach here
    // only after their own/dependency LSN proof. Partial sends and EAGAIN
    // return the unsent suffix to epoll before it admits another message.
    // Direct Send runs completely outside read_completion_mutex_ (serialized
    // only by ReplySocket::mutex against Close/CancelAndSendFatal) so a slow
    // socket syscall never blocks peer workers or epoll completion draining.
    //
    // Publish quiescence BEFORE direct Send writes ReadyForQuery('I') to the
    // peer socket: a peer that immediately sends DDL on another connection
    // after receiving 'Z' must not race ahead of waker_/ProcessReadCompletions
    // and get spuriously rejected with 55006.
    const bool mark_quiescent = IsQuiescentCompletion(completion);
    if (mark_quiescent) {
      completion.quiescent_published = true;
      quiescent_published_tasks_.fetch_add(1, std::memory_order_release);
    }
    ScopeExit quiescent_guard([&]() {
      if (mark_quiescent) {
        quiescent_published_tasks_.fetch_sub(1, std::memory_order_acq_rel);
        completion.quiescent_published = false;
      }
    });
    if (!stopping_.load(std::memory_order_acquire) && completion.reply_socket &&
        !completion.active_stream && completion.unconsumed_input.empty() &&
        !completion.response.empty() && completion.response.size() <= 4096 &&
        completion.literal_constant_sql.empty() &&
        (!completion.session || !completion.session->output_overflow)) {
      int failure = 0;
      const ssize_t sent = completion.reply_socket->Send(completion.response,
                                                         &failure, &stopping_);
      if (sent > 0) {
        completion.response.erase(0, static_cast<size_t>(sent));
        if (completion.response.empty()) {
          direct_reply_count_.fetch_add(1, std::memory_order_relaxed);
        } else {
          completion.partial_direct_sent = true;
        }
      } else if (sent < 0 && failure != EAGAIN && failure != EWOULDBLOCK) {
        completion.reply_send_failed = true;
      }
    }
    bool completed_on_loop = false;
    bool wake_loop = false;
    {
      std::scoped_lock lock(read_completion_mutex_);
      if (!stopping_.load(std::memory_order_acquire)) {
        // A nonempty queue already has a notification in flight, or is
        // about to be drained by epoll. Swapping it to empty and deciding
        // whether to notify share this mutex, so no completion loses a wake.
        wake_loop = read_completions_.empty();
        read_completions_.push_back(std::move(completion));
        quiescent_guard.Release();
        completed_on_loop = true;
      }
    }
    if (!completed_on_loop) {
      quiescent_guard.Release();
      CleanupOrphanedCompletion(completion);
      pending_worker_tasks_.fetch_sub(1, std::memory_order_acq_rel);
    }
    if (wake_loop) {
      waker_.Wake();
    }
  }

  void PublishFromDurabilityWorker(ReadCompletion& completion) {
    const auto ready = std::chrono::steady_clock::now();
    if (metrics_enabled_) {
      durability_wait_ns_.fetch_add(
          static_cast<uint64_t>(
              std::chrono::duration_cast<std::chrono::nanoseconds>(
                  ready - completion.ready_at)
                  .count()),
          std::memory_order_relaxed);
      durability_commands_.fetch_add(1, std::memory_order_relaxed);
    }
    completion.ready_at = ready;
    if (!completion.stream_durability_wait) {
      if (completion.session) {
        completion.session->reply_durability_target = 0;
      } else {
        completion.reply_durability_target = 0;
      }
    }
    PublishReadCompletion(std::move(completion));
  }

  void DurabilityWorkerLoop() {
    std::chrono::microseconds batch_window{100};
    for (;;) {
      std::deque<ReadCompletion> batch;
      {
        std::unique_lock lock(durability_mutex_);
        durability_ready_.wait(lock, [&] {
          return durability_stopping_ || !durability_tasks_.empty();
        });
        if (durability_tasks_.empty() && durability_stopping_) {
          return;
        }
        const auto has_open_txn = [&] {
          return std::ranges::any_of(
              durability_tasks_, [](const ReadCompletion& c) {
                return (c.session != nullptr &&
                        (c.session->transaction != nullptr ||
                         c.session->extended_implicit_txn != nullptr)) ||
                       c.pump_client_txn != nullptr ||
                       c.pump_extended_implicit_txn != nullptr ||
                       c.stream_durability_client_txn != nullptr;
              });
        };
        if (potential_commit_tasks_.load(std::memory_order_relaxed) != 0 &&
            !durability_stopping_) {
          durability_ready_.wait_for(lock, batch_window, [&] {
            return durability_stopping_ ||
                   potential_commit_tasks_.load(std::memory_order_relaxed) == 0;
          });
        } else if (!durability_stopping_ && batch_window.count() >= 150 &&
                   durability_tasks_.size() < 4 &&
                   pending_worker_tasks_.load(std::memory_order_relaxed) >
                       durability_tasks_.size() &&
                   !has_open_txn()) {
          durability_ready_.wait_for(lock, std::chrono::microseconds(150), [&] {
            return durability_stopping_ || durability_tasks_.size() >= 4 ||
                   has_open_txn();
          });
        }
        batch.swap(durability_tasks_);
      }
      lsn_t target = 0;
      for (const auto& c : batch) {
        const lsn_t c_target =
            c.stream_durability_wait ? c.stream_durability_target
            : c.session != nullptr   ? c.session->reply_durability_target
                                     : c.reply_durability_target;
        target = std::max(target, c_target);
      }
      Status durable = Status::kSuccess;
      const auto sync_begin = std::chrono::steady_clock::now();
      if (!batch.empty() && target != 0 &&
          target > database_->DurableWalLSN()) {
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
      batch_window = std::chrono::microseconds(std::clamp<int64_t>(
          (batch_window.count() * 3 + sync_us) / 4, 100, 1000));
      if (metrics_enabled_) {
        durability_batches_.fetch_add(1, std::memory_order_relaxed);
      }
      for (auto& completion : batch) {
        try {
          if (completion.stream_durability_wait) {
            completion.stream_durability_status = durable;
          } else if (completion.kind == TaskKind::kPumpStream) {
            if (durable != Status::kSuccess) {
              if (completion.active_stream) {
                completion.active_stream->result.reset();
              }
              completion.pump_status = durable;
              completion.pump_durability_failed = true;
              completion.response.clear();
            }
          } else if (!completion.session) {
            if (durable != Status::kSuccess) {
              completion.active_stream.reset();
              completion.response =
                  pgwire::ErrorResponse("read transaction durability failed: " +
                                            StatusMessage(durable),
                                        SqlStateForStatus(durable, "XX000")) +
                  pgwire::ReadyForQuery('I');
            }
          } else if (durable != Status::kSuccess) {
            completion.active_stream.reset();
            CleanupActiveStream(*completion.session);
            const bool block = completion.session->transaction_status == 'T';
            AbortOpenTransaction(*completion.session);
            completion.session->transaction_status = block ? 'E' : 'I';
            completion.response = pgwire::ErrorResponse(
                "transaction durability failed: " + StatusMessage(durable),
                SqlStateForStatus(durable, "XX000"));
            if (completion.kind == TaskKind::kExtendedBatch &&
                !completion.extended_ended_with_sync) {
              completion.session->extended_query_failed = true;
            } else {
              if (completion.kind == TaskKind::kExtendedBatch) {
                completion.session->extended_query_failed = false;
              }
              completion.response +=
                  pgwire::ReadyForQuery(completion.session->transaction_status);
            }
          }
          PublishFromDurabilityWorker(completion);
        } catch (...) {
          const Status err = StatusFromCurrentException("unknown exception");
          LOG(ERROR) << "durability worker completion delivery failed: "
                     << err.GetMessage();
          CleanupOrphanedCompletion(completion);
          pending_worker_tasks_.fetch_sub(1, std::memory_order_acq_rel);
        }
      }
    }
  }

  std::unique_ptr<ActiveSelectStream> CreateSelectStreamFromResult(
      std::string_view metadata_sql, QueryResult result,
      TransactionContext* ctx = nullptr, bool source_has_params = false,
      std::vector<uint32_t> select_param_oids = {},
      std::vector<uint16_t> result_formats = {},
      const std::vector<ValueType>* expected_types = nullptr,
      std::string* mismatch_err = nullptr) {
    auto stream = std::make_unique<ActiveSelectStream>();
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

  std::string BuildStatementErrorWire(
      const SqlEngine& engine, const Status& status,
      const pgwire::SqlStatement& statement, std::string_view metadata_sql,
      TransactionContext* ctx, ReplySocket* cancel_socket, bool* cancelled_out,
      std::string* raw_error_out = nullptr,
      std::string_view* sqlstate_out = nullptr,
      std::optional<size_t>* pos_out = nullptr) const {
    if (status == Status::kQueryCanceled && cancel_socket != nullptr &&
        cancel_socket->IsCancelled()) {
      if (cancelled_out != nullptr) {
        *cancelled_out = true;
      }
      if (raw_error_out != nullptr) {
        *raw_error_out = "canceling statement due to user request";
      }
      if (sqlstate_out != nullptr) {
        *sqlstate_out = "57014";
      }
      return pgwire::ErrorResponse("canceling statement due to user request",
                                   "57014");
    }
    std::string error =
        engine.LastError().empty() ? StatusMessage(status) : engine.LastError();
    const std::string_view sqlstate = ServerSqlStateForStatus(
        status, error, "42601", engine.LastStatementType());
    std::optional<size_t> position =
        StatementErrorPosition(engine, statement, error);
    EnrichUndefinedColumnError(
        metadata_sql, ctx, statement.position > 0 ? statement.position - 1 : 0,
        sqlstate, &error, &position);
    std::string wire =
        pgwire::ErrorResponse(error, sqlstate, "ERROR", position);
    if (raw_error_out != nullptr) {
      *raw_error_out = std::move(error);
    }
    if (sqlstate_out != nullptr) {
      *sqlstate_out = sqlstate;
    }
    if (pos_out != nullptr) {
      *pos_out = position;
    }
    return wire;
  }

  static std::string BuildChunkPullErrorWire(const Status& st,
                                             const ReplySocket* cancel_socket,
                                             bool* cancelled_out = nullptr) {
    std::string msg;
    std::string_view state;
    static_cast<void>(
        CheckCancelOrPullError(st, cancel_socket, cancelled_out, &msg, &state));
    return pgwire::ErrorResponse(msg, state);
  }

  bool RunReadOnlySelectStep(
      const pgwire::SqlStatement& statement, TransactionContext& context,
      size_t prior_queued_bytes, SqlEngine* pooled_engine,
      ReplySocket* cancel_socket,
      std::unique_ptr<ActiveSelectStream>* stream_out,
      std::string* chunk_wire_out, bool* eof_out, bool* literal_only_inout,
      lsn_t* observed_dependency_inout, std::string* error_wire_out) {
    try {
      std::optional<SqlEngine> local_engine;
      SqlEngine& engine = (pooled_engine != nullptr)
                              ? *pooled_engine
                              : local_engine.emplace(*database_);
      engine.SetCapturePipelineExplain(false);
      StatusOr<QueryResult> executed =
          ExecuteServerSql(engine, context, statement.text);
      if (!executed.HasValue()) {
        *error_wire_out = BuildStatementErrorWire(
            engine, executed.GetStatus(), statement, statement.text, &context,
            cancel_socket, nullptr);
        return false;
      }
      if (literal_only_inout != nullptr) {
        *literal_only_inout =
            *literal_only_inout && engine.LastQueryIsLiteralConstant();
      }
      QueryResult result = std::move(executed.Value());
      const auto res_stmt_type = result.Statement();
      if (!res_stmt_type.has_value() ||
          *res_stmt_type != StatementType::kSelect) {
        *error_wire_out = pgwire::ErrorResponse(
            "only SELECT statements may use a read worker", "XX000");
        return false;
      }
      auto stream =
          CreateSelectStreamFromResult(statement.text, std::move(result));
      std::string chunk_wire;
      bool eof = false;
      const Status chunk_st =
          PullSelectWireChunk(stream.get(), kClientStreamChunkBytes,
                              &chunk_wire, &eof, cancel_socket);
      if (chunk_st != Status::kSuccess) {
        stream->result.reset();
        *error_wire_out = BuildChunkPullErrorWire(chunk_st, cancel_socket);
        return false;
      }
      if (prior_queued_bytes + chunk_wire.size() > kMaxQueuedOutputBytes) {
        stream->result.reset();
        *error_wire_out = pgwire::ErrorResponse(
            "result exceeds the server's queued-output limit", "53200");
        return false;
      }
      *observed_dependency_inout = std::max(
          *observed_dependency_inout, context.txn_.DurabilityDependence());
      *stream_out = std::move(stream);
      *chunk_wire_out = std::move(chunk_wire);
      *eof_out = eof;
      return true;
    } catch (...) {
      const Status failure =
          StatusFromCurrentException("read task chunk failed");
      *error_wire_out = pgwire::ErrorResponse(
          failure.GetMessage(), SqlStateForStatus(failure, "XX000"));
      return false;
    }
  }

  static std::string FinalizeReadOnlyContext(Client* abort_client,
                                             TransactionContext& context,
                                             bool ok, lsn_t* deferred_target) {
    if (context.IsFinished()) {
      return {};
    }
    if (!ok) {
      if (abort_client != nullptr) {
        AbortContext(*abort_client, context);
      } else {
        AbortContextLoggingOnly(context);
      }
      return {};
    }
    Status commit = Status::kSuccess;
    if (deferred_target != nullptr) {
      auto prepared = context.PrepareCommitForDurableReply();
      if (prepared.HasValue()) {
        *deferred_target = std::max(*deferred_target, prepared.Value());
      } else {
        commit = prepared.GetStatus();
      }
    } else {
      commit = context.PreCommit();
    }
    if (commit != Status::kSuccess) {
      if (abort_client != nullptr) {
        AbortContext(*abort_client, context);
      }
      return pgwire::ErrorResponse(
          "read transaction commit failed: " + StatusMessage(commit),
          SqlStateForStatus(commit, "40001"));
    }
    return {};
  }

  std::pair<std::string, std::unique_ptr<ActiveSelectStream>> ExecuteReadTask(
      const std::vector<pgwire::SqlStatement>& statements,
      lsn_t* reply_target = nullptr, bool* literal_constant = nullptr,
      SqlEngine* pooled_engine = nullptr,
      ReplySocket* cancel_socket = nullptr) {
    ScopedSqlCpuAffinity sql_affinity;
    if (literal_constant != nullptr) {
      *literal_constant = false;
    }
    bool literal_only = statements.size() == 1;
    std::string response;
    std::unique_ptr<TransactionContext> context =
        std::make_unique<TransactionContext>(database_->BeginReadOnlyContext());
    ScopedActiveTransaction active_txn_guard(cancel_socket, &context->txn_);
    bool ok = true;
    lsn_t observed_dependency = 0;
    for (size_t idx = 0; idx < statements.size(); ++idx) {
      if (cancel_socket != nullptr && cancel_socket->IsCancelled()) {
        response += pgwire::ErrorResponse(
            "canceling statement due to user request", "57014");
        ok = false;
        break;
      }
      std::unique_ptr<ActiveSelectStream> stream;
      std::string chunk_wire;
      bool eof = false;
      std::string step_err;
      if (!RunReadOnlySelectStep(statements[idx], *context, response.size(),
                                 pooled_engine, cancel_socket, &stream,
                                 &chunk_wire, &eof, &literal_only,
                                 &observed_dependency, &step_err)) {
        response += step_err;
        ok = false;
        break;
      }
      if (!eof) {
        if (reply_target != nullptr) {
          *reply_target = std::max(*reply_target, observed_dependency);
        } else if (observed_dependency != 0) {
          const Status durable =
              database_->WaitForCommitDurable(observed_dependency);
          if (durable != Status::kSuccess) {
            stream->result.reset();
            response += pgwire::ErrorResponse(
                "read transaction durability failed: " + StatusMessage(durable),
                SqlStateForStatus(durable, "XX000"));
            ok = false;
            break;
          }
        }
        response += chunk_wire;
        active_txn_guard.Reset();
        stream->owned_txn = std::move(context);
        stream->in_statement_block = false;
        stream->statements =
            std::make_shared<const std::vector<pgwire::SqlStatement>>(
                statements);
        stream->next_statement_idx = idx + 1;
        stream->reply_durability_target = observed_dependency;
        if (literal_constant != nullptr) {
          *literal_constant = false;
        }
        return {std::move(response), std::move(stream)};
      }
      stream->result.reset();
      response += chunk_wire;
    }
    active_txn_guard.Reset();
    lsn_t deferred_dep = 0;
    if (std::string commit_err = FinalizeReadOnlyContext(
            nullptr, *context, ok,
            reply_target != nullptr ? &deferred_dep : nullptr);
        !commit_err.empty()) {
      ok = false;
      response += commit_err;
    }
    if (reply_target != nullptr) {
      *reply_target = deferred_dep;
    }
    if (!ok && observed_dependency != 0) {
      if (reply_target != nullptr) {
        *reply_target = std::max(*reply_target, observed_dependency);
      } else {
        const Status durable =
            database_->WaitForCommitDurable(observed_dependency);
        if (durable != Status::kSuccess) {
          response = pgwire::ErrorResponse(
              "read transaction durability failed: " + StatusMessage(durable),
              SqlStateForStatus(durable, "XX000"));
        }
      }
    }
    if (literal_constant != nullptr) {
      *literal_constant = ok && literal_only && observed_dependency == 0 &&
                          ((reply_target == nullptr) || *reply_target == 0);
    }
    response += pgwire::ReadyForQuery('I');
    return {std::move(response), nullptr};
  }

  void ClearLiteralConstantReplies() {
    for (auto& entry : clients_) {
      entry.second.literal_constant_reply_bytes = 0;
      entry.second.literal_constant_replies.clear();
    }
    literal_constant_reply_bytes_ = 0;
  }

  void FileLiteralConstantReply(Client& client, const std::string& sql,
                                const std::string& response) {
    if (sql.size() + response.size() > 65536) {
      return;
    }
    if (literal_constant_reply_bytes_ + response.size() + sql.size() >
        size_t{4} * 1024 * 1024) {
      ClearLiteralConstantReplies();
    }
    if (client.literal_constant_replies.size() >= 512) {
      literal_constant_reply_bytes_ -= client.literal_constant_reply_bytes;
      client.literal_constant_replies.clear();
      client.literal_constant_reply_bytes = 0;
    }
    const auto [entry, inserted] =
        client.literal_constant_replies.emplace(sql, response);
    if (inserted) {
      const size_t bytes = entry->first.size() + entry->second.size();
      client.literal_constant_reply_bytes += bytes;
      literal_constant_reply_bytes_ += bytes;
    } else {
      const size_t old_size = entry->second.size();
      entry->second = response;
      const size_t new_size = entry->second.size();
      if (new_size >= old_size) {
        client.literal_constant_reply_bytes += new_size - old_size;
        literal_constant_reply_bytes_ += new_size - old_size;
      } else {
        client.literal_constant_reply_bytes -= old_size - new_size;
        literal_constant_reply_bytes_ -= old_size - new_size;
      }
    }
  }

  void AbortFailedActiveStream(Client& client,
                               std::unique_ptr<ActiveSelectStream> stream,
                               std::string_view message,
                               std::string_view sqlstate,
                               bool abort_implicit_on_ext) {
    const bool emit_rfq = !stream || stream->emit_ready_for_query_on_finish;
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
        AbortOpenTransaction(client);
        client.transaction_status = 'E';
      } else if (abort_implicit_on_ext && !emit_rfq &&
                 client.transaction == nullptr) {
        AbortExtendedImplicitTransaction(client);
      }
    }
    Queue(client, pgwire::ErrorResponse(message, sqlstate));
    if (emit_rfq) {
      Queue(client, pgwire::ReadyForQuery(client.transaction_status));
    } else {
      client.extended_query_failed = true;
    }
  }

  void HandlePumpStreamCompletion(Client& client, ReadCompletion& completion,
                                  bool cancelled) {
    if (completion.pump_status != Status::kSuccess) {
      const bool read_only_error =
          completion.active_stream != nullptr &&
          !completion.active_stream->in_statement_block;
      const std::string err_msg =
          completion.pump_durability_failed
              ? std::string(read_only_error
                                ? "read transaction durability failed: "
                                : "transaction durability failed: ") +
                    StatusMessage(completion.pump_status)
              : completion.pump_status.GetMessage();
      const std::string_view sqlstate =
          completion.pump_durability_failed
              ? SqlStateForStatus(completion.pump_status, "XX000")
              : ServerSqlStateForStatus(completion.pump_status, {}, "XX000");
      AbortFailedActiveStream(client, std::move(completion.active_stream),
                              err_msg, sqlstate,
                              /*abort_implicit_on_ext=*/true);
      return;
    }
    if (cancelled) {
      CancelActiveStream(client, std::move(completion.active_stream));
      return;
    }
    if (!completion.active_stream) {
      return;
    }
    const size_t queued_now = client.output.size() - client.output_offset;
    if (!completion.response.empty() &&
        queued_now + completion.response.size() > kMaxQueuedOutputBytes) {
      if (queued_now == 0) {
        AbortFailedActiveStream(
            client, std::move(completion.active_stream),
            "result exceeds the server's queued-output limit", "53200",
            /*abort_implicit_on_ext=*/true);
      } else {
        completion.active_stream->pending_wire = std::move(completion.response);
        completion.active_stream->pending_eof = completion.pump_eof;
        client.active_stream = std::move(completion.active_stream);
      }
      return;
    }
    Queue(client, completion.response);
    if (completion.pump_eof) {
      completion.active_stream->eof_sent = true;
    }
    client.active_stream = std::move(completion.active_stream);
  }

  void HandleDurabilityWaitCompletion(Client& client,
                                      ReadCompletion& completion,
                                      bool cancelled) {
    const auto mark_portal_done = [&] {
      if (completion.stream_durability_suspend_portal) {
        if (auto pit =
                client.portals.find(completion.stream_durability_portal_name);
            pit != client.portals.end()) {
          pit->second.completed = true;
        }
      }
    };
    const auto finish_rfq = [&](bool set_failed) {
      if (completion.stream_durability_emit_rfq) {
        Queue(client, pgwire::ReadyForQuery(client.transaction_status));
      } else if (set_failed) {
        client.extended_query_failed = true;
      }
    };
    if (completion.stream_durability_status != Status::kSuccess) {
      client.reply_durability_target = 0;
      AbortStream(client, completion.active_stream);
      mark_portal_done();
      if (completion.stream_durability_in_client_txn ||
          completion.stream_durability_abort_open_txn_on_fail) {
        const bool block = completion.stream_durability_in_client_txn ||
                           client.transaction_status != 'I';
        AbortOpenTransaction(client);
        client.transaction_status = block ? 'E' : 'I';
      }
      const std::string_view prefix =
          completion.stream_durability_read_only_error
              ? "read transaction durability failed: "
              : "transaction durability failed: ";
      Queue(client, pgwire::ErrorResponse(
                        std::string(prefix) +
                            StatusMessage(completion.stream_durability_status),
                        SqlStateForStatus(completion.stream_durability_status,
                                          "XX000")));
      finish_rfq(true);
      return;
    }
    if (completion.active_stream) {
      if (cancelled) {
        mark_portal_done();
        CancelActiveStream(client, std::move(completion.active_stream));
      } else if (completion.stream_durability_suspend_portal) {
        Queue(client, completion.response);
        if (auto pit =
                client.portals.find(completion.stream_durability_portal_name);
            pit != client.portals.end()) {
          pit->second.stream = std::move(completion.active_stream);
        } else {
          AbortStream(client, completion.active_stream);
        }
      } else {
        Queue(client, completion.response);
        client.active_stream = std::move(completion.active_stream);
      }
      return;
    }
    client.reply_durability_target = 0;
    if (cancelled && !completion.committed) {
      if (completion.stream_durability_in_client_txn || client.transaction) {
        AbortOpenTransaction(client);
        client.transaction_status = 'E';
      }
      Queue(client, pgwire::ErrorResponse(
                        "canceling statement due to user request", "57014"));
      finish_rfq(true);
      return;
    }
    if (!completion.response.empty()) {
      Queue(client, completion.response);
    }
    finish_rfq(completion.stream_durability_prior_failed);
  }

  static void ApplyWorkerCompletionToClient(Client& client,
                                            ReadCompletion& completion) {
    if (completion.plan_cache) {
      client.plan_cache = std::move(completion.plan_cache);
    }
    if (completion.session) {
      Client& src = *completion.session;
      const bool had_txn =
          client.transaction != nullptr || client.transaction_status == 'T';
      if (src.plan_cache) {
        client.plan_cache = std::move(src.plan_cache);
      }
      client.transaction = std::move(src.transaction);
      client.transaction_status = src.transaction_status;
      client.session_default_read_only = src.session_default_read_only;
      client.transaction_read_only = src.transaction_read_only;
      client.transaction_has_snapshot = src.transaction_has_snapshot;
      if (completion.kind == TaskKind::kExtendedBatch) {
        client.prepared_statements = std::move(src.prepared_statements);
        client.portals = std::move(src.portals);
        client.extended_implicit_txn = std::move(src.extended_implicit_txn);
        client.extended_implicit_has_ddl =
            std::exchange(src.extended_implicit_has_ddl, false);
        client.extended_query_failed = src.extended_query_failed;
        client.reply_durability_target =
            std::exchange(src.reply_durability_target, 0);
      } else if (had_txn && !client.transaction) {
        CloseTransactionPortals(client);
      }
      client.open_block_has_ddl = std::exchange(src.open_block_has_ddl, false);
      client.session_has_temp_objects |= src.session_has_temp_objects;
      client.output_overflow |= src.output_overflow;
      client.fatal_error_queued |= src.fatal_error_queued;
      client.close_after_write |= src.close_after_write;
      if (!completion.active_stream && src.active_stream) {
        completion.active_stream = std::move(src.active_stream);
      }
      src.external_queued_output_bytes = 0;
      client.worker_shell = std::move(completion.session);
    }
    if (!completion.unconsumed_input.empty()) {
      client.input.insert(0, completion.unconsumed_input);
    }
    if (completion.stream_durability_client_txn) {
      client.transaction = std::move(completion.stream_durability_client_txn);
    }
    if (!completion.pump_portals.empty()) {
      client.portals = std::move(completion.pump_portals);
    }
    if (completion.pump_client_txn) {
      client.transaction = std::move(completion.pump_client_txn);
    }
    if (completion.pump_extended_implicit_txn) {
      client.extended_implicit_txn =
          std::move(completion.pump_extended_implicit_txn);
    }
    client.read_query_in_flight = false;
    client.committed_in_flight = false;
    if (client.reply_socket) {
      client.reply_socket->cancel_in_flight.store(false,
                                                  std::memory_order_release);
    }
  }

  void ProcessReadCompletions() {
    std::deque<ReadCompletion> completions;
    {
      std::scoped_lock lock(read_completion_mutex_);
      completions.swap(read_completions_);
    }
    for (ReadCompletion& completion : completions) {
      if (metrics_enabled_) {
        completion_ns_.fetch_add(
            static_cast<uint64_t>(
                std::chrono::duration_cast<std::chrono::nanoseconds>(
                    std::chrono::steady_clock::now() - completion.ready_at)
                    .count()),
            std::memory_order_relaxed);
      }
      const auto found = clients_.find(completion.client_fd);
      if (found == clients_.end() || found->second.id != completion.client_id ||
          completion.reply_send_failed) {
        RetireOrphanedCompletion(completion, /*decr_pending=*/true);
        if (completion.reply_send_failed && found != clients_.end() &&
            found->second.id == completion.client_id) {
          CloseClient(completion.client_fd);
        }
        continue;
      }
      if (completion.quiescent_published) {
        quiescent_published_tasks_.fetch_sub(1, std::memory_order_acq_rel);
        completion.quiescent_published = false;
      }
      pending_worker_tasks_.fetch_sub(1, std::memory_order_acq_rel);
      Client& client = found->second;
      if (!completion.literal_constant_sql.empty() &&
          !completion.active_stream && !client.session_has_temp_objects &&
          client.reply_durability_target == 0 &&
          (!completion.session ||
           completion.session->reply_durability_target == 0)) {
        FileLiteralConstantReply(client, completion.literal_constant_sql,
                                 completion.response);
      }
      ApplyWorkerCompletionToClient(client, completion);
      const bool cancelled = std::exchange(client.cancel_requested, false);
      if (completion.kind == TaskKind::kPumpStream) {
        HandlePumpStreamCompletion(client, completion, cancelled);
      } else if (completion.stream_durability_wait) {
        HandleDurabilityWaitCompletion(client, completion, cancelled);
      } else if (completion.active_stream) {
        if (cancelled) {
          CancelActiveStream(client, std::move(completion.active_stream));
        } else {
          Queue(client, completion.response);
          client.active_stream = std::move(completion.active_stream);
        }
      } else if (cancelled && !completion.committed &&
                 !completion.partial_direct_sent &&
                 !completion.worker_cancelled && !completion.response.empty()) {
        if (client.transaction) {
          AbortOpenTransaction(client);
          client.transaction_status = 'E';
        } else if (completion.kind == TaskKind::kExtendedBatch) {
          AbortExtendedImplicitTransaction(client);
        }
        Queue(client, pgwire::ErrorResponse(
                          "canceling statement due to user request", "57014"));
        if (completion.kind == TaskKind::kExtendedBatch &&
            !completion.extended_ended_with_sync) {
          client.extended_query_failed = true;
        } else {
          if (completion.kind == TaskKind::kExtendedBatch) {
            client.extended_query_failed = false;
          }
          Queue(client, pgwire::ReadyForQuery(client.transaction_status));
        }
      } else {
        Queue(client, completion.response);
      }
      const auto overflow_close = [&] {
        if (!client.output_overflow) {
          return false;
        }
        SendBestEffortFatalToClient(client, "output buffer overflow", "53200");
        CloseClient(completion.client_fd);
        return true;
      };
      if (overflow_close()) {
        continue;
      }
      ProcessInput(client);
      if (overflow_close()) {
        continue;
      }
      if (client.peer_eof_seen && !client.read_query_in_flight &&
          !client.active_stream) {
        client.close_after_write = true;
      }
      if (!WriteClient(completion.client_fd)) {
        CloseClient(completion.client_fd);
      }
    }
  }

  // Tear down connection on rollback failure to keep state trustworthy (P1908).
  static void AbortContext(Client& client, TransactionContext& txn) {
    if (txn.IsFinished()) {
      return;
    }
    const Status status = txn.Abort();
    if (status != Status::kSuccess) {
      LOG(WARN) << "transaction rollback failed: " << StatusMessage(status)
                << "; terminating session";
      if (!client.fatal_error_queued) {
        Queue(client, pgwire::ErrorResponse("transaction rollback failed: " +
                                                StatusMessage(status),
                                            "XX000", "FATAL"));
        client.fatal_error_queued = true;
      }
      client.close_after_write = true;
    }
  }

  static void AbortAndRelease(Client& client,
                              std::unique_ptr<TransactionContext>& txn) {
    if (txn) {
      AbortContext(client, *txn);
      txn.reset();
    }
  }

  static void AbortContextLoggingOnly(TransactionContext& txn) {
    if (txn.IsFinished()) {
      return;
    }
    if (const Status status = txn.Abort(); status != Status::kSuccess) {
      LOG(WARN) << "transaction rollback failed: " << StatusMessage(status)
                << " during worker teardown";
    }
  }

  static void AbortAndResetLoggingOnly(
      std::unique_ptr<TransactionContext>& txn) {
    if (txn) {
      AbortContextLoggingOnly(*txn);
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

  static void CloseTransactionPortals(Client& client) {
    std::erase_if(client.portals, [](auto& entry) {
      auto& portal = entry.second;
      if (portal.stream == nullptr || portal.stream->owned_txn == nullptr) {
        portal.stream.reset();
        return true;
      }
      return false;
    });
  }

  void FailStatement(Client& client,
                     std::unique_ptr<TransactionContext>& automatic,
                     std::unique_ptr<TransactionContext>& implicit,
                     const std::string& message, std::string_view sqlstate,
                     std::optional<size_t> position = std::nullopt) {
    AbortAndRelease(client, automatic);
    AbortAndRelease(client, implicit);
    if (client.transaction) {
      CloseTransactionPortals(client);
      AbortContext(client, *client.transaction);
      client.transaction.reset();
      client.transaction_read_only = false;
      client.transaction_has_snapshot = false;
      EndOpenBlockDdl(client);
      client.transaction_status = 'E';
    }
    Queue(client, pgwire::ErrorResponse(message, sqlstate, "ERROR", position));
  }

  void AbortOpenTransaction(Client& client) {
    CloseTransactionPortals(client);
    AbortAndRelease(client, client.transaction);
    client.transaction_read_only = false;
    client.transaction_has_snapshot = false;
    EndOpenBlockDdl(client);
    AbortExtendedImplicitTransaction(client);
  }

  void AbortTransactionForProtocolViolation(Client& client) {
    if (client.transaction_status == 'T') {
      EndOpenBlockDdl(client);
      AbortOpenTransaction(client);
      client.transaction_status = 'E';
    }
  }

  void CloseClient(platform::SocketFd fd) {
    const auto found = clients_.find(fd);
    if (found == clients_.end()) {
      return;
    }
    Client& client = found->second;
    EndOpenBlockDdl(client);
    EndExtendedImplicitDdl(client);
    CleanupActiveStream(client);
    CloseImplicitPortals(client);
    if (client.read_query_in_flight) {
      client.cancel_requested = true;
      if (client.reply_socket) {
        client.reply_socket->Cancel();
      }
    }
    if ((client.transaction || client.extended_implicit_txn) &&
        !read_workers_.empty() && !client.session_has_temp_objects) {
      CloseTransactionPortals(client);
      CloseImplicitPortals(client);
      auto session = std::make_unique<Client>(fd, client.id, 0, false);
      session->transaction = std::move(client.transaction);
      session->extended_implicit_txn = std::move(client.extended_implicit_txn);
      ScheduleSessionCleanup(std::move(session));
    } else if (!client.read_query_in_flight) {
      AbortOpenTransaction(client);
    }
    {
      ScopedUdfSessionScope udf_scope(client.id);
      if (database_ != nullptr) {
        std::vector<std::string> temp_tables =
            CollectAndClearSessionTempTables(database_->CatalogInstanceId());
        if (!temp_tables.empty()) {
          try {
            TransactionContext cleanup_ctx = database_->BeginContext();
            bool progress = true;
            while (!temp_tables.empty() && progress) {
              progress = false;
              std::vector<std::string> remaining;
              for (const std::string& phys_name : temp_tables) {
                const Status st = database_->DropTable(cleanup_ctx, phys_name);
                if (st == Status::kSuccess || st == Status::kNotExists) {
                  progress = true;
                } else if (st == Status::kConflicts) {
                  remaining.push_back(phys_name);
                } else {
                  LOG(WARN) << "failed to drop session temp table " << phys_name
                            << ": " << StatusMessage(st);
                }
              }
              temp_tables = std::move(remaining);
            }
            if (const Status commit_st = cleanup_ctx.PreCommit();
                commit_st != Status::kSuccess) {
              LOG(WARN) << "failed to commit session temp table cleanup: "
                        << StatusMessage(commit_st);
            }
          } catch (...) {
            LOG(WARN) << "session temp table cleanup failed: "
                      << StatusFromCurrentException("unknown").GetMessage();
          }
        }
      }
      PurgeUdfSessionDefinitions(client.id);
      ClearSessionRegistries();
    }
    if (!poller_.Remove(fd)) {
      LOG(WARN) << ErrnoMessage("poller.Remove on client close");
    }
    secret_to_fd_.erase(client.secret);
#ifdef TINYLAMB_HAS_OPENSSL
    client.ssl.reset();
#endif
    if (client.reply_socket) {
      client.reply_socket->Close();
    } else if (platform::IsValidSocketFd(fd)) {
      platform::CloseSocket(fd);
    }
    literal_constant_reply_bytes_ -= std::min(
        literal_constant_reply_bytes_, client.literal_constant_reply_bytes);
    client.literal_constant_reply_bytes = 0;
    client.literal_constant_replies.clear();
    clients_.erase(found);
  }

  // Members are grouped by lifetime/ownership role; exact padding depends on
  // the platform allocator and is not part of this API's contract.
  std::string database_path_;
  std::unique_ptr<Database> database_;
  uint64_t next_client_id_{1};
  std::thread durability_worker_;
  // Request-path counters are updated by every read worker on every task;
  // they sit on dedicated cache lines so one worker's fetch_add does not
  // invalidate the line another worker is hammering.
  alignas(64) std::atomic<uint64_t> durability_commands_{0};
  alignas(64) std::atomic<uint64_t> durability_wait_ns_{0};
  alignas(64) std::atomic<uint64_t> durability_batches_{0};
  std::chrono::steady_clock::time_point last_metrics_{};
  std::chrono::steady_clock::time_point last_idle_sweep_{};
  std::chrono::steady_clock::time_point last_fd_pressure_warn_{};
  uint64_t fd_pressure_sheds_since_warn_{0};
  // Event-loop-owned per-peer-IP password authentication throttling state.
  std::unordered_map<std::string, AuthThrottleState> auth_throttle_by_peer_;
  alignas(64) std::atomic<uint64_t> queue_ns_{0};
  alignas(64) std::atomic<uint64_t> execution_ns_{0};
  alignas(64) std::atomic<uint64_t> executed_tasks_{0};
  alignas(64) std::atomic<uint64_t> completion_ns_{0};
  size_t read_worker_count_{1};
  alignas(64) std::atomic<size_t> active_read_queries_{0};
  alignas(64) std::atomic<size_t> pending_worker_tasks_{0};
  alignas(64) std::atomic<size_t> quiescent_published_tasks_{0};
  // Number of sessions with an open block that has executed a catalog DDL
  // statement. While nonzero, other sessions' catalog reads/writes must be
  // refused (55006): an uncommitted DDL change is visible in the physical
  // catalog image, and its rollback would erase other sessions' commits.
  alignas(64) std::atomic<size_t> open_block_ddl_sessions_{0};
  // Includes completions already swapped into the event loop's local batch,
  // until their pending count is retired. These cannot join a future sync.
  alignas(64) std::atomic<size_t> potential_commit_tasks_{0};
  alignas(64) std::atomic<size_t> peak_concurrent_reads_{0};
  size_t literal_constant_reply_bytes_{0};
  alignas(64) std::atomic<uint64_t> cached_literal_reply_count_{0};
  alignas(64) std::atomic<uint64_t> direct_reply_count_{0};
  size_t server_tx_floor_bytes_{0};
  std::vector<std::thread> read_workers_;
  std::string startup_error_;
  // Server-side latch discipline (all leaf locks relative to
  // docs/lock_order.md -- no storage/txn latch is ever held under them):
  // every acquisition of durability_mutex_, read_completion_mutex_,
  // ReplySocket::mutex, and per-worker ReadWorkerSlot::mutex is in its own
  // scope with no nested lock edges (work-stealing uses try_to_lock after
  // releasing the worker's own slot mutex).
  struct alignas(64) ReadWorkerSlot {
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
  std::unordered_map<uint32_t, platform::SocketFd> secret_to_fd_;
#ifdef TINYLAMB_HAS_OPENSSL
  std::unique_ptr<SSL_CTX, SslCtxDeleter> ssl_ctx_;
#endif
  std::deque<ReadCompletion> durability_tasks_;
  PostgresServerOptions options_;
  std::deque<ReadCompletion> read_completions_;
  std::vector<std::unique_ptr<ReadWorkerSlot>> read_worker_slots_;
  int io_cpu_{-1};
  platform::SocketFd listener_fd_{platform::kInvalidSocketFd};
  // Registration is logically const for the event loop's bookkeeping.
  mutable platform::EventPoller poller_;
  int reserve_fd_{-1};
  bool waker_registered_{false};
  platform::Waker waker_;
  uint16_t bound_port_{0};
  std::atomic<bool> deferred_commits_enabled_{false};
  bool durability_stopping_{false};
  bool metrics_enabled_{false};
  // Set when AcceptClients shed the listener from epoll after losing the
  // EMFILE reserve descriptor; cleared once the reserve is restored.
  [[maybe_unused]] bool listener_shed_due_to_fd_pressure_{false};
  std::atomic<bool> stopping_{false};
};

PostgresServer::PostgresServer(const std::string& database_path,
                               PostgresServerOptions options)
    : impl_(std::make_unique<Impl>(database_path, std::move(options))) {}

PostgresServer::~PostgresServer() = default;

bool PostgresServer::RegistersTempObject(std::string_view sql) {
  std::array<std::string_view, 8> words;
  size_t count = 0;
  while (count < words.size()) {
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
    words[count++] = sql.substr(0, end);
    sql.remove_prefix(end);
  }
  if (count == 0 || !IdentifierEquals(words[0], "CREATE")) {
    return false;
  }
  size_t index = 1;
  if (index < count && IdentifierEquals(words[index], "OR")) {
    ++index;
    if (index >= count || !IdentifierEquals(words[index], "REPLACE")) {
      return false;
    }
    ++index;
  }
  bool saw_temp = false;
  while (index < count) {
    const bool is_temp = IdentifierEquals(words[index], "TEMP") ||
                         IdentifierEquals(words[index], "TEMPORARY");
    if (!is_temp && !IdentifierEquals(words[index], "PUBLIC") &&
        !IdentifierEquals(words[index], "PRIVATE")) {
      break;
    }
    saw_temp = saw_temp || is_temp;
    ++index;
  }
  if (index < count && IdentifierEquals(words[index], "AGGREGATE")) {
    ++index;
  }
  if (index >= count) {
    return false;
  }
  static constexpr auto kTempObjectKinds = std::to_array<std::string_view>(
      {"VIEW", "FUNCTION", "CONSTANT", "PROCEDURE", "TRIGGER", "TYPE"});
  if (std::ranges::any_of(kTempObjectKinds, [&](std::string_view k) {
        return IdentifierEquals(words[index], k);
      })) {
    return true;
  }
  return IdentifierEquals(words[index], "TABLE") &&
         (saw_temp || (index + 1 < count &&
                       IdentifierEquals(words[index + 1], "FUNCTION")));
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
