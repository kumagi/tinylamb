/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "database.hpp"

#include <algorithm>
#include <array>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <filesystem>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <ostream>
#include <queue>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <thread>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>
#ifndef _WIN32
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

#include "common/platform/process.hpp"

#ifdef __GLIBC__
#include <malloc.h>
#endif

#include "common/constants.hpp"
#include "common/crc32c.hpp"
#include "common/decoder.hpp"
#include "common/encoder.hpp"
#include "common/parallel_work.hpp"
#include "common/query_grant.hpp"
#include "common/query_parallelism.hpp"
#include "common/serdes.hpp"
#include "common/spill/spill_store.hpp"
#include "common/statement_deadline.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "database/database_files.hpp"
#include "database/page_storage.hpp"
#include "index/lsm_index.hpp"
#include "page/page.hpp"
#include "page/page_manager.hpp"
#include "page/page_ref.hpp"
#include "page/page_type.hpp"
#include "table/parachute.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "table/tlcs_file.hpp"
#include "table/tlcs_import.hpp"
#include "transaction/transaction.hpp"
#include "type/column.hpp"
#include "type/function.hpp"
#include "type/schema.hpp"
#include "type/vector.hpp"

namespace tinylamb {

constexpr page_id_t kDefaultTableRoot = 1;
constexpr page_id_t kDefaultStatisticsRoot = 2;
constexpr page_id_t kDefaultFunctionRoot = 3;

namespace {

Status Err(StatusCode code, std::string msg) {
  return StatusError(code, std::move(msg));
}

void RemoveSilent(const std::string& path) {
  std::error_code ec;
  std::filesystem::remove(path, ec);
}

std::string CeFeedbackPathForDb(const std::string& db_name) {
  return db_name.empty() ? std::string() : (db_name + ".cefb");
}

StatusOr<bool> PathExistsOrIoErr(const std::string& path,
                                 std::string_view label) {
  std::error_code ec;
  const bool exists = std::filesystem::exists(path, ec);
  if (ec) {
    return Err(StatusCode::kIOError, "failed to stat " + std::string(label) +
                                         " " + path + ": " + ec.message());
  }
  return exists;
}

bool AutoTlcsEnabled() noexcept {
  const char* env = ::tinylamb::platform::GetEnv("TINYLAMB_AUTO_TLCS");
  return env == nullptr || *env == '\0' ||
         ::tinylamb::platform::EnvTruthy("TINYLAMB_AUTO_TLCS");
}

#ifdef __GLIBC__
// Keep large transient row-store allocations in the brk heap (like PostgreSQL).
struct MallocTuning {
  MallocTuning() {
    mallopt(M_MMAP_THRESHOLD, 512 << 20);  // NOLINT(concurrency-mt-unsafe)
    mallopt(M_TRIM_THRESHOLD, 512 << 20);  // NOLINT(concurrency-mt-unsafe)
  }
};
const MallocTuning g_malloc_tuning;  // NOLINT(cert-err58-cpp)
#endif

template <typename Cache>
void EraseCaseVariants(Cache& cache, std::string_view name) {
  std::erase_if(cache, [&](const auto& entry) {
    return IdentifierEquals(entry.first, name);
  });
}

template <typename Fn>
struct ScopeExit {
  Fn fn;
  bool active{true};
  explicit ScopeExit(Fn f) : fn(std::move(f)) {}
  ScopeExit(const ScopeExit&) = delete;
  ScopeExit& operator=(const ScopeExit&) = delete;
  ScopeExit(ScopeExit&&) = delete;
  ScopeExit& operator=(ScopeExit&&) = delete;
  ~ScopeExit() {
    if (active) {
      fn();
    }
  }
  void Dismiss() noexcept { active = false; }
};

enum class ViewSqlTokKind : uint8_t {
  kWord,
  kQuotedIdent,
  kPunct,
  kLiteral,
  kOp
};

struct ViewSqlTok {
  ViewSqlTokKind kind;
  std::string text;
};

bool IsIdentTok(const ViewSqlTok& tok) {
  return tok.kind == ViewSqlTokKind::kWord ||
         tok.kind == ViewSqlTokKind::kQuotedIdent;
}

bool IsWord(const ViewSqlTok& tok, std::string_view kw) {
  return tok.kind == ViewSqlTokKind::kWord && IdentifierEquals(tok.text, kw);
}

bool IsPunct(const ViewSqlTok& tok, std::string_view p) {
  return tok.kind == ViewSqlTokKind::kPunct && tok.text == p;
}

bool WordIn(std::string_view word, std::string_view csv) {
  for (size_t pos = 0; pos < csv.size();) {
    const size_t comma = csv.find(',', pos);
    const std::string_view kw = comma == std::string_view::npos
                                    ? csv.substr(pos)
                                    : csv.substr(pos, comma - pos);
    if (IdentifierEquals(word, kw)) {
      return true;
    }
    if (comma == std::string_view::npos) {
      break;
    }
    pos = comma + 1;
  }
  return false;
}

bool IsSelectListTerminator(std::string_view w) {
  return WordIn(w,
                "FROM,WHERE,GROUP,HAVING,ORDER,LIMIT,OFFSET,UNION,INTERSECT,"
                "EXCEPT,WINDOW,QUALIFY,VALUES,SET");
}

bool IsFromClauseTerminator(std::string_view w) {
  return WordIn(w,
                "WHERE,GROUP,HAVING,ORDER,LIMIT,OFFSET,UNION,INTERSECT,"
                "EXCEPT,WINDOW,QUALIFY,SELECT,VALUES,SET,ON,USING");
}

bool IsTableAliasStopWord(std::string_view w) {
  return IsFromClauseTerminator(w) ||
         WordIn(w, "JOIN,INNER,LEFT,RIGHT,FULL,OUTER,CROSS,NATURAL");
}

bool IsBareAliasDisallowedKeyword(std::string_view w) {
  return WordIn(w,
                "NULL,TRUE,FALSE,UNKNOWN,END,DISTINCT,ALL,AS,ASC,DESC,NULLS,"
                "FIRST,LAST,AND,OR,NOT,IS,IN,BETWEEN,LIKE,ILIKE,RLIKE,REGEXP,"
                "CASE,WHEN,THEN,ELSE,OVER,COLLATE,ESCAPE,DIV,MOD,XOR");
}

bool IsNonExprEndKeyword(std::string_view w) {
  return WordIn(w,
                "SELECT,DISTINCT,ALL,AS,AND,OR,NOT,XOR,IS,IN,LIKE,ILIKE,RLIKE,"
                "REGEXP,SIMILAR,TO,BETWEEN,DIV,MOD,ESCAPE,COLLATE,OVER,AT,ZONE,"
                "SOUNDS,GLOB,MATCH,OF,FROM,CASE,WHEN,THEN,ELSE,DATE,TIME,"
                "TIMESTAMP,DATETIME,INTERVAL,JSON,NUMERIC,BIGNUMERIC,STRUCT,"
                "ARRAY,EXISTS,CAST,SAFE_CAST,EXTRACT,UNNEST,NEW,BY,PARTITION,"
                "ORDER,ROWS,RANGE,GROUPS,PRECEDING,FOLLOWING,FILTER,WITHIN,"
                "RESPECT,IGNORE,NULLS,EXCEPT,REPLACE");
}

std::vector<ViewSqlTok> TokenizeViewSql(std::string_view sql) {
  std::vector<ViewSqlTok> toks;
  const size_t n = sql.size();
  const auto uchar = [](char ch) { return static_cast<unsigned char>(ch); };
  const auto is_triple = [&](size_t pos, char q) {
    return pos + 2 < n && sql[pos + 1] == q && sql[pos + 2] == q;
  };
  for (size_t i = 0; i < n;) {
    const char c = sql[i];
    if (std::isspace(uchar(c)) != 0) {
      ++i;
      continue;
    }
    bool raw_str = false;
    bool str_start = (c == '\'' || (c == '"' && is_triple(i, '"')));
    if (!str_start && (c == 'r' || c == 'R' || c == 'b' || c == 'B')) {
      size_t p = i;
      bool seen_r = false;
      bool seen_b = false;
      for (; p < n && p - i < 2; ++p) {
        const char ch = static_cast<char>(std::tolower(uchar(sql[p])));
        if (ch == 'r' && !seen_r) {
          seen_r = true;
        } else if (ch == 'b' && !seen_b) {
          seen_b = true;
        } else {
          break;
        }
      }
      if (p < n && (sql[p] == '\'' || sql[p] == '"')) {
        i = p;
        raw_str = seen_r;
        str_start = true;
      }
    }
    if (str_start) {
      const char q = sql[i];
      const bool triple = is_triple(i, q);
      for (i += triple ? 3 : 1; i < n;) {
        if (!raw_str && sql[i] == '\\' && i + 1 < n) {
          i += 2;
        } else if (sql[i] != q) {
          ++i;
        } else if (triple) {
          size_t run = 0;
          while (i + run < n && sql[i + run] == q) {
            ++run;
          }
          if (run >= 3) {
            i += (run <= 5) ? run : 3;
            break;
          }
          i += run;
        } else {
          ++i;
          if (!raw_str && i < n && sql[i] == q) {
            ++i;
          } else {
            break;
          }
        }
      }
      toks.push_back({ViewSqlTokKind::kLiteral, {}});
    } else if (c == '"' || c == '`') {
      ++i;
      std::string ident;
      while (i < n) {
        if (sql[i] != c) {
          ident.push_back(sql[i++]);
        } else {
          ++i;
          if (i < n && sql[i] == c) {
            ident.push_back(c);
            ++i;
          } else {
            break;
          }
        }
      }
      toks.push_back({ViewSqlTokKind::kQuotedIdent, std::move(ident)});
    } else if ((c == '-' && i + 1 < n && sql[i + 1] == '-') || c == '#') {
      for (i += (c == '#') ? 1 : 2; i < n && sql[i] != '\n'; ++i) {
      }
    } else if (c == '/' && i + 1 < n && sql[i + 1] == '*') {
      i += 2;
      for (size_t depth = 1; i < n && depth > 0;) {
        if (i + 1 < n && sql[i] == '/' && sql[i + 1] == '*') {
          ++depth;
          i += 2;
        } else if (i + 1 < n && sql[i] == '*' && sql[i + 1] == '/') {
          --depth;
          i += 2;
        } else {
          ++i;
        }
      }
    } else if (std::isdigit(uchar(c)) != 0) {
      auto skip_digits = [&] {
        while (i < n && std::isdigit(uchar(sql[i])) != 0) {
          ++i;
        }
      };
      if (c == '0' && i + 1 < n && (sql[i + 1] == 'x' || sql[i + 1] == 'X')) {
        for (i += 2; i < n && std::isxdigit(uchar(sql[i])) != 0; ++i) {
        }
      } else {
        skip_digits();
        if (i + 1 < n && sql[i] == '.' &&
            std::isdigit(uchar(sql[i + 1])) != 0) {
          ++i;
          skip_digits();
        }
        if (i < n && (sql[i] == 'e' || sql[i] == 'E')) {
          const size_t exp =
              i + 1 +
              ((i + 1 < n && (sql[i + 1] == '+' || sql[i + 1] == '-')) ? 1 : 0);
          if (exp < n && std::isdigit(uchar(sql[exp])) != 0) {
            i = exp;
            skip_digits();
          }
        }
      }
      toks.push_back({ViewSqlTokKind::kLiteral, {}});
    } else if (std::isalpha(uchar(c)) != 0 || c == '_') {
      const size_t start = i;
      while (i < n && (std::isalnum(uchar(sql[i])) != 0 || sql[i] == '_')) {
        ++i;
      }
      toks.push_back(
          {ViewSqlTokKind::kWord, std::string(sql.substr(start, i - start))});
    } else {
      const auto kind =
          std::string_view(",.();[]").find(c) != std::string_view::npos
              ? ViewSqlTokKind::kPunct
              : ViewSqlTokKind::kOp;
      toks.push_back({kind, std::string(1, c)});
      ++i;
    }
  }
  return toks;
}

struct ViewCteEntry {
  std::string name;
  bool references_table{false};
  bool forwards_wildcard{false};
};

struct ViewQueryBlock {
  size_t parent{0};
  bool has_target{false};
  bool has_wildcard{false};
  std::vector<std::string> target_aliases;
};

enum class ViewCteState : uint8_t {
  kNone,
  kExpectName,
  kWaitAs,
  kWaitBody,
  kAfterBody
};

struct ViewParenFrame {
  bool in_from{false};
  bool in_select_list{false};
  bool is_from_subquery{false};
  bool is_lateral{false};
  bool matched_table{false};
  bool forwards_wildcard{false};
  size_t block_id{0};
  size_t parent_block_id{0};
  bool with_recursive{false};
  ViewCteState cte_state{ViewCteState::kNone};
  std::string pending_cte_name;
  bool is_cte_body{false};
  bool is_cte_col_list{false};
  std::vector<ViewCteEntry> ctes;
};

bool FindViewTableReferences(const std::vector<ViewSqlTok>& toks,
                             std::string_view table_name,
                             std::vector<bool>* is_table_pos,
                             std::vector<ViewQueryBlock>* blocks_out,
                             std::vector<size_t>* token_block_out) {
  is_table_pos->assign(toks.size(), false);
  std::vector<ViewQueryBlock> local_blocks;
  std::vector<size_t> local_token_block;
  auto& blocks = blocks_out != nullptr ? *blocks_out : local_blocks;
  auto& token_block =
      token_block_out != nullptr ? *token_block_out : local_token_block;
  blocks.assign(1, ViewQueryBlock{});
  token_block.assign(toks.size(), 0);

  bool matched = false;
  std::vector<ViewParenFrame> frames(1);
  bool expect_table = false;
  bool saw_lateral = false;
  const auto clear_expect = [&] {
    expect_table = false;
    saw_lateral = false;
  };
  const auto finalize_block = [&](ViewParenFrame& frame) {
    if (frame.block_id != 0 && blocks[frame.block_id].has_target &&
        blocks[frame.block_id].has_wildcard) {
      frame.forwards_wildcard = true;
    }
  };
  const auto find_cte = [&](std::string_view name) -> const ViewCteEntry* {
    for (size_t d = frames.size(); d-- > 0;) {
      for (const ViewCteEntry& entry : frames[d].ctes) {
        if (IdentifierEquals(entry.name, name)) {
          return &entry;
        }
      }
    }
    return nullptr;
  };
  const auto collect_alias = [&](size_t after_idx, bool record_alias,
                                 size_t target_block) {
    size_t alias_idx = 0;
    if (after_idx + 2 < toks.size() && IsWord(toks[after_idx + 1], "AS") &&
        IsIdentTok(toks[after_idx + 2])) {
      alias_idx = after_idx + 2;
    } else if (after_idx + 1 < toks.size() &&
               (toks[after_idx + 1].kind == ViewSqlTokKind::kQuotedIdent ||
                (toks[after_idx + 1].kind == ViewSqlTokKind::kWord &&
                 !IsTableAliasStopWord(toks[after_idx + 1].text)))) {
      alias_idx = after_idx + 1;
    } else {
      return;
    }
    if (record_alias && target_block != 0) {
      blocks[target_block].target_aliases.push_back(toks[alias_idx].text);
    }
    (*is_table_pos)[alias_idx] = true;
  };

  for (size_t i = 0; i < toks.size(); ++i) {
    const ViewSqlTok& tok = toks[i];
    token_block[i] = frames.back().block_id;
    if (tok.kind == ViewSqlTokKind::kPunct) {
      if (tok.text == "(") {
        ViewParenFrame& parent = frames.back();
        ViewParenFrame child;
        child.block_id = parent.block_id;
        child.parent_block_id = parent.block_id;
        if (parent.cte_state == ViewCteState::kWaitBody) {
          parent.cte_state = ViewCteState::kNone;
          child.is_cte_body = true;
          if (parent.with_recursive && !parent.pending_cte_name.empty()) {
            parent.ctes.push_back({parent.pending_cte_name, false, false});
          }
        } else if (parent.cte_state == ViewCteState::kWaitAs) {
          child.is_cte_col_list = true;
        } else if (expect_table) {
          child.is_from_subquery = true;
          child.is_lateral = saw_lateral;
        }
        clear_expect();
        frames.push_back(std::move(child));
      } else if (tok.text == ")") {
        clear_expect();
        if (frames.size() > 1) {
          ViewParenFrame closed = std::move(frames.back());
          frames.pop_back();
          finalize_block(closed);
          ViewParenFrame& parent = frames.back();
          if (closed.is_cte_body) {
            if (!parent.pending_cte_name.empty()) {
              if (parent.with_recursive && !parent.ctes.empty() &&
                  IdentifierEquals(parent.ctes.back().name,
                                   parent.pending_cte_name)) {
                parent.ctes.back().references_table = closed.matched_table;
                parent.ctes.back().forwards_wildcard = closed.forwards_wildcard;
              } else {
                parent.ctes.push_back({parent.pending_cte_name,
                                       closed.matched_table,
                                       closed.forwards_wildcard});
              }
              parent.pending_cte_name.clear();
            }
            parent.cte_state = ViewCteState::kAfterBody;
          } else if (!closed.is_cte_col_list) {
            parent.matched_table |= closed.matched_table;
            if (closed.is_from_subquery) {
              if (closed.forwards_wildcard && parent.block_id != 0) {
                blocks[parent.block_id].has_target = true;
              }
              collect_alias(i, closed.forwards_wildcard, parent.block_id);
            }
          }
        }
      } else if (tok.text == ",") {
        if (frames.back().cte_state == ViewCteState::kAfterBody) {
          frames.back().cte_state = ViewCteState::kExpectName;
        } else if (frames.back().in_from) {
          expect_table = true;
          saw_lateral = false;
        }
      } else if (tok.text == ";") {
        finalize_block(frames.back());
        frames.back() = ViewParenFrame{};
        clear_expect();
      }
      continue;
    }
    if (tok.kind == ViewSqlTokKind::kLiteral ||
        tok.kind == ViewSqlTokKind::kOp) {
      if (tok.kind == ViewSqlTokKind::kOp && tok.text == "*" &&
          frames.back().in_select_list && frames.back().block_id != 0 &&
          i > 0) {
        const auto& prev = toks[i - 1];
        if (IsPunct(prev, ",") || IsPunct(prev, ".") ||
            (prev.kind == ViewSqlTokKind::kWord &&
             WordIn(prev.text, "SELECT,DISTINCT,ALL"))) {
          blocks[frames.back().block_id].has_wildcard = true;
        }
      }
      clear_expect();
      continue;
    }

    ViewParenFrame& cur = frames.back();
    if (cur.is_cte_col_list) {
      (*is_table_pos)[i] = true;
      continue;
    }
    if (cur.cte_state == ViewCteState::kAfterBody) {
      cur.cte_state = ViewCteState::kNone;
      cur.with_recursive = false;
    }
    if (cur.cte_state == ViewCteState::kExpectName) {
      if (IsWord(tok, "RECURSIVE")) {
        cur.with_recursive = true;
      } else {
        cur.pending_cte_name = tok.text;
        (*is_table_pos)[i] = true;
        cur.cte_state = ViewCteState::kWaitAs;
      }
      continue;
    }
    if (cur.cte_state == ViewCteState::kWaitAs) {
      cur.cte_state =
          IsWord(tok, "AS") ? ViewCteState::kWaitBody : ViewCteState::kNone;
      if (cur.cte_state == ViewCteState::kWaitBody) {
        continue;
      }
    } else {
      cur.cte_state = ViewCteState::kNone;
    }
    if (IsWord(tok, "WITH") && !cur.in_from) {
      cur.cte_state = ViewCteState::kExpectName;
      cur.with_recursive = false;
      continue;
    }
    if (IsWord(tok, "SELECT")) {
      finalize_block(cur);
      const size_t parent_id =
          (cur.is_cte_body || (cur.is_from_subquery && !cur.is_lateral))
              ? 0
              : cur.parent_block_id;
      cur.block_id = blocks.size();
      blocks.push_back(ViewQueryBlock{.parent = parent_id,
                                      .has_target = false,
                                      .has_wildcard = false,
                                      .target_aliases = {}});
      cur.in_select_list = true;
      cur.in_from = false;
      clear_expect();
      token_block[i] = cur.block_id;
      continue;
    }
    if (cur.in_select_list && tok.kind == ViewSqlTokKind::kWord &&
        IsSelectListTerminator(tok.text)) {
      cur.in_select_list = false;
    }
    if (IsWord(tok, "FROM") || IsWord(tok, "JOIN")) {
      cur.in_from = true;
      expect_table = true;
      saw_lateral = false;
      continue;
    }
    if (expect_table) {
      if (IsWord(tok, "LATERAL")) {
        saw_lateral = true;
        continue;
      }
      if (IsWord(tok, "UNNEST")) {
        clear_expect();
        continue;
      }
      bool qualified = false;
      (*is_table_pos)[i] = true;
      while (i + 2 < toks.size() && IsPunct(toks[i + 1], ".") &&
             IsIdentTok(toks[i + 2])) {
        qualified = true;
        i += 2;
        (*is_table_pos)[i] = true;
        token_block[i] = cur.block_id;
      }
      const ViewCteEntry* cte = qualified ? nullptr : find_cte(toks[i].text);
      const bool mark_alias = cte != nullptr
                                  ? cte->forwards_wildcard
                                  : IdentifierEquals(toks[i].text, table_name);
      if (cte != nullptr) {
        cur.matched_table |= cte->references_table;
      } else if (mark_alias) {
        matched = true;
        cur.matched_table = true;
      }
      if (mark_alias) {
        if (cur.block_id != 0) {
          blocks[cur.block_id].has_target = true;
          blocks[cur.block_id].target_aliases.push_back(toks[i].text);
        }
        collect_alias(i, /*record_alias=*/true, cur.block_id);
      } else if (cte != nullptr) {
        collect_alias(i, /*record_alias=*/false, cur.block_id);
      }
      clear_expect();
      continue;
    }
    if (cur.in_from && tok.kind == ViewSqlTokKind::kWord &&
        IsFromClauseTerminator(tok.text)) {
      cur.in_from = false;
      clear_expect();
    }
  }
  return matched;
}

bool ViewSqlReferencesTable(std::string_view sql, std::string_view table_name) {
  std::vector<bool> is_table_pos;
  return FindViewTableReferences(TokenizeViewSql(sql), table_name,
                                 &is_table_pos, nullptr, nullptr);
}

enum class ViewSelectClause : uint8_t {
  kNone,
  kSelectList,
  kGroupBy,
  kHaving,
  kQualify,
  kOrderBy
};

struct ViewSelectScope {
  ViewSelectClause clause{ViewSelectClause::kNone};
  std::vector<std::string_view> output_aliases;
};

bool IsOutputAliasResolutionClause(ViewSelectClause c) {
  return c == ViewSelectClause::kGroupBy || c == ViewSelectClause::kHaving ||
         c == ViewSelectClause::kQualify || c == ViewSelectClause::kOrderBy;
}

std::vector<bool> MarkSelectAliases(const std::vector<ViewSqlTok>& toks) {
  std::vector<bool> is_alias_pos(toks.size(), false);
  std::vector<ViewSelectScope> scopes(1);
  for (size_t i = 0; i < toks.size(); ++i) {
    const ViewSqlTok& tok = toks[i];
    if (tok.kind == ViewSqlTokKind::kPunct) {
      if (tok.text == "(") {
        scopes.push_back(IsOutputAliasResolutionClause(scopes.back().clause)
                             ? scopes.back()
                             : ViewSelectScope{});
      } else if (tok.text == ")" && scopes.size() > 1) {
        scopes.pop_back();
      } else if (tok.text == ";") {
        scopes.back() = ViewSelectScope{};
      }
      continue;
    }
    if (IsWord(tok, "SELECT")) {
      scopes.back().clause = ViewSelectClause::kSelectList;
      scopes.back().output_aliases.clear();
      continue;
    }
    if (tok.kind == ViewSqlTokKind::kWord && IsSelectListTerminator(tok.text)) {
      if ((IsWord(tok, "GROUP") || IsWord(tok, "ORDER")) &&
          i + 1 < toks.size() && IsWord(toks[i + 1], "BY")) {
        scopes.back().clause = IsWord(tok, "GROUP")
                                   ? ViewSelectClause::kGroupBy
                                   : ViewSelectClause::kOrderBy;
        ++i;
      } else if (IsWord(tok, "HAVING")) {
        scopes.back().clause = ViewSelectClause::kHaving;
      } else if (IsWord(tok, "QUALIFY")) {
        scopes.back().clause = ViewSelectClause::kQualify;
      } else {
        scopes.back().clause = ViewSelectClause::kNone;
      }
      continue;
    }
    if (scopes.back().clause == ViewSelectClause::kSelectList && i > 0) {
      const ViewSqlTok& prev = toks[i - 1];
      if ((IsWord(prev, "AS") && IsIdentTok(tok)) ||
          ((tok.kind == ViewSqlTokKind::kQuotedIdent ||
            (tok.kind == ViewSqlTokKind::kWord &&
             !IsBareAliasDisallowedKeyword(tok.text))) &&
           (i + 1 == toks.size() || IsPunct(toks[i + 1], ",") ||
            IsPunct(toks[i + 1], ")") || IsPunct(toks[i + 1], ";") ||
            (toks[i + 1].kind == ViewSqlTokKind::kWord &&
             IsSelectListTerminator(toks[i + 1].text))) &&
           (prev.kind == ViewSqlTokKind::kLiteral ||
            prev.kind == ViewSqlTokKind::kQuotedIdent || IsPunct(prev, ")") ||
            IsPunct(prev, "]") ||
            (prev.kind == ViewSqlTokKind::kWord &&
             !IsNonExprEndKeyword(prev.text))))) {
        is_alias_pos[i] = true;
        scopes.back().output_aliases.push_back(tok.text);
      }
      continue;
    }
    if (IsOutputAliasResolutionClause(scopes.back().clause) &&
        IsIdentTok(tok)) {
      const bool dot_adj = (i > 0 && IsPunct(toks[i - 1], ".")) ||
                           (i + 1 < toks.size() && (IsPunct(toks[i + 1], ".") ||
                                                    IsPunct(toks[i + 1], "(")));
      if (!dot_adj && std::ranges::any_of(scopes.back().output_aliases,
                                          [&](std::string_view alias) {
                                            return IdentifierEquals(tok.text,
                                                                    alias);
                                          })) {
        is_alias_pos[i] = true;
      }
    }
  }
  return is_alias_pos;
}

bool ViewSqlReferencesColumn(std::string_view sql, std::string_view table_name,
                             std::string_view col_name) {
  const auto toks = TokenizeViewSql(sql);
  std::vector<bool> is_table_pos;
  std::vector<ViewQueryBlock> blocks;
  std::vector<size_t> token_block;
  if (!FindViewTableReferences(toks, table_name, &is_table_pos, &blocks,
                               &token_block)) {
    return false;
  }
  const std::vector<bool> is_alias_pos = MarkSelectAliases(toks);
  const auto walk_blocks = [&](size_t block_id, auto&& pred) {
    for (size_t b = block_id; b != 0 && b < blocks.size();
         b = blocks[b].parent) {
      if (pred(blocks[b])) {
        return true;
      }
    }
    return false;
  };
  for (size_t i = 0; i < toks.size(); ++i) {
    if (is_table_pos[i] || is_alias_pos[i] || !IsIdentTok(toks[i]) ||
        (i > 0 && IsWord(toks[i - 1], "AS")) ||
        (i + 1 < toks.size() &&
         (IsPunct(toks[i + 1], ".") || IsPunct(toks[i + 1], "("))) ||
        (toks[i].kind == ViewSqlTokKind::kWord && i + 1 < toks.size() &&
         toks[i + 1].kind == ViewSqlTokKind::kLiteral &&
         WordIn(toks[i].text,
                "DATE,TIME,TIMESTAMP,DATETIME,INTERVAL,JSON,NUMERIC,"
                "BIGNUMERIC,RANGE")) ||
        !IdentifierEquals(toks[i].text, col_name)) {
      continue;
    }
    const size_t block_id = token_block[i];
    if (i >= 2 && IsPunct(toks[i - 1], ".") && IsIdentTok(toks[i - 2])) {
      if (walk_blocks(block_id, [&](const ViewQueryBlock& blk) {
            return std::ranges::any_of(
                blk.target_aliases, [&](const std::string& alias) {
                  return IdentifierEquals(toks[i - 2].text, alias);
                });
          })) {
        return true;
      }
      continue;
    }
    if (walk_blocks(block_id,
                    [](const ViewQueryBlock& blk) { return blk.has_target; })) {
      return true;
    }
  }
  return false;
}

constexpr int64_t kAutoAnalyzeStaleAgeMs = 60000;

int64_t SteadyNowMs() noexcept {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
             std::chrono::steady_clock::now().time_since_epoch())
      .count();
}

int64_t SystemNowMs() noexcept {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
             std::chrono::system_clock::now().time_since_epoch())
      .count();
}

// Converts a persisted system_clock epoch-ms timestamp (> 0) into the local
// steady_clock ms domain. Clamps future clock skew to 0 elapsed and caps
// elapsed age to avoid int64_t overflow; the result may be negative when the
// table was analyzed longer ago than the current host uptime.
int64_t PersistedWallMsToSteadyMs(int64_t analyzed_wall_ms, int64_t wall_now_ms,
                                  int64_t steady_now_ms) noexcept {
  constexpr int64_t kMaxTrackedAgeMs = int64_t{365} * 86400 * 1000;
  if (analyzed_wall_ms >= wall_now_ms) {
    return steady_now_ms;
  }
  const int64_t age_ms =
      std::min<int64_t>(wall_now_ms - analyzed_wall_ms, kMaxTrackedAgeMs);
  return steady_now_ms - age_ms;
}

void DecrementPendingHint(std::atomic<uint64_t>& hint) noexcept {
  uint64_t prev = hint.load(std::memory_order_relaxed);
  while (prev > 0 && !hint.compare_exchange_weak(prev, prev - 1,
                                                 std::memory_order_relaxed)) {
  }
}

}  // namespace

StatusOr<uint64_t> Database::TryNextDatabaseEpochBase() {
  static std::atomic<uint64_t> base{0};
  constexpr uint64_t kStride = uint64_t{1} << 32;
  uint64_t current = base.load(std::memory_order_relaxed);
  while (true) {
    if (current > std::numeric_limits<uint64_t>::max() - kStride) {
      return Err(StatusCode::kMemoryLimitExceeded,
                 "database epoch space exhausted");
    }
    if (base.compare_exchange_weak(current, current + kStride,
                                   std::memory_order_acq_rel,
                                   std::memory_order_relaxed)) {
      return current + 1;
    }
  }
}

namespace {
bool Deserialize(std::string_view from, Table* dst);
}  // namespace

StatusOr<std::unique_ptr<Database>> Database::Create(std::string_view dbname,
                                                     size_t wal_sync_ms,
                                                     bool preallocate_new_wal) {
  ASSIGN_OR_RETURN(uint64_t, epoch_base, TryNextDatabaseEpochBase());
  ASSIGN_OR_RETURN(
      std::unique_ptr<PageStorage>, storage,
      PageStorage::Create(dbname, wal_sync_ms, preallocate_new_wal));
  // NOLINTNEXTLINE(clang-analyzer-cplusplus.NewDeleteLeaks)
  auto database = std::unique_ptr<Database>(
      new Database(dbname, std::move(storage)));  // NOLINT
  database->schema_epoch_.store(epoch_base, std::memory_order_relaxed);
  auto ctx = database->BeginContext();
  ASSIGN_OR_RETURN(BPlusTree, catalog,
                   BPlusTree::Open(ctx.txn_, kDefaultTableRoot));
  database->catalog_ = catalog;
  ASSIGN_OR_RETURN(BPlusTree, statistics,
                   BPlusTree::Open(ctx.txn_, kDefaultStatisticsRoot));
  database->statistics_ = statistics;
  ASSIGN_OR_RETURN(BPlusTree, functions,
                   BPlusTree::Open(ctx.txn_, kDefaultFunctionRoot));
  database->functions_ = functions;
  std::vector<std::string> orphaned_temp_tables;
  std::vector<std::string> persisted_tables;
  {
    BPlusTreeIterator iter = database->catalog_.Begin(ctx.txn_);
    for (; iter.IsValid(); ++iter) {
      if (IsTempTablePhysicalName(iter.Key())) {
        orphaned_temp_tables.push_back(iter.Key());
      } else {
        persisted_tables.push_back(iter.Key());
      }
    }
    RETURN_IF_FAIL(iter.GetStatus());
  }
  RETURN_IF_FAIL(ctx.txn_.PreCommit());
  if (!orphaned_temp_tables.empty()) {
    auto cleanup_ctx = database->BeginContext();
    std::vector<std::string> remaining = std::move(orphaned_temp_tables);
    for (bool progress = true; !remaining.empty() && progress;) {
      progress = false;
      std::vector<std::string> next_remaining;
      for (const std::string& temp_name : remaining) {
        const Status drop_st = database->DropTable(cleanup_ctx, temp_name);
        if (drop_st == Status::kSuccess || drop_st == Status::kNotExists) {
          progress = true;
        } else if (drop_st == Status::kConflicts) {
          next_remaining.push_back(temp_name);
        } else {
          return drop_st;
        }
      }
      remaining = std::move(next_remaining);
    }
    if (!remaining.empty()) {
      return Err(StatusCode::kConflicts,
                 "failed to drop orphaned temporary tables on open");
    }
    RETURN_IF_FAIL(cleanup_ctx.PreCommit());
  }
  RETURN_IF_FAIL(database->ReconcileVersionMismatchedTlcsOnOpen());
  if (!persisted_tables.empty()) {
    struct PersistedFreshness {
      std::string key;
      page_id_t first_pid{0};
      uint64_t rows{0};
      uint64_t mods{0};
      uint64_t del_mods{0};
      int64_t analyzed_at_ms{0};
      uint64_t layout_generation{0};
    };
    std::vector<PersistedFreshness> loaded;
    loaded.reserve(persisted_tables.size());
    {
      // Read catalog statistics outside stats_freshness_mu_ so it stays a
      // strict leaf lock (docs/lock_order.md).
      TransactionContext stats_ctx = database->BeginReadOnlyContext();
      for (const std::string& tname : persisted_tables) {
        page_id_t first_pid = 0;
        uint32_t expected_cols = 0;
        bool has_tbl = false;
        uint64_t pm_mods = 0;
        uint64_t pm_del = 0;
        // Read catalog_ directly (avoiding GetTable's TLCS attach) and decode
        // only TLSTMET9; column/FD/sample/ext subkeys stay lazy until the first
        // GetStatistics() call.
        if (auto cat_or = database->catalog_.ReadVisible(stats_ctx.txn_, tname);
            cat_or.HasValue()) {
          Table tbl;
          if (!Deserialize(cat_or.Value(), &tbl)) {
            return Status::kCorrupt;
          }
          has_tbl = true;
          first_pid = tbl.FirstPageId();
          expected_cols = tbl.GetSchema().ColumnCount();
          if (database->storage_ != nullptr &&
              database->storage_->pm_ != nullptr) {
            if (const auto lmeta =
                    database->storage_->pm_->GetTableLayoutMeta(first_pid);
                lmeta.has_value()) {
              pm_mods = lmeta->committed_mutations;
              pm_del = lmeta->committed_deleted_mutations;
            }
          }
        } else if (cat_or.GetStatus() != Status::kNotExists) {
          return cat_or.GetStatus();
        }
        auto meta_or = database->ReadStatisticsMeta(stats_ctx, tname);
        if (meta_or.GetStatus() == Status::kNotExists) {
          continue;
        }
        if (!meta_or.HasValue()) {
          return meta_or.GetStatus();
        }
        const StatisticsMetaV9& meta = meta_or.Value();
        if (has_tbl && meta.column_count != expected_cols) {
          return Status::kCorrupt;
        }
        const uint64_t mods = std::max(meta.modification_count, pm_mods);
        uint64_t del_mods = 0;
        if (pm_mods > meta.modification_count) {
          del_mods = pm_del;
        } else if (meta.modification_count > pm_mods) {
          del_mods = meta.deleted_modification_count;
        } else {
          del_mods = std::max(meta.deleted_modification_count, pm_del);
        }
        del_mods = std::min(del_mods, mods);
        loaded.push_back(PersistedFreshness{
            .key = AsciiToLower(tname),
            .first_pid = first_pid,
            .rows = meta.row_count,
            .mods = mods,
            .del_mods = del_mods,
            .analyzed_at_ms = meta.analyzed_at_ms,
            .layout_generation = meta.layout_generation,
        });
      }
    }
    const int64_t wall_now_ms = SystemNowMs();
    const int64_t steady_now_ms = SteadyNowMs();
    std::scoped_lock lock(database->stats_freshness_mu_);
    for (const PersistedFreshness& s : loaded) {
      auto& entry = database->stats_freshness_[s.key];
      const bool was_dirty = entry.committed_mutations > 0;
      entry.first_pid = s.first_pid;
      entry.analyzed_rows = s.rows;
      entry.committed_mutations = s.mods;
      entry.committed_deleted_mutations = s.del_mods;
      const uint64_t ce_threshold = std::max<uint64_t>(
          kSharedCeDmlDriftMinRows, s.rows / kSharedCeDmlDriftDenominator);
      if (s.mods >= ce_threshold || (s.rows > 0 && s.del_mods >= s.rows)) {
        entry.ce_drift_base_mutations = s.mods;
        entry.ce_drift_base_deleted = s.del_mods;
      } else {
        entry.ce_drift_base_mutations = 0;
        entry.ce_drift_base_deleted = 0;
      }
      if (!was_dirty && s.mods > 0) {
        database->dirty_tables_hint_.fetch_add(1, std::memory_order_relaxed);
      } else if (was_dirty && s.mods == 0) {
        DecrementPendingHint(database->dirty_tables_hint_);
      }
      entry.layout_generation = s.layout_generation;
      entry.persisted_analyzed_at_ms = s.analyzed_at_ms;
      if (s.analyzed_at_ms > 0) {
        entry.last_analyzed_steady_ms = PersistedWallMsToSteadyMs(
            s.analyzed_at_ms, wall_now_ms, steady_now_ms);
        entry.has_last_analyzed = true;
      } else {
        entry.last_analyzed_steady_ms = 0;
        entry.has_last_analyzed = false;
      }
      const uint64_t threshold = std::max<uint64_t>(256, s.rows / 5);
      const bool age_stale = s.mods > 0 && entry.has_last_analyzed &&
                             (steady_now_ms - entry.last_analyzed_steady_ms) >=
                                 kAutoAnalyzeStaleAgeMs;
      if (s.analyzed_at_ms <= 0 || s.mods >= threshold || age_stale) {
        if (!entry.needs_auto_analyze) {
          entry.needs_auto_analyze = true;
          entry.pending_since_steady_ms = steady_now_ms;
          database->pending_auto_analyze_hint_.fetch_add(
              1, std::memory_order_relaxed);
        }
      }
    }
  }
  {
    TransactionContext mv_ctx = database->BeginReadOnlyContext();
    auto mv_names = database->ListMaterializedViewDefinitions(mv_ctx);
    if (mv_names.HasValue()) {
      for (const std::string& mv_name : mv_names.Value()) {
        auto meta = database->GetMaterializedViewMeta(mv_ctx, mv_name);
        if (meta.HasValue()) {
          database->AddMvWatchedTables(meta.Value().self_first_pid,
                                       meta.Value().base_deps);
        }
      }
    }
  }
  database_files::RegisterCreated(dbname);
  if (const Status ce_st = database->LoadSharedCeFeedback(); !ce_st.ok()) {
    LOG(WARN) << "Database::Create: ignoring corrupt/unreadable CE feedback "
                 "sidecar for "
              << dbname << ": " << ce_st.GetMessage();
    const std::string cefb_path =
        CeFeedbackPathForDb(database->storage_->DBName());
    if (!cefb_path.empty()) {
      RemoveSilent(cefb_path);
      std::ignore = database_files::RemoveCeFeedbackTempFiles(cefb_path);
    }
    database->ClearSharedCeFeedback();
  }
  return database;
}

Database::Database(std::string_view /*dbname*/,
                   std::unique_ptr<PageStorage> storage)
    : catalog_(kDefaultTableRoot),
      statistics_(kDefaultStatisticsRoot),
      functions_(kDefaultFunctionRoot),
      storage_(std::move(storage)) {
  if (storage_ != nullptr && storage_->tm_ != nullptr) {
    storage_->tm_->SetCatalogCommitCallback([this](uint64_t commit_ts) {
      RecordCatalogCommitTimestamp(commit_ts);
      BumpSchemaEpoch();
    });
    storage_->tm_->SetStatsCommitCallback(
        [this](uint64_t commit_ts, std::span<const std::string> tables) {
          RecordStatsCommitTimestamp(commit_ts);
          InvalidateSharedStatsCache(commit_ts, tables);
          InvalidateSharedCeFeedbackTables(tables);
          BumpStatsPublishEpoch();
        });
  }
}

uint64_t Database::CacheHits() const noexcept {
  return storage_ && storage_->pm_ ? storage_->pm_->CacheHits() : 0;
}
uint64_t Database::CacheMisses() const noexcept {
  return storage_ && storage_->pm_ ? storage_->pm_->CacheMisses() : 0;
}
size_t Database::PinnedPageCount() const noexcept {
  return storage_ && storage_->pm_ ? PageManager::PinnedPageCount() : 0;
}

std::ostream& operator<<(std::ostream& o, const Database& db) {
  o << "Database(storage=";
  if (db.storage_ != nullptr) {
    o << *db.storage_;
  } else {
    o << "<null>";
  }
  return o << ", catalogs=<BPlusTree; use DebugDump(txn, o) for details>)";
}

namespace {

std::string TlcsPathForTable(const std::string& db_file_path,
                             page_id_t first_pid) {
  return db_file_path + ".tlcs." + std::to_string(first_pid);
}

using TableDropHookState = std::shared_ptr<std::atomic<bool>>;

struct FileIdentity {
  bool valid{false};
  uint64_t dev{0};
  uint64_t ino{0};
};

FileIdentity CaptureFileIdentity(const std::string& path) {
  FileIdentity id;
#ifndef _WIN32
  struct stat st{};
  if (!path.empty() && ::stat(path.c_str(), &st) == 0) {
    id.valid = true;
    id.dev = static_cast<uint64_t>(st.st_dev);
    id.ino = static_cast<uint64_t>(st.st_ino);
  }
#else
  (void)path;
#endif
  return id;
}

struct TlcsSidecarTarget {
  std::string path;
  FileIdentity id;
};

std::vector<TlcsSidecarTarget> CollectTlcsSidecars(
    const std::string& tlcs_path) {
  std::vector<TlcsSidecarTarget> sidecars;
  if (tlcs_path.empty()) {
    return sidecars;
  }
  const std::filesystem::path p(tlcs_path);
  const std::filesystem::path dir = p.has_parent_path() ? p.parent_path() : ".";
  const std::string base = p.filename().string();
  const std::string bak_prefix = base + ".bak.";
  const std::string tmp_prefix = base + ".tmp.";
  std::error_code ec;
  for (std::filesystem::directory_iterator it(dir, ec), end; !ec && it != end;
       it.increment(ec)) {
    const std::string fname = it->path().filename().string();
    if (fname.starts_with(bak_prefix) || fname.starts_with(tmp_prefix)) {
      std::string full_path = it->path().string();
      const FileIdentity id = CaptureFileIdentity(full_path);
      sidecars.push_back(
          TlcsSidecarTarget{.path = std::move(full_path), .id = id});
    }
  }
  return sidecars;
}

void UnlinkTlcsIfDurable(Logger* logger, const std::string& tlcs_path,
                         const FileIdentity& tlcs_id,
                         const std::vector<TlcsSidecarTarget>& sidecars) {
  if (tlcs_path.empty() && sidecars.empty()) {
    return;
  }
  if (logger != nullptr) {
    try {
      const lsn_t target = logger->BufferedLSN();
      if (target != 0 && logger->WaitForDurable(target) != Status::kSuccess) {
        return;
      }
    } catch (...) {
      return;
    }
  }
  const auto unlink_if_same = [](const std::string& path,
                                 const FileIdentity& expected_id) {
#ifdef _WIN32
    std::ignore = expected_id;
    const bool same_file = !path.empty();
#else
    const FileIdentity cur =
        expected_id.valid ? CaptureFileIdentity(path) : FileIdentity{};
    const bool same_file = expected_id.valid && cur.valid &&
                           cur.dev == expected_id.dev &&
                           cur.ino == expected_id.ino;
#endif
    if (same_file) {
      RemoveSilent(path);
    }
  };
  if (!tlcs_path.empty()) {
    unlink_if_same(tlcs_path, tlcs_id);
  }
  for (const auto& sidecar : sidecars) {
    unlink_if_same(sidecar.path, sidecar.id);
  }
}

std::vector<slot_t> CollectVectorColumns(const Schema& schema) {
  std::vector<slot_t> cols;
  for (slot_t c = 0; c < schema.ColumnCount(); ++c) {
    if (schema.GetColumn(c).IsVector()) {
      cols.push_back(c);
    }
  }
  return cols;
}

void RemoveVsplitFiles(const std::string& prefix,
                       const std::vector<slot_t>& cols) {
  if (prefix.empty()) {
    return;
  }
  for (const slot_t col_idx : cols) {
    const std::string path = prefix + std::to_string(col_idx);
    RemoveSilent(path);
    RemoveSilent(path + ".tmp");
  }
}

template <typename Fn>
std::shared_ptr<TransactionFinishHook> MakeFinishHook(Fn fn) {
  struct Hook final : public TransactionFinishHook {
    Fn fn_;
    explicit Hook(Fn f) : fn_(std::move(f)) {}
    void OnTransactionFinished(TransactionStatus status) noexcept override {
      try {
        fn_(status);
      } catch (...) {
        status = TransactionStatus::kAborted;
      }
    }
  };
  return std::make_shared<Hook>(std::move(fn));
}

class TableDropRollback {
 public:
  TableDropRollback(Transaction* txn,
                    std::shared_ptr<TableIncarnation> incarnation,
                    TableDropHookState state)
      : txn_(txn),
        incarnation_(std::move(incarnation)),
        state_(std::move(state)) {}
  TableDropRollback(const TableDropRollback&) = delete;
  TableDropRollback& operator=(const TableDropRollback&) = delete;
  TableDropRollback(TableDropRollback&&) = delete;
  TableDropRollback& operator=(TableDropRollback&&) = delete;
  ~TableDropRollback() {
    if (active_) {
      txn_->MarkFailed();
      state_->store(false, std::memory_order_release);
      incarnation_->AbortDrop();
    }
  }
  void Dismiss() { active_ = false; }

 private:
  Transaction* txn_;
  std::shared_ptr<TableIncarnation> incarnation_;
  TableDropHookState state_;
  bool active_{true};
};

template <typename Fn>
bool RunDecoder(std::string_view from, Fn&& fn) {
  detail::StringViewBuffer buf(from);
  std::istream ss(&buf);
  Decoder ext(ss);
  try {
    fn(ext);
  } catch (const std::exception&) {
    return false;
  }
  return !ss.fail() && ext.AtEnd();
}

template <typename Deserializable>
bool Deserialize(std::string_view from, Deserializable* dst) {
  return RunDecoder(from, [&](Decoder& ext) { ext >> *dst; });
}

bool Deserialize(std::string_view from, Table* dst) {
  Table decoded;
  if (!RunDecoder(from, [&](Decoder& ext) { ext >> decoded; })) {
    return false;
  }
  const Schema& sc = decoded.GetSchema();
  for (slot_t i = 0; i < sc.ColumnCount(); ++i) {
    if (sc.GetColumn(i).GetConstraint().ctype == Constraint::kForeign) {
      return false;
    }
  }
  *dst = std::move(decoded);
  return true;
}

std::string StatisticsSubkeyPrefix(std::string_view table) {
  std::string key;
  key.reserve(table.size() + 1);
  key.append(table);
  key.push_back('\0');
  return key;
}

std::string StatisticsSubkeyEnd(std::string_view table) {
  std::string key;
  key.reserve(table.size() + 1);
  key.append(table);
  key.push_back('\1');
  return key;
}

std::string StatisticsColumnKey(std::string_view table, slot_t column) {
  static_assert(sizeof(slot_t) == 2,
                "statistics key encodes a 16-bit column id");
  std::string key;
  key.reserve(table.size() + 4);
  key.append(table);
  key.push_back('\0');
  key.push_back('C');
  key.push_back(static_cast<char>((column >> 8) & 0xff));
  key.push_back(static_cast<char>(column & 0xff));
  return key;
}

std::string StatisticsFdKey(std::string_view table) {
  std::string key;
  key.reserve(table.size() + 2);
  key.append(table);
  key.push_back('\0');
  key.push_back('F');
  return key;
}

std::string StatisticsSampleChunkKey(std::string_view table, slot_t chunk_idx) {
  std::string key;
  key.reserve(table.size() + 4);
  key.append(table);
  key.push_back('\0');
  key.push_back('S');
  key.push_back(static_cast<char>((chunk_idx >> 8) & 0xff));
  key.push_back(static_cast<char>(chunk_idx & 0xff));
  return key;
}

std::string StatisticsExtKey(std::string_view table, slot_t ext_idx) {
  std::string key;
  key.reserve(table.size() + 4);
  key.append(table);
  key.push_back('\0');
  key.push_back('E');
  key.push_back(static_cast<char>((ext_idx >> 8) & 0xff));
  key.push_back(static_cast<char>(ext_idx & 0xff));
  return key;
}

bool ColumnStatsMatchesMetaProofs(const ColumnStats& col, bool is_sampled,
                                  uint64_t layout_generation) noexcept {
  if (layout_generation == 0 && col.SynopsisFlags() != 0) {
    return false;
  }
  if (is_sampled) {
    if (col.IsNonDecreasing() || col.NormsExactUpper() ||
        col.LinfExactUpper() || col.SynopsisFlags() != 0) {
      return false;
    }
    if (const auto& mm = col.MinMax();
        mm.has_value() && (mm->min_exact || mm->max_exact)) {
      return false;
    }
  }
  return true;
}

Status UpsertStatistics(BPlusTree& tree, Transaction& txn, std::string_view key,
                        std::string_view value) {
  const Status updated = tree.Update(txn, key, value);
  return updated == Status::kNotExists ? tree.Insert(txn, key, value) : updated;
}

StatusOr<std::vector<std::string>> CollectStatisticsSubkeys(
    BPlusTree& tree, Transaction& txn, std::string_view table_name) {
  const std::string prefix = StatisticsSubkeyPrefix(table_name);
  const std::string end = StatisticsSubkeyEnd(table_name);
  std::vector<std::string> keys;
  BPlusTreeIterator iter = tree.Begin(txn, prefix, end, /*ascending=*/true);
  for (; iter.IsValid(); ++iter) {
    const std::string_view key = iter.KeyView();
    if (!key.starts_with(prefix)) {
      break;
    }
    keys.emplace_back(key);
  }
  RETURN_IF_FAIL(iter.GetStatus());
  return keys;
}

Status WriteSplitStatistics(BPlusTree& tree, Transaction& txn,
                            std::string_view table_name,
                            const TableStatistics& stats,
                            bool* any_written = nullptr) {
  if (stats.Columns() > kMaxStatisticsColumns) {
    return Err(StatusCode::kTooBigData,
               "TableStatistics column count exceeds maximum");
  }
  // Encode every record before mutating the LSM tree so format errors leave
  // existing catalog statistics untouched.
  std::vector<std::string> encoded_cols;
  encoded_cols.reserve(stats.Columns());
  std::vector<StatsColumnSpec> col_specs;
  col_specs.reserve(stats.Columns());
  const bool is_sampled = stats.IsSampled();
  for (size_t column = 0; column < stats.Columns(); ++column) {
    const ColumnStats& cs = stats.Column(column);
    if (!ColumnStatsMatchesMetaProofs(cs, is_sampled,
                                      stats.LayoutGeneration())) {
      return Err(StatusCode::kInvalidArgument,
                 "TLSTCOL9 layout/exactness proof incompatible with TLSTMET9");
    }
    ASSIGN_OR_RETURN(std::string, encoded, TryEncode(cs));
    if (encoded.size() > kMaxStatsColBytes) {
      return Err(StatusCode::kTooBigData,
                 "TLSTCOL9 encoded payload exceeds 2 MiB limit");
    }
    encoded_cols.push_back(std::move(encoded));
    col_specs.push_back(cs.ColumnSpec());
  }
  std::string encoded_fd;
  uint32_t fd_count = 0;
  if (const auto* fds = stats.FunctionalDeps();
      fds != nullptr && !fds->empty()) {
    ASSIGN_OR_RETURN(std::string, blob,
                     EncodeFunctionalDepsV9(*fds, stats.Columns(), is_sampled));
    encoded_fd = std::move(blob);
    fd_count = static_cast<uint32_t>(fds->size());
  }
  std::vector<std::string> encoded_chunks;
  uint32_t sample_rows = 0;
  if (const auto& sample = stats.RowSampleDataPtr();
      sample != nullptr && !sample->Empty()) {
    ASSIGN_OR_RETURN(std::vector<std::string>, chunks,
                     EncodeRowSampleChunksV9(*sample, stats.Columns()));
    encoded_chunks = std::move(chunks);
    sample_rows = static_cast<uint32_t>(sample->rows.size());
  }
  std::vector<std::string> encoded_exts;
  if (const auto* exts = stats.ExtendedStats();
      exts != nullptr && !exts->empty()) {
    if (exts->size() > kMaxExtendedStatsEntries) {
      return Err(StatusCode::kTooBigData,
                 "TLSTEXT9 entry count exceeds maximum");
    }
    encoded_exts.reserve(exts->size());
    std::unordered_set<std::string_view> seen_names;
    size_t total_ext_bytes = 0;
    for (const ExtendedStatEntry& entry : *exts) {
      if (!entry.stat_name.empty() &&
          !seen_names.insert(entry.stat_name).second) {
        return Err(StatusCode::kInvalidArgument,
                   "TLSTEXT9 duplicate stat_name");
      }
      ASSIGN_OR_RETURN(std::string, blob,
                       EncodeExtendedStatV9(entry, col_specs,
                                            static_cast<uint64_t>(stats.Rows()),
                                            is_sampled));
      if (blob.size() > kMaxExtendedStatBytes ||
          total_ext_bytes > kMaxExtendedStatsTotalBytes - blob.size()) {
        return Err(StatusCode::kTooBigData,
                   "TLSTEXT9 encoded payload exceeds byte limit");
      }
      total_ext_bytes += blob.size();
      encoded_exts.push_back(std::move(blob));
    }
  }
  const double sample_rate =
      !stats.IsMeasured() ? 0.0 : (is_sampled ? stats.SampleRate() : 1.0);
  const StatisticsMetaV9 meta{
      .is_measured = stats.IsMeasured(),
      .is_sampled = is_sampled,
      .column_count = static_cast<uint32_t>(stats.Columns()),
      .row_count = static_cast<uint64_t>(stats.Rows()),
      .layout_generation = stats.LayoutGeneration(),
      .analyzed_at_ms = stats.AnalyzedAtMs(),
      .modification_count = stats.ModificationCount(),
      .deleted_modification_count =
          std::min(stats.DeletedModificationCount(), stats.ModificationCount()),
      .sample_rate = sample_rate,
      .sample_rows = sample_rows,
      .sample_chunks = static_cast<slot_t>(encoded_chunks.size()),
      .fd_count = fd_count,
      .ext_count = static_cast<slot_t>(encoded_exts.size()),
      .physical = stats.PhysicalStats(),
      .index_stats = stats.Indexes() != nullptr ? *stats.Indexes()
                                                : std::vector<IndexStats>{},
  };
  ASSIGN_OR_RETURN(std::string, encoded_meta, EncodeStatsMetaV9(meta));

  ASSIGN_OR_RETURN(std::vector<std::string>, existing_subkeys,
                   CollectStatisticsSubkeys(tree, txn, table_name));
  auto mark_written = [&] {
    if (any_written != nullptr) {
      *any_written = true;
    }
  };
  RETURN_IF_FAIL(UpsertStatistics(tree, txn, table_name, encoded_meta));
  mark_written();

  std::unordered_set<std::string> live_subkeys;
  live_subkeys.reserve(encoded_cols.size() + encoded_chunks.size() +
                       encoded_exts.size() + 1);
  for (size_t column = 0; column < encoded_cols.size(); ++column) {
    std::string key =
        StatisticsColumnKey(table_name, static_cast<slot_t>(column));
    RETURN_IF_FAIL(UpsertStatistics(tree, txn, key, encoded_cols[column]));
    live_subkeys.insert(std::move(key));
  }
  if (fd_count > 0) {
    std::string key = StatisticsFdKey(table_name);
    RETURN_IF_FAIL(UpsertStatistics(tree, txn, key, encoded_fd));
    live_subkeys.insert(std::move(key));
  }
  for (size_t i = 0; i < encoded_chunks.size(); ++i) {
    std::string key =
        StatisticsSampleChunkKey(table_name, static_cast<slot_t>(i));
    RETURN_IF_FAIL(UpsertStatistics(tree, txn, key, encoded_chunks[i]));
    live_subkeys.insert(std::move(key));
  }
  for (size_t i = 0; i < encoded_exts.size(); ++i) {
    std::string key = StatisticsExtKey(table_name, static_cast<slot_t>(i));
    RETURN_IF_FAIL(UpsertStatistics(tree, txn, key, encoded_exts[i]));
    live_subkeys.insert(std::move(key));
  }
  for (const std::string& old_key : existing_subkeys) {
    if (live_subkeys.find(old_key) != live_subkeys.end()) {
      continue;
    }
    const Status st = tree.Delete(txn, old_key);
    if (st != Status::kSuccess && st != Status::kNotExists) {
      return st;
    }
  }
  return Status::kSuccess;
}

Status DeleteTableStatistics(
    BPlusTree& tree, Transaction& txn, std::string_view table_name,
    slot_t /*col_count*/, bool* any_mutated = nullptr,
    const std::function<void(std::string_view, const Status&)>& on_err = {}) {
  auto del_key = [&](std::string_view label, const std::string& key) -> Status {
    Status st = tree.Delete(txn, key);
    if (st == Status::kSuccess) {
      if (any_mutated != nullptr) {
        *any_mutated = true;
      }
      return Status::kSuccess;
    }
    if (st == Status::kNotExists) {
      return Status::kSuccess;
    }
    if (on_err) {
      on_err(label, st);
      return Status::kSuccess;
    }
    return st;
  };
  auto subkeys_or = CollectStatisticsSubkeys(tree, txn, table_name);
  if (!subkeys_or.HasValue()) {
    if (on_err) {
      on_err("scan statistics subkeys", subkeys_or.GetStatus());
    } else {
      return subkeys_or.GetStatus();
    }
  } else {
    for (const std::string& key : subkeys_or.Value()) {
      RETURN_IF_FAIL(del_key("statistics subkey", key));
    }
  }
  return del_key("table statistics", std::string(table_name));
}

void RestoreTreeKeyBestEffort(BPlusTree& tree, Transaction& txn,
                              std::string_view key,
                              std::optional<std::string_view> previous) {
  std::ignore = tree.Delete(txn, key);
  if (previous.has_value()) {
    std::ignore = tree.Insert(txn, key, std::string(*previous));
  }
}

Status DeleteTreeKeyIfPresent(BPlusTree& tree, Transaction& txn,
                              std::string_view key) {
  const Status st = tree.Delete(txn, key);
  return st == Status::kNotExists ? Status::kSuccess : st;
}

Status ReplaceTreeKey(BPlusTree& tree, Transaction& txn, std::string_view key,
                      std::string_view value) {
  RETURN_IF_FAIL(DeleteTreeKeyIfPresent(tree, txn, key));
  return tree.Insert(txn, key, value);
}

bool HasIndexNamedIgnoreCase(const Table& tbl, std::string_view name) {
  for (size_t i = 0; i < tbl.IndexCount(); ++i) {
    if (IdentifierEquals(tbl.GetIndex(i).sc_.name_, name)) {
      return true;
    }
  }
  for (size_t i = 0; i < tbl.SearchIndexCount(); ++i) {
    if (IdentifierEquals(tbl.GetSearchIndex(i).sc_.name_, name)) {
      return true;
    }
  }
  for (size_t i = 0; i < tbl.VectorIndexCount(); ++i) {
    if (IdentifierEquals(tbl.GetVectorIndex(i).sc.name_, name)) {
      return true;
    }
  }
  return false;
}

Status ValidateNonReservedTempTableName(std::string_view name,
                                        bool allow_minted = true) {
  if (IsTempTablePhysicalName(AsciiToLower(name)) &&
      (!allow_minted || !ConsumeMintedTempTablePhysicalName(name))) {
    return Err(StatusCode::kInvalidArgument,
               "table name prefix " + std::string(kTempTablePhysicalPrefix) +
                   " is reserved for internal temporary tables");
  }
  return Status::kSuccess;
}

std::string PrefixedLowerKey(std::string_view prefix, std::string_view name) {
  std::string key;
  key.reserve(prefix.size() + name.size());
  key.append(prefix);
  key.append(AsciiToLower(name));
  return key;
}

std::string MaterializedViewKey(std::string_view name) {
  return PrefixedLowerKey(Database::kMaterializedViewKeyPrefix, name);
}
std::string MaterializedViewMetaKey(std::string_view name) {
  return PrefixedLowerKey(Database::kMaterializedViewMetaKeyPrefix, name);
}
std::string TableDataEpochKey(page_id_t first_pid) {
  return std::string(Database::kTableDataEpochKeyPrefix) +
         std::to_string(first_pid);
}
std::string ViewKey(std::string_view name) {
  return PrefixedLowerKey(Database::kViewKeyPrefix, name);
}
std::string ExtStatKey(std::string_view name) {
  return PrefixedLowerKey(Database::kExtStatKeyPrefix, name);
}
std::string ForeignKeyCatalogKey(std::string_view table_name) {
  return PrefixedLowerKey(Database::kForeignKeyPrefix, table_name);
}
std::string CheckConstraintCatalogKey(std::string_view table_name) {
  return PrefixedLowerKey(Database::kCheckConstraintPrefix, table_name);
}
std::string TempExtStatMapKey(uint64_t scope, std::string_view name) {
  return std::to_string(scope) + ":" + AsciiToLower(name);
}

constexpr std::string_view kFunctionOverloadKeyPrefix = "__tinylamb_fn__:";
constexpr uint64_t kMatViewMetaMagicV1 = 0x544C4D564D443031ULL;  // TLMVMD01
constexpr uint8_t kMatViewMetaVersionV1 = 1;
constexpr uint64_t kTableDataEpochMagicV1 = 0x544C4445504F3031ULL;  // TLDEPO01

bool IsReservedFunctionsCatalogKey(std::string_view key) noexcept {
  return key.starts_with(kFunctionOverloadKeyPrefix) ||
         key.starts_with(Database::kMaterializedViewKeyPrefix) ||
         key.starts_with(Database::kMaterializedViewMetaKeyPrefix) ||
         key.starts_with(Database::kTableDataEpochKeyPrefix) ||
         key.starts_with(Database::kViewKeyPrefix) ||
         key == Database::kViewIndexKey ||
         key.starts_with(Database::kExtStatKeyPrefix) ||
         key.starts_with(Database::kForeignKeyPrefix) ||
         key.starts_with(Database::kCheckConstraintPrefix);
}

StatusOr<std::string> EncodeMaterializedViewMetaV1(
    const Database::MaterializedViewMeta& meta) {
  if (meta.self_first_pid == 0 ||
      meta.base_deps.size() > Database::kMaxMvBaseDeps) {
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid materialized view metadata");
  }
  std::string out;
  Encoder enc(out);
  enc << kMatViewMetaMagicV1 << kMatViewMetaVersionV1 << uint8_t{0}
      << static_cast<uint64_t>(meta.self_first_pid) << meta.self_data_epoch
      << static_cast<uint16_t>(meta.base_deps.size());
  std::string prev;
  for (size_t i = 0; i < meta.base_deps.size(); ++i) {
    const auto& dep = meta.base_deps[i];
    if (dep.table_name.empty() || dep.first_pid == 0 ||
        dep.table_name != AsciiToLower(dep.table_name) ||
        (i > 0 && dep.table_name <= prev)) {
      return StatusError(StatusCode::kInvalidArgument,
                         "invalid materialized view base dependency");
    }
    prev = dep.table_name;
    enc << std::string_view(dep.table_name)
        << static_cast<uint64_t>(dep.first_pid) << dep.data_epoch;
  }
  RETURN_IF_FAIL(enc.GetStatus());
  return out;
}

StatusOr<Database::MaterializedViewMeta> DecodeMaterializedViewMetaV1(
    std::string_view encoded) {
  try {
    detail::StringViewBuffer buf(encoded);
    std::istream ss(&buf);
    Decoder dec(ss);
    uint64_t magic = 0;
    uint8_t version = 0;
    uint8_t flags = 0;
    uint64_t self_pid = 0;
    uint16_t count = 0;
    Database::MaterializedViewMeta meta;
    dec >> magic >> version >> flags >> self_pid >> meta.self_data_epoch >>
        count;
    if (ss.fail() || dec.Failed() || magic != kMatViewMetaMagicV1 ||
        version != kMatViewMetaVersionV1 || flags != 0 || self_pid == 0 ||
        count > Database::kMaxMvBaseDeps) {
      return StatusError(StatusCode::kCorrupt,
                         "corrupt TLMVMD01 materialized view metadata");
    }
    meta.self_first_pid = static_cast<page_id_t>(self_pid);
    meta.base_deps.reserve(count);
    std::string prev;
    for (uint16_t i = 0; i < count; ++i) {
      Database::MaterializedViewBaseDep dep;
      uint64_t pid = 0;
      dec >> dep.table_name >> pid >> dep.data_epoch;
      if (ss.fail() || dec.Failed() || dep.table_name.empty() || pid == 0 ||
          dep.table_name != AsciiToLower(dep.table_name) ||
          (i > 0 && dep.table_name <= prev)) {
        return StatusError(StatusCode::kCorrupt,
                           "corrupt TLMVMD01 base dependency list");
      }
      prev = dep.table_name;
      dep.first_pid = static_cast<page_id_t>(pid);
      meta.base_deps.push_back(std::move(dep));
    }
    if (ss.fail() || dec.Failed() || !dec.AtEnd()) {
      return StatusError(StatusCode::kCorrupt,
                         "TLMVMD01 trailing or truncated bytes");
    }
    return meta;
  } catch (...) {
    return StatusFromCurrentException("DecodeMaterializedViewMetaV1 failed");
  }
}

StatusOr<std::string> EncodeTableDataEpochV1(uint64_t epoch) {
  if (epoch == 0) {
    return StatusError(StatusCode::kInvalidArgument,
                       "table data epoch must be non-zero");
  }
  std::string out;
  Encoder enc(out);
  enc << kTableDataEpochMagicV1 << epoch;
  RETURN_IF_FAIL(enc.GetStatus());
  return out;
}

StatusOr<uint64_t> DecodeTableDataEpochV1(std::string_view encoded) {
  try {
    detail::StringViewBuffer buf(encoded);
    std::istream ss(&buf);
    Decoder dec(ss);
    uint64_t magic = 0;
    uint64_t epoch = 0;
    dec >> magic >> epoch;
    if (ss.fail() || dec.Failed() || magic != kTableDataEpochMagicV1 ||
        epoch == 0 || !dec.AtEnd()) {
      return StatusError(StatusCode::kCorrupt,
                         "corrupt TLDEPO01 table data epoch");
    }
    return epoch;
  } catch (...) {
    return StatusFromCurrentException("DecodeTableDataEpochV1 failed");
  }
}

StatusOr<std::string> EncodeExtendedStatDefV2(
    const ExtendedStatDefinition& def) {
  const bool is_expr = !def.expr_defs.empty();
  const bool is_cols = !def.col_names.empty();
  if (def.stat_name.empty() || def.stat_name.size() > 256 ||
      def.table_canonical.empty() || def.kinds_mask == 0 ||
      (def.kinds_mask & ~kExtStatKindAll) != 0 || (is_expr == is_cols) ||
      (is_cols && (def.col_names.size() < 2 || def.col_names.size() > 16)) ||
      (is_expr && (def.expr_defs.empty() || def.expr_defs.size() > 16))) {
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid extended statistics definition");
  }
  std::string out;
  Encoder enc(out);
  enc << kExtStatDefMagicV2 << std::string_view(def.stat_name)
      << std::string_view(def.table_canonical) << def.kinds_mask
      << static_cast<slot_t>(def.col_names.size());
  for (const std::string& c : def.col_names) {
    if (c.empty()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "empty column name in extended statistics");
    }
    enc << std::string_view(c);
  }
  enc << static_cast<slot_t>(def.expr_defs.size());
  for (const ExpressionStatDef& ed : def.expr_defs) {
    if (ed.expr_sql.empty() ||
        ed.expr_sql.size() > kMaxExpressionStatExprBytes ||
        ed.canonical_key.empty() || ed.canonical_key.size() > 4096 ||
        ed.ref_cols.empty() || ed.ref_cols.size() > 16) {
      return StatusError(StatusCode::kInvalidArgument,
                         "invalid expression target in extended statistics");
    }
    enc << std::string_view(ed.expr_sql) << std::string_view(ed.canonical_key)
        << static_cast<slot_t>(ed.ref_cols.size());
    for (const std::string& rc : ed.ref_cols) {
      if (rc.empty()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "empty referenced column in expression statistics");
      }
      enc << std::string_view(rc);
    }
  }
  RETURN_IF_FAIL(enc.GetStatus());
  return out;
}

StatusOr<ExtendedStatDefinition> DecodeExtendedStatDefV2(
    std::string_view encoded) {
  try {
    detail::StringViewBuffer buf(encoded);
    std::istream ss(&buf);
    Decoder dec(ss);
    uint64_t magic = 0;
    ExtendedStatDefinition def;
    slot_t count = 0;
    dec >> magic >> def.stat_name >> def.table_canonical >> def.kinds_mask >>
        count;
    if (ss.fail() || dec.Failed() || magic != kExtStatDefMagicV2 ||
        def.stat_name.empty() || def.stat_name.size() > 256 ||
        def.table_canonical.empty() || def.kinds_mask == 0 ||
        (def.kinds_mask & ~kExtStatKindAll) != 0 || count > 16) {
      return StatusError(StatusCode::kCorrupt,
                         "corrupt TLESDEF2 extended statistics definition");
    }
    def.col_names.reserve(count);
    for (slot_t i = 0; i < count; ++i) {
      std::string col;
      dec >> col;
      if (ss.fail() || dec.Failed() || col.empty()) {
        return StatusError(StatusCode::kCorrupt,
                           "corrupt TLESDEF2 column list");
      }
      def.col_names.push_back(std::move(col));
    }
    slot_t expr_count = 0;
    dec >> expr_count;
    const bool valid_cols = count >= 2 && count <= 16 && expr_count == 0;
    const bool valid_exprs = count == 0 && expr_count >= 1 && expr_count <= 16;
    if (ss.fail() || dec.Failed() || (!valid_cols && !valid_exprs)) {
      return StatusError(StatusCode::kCorrupt,
                         "corrupt TLESDEF2 target counts");
    }
    def.expr_defs.reserve(expr_count);
    for (slot_t i = 0; i < expr_count; ++i) {
      ExpressionStatDef ed;
      slot_t ref_count = 0;
      dec >> ed.expr_sql >> ed.canonical_key >> ref_count;
      if (ss.fail() || dec.Failed() || ed.expr_sql.empty() ||
          ed.expr_sql.size() > kMaxExpressionStatExprBytes ||
          ed.canonical_key.empty() || ed.canonical_key.size() > 4096 ||
          ref_count == 0 || ref_count > 16) {
        return StatusError(StatusCode::kCorrupt,
                           "corrupt TLESDEF2 expression definition");
      }
      ed.ref_cols.reserve(ref_count);
      for (slot_t j = 0; j < ref_count; ++j) {
        std::string rc;
        dec >> rc;
        if (ss.fail() || dec.Failed() || rc.empty()) {
          return StatusError(StatusCode::kCorrupt,
                             "corrupt TLESDEF2 expression ref_cols");
        }
        ed.ref_cols.push_back(std::move(rc));
      }
      def.expr_defs.push_back(std::move(ed));
    }
    if (ss.fail() || dec.Failed() || !dec.AtEnd()) {
      return StatusError(StatusCode::kCorrupt,
                         "TLESDEF2 trailing or truncated bytes");
    }
    return def;
  } catch (...) {
    return StatusFromCurrentException("DecodeExtendedStatDefV2 failed");
  }
}

std::string RewriteSqlColumnIdent(std::string_view expr_sql,
                                  std::string_view old_col,
                                  std::string_view new_col) {
  std::string out;
  out.reserve(expr_sql.size() + 16);
  const auto is_ident_start = [](unsigned char ch) noexcept {
    return std::isalpha(ch) != 0 || ch == '_';
  };
  const auto is_ident_char = [](unsigned char ch) noexcept {
    return std::isalnum(ch) != 0 || ch == '_';
  };
  size_t i = 0;
  while (i < expr_sql.size()) {
    const char ch = expr_sql[i];
    if (ch == '\'') {
      out.push_back(ch);
      ++i;
      while (i < expr_sql.size()) {
        out.push_back(expr_sql[i]);
        if (expr_sql[i] == '\\' && i + 1 < expr_sql.size()) {
          out.push_back(expr_sql[++i]);
        } else if (expr_sql[i] == '\'') {
          if (i + 1 < expr_sql.size() && expr_sql[i + 1] == '\'') {
            out.push_back(expr_sql[++i]);
          } else {
            ++i;
            break;
          }
        }
        ++i;
      }
      continue;
    }
    if (ch == '"' || ch == '`') {
      const char quote = ch;
      const size_t start = i++;
      std::string unquoted;
      while (i < expr_sql.size()) {
        if (expr_sql[i] == quote) {
          if (i + 1 < expr_sql.size() && expr_sql[i + 1] == quote) {
            unquoted.push_back(quote);
            i += 2;
            continue;
          }
          ++i;
          break;
        }
        unquoted.push_back(expr_sql[i++]);
      }
      size_t peek = i;
      while (peek < expr_sql.size() &&
             std::isspace(static_cast<unsigned char>(expr_sql[peek])) != 0) {
        ++peek;
      }
      if ((peek >= expr_sql.size() || expr_sql[peek] != '(') &&
          IdentifierEquals(unquoted, old_col)) {
        out.push_back(quote);
        out.append(new_col);
        out.push_back(quote);
      } else {
        out.append(expr_sql.substr(start, i - start));
      }
      continue;
    }
    if (is_ident_start(static_cast<unsigned char>(ch))) {
      const size_t start = i++;
      while (i < expr_sql.size() &&
             is_ident_char(static_cast<unsigned char>(expr_sql[i]))) {
        ++i;
      }
      const std::string_view tok = expr_sql.substr(start, i - start);
      size_t peek = i;
      while (peek < expr_sql.size() &&
             std::isspace(static_cast<unsigned char>(expr_sql[peek])) != 0) {
        ++peek;
      }
      const bool is_call = peek < expr_sql.size() && expr_sql[peek] == '(';
      if (!is_call && IdentifierEquals(tok, old_col)) {
        out.append(new_col);
      } else {
        out.append(tok);
      }
      continue;
    }
    out.push_back(ch);
    ++i;
  }
  return out;
}

StatusOr<std::string> EncodeForeignKeysV1(
    const std::vector<TableForeignKey>& fks) {
  if (fks.empty() || fks.size() > kMaxForeignKeysPerTable) {
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid table foreign key count");
  }
  std::string out;
  Encoder enc(out);
  enc << kForeignKeyDefMagicV1 << static_cast<slot_t>(fks.size());
  for (const TableForeignKey& fk : fks) {
    if (fk.child_columns.empty() || fk.child_columns.size() > 16 ||
        fk.parent_columns.size() != fk.child_columns.size() ||
        fk.parent_table.empty()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "invalid TLFKDEF1 foreign key entry");
    }
    enc << std::string_view(fk.name)
        << static_cast<slot_t>(fk.child_columns.size());
    for (const std::string& c : fk.child_columns) {
      if (c.empty()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "empty child column in FOREIGN KEY");
      }
      enc << std::string_view(c);
    }
    enc << std::string_view(fk.parent_table);
    for (const std::string& c : fk.parent_columns) {
      if (c.empty()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "empty parent column in FOREIGN KEY");
      }
      enc << std::string_view(c);
    }
    const uint8_t enforced_b = fk.enforced ? uint8_t{1} : uint8_t{0};
    const uint8_t reserved_zero = 0;
    enc << enforced_b << reserved_zero << reserved_zero;
  }
  RETURN_IF_FAIL(enc.GetStatus());
  return out;
}

StatusOr<std::vector<TableForeignKey>> DecodeForeignKeysV1(
    std::string_view encoded) {
  try {
    detail::StringViewBuffer buf(encoded);
    std::istream ss(&buf);
    Decoder dec(ss);
    uint64_t magic = 0;
    slot_t count = 0;
    dec >> magic >> count;
    if (ss.fail() || dec.Failed() || magic != kForeignKeyDefMagicV1 ||
        count == 0 || count > kMaxForeignKeysPerTable) {
      return StatusError(StatusCode::kCorrupt,
                         "corrupt TLFKDEF1 foreign key header");
    }
    std::vector<TableForeignKey> out;
    out.reserve(count);
    for (slot_t i = 0; i < count; ++i) {
      TableForeignKey fk;
      slot_t ncols = 0;
      dec >> fk.name >> ncols;
      if (ss.fail() || dec.Failed() || ncols == 0 || ncols > 16) {
        return StatusError(StatusCode::kCorrupt,
                           "corrupt TLFKDEF1 foreign key column count");
      }
      fk.child_columns.reserve(ncols);
      for (slot_t j = 0; j < ncols; ++j) {
        std::string c;
        dec >> c;
        if (ss.fail() || dec.Failed() || c.empty()) {
          return StatusError(StatusCode::kCorrupt,
                             "corrupt TLFKDEF1 child column");
        }
        fk.child_columns.push_back(std::move(c));
      }
      dec >> fk.parent_table;
      if (ss.fail() || dec.Failed() || fk.parent_table.empty()) {
        return StatusError(StatusCode::kCorrupt,
                           "corrupt TLFKDEF1 parent table");
      }
      fk.parent_columns.reserve(ncols);
      for (slot_t j = 0; j < ncols; ++j) {
        std::string c;
        dec >> c;
        if (ss.fail() || dec.Failed() || c.empty()) {
          return StatusError(StatusCode::kCorrupt,
                             "corrupt TLFKDEF1 parent column");
        }
        fk.parent_columns.push_back(std::move(c));
      }
      uint8_t enforced_b = 0;
      uint8_t on_delete = 0;
      uint8_t on_update = 0;
      dec >> enforced_b >> on_delete >> on_update;
      if (ss.fail() || dec.Failed() || enforced_b > 1 || on_delete != 0 ||
          on_update != 0) {
        return StatusError(StatusCode::kCorrupt,
                           "corrupt TLFKDEF1 flags or reserved action byte");
      }
      fk.enforced = (enforced_b == 1);
      out.push_back(std::move(fk));
    }
    if (ss.fail() || dec.Failed() || !dec.AtEnd()) {
      return StatusError(StatusCode::kCorrupt,
                         "TLFKDEF1 trailing or truncated bytes");
    }
    return out;
  } catch (...) {
    return StatusFromCurrentException("DecodeForeignKeysV1 failed");
  }
}

constexpr size_t kMaxCheckConstraintNameBytes = 256;
constexpr size_t kMaxCheckConstraintSqlBytes = 8192;

StatusOr<std::string> EncodeCheckConstraintsV1(
    const std::vector<TableCheckConstraint>& checks) {
  if (checks.empty() || checks.size() > kMaxCheckConstraintsPerTable) {
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid table CHECK constraint count");
  }
  std::string out;
  Encoder enc(out);
  enc << kCheckConstraintDefMagicV1 << static_cast<slot_t>(checks.size());
  for (const TableCheckConstraint& ck : checks) {
    if (ck.name.size() > kMaxCheckConstraintNameBytes || ck.expr_sql.empty() ||
        ck.expr_sql.size() > kMaxCheckConstraintSqlBytes ||
        ck.expr_blob.empty() ||
        ck.expr_blob.size() > kMaxCheckConstraintBlobBytes) {
      return StatusError(StatusCode::kInvalidArgument,
                         "invalid TLCHKDF1 CHECK constraint entry");
    }
    const uint8_t reserved_flags = 0;
    enc << std::string_view(ck.name) << std::string_view(ck.expr_sql)
        << std::string_view(ck.expr_blob) << reserved_flags;
  }
  RETURN_IF_FAIL(enc.GetStatus());
  return out;
}

StatusOr<std::vector<TableCheckConstraint>> DecodeCheckConstraintsV1(
    std::string_view encoded) {
  try {
    detail::StringViewBuffer buf(encoded);
    std::istream ss(&buf);
    Decoder dec(ss);
    uint64_t magic = 0;
    slot_t count = 0;
    dec >> magic >> count;
    if (ss.fail() || dec.Failed() || magic != kCheckConstraintDefMagicV1 ||
        count == 0 || count > kMaxCheckConstraintsPerTable) {
      return StatusError(StatusCode::kCorrupt,
                         "corrupt TLCHKDF1 CHECK constraint header");
    }
    std::vector<TableCheckConstraint> out;
    out.reserve(count);
    for (slot_t i = 0; i < count; ++i) {
      TableCheckConstraint ck;
      uint8_t flags = 0;
      dec >> ck.name >> ck.expr_sql >> ck.expr_blob >> flags;
      if (ss.fail() || dec.Failed() ||
          ck.name.size() > kMaxCheckConstraintNameBytes ||
          ck.expr_sql.empty() ||
          ck.expr_sql.size() > kMaxCheckConstraintSqlBytes ||
          ck.expr_blob.empty() ||
          ck.expr_blob.size() > kMaxCheckConstraintBlobBytes || flags != 0) {
        return StatusError(StatusCode::kCorrupt,
                           "corrupt TLCHKDF1 CHECK constraint entry");
      }
      out.push_back(std::move(ck));
    }
    if (ss.fail() || dec.Failed() || !dec.AtEnd()) {
      return StatusError(StatusCode::kCorrupt,
                         "TLCHKDF1 trailing or truncated bytes");
    }
    return out;
  } catch (...) {
    return StatusFromCurrentException("DecodeCheckConstraintsV1 failed");
  }
}

void RunTestHook(std::mutex& mu, const std::function<void()>& hook_member) {
  std::function<void()> hook;
  {
    std::scoped_lock lock(mu);
    hook = hook_member;
  }
  if (hook) {
    hook();
  }
}

void RecordCleanupFailure(TransactionContext& ctx, std::string_view scope,
                          std::string_view operation, const Status& status) {
  if (status != Status::kSuccess) {
    LOG(WARN) << scope << " compensation " << operation
              << " failed: " << status;
    ctx.txn_.MarkFailed();
  }
}

void ClearIncarnationVectorState(TableIncarnation& inc,
                                 const std::vector<slot_t>& cols) {
  inc.SetSplitVectorBuiltGen(std::numeric_limits<uint64_t>::max());
  for (const slot_t col_idx : cols) {
    inc.SetSplitVectorReaderRaw(static_cast<uint32_t>(col_idx), nullptr);
  }
}

StatusOr<Table> GetTableWithNotFoundMsg(Database& db, TransactionContext& ctx,
                                        std::string_view name) {
  StatusOr<Table> tbl_or = db.GetTable(ctx, name);
  if (!tbl_or.HasValue() && tbl_or.GetStatus() == Status::kNotExists &&
      tbl_or.GetStatus().GetMessage().empty()) {
    return Err(StatusCode::kNotExists,
               "table " + std::string(name) + " not found");
  }
  return tbl_or;
}

Status DestroyRowPageChain(PageManager& pm, Transaction& txn,
                           page_id_t first_pid, bool* mutated) {
  std::unordered_set<page_id_t> seen;
  for (page_id_t pid = first_pid; pid != 0;) {
    if (!seen.insert(pid).second) {
      return Err(StatusCode::kCorrupt,
                 "cycle detected while dropping table chain");
    }
    ASSIGN_OR_RETURN(PageRef, page, pm.GetPage(pid));
    if (!page.IsValid()) {
      break;
    }
    const page_id_t next = page->body.row_page.next_page_id_;
    Page* target = &*page;
    page.PageReleaseLatch();
    RETURN_IF_FAIL(pm.DestroyPage(txn, target));
    *mutated = true;
    pid = next;
  }
  return Status::kSuccess;
}

}  // namespace

Status Database::CheckRelationAbsent(TransactionContext& ctx,
                                     std::string_view name,
                                     bool check_ctx_table,
                                     bool check_committed_table,
                                     bool check_view, bool check_matview) {
  auto fail_if_found = [&](const Status& st, std::string_view kind) -> Status {
    if (st == Status::kSuccess) {
      return Err(
          StatusCode::kAlreadyExists,
          std::string(kind) + " " + std::string(name) + " already exists");
    }
    return st == Status::kNotExists ? Status::kSuccess : st;
  };
  if (check_ctx_table) {
    RETURN_IF_FAIL(fail_if_found(GetTable(ctx, name).GetStatus(), "table"));
  }
  if (check_committed_table) {
    TransactionContext fresh_ro = BeginReadOnlyContext();
    ASSIGN_OR_RETURN(bool, committed, TableExists(fresh_ro, name));
    if (committed) {
      return Err(StatusCode::kAlreadyExists,
                 "table " + std::string(name) + " already exists");
    }
  }
  if (check_view) {
    RETURN_IF_FAIL(
        fail_if_found(GetViewDefinition(ctx, name).GetStatus(), "view"));
  }
  if (check_matview) {
    RETURN_IF_FAIL(
        fail_if_found(GetMaterializedViewDefinition(ctx, name).GetStatus(),
                      "materialized view"));
  }
  return Status::kSuccess;
}

void Database::EraseMatchingIncarnation(
    std::string_view canonical,
    const std::shared_ptr<TableIncarnation>& incarnation) {
  std::scoped_lock incarnation_lock(table_incarnations_mu_);
  if (const auto it = table_incarnations_.find(canonical);
      it != table_incarnations_.end() && it->second == incarnation) {
    table_incarnations_.erase(it);
  }
}

Status Database::CheckNoForeignKeyReferencesImpl(
    Transaction& scan_txn, std::string_view action, std::string_view canonical,
    std::optional<std::string_view> column_filter,
    std::optional<txn_id_t> skip_dropped_by_txn) {
  auto check_enforced_list =
      [&](std::string_view child_name,
          const std::vector<TableForeignKey>& fks) -> Status {
    if (!column_filter.has_value() && action == "drop table" &&
        IdentifierEquals(child_name, canonical)) {
      return Status::kSuccess;
    }
    for (const TableForeignKey& fk : fks) {
      if (!fk.enforced || !IdentifierEquals(fk.parent_table, canonical)) {
        continue;
      }
      if (skip_dropped_by_txn.has_value()) {
        std::shared_ptr<TableIncarnation> other_incarnation;
        {
          std::shared_lock incarnation_lock(table_incarnations_mu_);
          for (const auto& [nm, inc] : table_incarnations_) {
            if (IdentifierEquals(nm, child_name)) {
              other_incarnation = inc;
              break;
            }
          }
        }
        if (other_incarnation != nullptr && !other_incarnation->IsLive() &&
            other_incarnation->IsLiveOrDroppedBy(*skip_dropped_by_txn)) {
          return Status::kSuccess;
        }
      }
      if (!column_filter.has_value()) {
        return Err(StatusCode::kConflicts,
                   "cannot " + std::string(action) + " " +
                       std::string(canonical) + " because table " +
                       std::string(child_name) +
                       " has a FOREIGN KEY referencing it");
      }
      if (std::ranges::any_of(fk.parent_columns, [&](const std::string& col) {
            return IdentifierEquals(col, *column_filter);
          })) {
        return Err(StatusCode::kConflicts,
                   "cannot " + std::string(*column_filter) +
                       " because a FOREIGN KEY references it");
      }
    }
    return Status::kSuccess;
  };
  BPlusTreeIterator fn_iter = functions_.Begin(scan_txn);
  for (; fn_iter.IsValid(); ++fn_iter) {
    const std::string& k = fn_iter.Key();
    if (!k.starts_with(kForeignKeyPrefix)) {
      continue;
    }
    std::string payload;
    if (skip_dropped_by_txn.has_value()) {
      StatusOr<std::string> vis = functions_.ReadVisible(scan_txn, k);
      if (vis.GetStatus() == Status::kNotExists) {
        continue;
      }
      if (!vis.HasValue()) {
        return vis.GetStatus();
      }
      payload = vis.MoveValue();
    } else {
      payload = fn_iter.Value();
    }
    ASSIGN_OR_RETURN(std::vector<TableForeignKey>, fks,
                     DecodeForeignKeysV1(payload));
    RETURN_IF_FAIL(
        check_enforced_list(k.substr(kForeignKeyPrefix.size()), fks));
  }
  RETURN_IF_FAIL(fn_iter.GetStatus());
  std::vector<std::pair<std::string, std::vector<TableForeignKey>>> temp_copy;
  {
    std::scoped_lock tlock(temp_meta_mu_);
    temp_copy.reserve(temp_foreign_keys_.size());
    for (const auto& [nm, fks] : temp_foreign_keys_) {
      temp_copy.emplace_back(nm, fks);
    }
  }
  for (const auto& [nm, fks] : temp_copy) {
    RETURN_IF_FAIL(check_enforced_list(nm, fks));
  }
  return Status::kSuccess;
}

Status Database::CheckNoForeignKeyReferences(
    TransactionContext& ctx, std::string_view action,
    std::string_view canonical, std::optional<std::string_view> column_filter) {
  return CheckNoForeignKeyReferencesImpl(ctx.txn_, action, canonical,
                                         column_filter, std::nullopt);
}

Status Database::CheckNoViewsReferencing(
    TransactionContext& ctx, std::string_view action,
    std::string_view canonical, std::optional<std::string_view> column_filter) {
  auto scan_list = [&](const StatusOr<std::vector<std::string>>& names_or,
                       bool is_mv) -> Status {
    RETURN_IF_FAIL(names_or.GetStatus());
    for (const std::string& vname : names_or.Value()) {
      if (is_mv && IdentifierEquals(vname, canonical)) {
        continue;
      }
      const auto def = is_mv ? GetMaterializedViewDefinition(ctx, vname)
                             : GetViewDefinition(ctx, vname);
      if (def.GetStatus() == Status::kNotExists) {
        continue;
      }
      RETURN_IF_FAIL(def.GetStatus());
      const bool refs =
          column_filter.has_value()
              ? ViewSqlReferencesColumn(def.Value(), canonical, *column_filter)
              : ViewSqlReferencesTable(def.Value(), canonical);
      if (refs) {
        return Err(
            StatusCode::kConflicts,
            "cannot " + std::string(action) + " " +
                std::string(column_filter.value_or(canonical)) +
                (is_mv ? " because materialized view " : " because view ") +
                vname + " references it");
      }
    }
    return Status::kSuccess;
  };
  RETURN_IF_FAIL(scan_list(ListViewDefinitions(ctx), /*is_mv=*/false));
  return scan_list(ListMaterializedViewDefinitions(ctx), /*is_mv=*/true);
}

namespace {

bool TableCatalogMatches(const Table& latest, const Table& base,
                         size_t added_indexes, size_t added_search,
                         size_t added_vector) {
  if (latest.FirstPageId() != base.FirstPageId() ||
      latest.GetSchema() != base.GetSchema() ||
      latest.IndexCount() + added_indexes != base.IndexCount() ||
      latest.SearchIndexCount() + added_search != base.SearchIndexCount() ||
      latest.VectorIndexCount() + added_vector != base.VectorIndexCount()) {
    return false;
  }
  for (size_t i = 0; i < latest.IndexCount(); ++i) {
    if (latest.GetIndex(i).Root() != base.GetIndex(i).Root() ||
        latest.GetIndex(i).sc_ != base.GetIndex(i).sc_) {
      return false;
    }
  }
  for (size_t i = 0; i < latest.SearchIndexCount(); ++i) {
    if (latest.GetSearchIndex(i).Root() != base.GetSearchIndex(i).Root() ||
        latest.GetSearchIndex(i).sc_ != base.GetSearchIndex(i).sc_) {
      return false;
    }
  }
  for (size_t i = 0; i < latest.VectorIndexCount(); ++i) {
    if (latest.GetVectorIndex(i).sc != base.GetVectorIndex(i).sc) {
      return false;
    }
  }
  return true;
}

}  // namespace

Status Database::CheckPreBuildCatalogMatches(
    std::string_view canonical, const Table& tbl,
    uint64_t pre_build_incarnation, size_t added_indexes, size_t added_search,
    size_t added_vector, std::string_view retry_ctx,
    std::optional<std::string_view> dup_check_name) {
  TransactionContext fresh_ctx = BeginReadOnlyContext();
  StatusOr<Table> latest_or = GetTable(fresh_ctx, canonical);
  if (!latest_or.HasValue() ||
      latest_or.Value().IncarnationState() != tbl.IncarnationState() ||
      latest_or.Value().incarnation_ != pre_build_incarnation ||
      !TableCatalogMatches(latest_or.Value(), tbl, added_indexes, added_search,
                           added_vector) ||
      (dup_check_name.has_value() &&
       HasIndexNamedIgnoreCase(latest_or.Value(), *dup_check_name))) {
    return Err(StatusCode::kConflicts,
               "table metadata changed concurrently while creating " +
                   std::string(retry_ctx) + "; retry");
  }
  return Status::kSuccess;
}

StatusOr<bool> Database::HasTableCaseInsensitive(Transaction& txn,
                                                 std::string_view name,
                                                 bool check_direct_read) {
  if (check_direct_read) {
    auto read_result = catalog_.Read(txn, name);
    if (read_result.HasValue()) {
      return true;
    }
    if (read_result.GetStatus() != Status::kNotExists) {
      return read_result.GetStatus();
    }
  }
  BPlusTreeIterator iter = catalog_.Begin(txn);
  for (; iter.IsValid(); ++iter) {
    if (IdentifierEquals(iter.Key(), name)) {
      return true;
    }
  }
  RETURN_IF_FAIL(iter.GetStatus());
  return false;
}

void Database::UpdateCtxTableCache(TransactionContext& ctx,
                                   std::string_view canonical, Table tbl) {
  std::scoped_lock cache_lock(ctx.CacheMutex());
  EraseCaseVariants(ctx.tables_, canonical);
  ctx.tables_[AsciiToLower(canonical)] =
      std::make_shared<Table>(std::move(tbl));
}

void Database::RecordTlcsProbed(
    page_id_t first_pid, const std::shared_ptr<TableIncarnation>& incarnation) {
  std::unique_lock attach_lock(tlcs_attach_mu_);
  if (incarnation == nullptr || incarnation->IsLive()) {
    tlcs_probed_pids_.insert(first_pid);
    if (incarnation != nullptr) {
      incarnation->MarkTlcsProbed();
    }
  }
}

void Database::BindPendingIncarnation(
    Transaction& txn, std::string_view name,
    std::shared_ptr<TableIncarnation> incarnation) {
  const txn_id_t txn_id = txn.ID();
  bool register_hook = false;
  bool had_existing = false;
  std::shared_ptr<TableIncarnation> bound_inc = incarnation;
  {
    std::scoped_lock incarnation_lock(table_incarnations_mu_);
    had_existing = table_incarnations_.contains(name);
    auto [txn_it, inserted_txn] =
        pending_incarnation_restores_.try_emplace(txn_id);
    register_hook = inserted_txn;
    auto& restores = txn_it->second;
    const std::string name_str(name);
    if (auto restore_it = restores.find(name_str);
        restore_it == restores.end()) {
      std::optional<std::shared_ptr<TableIncarnation>> original;
      if (const auto existing_it = table_incarnations_.find(name);
          existing_it != table_incarnations_.end()) {
        original = existing_it->second;
      }
      restores.emplace(
          name_str, PendingIncarnationRestore{.original = std::move(original),
                                              .latest = incarnation});
    } else {
      restore_it->second.latest = incarnation;
    }
    table_incarnations_[name_str] = std::move(incarnation);
  }
  if (had_existing) {
    // Replacing an existing name in table_incarnations_ (e.g. DROP+CREATE or
    // RENAME over a prior table) can expose this incarnation to concurrent
    // readers of the old catalog entry, so keep the commit-time layout bump.
    txn.ClearCreatedTableUnshared(bound_inc);
  }
  if (register_hook) {
    txn.AddFinishHook(MakeFinishHook([this, txn_id](TransactionStatus status) {
      std::scoped_lock incarnation_lock(table_incarnations_mu_);
      const auto txn_it = pending_incarnation_restores_.find(txn_id);
      if (txn_it == pending_incarnation_restores_.end()) {
        return;
      }
      if (status == TransactionStatus::kAborted) {
        for (const auto& [tbl_name, restore] : txn_it->second) {
          if (const auto it = table_incarnations_.find(tbl_name);
              it != table_incarnations_.end() && it->second == restore.latest) {
            if (restore.original.has_value()) {
              it->second = *restore.original;
            } else {
              table_incarnations_.erase(it);
            }
          }
        }
      }
      pending_incarnation_restores_.erase(txn_it);
    }));
  }
}

void Database::MarkCatalogMutated(TransactionContext& ctx) {
  ctx.txn_.MarkCatalogDirty();
}

StatusOr<Table> Database::CreateTable(TransactionContext& ctx,
                                      const Schema& schema) {
  if (!schema.HasSupportedColumnCount()) {
    return Err(StatusCode::kTooBigData, "too many columns in table");
  }
  RETURN_IF_FAIL(ValidateNonReservedTempTableName(schema.Name()));
  std::scoped_lock lock(catalog_mu_);
  ASSIGN_OR_RETURN(bool, exists,
                   HasTableCaseInsensitive(ctx.txn_, schema.Name(),
                                           /*check_direct_read=*/true));
  if (exists) {
    return Err(StatusCode::kAlreadyExists,
               "table " + std::string(schema.Name()) + " already exists");
  }
  RETURN_IF_FAIL(
      CheckRelationAbsent(ctx, schema.Name(), false, false, true, true));
  for (slot_t i = 0; i < schema.ColumnCount(); ++i) {
    if (schema.GetColumn(i).GetConstraint().ctype == Constraint::kForeign) {
      return Err(StatusCode::kInvalidArgument,
                 "column-level Constraint::kForeign is retired; use "
                 "SetTableForeignKeys (TLFKDEF1)");
    }
  }
  ASSIGN_OR_RETURN(
      PageRef, table_page,
      storage_->pm_->AllocateNewPage(ctx.txn_, PageType::kRowPage));
  Table new_table(schema, table_page->PageID(), SchemaEpoch());
  TableStatistics new_stat(schema);
  table_page.PageUnlock();
  {
    std::unique_lock attach_lock(tlcs_attach_mu_);
    tlcs_probed_pids_.erase(new_table.first_pid_);
  }
  bool catalog_inserted = false;
  const auto unwind_allocation = [&](Status failure) -> Status {
    const auto record_cleanup = [&](std::string_view op, const Status& st) {
      RecordCleanupFailure(ctx, "CreateTable", op, st);
    };
    if (catalog_inserted) {
      record_cleanup("catalog", catalog_.Delete(ctx.txn_, schema.Name()));
      std::ignore =
          DeleteTableStatistics(statistics_, ctx.txn_, schema.Name(),
                                schema.ColumnCount(), nullptr, record_cleanup);
    }
    for (size_t i = 0; i < new_table.IndexCount(); ++i) {
      record_cleanup("index",
                     LsmIndex(new_table.GetIndex(i).Root()).Destroy(ctx.txn_));
    }
    if (auto page = storage_->pm_->GetPage(new_table.first_pid_);
        page.HasValue()) {
      Page* target = &*page.Value();
      page.Value().PageReleaseLatch();
      record_cleanup("table page",
                     storage_->pm_->DestroyPage(ctx.txn_, target));
    } else {
      record_cleanup("table page lookup", page.GetStatus());
    }
    return failure;
  };

  for (slot_t i = 0; i < schema.ColumnCount(); ++i) {
    const Column& col = schema.GetColumn(i);
    if (col.GetConstraint().IsUnique()) {
      const IndexSchema new_idx(
          std::string(schema.Name()) + "|" + col.Name().ToString(), {i}, {});
      if (const Status st = new_table.CreateIndex(ctx.txn_, new_idx);
          st != Status::kSuccess) {
        return unwind_allocation(st);
      }
    }
  }
  const auto encoded = TryEncode(new_table);
  if (!encoded.HasValue()) {
    return unwind_allocation(encoded.GetStatus());
  }
  if (const Status st =
          catalog_.Insert(ctx.txn_, schema.Name(), encoded.Value());
      st != Status::kSuccess) {
    return unwind_allocation(st);
  }
  catalog_inserted = true;
  if (const Status st =
          WriteSplitStatistics(statistics_, ctx.txn_, schema.Name(), new_stat);
      st != Status::kSuccess) {
    return unwind_allocation(st);
  }
  if (storage_ != nullptr && new_table.incarnation_state_ != nullptr) {
    new_table.incarnation_state_->SetSplitVectorPrefix(
        storage_->DBName() + ".vsplit." + std::string(schema.Name()) + ".");
    new_table.incarnation_state_->SetSplitVectorBuiltGen(
        std::numeric_limits<uint64_t>::max());
  }
  ctx.txn_.NoteTableCreated(new_table.FirstPageId(),
                            new_table.incarnation_state_, /*unshared=*/true);
  BindPendingIncarnation(ctx.txn_, schema.Name(), new_table.incarnation_state_);
  new_table.SetForeignKeys({});
  MarkCatalogMutated(ctx);
  return new_table;
}

Status Database::DropTable(TransactionContext& ctx,
                           std::string_view schema_name) {
  std::string canonical;
  std::shared_ptr<TableIncarnation> incarnation;
  std::unique_ptr<TableDropRollback> rollback;
  {
    std::scoped_lock lock(catalog_mu_);
    ASSIGN_OR_RETURN(Table, tbl, GetTable(ctx, schema_name));
    canonical = tbl.GetSchema().Name();
    RETURN_IF_FAIL(CheckNoForeignKeyReferences(ctx, "drop table", canonical));
    incarnation = tbl.incarnation_state_;
    if (incarnation == nullptr || !incarnation->BeginDrop(ctx.txn_.ID())) {
      return Status::kConflicts;
    }
    const std::string tlcs_path =
        tbl.FirstPageId() != 0
            ? TlcsPathForTable(storage_->DBName(), tbl.FirstPageId())
            : std::string();
    const FileIdentity tlcs_id = CaptureFileIdentity(tlcs_path);
    std::vector<TlcsSidecarTarget> tlcs_sidecars =
        CollectTlcsSidecars(tlcs_path);
    auto hook_state = std::make_shared<std::atomic<bool>>(true);
    rollback =
        std::make_unique<TableDropRollback>(&ctx.txn_, incarnation, hook_state);
    std::vector<slot_t> vsplit_cols = CollectVectorColumns(tbl.GetSchema());
    const std::string hnsw_db_prefix =
        storage_ != nullptr ? storage_->DBName() : std::string();
    const std::string vsplit_prefix =
        storage_ != nullptr ? (hnsw_db_prefix + ".vsplit." + canonical + ".")
                            : std::string();
    const page_id_t hook_first_pid = tbl.FirstPageId();
    Logger* hook_logger = storage_->logger_.get();
    PageManager* hook_pm = storage_->pm_.get();
    ctx.txn_.AddFinishHook(MakeFinishHook(
        [this, canonical, incarnation, hook_state, tlcs_path, tlcs_id,
         hook_logger, hook_pm, hook_first_pid, hnsw_db_prefix, vsplit_prefix,
         vsplit_cols = std::move(vsplit_cols),
         tlcs_sidecars =
             std::move(tlcs_sidecars)](TransactionStatus status) noexcept {
          if (incarnation == nullptr ||
              !hook_state->exchange(false, std::memory_order_acq_rel)) {
            return;
          }
          if (status == TransactionStatus::kAborted) {
            incarnation->AbortDrop();
            return;
          }
          if (status != TransactionStatus::kCommitted) {
            return;
          }
          incarnation->CommitDrop();
          incarnation->ClearTlcsProbed();
          incarnation->SetBackingTLCSStoreRaw(nullptr);
          incarnation->SetLSTableStoreRaw(nullptr);
          incarnation->SetProjectedLSTableStoreRaw(nullptr);
          {
            const std::string f_key = AsciiToLower(canonical);
            std::scoped_lock f_lock(stats_freshness_mu_);
            if (auto it = stats_freshness_.find(f_key);
                it != stats_freshness_.end()) {
              if (it->second.needs_auto_analyze) {
                DecrementPendingHint(pending_auto_analyze_hint_);
              }
              if (it->second.committed_mutations > 0) {
                DecrementPendingHint(dirty_tables_hint_);
              }
              stats_freshness_.erase(it);
            }
          }
          stats_freshness_cv_.notify_all();
          const auto swallow = [](auto&& fn) noexcept {
            bool ok = true;
            try {
              fn();
            } catch (...) {
              ok = false;
            }
            (void)ok;
          };
          swallow(
              [&] { ClearIncarnationVectorState(*incarnation, vsplit_cols); });
          if (!vsplit_prefix.empty()) {
            swallow([&] { RemoveVsplitFiles(vsplit_prefix, vsplit_cols); });
          }
          swallow([&] { EraseMatchingIncarnation(canonical, incarnation); });
          if (hook_first_pid != 0) {
            swallow([&] {
              std::unique_lock attach_lock(tlcs_attach_mu_);
              tlcs_probed_pids_.erase(hook_first_pid);
            });
          }
          swallow([&] {
            Table::ClearPersistedHnswAnchor(incarnation.get());
            Table::RemoveTableHnswSidecars(hnsw_db_prefix, hook_first_pid);
          });
          if (hook_pm != nullptr && hook_first_pid != 0) {
            swallow([&] { hook_pm->ForgetTableTail(hook_first_pid); });
          }
          UnlinkTlcsIfDurable(hook_logger, tlcs_path, tlcs_id, tlcs_sidecars);
        }));
    MarkCatalogMutated(ctx);
  }
  if (!incarnation->WaitForQuiescence(ctx.txn_.ID())) {
    return Status::kConflicts;
  }
  ASSIGN_OR_RETURN(Table, preflight, GetTable(ctx, canonical));
  RETURN_IF_FAIL(storage_->pm_->WaitForTableTailQuiescence(preflight.first_pid_,
                                                           ctx.txn_.ID()));

  page_id_t first_pid = 0;
  std::vector<page_id_t> index_roots;
  bool any_destructive_mutation = false;
  const auto fail_drop = [&](Status st) -> Status {
    if (any_destructive_mutation) {
      ctx.txn_.MarkFailed();
    }
    return st;
  };
  {
    std::scoped_lock lock(catalog_mu_);
    ASSIGN_OR_RETURN(Table, current, GetTable(ctx, canonical));
    if (current.incarnation_state_ != incarnation) {
      return Status::kConflicts;
    }
    Transaction fresh_ro = storage_->BeginReadOnly();
    RETURN_IF_FAIL(CheckNoForeignKeyReferencesImpl(
        fresh_ro, "drop table", canonical, std::nullopt, ctx.txn_.ID()));
    const Schema& schema = current.GetSchema();
    first_pid = current.first_pid_;
    index_roots.reserve(current.IndexCount() + current.SearchIndexCount());
    for (size_t i = 0; i < current.IndexCount(); ++i) {
      index_roots.push_back(current.GetIndex(i).Root());
    }
    for (size_t i = 0; i < current.SearchIndexCount(); ++i) {
      index_roots.push_back(current.GetSearchIndex(i).Root());
    }
    if (const Status st = DeleteTableStatistics(statistics_, ctx.txn_,
                                                canonical, schema.ColumnCount(),
                                                &any_destructive_mutation);
        !st.ok()) {
      return fail_drop(st);
    }
    if (const Status st = DeleteExtendedStatisticsForTableLocked(
            ctx, canonical, &any_destructive_mutation);
        !st.ok()) {
      return fail_drop(st);
    }
    if (const Status st = DeleteForeignKeysForDroppedTableLocked(
            ctx, canonical, &any_destructive_mutation);
        !st.ok()) {
      return fail_drop(st);
    }
    if (const Status st = DeleteCheckConstraintsForTableLocked(
            ctx, canonical, &any_destructive_mutation);
        !st.ok()) {
      return fail_drop(st);
    }
    if (const Status cst = catalog_.Delete(ctx.txn_, canonical);
        cst != Status::kSuccess) {
      return fail_drop(cst);
    }
    any_destructive_mutation = true;
  }
  RunTestHook(test_hook_mu_, before_drop_table_destroy_hook_for_test_);
  if (const Status st = DestroyRowPageChain(*storage_->pm_, ctx.txn_, first_pid,
                                            &any_destructive_mutation);
      !st.ok()) {
    return fail_drop(st);
  }
  {
    auto index_write_guards = ctx.txn_.AcquireIndexWriteGuards(index_roots);
    for (const page_id_t root : index_roots) {
      if (const Status dst = LsmIndex(root).Destroy(ctx.txn_);
          dst != Status::kSuccess) {
        return fail_drop(dst);
      }
      any_destructive_mutation = true;
    }
  }
  ctx.txn_.NoteTableDropped(first_pid);
  ctx.EraseCachedRelation(canonical);
  rollback->Dismiss();
  return Status::kSuccess;
}

namespace {

std::vector<std::string> DecodeViewIndex(std::string_view record) {
  std::vector<std::string> names;
  for (size_t start = 0; start <= record.size();) {
    const size_t newline = record.find('\n', start);
    const std::string_view piece = newline == std::string_view::npos
                                       ? record.substr(start)
                                       : record.substr(start, newline - start);
    if (!piece.empty()) {
      names.emplace_back(piece);
    }
    if (newline == std::string_view::npos) {
      break;
    }
    start = newline + 1;
  }
  return names;
}

Status MutateViewIndex(BPlusTree& functions, TransactionContext& ctx,
                       std::string_view name, bool add,
                       std::optional<std::string>* previous_out,
                       bool* changed_out) {
  const std::string lowered = AsciiToLower(name);
  StatusOr<std::string> index =
      functions.ReadVisible(ctx.txn_, std::string(Database::kViewIndexKey));
  if (!index.HasValue() && index.GetStatus() != Status::kNotExists) {
    return index.GetStatus();
  }
  std::vector<std::string> names;
  if (index.HasValue()) {
    *previous_out = index.Value();
    names = DecodeViewIndex(index.Value());
  }
  if (add) {
    *changed_out = std::ranges::find(names, lowered) == names.end();
    if (*changed_out) {
      names.push_back(lowered);
    }
  } else {
    *changed_out = std::erase(names, lowered) > 0;
  }
  if (!*changed_out) {
    return Status::kSuccess;
  }
  std::string encoded;
  for (const std::string& n : names) {
    encoded += n;
    encoded += '\n';
  }
  const Status st =
      ReplaceTreeKey(functions, ctx.txn_, Database::kViewIndexKey, encoded);
  if (st != Status::kSuccess && previous_out->has_value()) {
    std::ignore = functions.Insert(
        ctx.txn_, std::string(Database::kViewIndexKey), **previous_out);
  }
  return st;
}

}  // namespace

Status Database::PutMaterializedViewDefinition(TransactionContext& ctx,
                                               std::string_view name,
                                               std::string_view query_text) {
  std::scoped_lock lock(catalog_mu_);
  RETURN_IF_FAIL(CheckRelationAbsent(ctx, name, false, false, true, false));
  const std::string key = MaterializedViewKey(name);
  StatusOr<std::string> previous = functions_.ReadVisible(ctx.txn_, key);
  if (previous.GetStatus() != Status::kSuccess &&
      previous.GetStatus() != Status::kNotExists) {
    return previous.GetStatus();
  }
  if (previous.GetStatus() == Status::kNotExists) {
    RETURN_IF_FAIL(CheckRelationAbsent(ctx, name, false, true, false, false));
  } else if (previous.Value() == query_text) {
    return Status::kSuccess;
  }
  RETURN_IF_FAIL(ReplaceTreeKey(functions_, ctx.txn_, key, query_text));
  MarkCatalogMutated(ctx);
  return Status::kSuccess;
}

StatusOr<std::string> Database::GetMaterializedViewDefinition(
    TransactionContext& ctx, std::string_view name) {
  return functions_.ReadVisible(ctx.txn_, MaterializedViewKey(name));
}

void Database::AddMvWatchedTables(
    page_id_t self_first_pid,
    const std::vector<MaterializedViewBaseDep>& deps) {
  std::scoped_lock lock(mv_watch_mu_);
  if (self_first_pid != 0) {
    mv_watched_pids_.insert(self_first_pid);
  }
  for (const auto& dep : deps) {
    if (dep.first_pid != 0) {
      mv_watched_pids_.insert(dep.first_pid);
    }
  }
  if (!mv_watched_pids_.empty()) {
    has_mv_watches_.store(true, std::memory_order_release);
  }
}

bool Database::IsMvWatchedTable(page_id_t first_pid) const {
  if (first_pid == 0 || !has_mv_watches_.load(std::memory_order_acquire)) {
    return false;
  }
  std::scoped_lock lock(mv_watch_mu_);
  return mv_watched_pids_.contains(first_pid);
}

Status Database::PutMaterializedViewMeta(TransactionContext& ctx,
                                         std::string_view name,
                                         const MaterializedViewMeta& meta) {
  ASSIGN_OR_RETURN(std::string, encoded, EncodeMaterializedViewMetaV1(meta));
  {
    std::scoped_lock lock(catalog_mu_);
    RETURN_IF_FAIL(ReplaceTreeKey(functions_, ctx.txn_,
                                  MaterializedViewMetaKey(name), encoded));
    MarkCatalogMutated(ctx);
  }
  AddMvWatchedTables(meta.self_first_pid, meta.base_deps);
  return Status::kSuccess;
}

StatusOr<Database::MaterializedViewMeta> Database::GetMaterializedViewMeta(
    TransactionContext& ctx, std::string_view name) {
  ASSIGN_OR_RETURN(
      std::string, encoded,
      functions_.ReadVisible(ctx.txn_, MaterializedViewMetaKey(name)));
  return DecodeMaterializedViewMetaV1(encoded);
}

StatusOr<uint64_t> Database::GetTableDataEpochLocked(TransactionContext& ctx,
                                                     page_id_t first_pid) {
  if (first_pid == 0) {
    return uint64_t{0};
  }
  StatusOr<std::string> raw =
      functions_.ReadVisible(ctx.txn_, TableDataEpochKey(first_pid));
  if (raw.GetStatus() == Status::kNotExists) {
    return uint64_t{0};
  }
  RETURN_IF_FAIL(raw.GetStatus());
  return DecodeTableDataEpochV1(raw.Value());
}

StatusOr<uint64_t> Database::GetTableDataEpoch(TransactionContext& ctx,
                                               page_id_t first_pid) {
  return GetTableDataEpochLocked(ctx, first_pid);
}

Status Database::BumpTableDataEpochInTxn(TransactionContext& ctx,
                                         page_id_t first_pid) {
  if (first_pid == 0) {
    return Status::kSuccess;
  }
  std::scoped_lock lock(catalog_mu_);
  ASSIGN_OR_RETURN(uint64_t, prev, GetTableDataEpochLocked(ctx, first_pid));
  if (prev == std::numeric_limits<uint64_t>::max()) {
    return StatusError(StatusCode::kIsInfinity, "table data epoch overflow");
  }
  ASSIGN_OR_RETURN(std::string, encoded, EncodeTableDataEpochV1(prev + 1));
  return ReplaceTreeKey(functions_, ctx.txn_, TableDataEpochKey(first_pid),
                        encoded);
}

StatusOr<bool> Database::IsMaterializedViewFresh(
    TransactionContext& ctx, std::string_view name,
    MaterializedViewMeta* meta_out) {
  StatusOr<MaterializedViewMeta> meta_or = GetMaterializedViewMeta(ctx, name);
  if (meta_or.GetStatus() == Status::kNotExists) {
    return false;
  }
  RETURN_IF_FAIL(meta_or.GetStatus());
  const MaterializedViewMeta& meta = meta_or.Value();
  StatusOr<Table> self_tbl = GetTable(ctx, name);
  if (self_tbl.GetStatus() == Status::kNotExists) {
    return false;
  }
  RETURN_IF_FAIL(self_tbl.GetStatus());
  if (self_tbl.Value().FirstPageId() != meta.self_first_pid) {
    return false;
  }
  ASSIGN_OR_RETURN(uint64_t, self_epoch,
                   GetTableDataEpoch(ctx, meta.self_first_pid));
  if (self_epoch != meta.self_data_epoch) {
    return false;
  }
  for (const auto& dep : meta.base_deps) {
    StatusOr<Table> bt = GetTable(ctx, dep.table_name);
    if (bt.GetStatus() == Status::kNotExists) {
      return false;
    }
    RETURN_IF_FAIL(bt.GetStatus());
    if (bt.Value().FirstPageId() != dep.first_pid) {
      return false;
    }
    ASSIGN_OR_RETURN(uint64_t, cur_epoch,
                     GetTableDataEpoch(ctx, dep.first_pid));
    if (cur_epoch != dep.data_epoch) {
      return false;
    }
  }
  if (meta_out != nullptr) {
    *meta_out = meta;
  }
  return true;
}

Status Database::DeleteMaterializedViewDefinition(TransactionContext& ctx,
                                                  std::string_view name) {
  std::scoped_lock lock(catalog_mu_);
  RETURN_IF_FAIL(
      DeleteTreeKeyIfPresent(functions_, ctx.txn_, MaterializedViewKey(name)));
  RETURN_IF_FAIL(DeleteTreeKeyIfPresent(functions_, ctx.txn_,
                                        MaterializedViewMetaKey(name)));
  MarkCatalogMutated(ctx);
  return Status::kSuccess;
}

StatusOr<std::vector<std::string>> Database::ListMaterializedViewDefinitions(
    TransactionContext& ctx) {
  std::vector<std::string> names;
  BPlusTreeIterator iter = functions_.Begin(ctx.txn_);
  for (; iter.IsValid(); ++iter) {
    if (const std::string& key = iter.Key();
        key.starts_with(kMaterializedViewKeyPrefix)) {
      names.emplace_back(key.substr(kMaterializedViewKeyPrefix.size()));
    }
  }
  RETURN_IF_FAIL(iter.GetStatus());
  return names;
}

Status Database::PutViewDefinition(TransactionContext& ctx,
                                   std::string_view name,
                                   std::string_view query_text,
                                   bool replace_existing) {
  std::scoped_lock lock(catalog_mu_);
  RETURN_IF_FAIL(CheckRelationAbsent(ctx, name, true, false, false, true));
  const std::string key = ViewKey(name);
  const auto existing_view = functions_.ReadVisible(ctx.txn_, key);
  if (existing_view.HasValue() && !replace_existing) {
    return Err(StatusCode::kAlreadyExists,
               "view " + std::string(name) + " already exists");
  }
  if (!existing_view.HasValue() &&
      existing_view.GetStatus() != Status::kNotExists) {
    return existing_view.GetStatus();
  }
  std::optional<std::string> previous_index;
  bool index_changed = false;
  if (const Status st = MutateViewIndex(functions_, ctx, name, /*add=*/true,
                                        &previous_index, &index_changed);
      st != Status::kSuccess) {
    MarkCatalogMutated(ctx);
    return st;
  }
  const Status st = ReplaceTreeKey(functions_, ctx.txn_, key, query_text);
  if (st != Status::kSuccess) {
    if (existing_view.HasValue()) {
      std::ignore = functions_.Insert(ctx.txn_, key, existing_view.Value());
    }
    if (index_changed) {
      RestoreTreeKeyBestEffort(
          functions_, ctx.txn_, kViewIndexKey,
          previous_index ? std::optional<std::string_view>(*previous_index)
                         : std::nullopt);
    }
  }
  MarkCatalogMutated(ctx);
  return st;
}

StatusOr<std::string> Database::GetViewDefinition(TransactionContext& ctx,
                                                  std::string_view name) {
  return functions_.ReadVisible(ctx.txn_, ViewKey(name));
}

Status Database::DeleteViewDefinition(TransactionContext& ctx,
                                      std::string_view name) {
  std::scoped_lock lock(catalog_mu_);
  std::optional<std::string> previous_index;
  bool index_changed = false;
  if (const Status st = MutateViewIndex(functions_, ctx, name, /*add=*/false,
                                        &previous_index, &index_changed);
      st != Status::kSuccess) {
    MarkCatalogMutated(ctx);
    return st;
  }
  const Status deleted =
      DeleteTreeKeyIfPresent(functions_, ctx.txn_, ViewKey(name));
  if (deleted != Status::kSuccess && index_changed &&
      previous_index.has_value()) {
    RestoreTreeKeyBestEffort(functions_, ctx.txn_, kViewIndexKey,
                             *previous_index);
  }
  MarkCatalogMutated(ctx);
  return deleted;
}

StatusOr<std::vector<std::string>> Database::ListViewDefinitions(
    TransactionContext& ctx) {
  StatusOr<std::string> index =
      functions_.ReadVisible(ctx.txn_, std::string(kViewIndexKey));
  if (index.GetStatus() == Status::kNotExists) {
    return std::vector<std::string>{};
  }
  RETURN_IF_FAIL(index.GetStatus());
  return DecodeViewIndex(index.Value());
}

Status Database::RenameTable(TransactionContext& ctx,
                             std::string_view from_name,
                             std::string_view to_name) {
  std::scoped_lock lock(catalog_mu_);
  ASSIGN_OR_RETURN(Table, tbl, GetTable(ctx, from_name));
  const std::string canonical(tbl.GetSchema().Name());
  const std::string target(to_name);
  if (target.empty()) {
    return Err(StatusCode::kInvalidArgument,
               "RENAME TO requires a non-empty name");
  }
  RETURN_IF_FAIL(ValidateNonReservedTempTableName(
      target, IsTempTablePhysicalName(AsciiToLower(canonical))));
  if (IdentifierEquals(target, canonical)) {
    return Status::kSuccess;
  }
  StatusOr<TableLease> rename_lease = tbl.AcquireLease(ctx.txn_.ID());
  if (!rename_lease.HasValue()) {
    return Err(StatusCode::kConflicts, "cannot rename table " + canonical +
                                           " because it is being dropped");
  }
  ctx.txn_.AddLiveIncarnationCheck(tbl.incarnation_state_);
  ASSIGN_OR_RETURN(bool, target_exists,
                   HasTableCaseInsensitive(ctx.txn_, target, false));
  if (target_exists) {
    return Err(StatusCode::kAlreadyExists,
               "table " + target + " already exists");
  }
  RETURN_IF_FAIL(CheckRelationAbsent(ctx, target, false, false, true, true));
  RETURN_IF_FAIL(CheckNoForeignKeyReferences(ctx, "rename table", canonical));
  RETURN_IF_FAIL(CheckNoViewsReferencing(ctx, "rename table", canonical));
  Table renamed = tbl;
  renamed.schema_ = tbl.GetSchema().WithName(target);
  ASSIGN_OR_RETURN(TableStatistics, renamed_stats,
                   GetStatistics(ctx, canonical));
  StatusOr<std::string> mv_definition =
      GetMaterializedViewDefinition(ctx, canonical);
  if (mv_definition.GetStatus() != Status::kSuccess &&
      mv_definition.GetStatus() != Status::kNotExists) {
    return mv_definition.GetStatus();
  }
  const bool has_mv_definition = mv_definition.HasValue();
  const std::string mv_text =
      has_mv_definition ? std::move(mv_definition.Value()) : std::string();
  std::optional<std::string> mv_meta_encoded;
  if (has_mv_definition) {
    StatusOr<std::string> raw_meta =
        functions_.ReadVisible(ctx.txn_, MaterializedViewMetaKey(canonical));
    if (raw_meta.HasValue()) {
      mv_meta_encoded = std::move(raw_meta.Value());
    } else if (raw_meta.GetStatus() != Status::kNotExists) {
      return raw_meta.GetStatus();
    }
  }
  ASSIGN_OR_RETURN(std::string, original_encoded, TryEncode(tbl));
  ASSIGN_OR_RETURN(std::string, encoded, TryEncode(renamed));

  bool catalog_target_inserted = false;
  bool catalog_old_deleted = false;
  bool mv_target_inserted = false;
  bool mv_old_deleted = false;
  bool mv_meta_target_inserted = false;
  bool mv_meta_old_deleted = false;
  bool stats_target_written = false;
  bool stats_old_mutated = false;

  const auto unwind_rename = [&](Status failure) -> Status {
    const auto record_cleanup = [&](std::string_view op, const Status& st) {
      RecordCleanupFailure(ctx, "RenameTable", op, st);
    };
    if (stats_old_mutated) {
      record_cleanup("restore old statistics",
                     WriteSplitStatistics(statistics_, ctx.txn_, canonical,
                                          renamed_stats));
    }
    if (stats_target_written) {
      std::ignore =
          DeleteTableStatistics(statistics_, ctx.txn_, target,
                                static_cast<slot_t>(renamed_stats.Columns()),
                                nullptr, record_cleanup);
    }
    if (mv_meta_old_deleted) {
      record_cleanup(
          "restore old mv metadata",
          functions_.Insert(ctx.txn_, MaterializedViewMetaKey(canonical),
                            *mv_meta_encoded));
    }
    if (mv_meta_target_inserted) {
      record_cleanup("delete target mv metadata",
                     DeleteTreeKeyIfPresent(functions_, ctx.txn_,
                                            MaterializedViewMetaKey(target)));
    }
    if (mv_old_deleted) {
      record_cleanup(
          "restore old mv definition",
          functions_.Insert(ctx.txn_, MaterializedViewKey(canonical), mv_text));
    }
    if (mv_target_inserted) {
      record_cleanup("delete target mv definition",
                     DeleteTreeKeyIfPresent(functions_, ctx.txn_,
                                            MaterializedViewKey(target)));
    }
    if (catalog_old_deleted) {
      record_cleanup("restore old catalog entry",
                     catalog_.Insert(ctx.txn_, canonical, original_encoded));
    }
    if (catalog_target_inserted) {
      record_cleanup("delete target catalog entry",
                     DeleteTreeKeyIfPresent(catalog_, ctx.txn_, target));
    }
    MarkCatalogMutated(ctx);
    return failure;
  };

  RETURN_IF_FAIL(catalog_.Insert(ctx.txn_, target, encoded));
  catalog_target_inserted = true;
  if (const Status st = catalog_.Delete(ctx.txn_, canonical); !st.ok()) {
    return unwind_rename(st);
  }
  catalog_old_deleted = true;
  if (has_mv_definition) {
    if (const Status st =
            functions_.Insert(ctx.txn_, MaterializedViewKey(target), mv_text);
        !st.ok()) {
      return unwind_rename(st);
    }
    mv_target_inserted = true;
    const Status removed_mv =
        functions_.Delete(ctx.txn_, MaterializedViewKey(canonical));
    if (removed_mv != Status::kSuccess && removed_mv != Status::kNotExists) {
      return unwind_rename(removed_mv);
    }
    mv_old_deleted = (removed_mv == Status::kSuccess);
    if (mv_meta_encoded.has_value()) {
      if (const Status st = functions_.Insert(
              ctx.txn_, MaterializedViewMetaKey(target), *mv_meta_encoded);
          !st.ok()) {
        return unwind_rename(st);
      }
      mv_meta_target_inserted = true;
      const Status removed_meta =
          functions_.Delete(ctx.txn_, MaterializedViewMetaKey(canonical));
      if (removed_meta != Status::kSuccess &&
          removed_meta != Status::kNotExists) {
        return unwind_rename(removed_meta);
      }
      mv_meta_old_deleted = (removed_meta == Status::kSuccess);
    }
  }
  if (const Status st =
          WriteSplitStatistics(statistics_, ctx.txn_, target, renamed_stats);
      !st.ok()) {
    stats_target_written = true;
    return unwind_rename(st);
  }
  stats_target_written = true;
  if (const Status st = DeleteTableStatistics(
          statistics_, ctx.txn_, canonical,
          static_cast<slot_t>(renamed_stats.Columns()), &stats_old_mutated);
      !st.ok()) {
    return unwind_rename(st);
  }
  if (const Status st =
          RenameExtendedStatisticsTableLocked(ctx, canonical, target);
      !st.ok()) {
    ctx.txn_.MarkFailed();
    return unwind_rename(st);
  }
  if (const Status st = RenameForeignKeysTableLocked(ctx, canonical, target);
      !st.ok()) {
    ctx.txn_.MarkFailed();
    return unwind_rename(st);
  }
  if (const Status st =
          RenameCheckConstraintsTableLocked(ctx, canonical, target);
      !st.ok()) {
    ctx.txn_.MarkFailed();
    return unwind_rename(st);
  }
  std::shared_ptr<TableIncarnation> renamed_incarnation;
  {
    std::shared_lock incarnation_lock(table_incarnations_mu_);
    if (const auto state = table_incarnations_.find(canonical);
        state != table_incarnations_.end()) {
      renamed_incarnation = state->second;
    }
  }
  if (renamed_incarnation != nullptr && target != canonical) {
    BindPendingIncarnation(ctx.txn_, target, renamed_incarnation);
    std::vector<slot_t> vsplit_cols = CollectVectorColumns(tbl.GetSchema());
    ctx.txn_.AddFinishHook(MakeFinishHook(
        [this, canonical, target, renamed_incarnation,
         vsplit_cols = std::move(vsplit_cols)](TransactionStatus status) {
          if (status != TransactionStatus::kCommitted) {
            return;
          }
          EraseMatchingIncarnation(canonical, renamed_incarnation);
          {
            std::scoped_lock incarnation_lock(table_incarnations_mu_);
            ClearIncarnationVectorState(*renamed_incarnation, vsplit_cols);
            if (storage_ != nullptr) {
              renamed_incarnation->SetSplitVectorPrefix(
                  storage_->DBName() + ".vsplit." + target + ".");
            }
          }
          if (storage_ != nullptr && !vsplit_cols.empty()) {
            RemoveVsplitFiles(storage_->DBName() + ".vsplit." + canonical + ".",
                              vsplit_cols);
          }
        }));
  }
  const std::string old_freshness_key = AsciiToLower(canonical);
  const std::string new_freshness_key = AsciiToLower(target);
  if (new_freshness_key != old_freshness_key) {
    ctx.txn_.AddFinishHook(MakeFinishHook(
        [this, old_freshness_key, new_freshness_key](TransactionStatus status) {
          if (status != TransactionStatus::kCommitted) {
            return;
          }
          {
            std::scoped_lock f_lock(stats_freshness_mu_);
            if (auto node = stats_freshness_.extract(old_freshness_key);
                !node.empty()) {
              TableStatsFreshness moved = std::move(node.mapped());
              // Any in-flight RunAutoAnalyzeTable targets old_freshness_key and
              // will not publish to (or clear) new_freshness_key. Reset
              // in-flight ownership (leaving analyze_generation untouched so
              // RefreshStatistics waiters do not mistake a rename for a
              // completed publish); in_flight_token rejects stale a->b->a runs.
              moved.in_flight = false;
              moved.in_flight_token = 0;
              const auto dst_it = stats_freshness_.find(new_freshness_key);
              if (dst_it != stats_freshness_.end()) {
                if (dst_it->second.needs_auto_analyze) {
                  DecrementPendingHint(pending_auto_analyze_hint_);
                }
                if (dst_it->second.committed_mutations > 0) {
                  DecrementPendingHint(dirty_tables_hint_);
                }
              }
              stats_freshness_.insert_or_assign(new_freshness_key,
                                                std::move(moved));
            }
          }
          stats_freshness_cv_.notify_all();
        }));
  }
  ctx.EraseCachedRelation(canonical);
  ctx.EraseCachedRelation(target);
  MarkCatalogMutated(ctx);
  return Status::kSuccess;
}

Status Database::RenameColumn(TransactionContext& ctx,
                              std::string_view table_name,
                              std::string_view old_column,
                              std::string_view new_column) {
  if (new_column.empty()) {
    return Err(StatusCode::kInvalidArgument,
               "RENAME COLUMN requires a non-empty new name");
  }
  std::scoped_lock lock(catalog_mu_);
  ASSIGN_OR_RETURN(Table, tbl, GetTable(ctx, table_name));
  const std::string canonical(tbl.GetSchema().Name());
  const int offset = tbl.GetSchema().Offset(ColumnName("", old_column));
  if (offset < 0) {
    return Err(StatusCode::kNotExists, "column " + std::string(old_column) +
                                           " not found in " + canonical);
  }
  for (size_t i = 0; i < tbl.GetSchema().ColumnCount(); ++i) {
    if (!std::cmp_equal(i, offset) &&
        IdentifierEquals(tbl.GetSchema().GetColumn(i).Name().name,
                         new_column)) {
      return Err(StatusCode::kAlreadyExists,
                 "column " + std::string(new_column) + " already exists in " +
                     canonical);
    }
  }
  if (!IdentifierEquals(old_column, new_column)) {
    RETURN_IF_FAIL(CheckNoForeignKeyReferences(ctx, "rename column", canonical,
                                               old_column));
    RETURN_IF_FAIL(
        CheckNoViewsReferencing(ctx, "rename column", canonical, old_column));
  }
  Table renamed = tbl;
  renamed.schema_ = tbl.GetSchema().WithRenamedColumn(
      static_cast<size_t>(offset), new_column);
  ASSIGN_OR_RETURN(std::string, encoded, TryEncode(renamed));
  RETURN_IF_FAIL(catalog_.Update(ctx.txn_, canonical, encoded));
  if (!IdentifierEquals(old_column, new_column)) {
    if (const Status st = RenameExtendedStatisticsColumnLocked(
            ctx, canonical, old_column, new_column);
        !st.ok()) {
      ctx.txn_.MarkFailed();
      return st;
    }
    if (const Status st = RenameForeignKeysColumnLocked(ctx, canonical,
                                                        old_column, new_column);
        !st.ok()) {
      ctx.txn_.MarkFailed();
      return st;
    }
  }
  ctx.EraseCachedRelation(canonical);
  MarkCatalogMutated(ctx);
  return Status::kSuccess;
}

Status Database::AddColumn(TransactionContext& ctx, std::string_view table_name,
                           const Column& col, bool if_not_exists) {
  if (col.Name().name.empty()) {
    return Err(StatusCode::kInvalidArgument,
               "ADD COLUMN requires a non-empty column name");
  }
  std::scoped_lock lock(catalog_mu_);
  ASSIGN_OR_RETURN(Table, tbl, GetTable(ctx, table_name));
  const std::string canonical(tbl.GetSchema().Name());
  for (size_t i = 0; i < tbl.GetSchema().ColumnCount(); ++i) {
    if (IdentifierEquals(tbl.GetSchema().GetColumn(i).Name().name,
                         col.Name().name)) {
      if (if_not_exists) {
        return Status::kSuccess;
      }
      return Err(
          StatusCode::kAlreadyExists,
          "column " + col.Name().name + " already exists in " + canonical);
    }
  }
  const std::optional<Value> default_val = col.DefaultValue();
  std::vector<std::pair<RowPosition, Row>> existing;
  for (auto it = tbl.BeginFullScan(ctx.txn_); it.IsValid(); ++it) {
    if (col.IsNotNull() && !default_val.has_value()) {
      return Err(StatusCode::kInvalidArgument,
                 "cannot add NOT NULL column " + col.Name().name +
                     " without DEFAULT to non-empty table " + canonical);
    }
    existing.emplace_back(it.Position(), *it);
    if (!it.GetStatus().ok()) {
      return it.GetStatus();
    }
  }
  std::vector<Column> new_cols;
  new_cols.reserve(tbl.GetSchema().ColumnCount() + 1);
  for (size_t i = 0; i < tbl.GetSchema().ColumnCount(); ++i) {
    new_cols.push_back(tbl.GetSchema().GetColumn(i));
  }
  new_cols.push_back(col);
  Table updated = tbl;
  updated.schema_ = Schema(canonical, std::move(new_cols));
  if (!existing.empty()) {
    const Value fill = default_val.has_value() ? *default_val : Value();
    for (const auto& [pos, _] : existing) {
      const Status del_st = tbl.Delete(ctx.txn_, pos);
      if (!del_st.ok()) {
        ctx.txn_.MarkFailed();
        return del_st;
      }
    }
    for (auto& [_, row] : existing) {
      std::vector<Value> vals;
      vals.reserve(row.Count() + 1);
      for (size_t i = 0; i < row.Count(); ++i) {
        vals.push_back(row[i]);
      }
      vals.push_back(fill);
      const Status ins_st =
          updated.Insert(ctx.txn_, Row(std::move(vals))).GetStatus();
      if (!ins_st.ok()) {
        ctx.txn_.MarkFailed();
        return ins_st;
      }
    }
    updated.RebuildLSTableStore(ctx.txn_);
  }
  ASSIGN_OR_RETURN(std::string, encoded, TryEncode(updated));
  RETURN_IF_FAIL(catalog_.Update(ctx.txn_, canonical, encoded));
  RETURN_IF_FAIL(DeleteTableStatistics(statistics_, ctx.txn_, canonical,
                                       tbl.GetSchema().ColumnCount()));
  TableStatistics new_stat(updated.GetSchema());
  RETURN_IF_FAIL(
      WriteSplitStatistics(statistics_, ctx.txn_, canonical, new_stat));
  InvalidateSharedStatsCache(0, std::span<const std::string>(&canonical, 1));
  ctx.EraseCachedRelation(canonical);
  MarkCatalogMutated(ctx);
  return Status::kSuccess;
}

Status Database::FinalizeIndexCatalogUpdate(
    TransactionContext& ctx, Table& tbl, const std::string& canonical,
    uint64_t before_schema_epoch, uint64_t pre_build_incarnation,
    const std::shared_ptr<TableIncarnation>& incarnation, size_t added_regular,
    size_t added_search, size_t added_vector, std::string_view retry_ctx,
    std::optional<std::string_view> dup_check_name, bool check_incarnation_live,
    bool* catalog_updated_out,
    const std::function<void()>& after_catalog_update) {
  std::scoped_lock lock(catalog_mu_);
  const auto retry_err = [&](std::string_view reason) {
    return Err(StatusCode::kConflicts, std::string(reason) +
                                           " while creating " +
                                           std::string(retry_ctx) + "; retry");
  };
  if (ctx.txn_.HasOtherCatalogDirtyTransactions()) {
    return retry_err("concurrent DDL in progress");
  }
  if (check_incarnation_live && incarnation != nullptr &&
      !incarnation->IsLiveOrDroppedBy(ctx.txn_.ID())) {
    return retry_err("table is being dropped");
  }
  if (ctx.txn_.IsCatalogDirty()) {
    if (SchemaEpoch() != before_schema_epoch) {
      return retry_err("catalog changed concurrently");
    }
  } else {
    RETURN_IF_FAIL(CheckPreBuildCatalogMatches(
        canonical, tbl, pre_build_incarnation, added_regular, added_search,
        added_vector, retry_ctx, dup_check_name));
  }
  if (incarnation != nullptr) {
    ctx.txn_.AddLiveIncarnationCheck(incarnation);
  }
  tbl.incarnation_ = SchemaEpoch();
  ASSIGN_OR_RETURN(std::string, encoded, TryEncode(tbl));
  if (const Status st = catalog_.Update(ctx.txn_, canonical, encoded);
      !st.ok()) {
    if (catalog_updated_out != nullptr) {
      *catalog_updated_out = true;
    }
    return st;
  }
  if (after_catalog_update) {
    after_catalog_update();
  }
  UpdateCtxTableCache(ctx, canonical, std::move(tbl));
  MarkCatalogMutated(ctx);
  return Status::kSuccess;
}

Status Database::CreateIndex(TransactionContext& ctx,
                             std::string_view schema_name,
                             const IndexSchema& idx) {
  if (idx.name_.size() > std::numeric_limits<bin_size_t>::max()) {
    return Err(StatusCode::kTooBigData, "index name too long to encode");
  }
  const uint64_t before_schema_epoch = SchemaEpoch();
  ASSIGN_OR_RETURN(Table, tbl, GetTable(ctx, schema_name));
  if (HasIndexNamedIgnoreCase(tbl, idx.name_)) {
    return Err(StatusCode::kAlreadyExists,
               "index already exists: " + idx.name_);
  }
  const std::string canonical(tbl.GetSchema().Name());
  const uint64_t pre_build_incarnation = tbl.incarnation_;
  std::shared_ptr<TableIncarnation> incarnation = tbl.IncarnationState();
  const bool search = idx.IsSearch();
  RETURN_IF_FAIL(search ? tbl.CreateSearchIndex(ctx.txn_, idx)
                        : tbl.CreateIndex(ctx.txn_, idx));
  const page_id_t created_root =
      search ? tbl.GetSearchIndex(tbl.SearchIndexCount() - 1).Root()
             : tbl.GetIndex(tbl.IndexCount() - 1).Root();
  RunTestHook(test_hook_mu_, before_create_index_catalog_commit_hook_for_test_);
  bool catalog_updated = false;
  const Status st = FinalizeIndexCatalogUpdate(
      ctx, tbl, canonical, before_schema_epoch, pre_build_incarnation,
      incarnation, search ? 0U : 1U, search ? 1U : 0U, /*added_vector=*/0U,
      "index", idx.name_, /*check_incarnation_live=*/true, &catalog_updated,
      {});
  if (!st.ok()) {
    auto guard = ctx.txn_.AcquireIndexWriteGuard(created_root);
    RecordCleanupFailure(ctx, "CreateIndex", "destroy index root",
                         LsmIndex(created_root).Destroy(ctx.txn_));
    if (catalog_updated) {
      MarkCatalogMutated(ctx);
    }
  }
  return st;
}

Status Database::CreateVectorIndex(TransactionContext& ctx,
                                   std::string_view schema_name,
                                   const IndexSchema& idx,
                                   const HnswParams& params) {
  if (idx.name_.size() > std::numeric_limits<bin_size_t>::max()) {
    return Err(StatusCode::kTooBigData, "index name too long to encode");
  }
  const uint64_t before_schema_epoch = SchemaEpoch();
  ASSIGN_OR_RETURN(Table, tbl, GetTable(ctx, schema_name));
  const std::string canonical(tbl.GetSchema().Name());
  const uint64_t pre_build_incarnation = tbl.incarnation_;
  RETURN_IF_FAIL(tbl.CreateVectorIndex(ctx.txn_, idx, params));
  const VectorIndexEntry& created =
      tbl.GetVectorIndex(tbl.VectorIndexCount() - 1);
  std::shared_ptr<TableIncarnation> incarnation = tbl.IncarnationState();
  std::string index_name = created.sc.name_;
  std::shared_ptr<const HnswIndex> graph = created.graph;
  const uint64_t generation = created.generation;
  const uint16_t vec_dim = created.dim;
  const HnswParams vec_params = created.params;
  const page_id_t table_first_pid = tbl.FirstPageId();
  bool catalog_updated = false;
  const Status st = FinalizeIndexCatalogUpdate(
      ctx, tbl, canonical, before_schema_epoch, pre_build_incarnation,
      incarnation, 0U, 0U, 1U, "vector index", std::nullopt,
      /*check_incarnation_live=*/false, &catalog_updated, [&] {
        if (incarnation != nullptr && graph != nullptr) {
          std::string db_prefix =
              storage_ != nullptr ? storage_->DBName() : std::string();
          Logger* logger =
              storage_ != nullptr ? storage_->logger_.get() : nullptr;
          ctx.txn_.AddFinishHook(MakeFinishHook(
              [incarnation, index_name = std::move(index_name),
               graph = std::move(graph), generation,
               db_prefix = std::move(db_prefix), table_first_pid, vec_dim,
               vec_params, logger](TransactionStatus status) {
                if (status != TransactionStatus::kCommitted) {
                  return;
                }
                incarnation->SetVectorIndexGraphRaw(index_name, graph,
                                                    generation);
                if (logger != nullptr && !db_prefix.empty() &&
                    table_first_pid != 0 &&
                    incarnation->LayoutGeneration() == generation) {
                  const lsn_t wal_lsn = logger->BufferedLSN();
                  if (wal_lsn > 0 &&
                      incarnation->LayoutGeneration() == generation) {
                    const std::string path = Table::HnswSidecarPath(
                        db_prefix, table_first_pid, index_name);
                    if (Table::WriteHnswSidecar(path, *graph, vec_dim,
                                                vec_params,
                                                static_cast<uint64_t>(wal_lsn))
                            .ok() &&
                        incarnation->LayoutGeneration() != generation) {
                      RemoveSilent(path);
                    }
                  }
                }
              }));
        }
      });
  if (!st.ok() && catalog_updated) {
    MarkCatalogMutated(ctx);
  }
  return st;
}

Status Database::DropIndex(TransactionContext& ctx, std::string_view index_name,
                           std::string_view table_name) {
  if (index_name.empty()) {
    return Err(StatusCode::kInvalidArgument,
               "DROP INDEX requires a non-empty index name");
  }
  std::scoped_lock lock(catalog_mu_);
  enum class IndexKind : uint8_t { kRegular, kSearch, kVector };
  struct Match {
    std::string table_canonical;
    IndexKind kind{IndexKind::kRegular};
    size_t offset{0};
  };
  std::vector<Match> matches;
  auto inspect_table = [&](const Table& tbl) {
    const std::string canonical(tbl.GetSchema().Name());
    auto scan = [&](const auto& vec, IndexKind kind, auto&& get_name) {
      for (size_t i = 0; i < vec.size(); ++i) {
        if (IdentifierEquals(get_name(vec[i]), index_name)) {
          matches.push_back({canonical, kind, i});
        }
      }
    };
    scan(tbl.indexes_, IndexKind::kRegular,
         [](const auto& e) -> const std::string& { return e.sc_.name_; });
    scan(tbl.search_indexes_, IndexKind::kSearch,
         [](const auto& e) -> const std::string& { return e.sc_.name_; });
    scan(tbl.vector_indexes_, IndexKind::kVector,
         [](const auto& e) -> const std::string& { return e.sc.name_; });
  };
  if (!table_name.empty()) {
    ASSIGN_OR_RETURN(Table, tbl,
                     GetTableWithNotFoundMsg(*this, ctx, table_name));
    inspect_table(tbl);
  } else {
    BPlusTreeIterator iter = catalog_.Begin(ctx.txn_);
    for (; iter.IsValid(); ++iter) {
      Table candidate;
      if (!Deserialize(iter.Value(), &candidate)) {
        return Status::kCorrupt;
      }
      inspect_table(candidate);
    }
    RETURN_IF_FAIL(iter.GetStatus());
  }
  if (matches.empty()) {
    return Err(StatusCode::kNotExists,
               "index " + std::string(index_name) + " does not exist");
  }
  if (matches.size() > 1) {
    return Err(StatusCode::kConflicts, "index " + std::string(index_name) +
                                           " exists on multiple tables");
  }
  const Match& target = matches[0];
  ASSIGN_OR_RETURN(Table, tbl, GetTable(ctx, target.table_canonical));
  const std::string canonical(tbl.GetSchema().Name());
  std::optional<page_id_t> destroy_root;
  std::optional<std::string> dropped_vec_name;
  std::shared_ptr<TableIncarnation> dropped_vec_inc;
  bool has_remaining_vec = false;
  auto erase_at = [&](auto& vec) {
    vec.erase(vec.begin() + static_cast<std::ptrdiff_t>(target.offset));
  };
  if (target.kind == IndexKind::kRegular) {
    destroy_root = tbl.indexes_[target.offset].Root();
    erase_at(tbl.indexes_);
  } else if (target.kind == IndexKind::kSearch) {
    destroy_root = tbl.search_indexes_[target.offset].Root();
    erase_at(tbl.search_indexes_);
  } else {
    dropped_vec_name = tbl.vector_indexes_[target.offset].sc.name_;
    dropped_vec_inc = tbl.IncarnationState();
    erase_at(tbl.vector_indexes_);
    has_remaining_vec = !tbl.vector_indexes_.empty();
  }
  tbl.incarnation_ = SchemaEpoch();
  ASSIGN_OR_RETURN(std::string, encoded, TryEncode(tbl));
  if (destroy_root.has_value()) {
    RETURN_IF_FAIL(LsmIndex(*destroy_root).Destroy(ctx.txn_));
  }
  if (const Status st = catalog_.Update(ctx.txn_, canonical, encoded);
      !st.ok()) {
    ctx.txn_.MarkFailed();
    MarkCatalogMutated(ctx);
    return st;
  }
  if (dropped_vec_name.has_value() && dropped_vec_inc != nullptr) {
    std::string db_prefix =
        storage_ != nullptr ? storage_->DBName() : std::string();
    const page_id_t first_pid = tbl.FirstPageId();
    ctx.txn_.AddFinishHook(MakeFinishHook(
        [inc = std::move(dropped_vec_inc), name = std::move(*dropped_vec_name),
         has_remaining_vec, db_prefix = std::move(db_prefix),
         first_pid](TransactionStatus status) {
          if (status != TransactionStatus::kCommitted) {
            return;
          }
          inc->RemoveVectorIndexGraph(name, has_remaining_vec);
          if (!db_prefix.empty() && first_pid != 0) {
            const std::string path =
                Table::HnswSidecarPath(db_prefix, first_pid, name);
            RemoveSilent(path);
            RemoveSilent(path + ".tmp");
          }
        }));
  }
  UpdateCtxTableCache(ctx, canonical, std::move(tbl));
  MarkCatalogMutated(ctx);
  return Status::kSuccess;
}

bool Database::IsCurrentIncarnation(
    std::string_view canonical_name,
    const std::shared_ptr<TableIncarnation>& state) const {
  if (state == nullptr) {
    return false;
  }
  bool bound = false;
  {
    std::shared_lock incarnation_lock(table_incarnations_mu_);
    const auto it = table_incarnations_.find(canonical_name);
    bound = it != table_incarnations_.end() && it->second == state;
  }
  return bound && state->IsLive();
}

StatusOr<Function> Database::GetOrAddFunction(TransactionContext& ctx,
                                              std::string_view function_name,
                                              int argument_count) {
  if (argument_count < 0) {
    return Err(StatusCode::kInvalidArgument,
               "function argument count must not be negative");
  }
  const auto decode_checked = [argument_count](std::string_view payload,
                                               Function* fn_out) -> Status {
    std::string decoded_name;
    std::vector<Type> decoded_args;
    Type decoded_ret;
    int64_t decoded_arity = 0;
    const bool ok = RunDecoder(payload, [&](Decoder& ext) {
      ext >> decoded_name >> decoded_args >> decoded_ret >> decoded_arity;
    });
    if (!ok || decoded_arity < 0 ||
        decoded_arity > std::numeric_limits<int>::max() ||
        (!decoded_args.empty() &&
         static_cast<size_t>(decoded_arity) != decoded_args.size()) ||
        static_cast<int>(decoded_arity) != argument_count) {
      return Status::kCorrupt;
    }
    if (fn_out != nullptr && !Deserialize(payload, fn_out)) {
      return Status::kCorrupt;
    }
    return Status::kSuccess;
  };
  std::scoped_lock lock(catalog_mu_);
  const std::string canonical_name = AsciiToLower(function_name);
  const std::string overload_key = std::string(kFunctionOverloadKeyPrefix) +
                                   std::to_string(canonical_name.size()) + ":" +
                                   canonical_name + ":" +
                                   std::to_string(argument_count);
  StatusOr<std::string> val = functions_.ReadVisible(ctx.txn_, overload_key);
  if (val.GetStatus() == Status::kNotExists) {
    StatusOr<std::string> legacy_val =
        functions_.ReadVisible(ctx.txn_, canonical_name);
    if (legacy_val.GetStatus() == Status::kNotExists) {
      BPlusTreeIterator iter = functions_.Begin(ctx.txn_);
      for (; iter.IsValid(); ++iter) {
        const std::string& key = iter.Key();
        if (IsReservedFunctionsCatalogKey(key)) {
          continue;
        }
        if (IdentifierEquals(key, canonical_name)) {
          legacy_val = functions_.ReadVisible(ctx.txn_, key);
          break;
        }
      }
      if (legacy_val.GetStatus() == Status::kNotExists) {
        RETURN_IF_FAIL(iter.GetStatus());
      }
    }
    if (legacy_val.GetStatus() == Status::kSuccess) {
      if (decode_checked(legacy_val.Value(), nullptr) == Status::kSuccess) {
        val = std::move(legacy_val);
      }
    } else if (legacy_val.GetStatus() != Status::kNotExists) {
      return legacy_val.GetStatus();
    }
  }
  if (val.GetStatus() == Status::kNotExists) {
    Function new_func{canonical_name, argument_count};
    ASSIGN_OR_RETURN(std::string, encoded, TryEncode(new_func));
    RETURN_IF_FAIL(functions_.Insert(ctx.txn_, overload_key, encoded));
    MarkCatalogMutated(ctx);
    return new_func;
  }
  RETURN_IF_FAIL(val.GetStatus());
  Function func;
  RETURN_IF_FAIL(decode_checked(val.Value(), &func));
  return func;
}

StatusOr<std::string> Database::ReadTableCatalogEntry(TransactionContext& ctx,
                                                      std::string_view name) {
  auto result = catalog_.ReadVisible(ctx.txn_, name);
  if (result.HasValue() || result.GetStatus() != Status::kNotExists) {
    return result;
  }
  BPlusTreeIterator iter = catalog_.Begin(ctx.txn_);
  for (; iter.IsValid(); ++iter) {
    if (IdentifierEquals(iter.Key(), name)) {
      return catalog_.ReadVisible(ctx.txn_, iter.Key());
    }
  }
  RETURN_IF_FAIL(iter.GetStatus());
  return Status::kNotExists;
}

StatusOr<bool> Database::TableExists(TransactionContext& ctx,
                                     std::string_view name) {
  const auto entry = ReadTableCatalogEntry(ctx, name);
  if (entry.HasValue()) {
    return true;
  }
  return entry.GetStatus() == Status::kNotExists ? StatusOr<bool>(false)
                                                 : entry.GetStatus();
}

Status Database::BindTableIncarnation(Table& table) {
  const std::string_view tbl_name = table.GetSchema().Name();
  const std::string vsplit_prefix =
      storage_ != nullptr
          ? (storage_->DBName() + ".vsplit." + std::string(tbl_name) + ".")
          : std::string();
  std::shared_ptr<TableIncarnation> state;
  bool newly_created = false;
  {
    std::shared_lock incarnation_lock(table_incarnations_mu_);
    if (const auto it = table_incarnations_.find(tbl_name);
        it != table_incarnations_.end()) {
      state = it->second;
    }
  }
  if (state == nullptr) {
    uint64_t initial_layout_gen = 1;
    if (storage_ != nullptr && storage_->pm_ != nullptr) {
      if (const auto meta =
              storage_->pm_->GetTableLayoutMeta(table.FirstPageId());
          meta.has_value() && meta->layout_epoch != 0) {
        initial_layout_gen = meta->layout_epoch;
      }
    }
    auto fresh = std::make_shared<TableIncarnation>(initial_layout_gen);
    fresh->SetSplitVectorBuiltGen(std::numeric_limits<uint64_t>::max());
    if (!vsplit_prefix.empty()) {
      fresh->SetSplitVectorPrefix(vsplit_prefix);
    }
    std::unique_lock incarnation_lock(table_incarnations_mu_);
    auto& slot = table_incarnations_[std::string(tbl_name)];
    if (slot == nullptr) {
      slot = std::move(fresh);
      newly_created = true;
    }
    state = slot;
  } else if (!vsplit_prefix.empty() && state->SplitVectorPrefix().empty()) {
    state->SetSplitVectorPrefix(vsplit_prefix);
  }
  const bool clean_recovery = storage_ != nullptr &&
                              (storage_->rm_ == nullptr ||
                               !storage_->rm_->RecoveryTornTailTruncated()) &&
                              storage_->RecoveredWalEndLSN() > 0;
  table.SetIncarnationState(state);
  if (newly_created && clean_recovery) {
    const auto expected_lsn =
        static_cast<uint64_t>(storage_->RecoveredWalEndLSN());
    const uint64_t initial_gen = state->LayoutGeneration();
    if (!table.vector_indexes_.empty() && !storage_->DBName().empty()) {
      Table::RegisterPersistedHnswAnchor(state, storage_->DBName(),
                                         expected_lsn, initial_gen);
    }
    if (!vsplit_prefix.empty()) {
      if (const std::vector<slot_t> vcols =
              CollectVectorColumns(table.GetSchema());
          !vcols.empty()) {
        bool all_fresh = true;
        bool any_present = false;
        uint64_t mismatch_lsn = 0;
        for (const slot_t c : vcols) {
          const auto file_lsn = SplitVectorFileReader::ReadCheckpointLSN(
              vsplit_prefix + std::to_string(c));
          if (file_lsn.HasValue() && file_lsn.Value() == expected_lsn) {
            any_present = true;
          } else {
            if (file_lsn.HasValue()) {
              any_present = true;
              mismatch_lsn = file_lsn.Value();
            } else if (file_lsn.GetStatus() != Status::kNotExists) {
              any_present = true;
            }
            all_fresh = false;
            break;
          }
        }
        if (all_fresh && state->IsLive() &&
            state->LayoutGeneration() == initial_gen) {
          state->SetSplitVectorBuiltGen(initial_gen);
        } else if (any_present) {
          LOG(INFO) << "GetTable: split-vector sidecar for " << tbl_name
                    << " not adopted on reopen (file_lsn=" << mismatch_lsn
                    << ", expected_lsn=" << expected_lsn << ")";
        }
      }
    }
  }
  return MaybeAttachBackingTlcs(table);
}

StatusOr<Table> Database::GetTable(TransactionContext& ctx,
                                   std::string_view schema_name) {
  const bool catalog_dirty = ctx.txn_.IsCatalogDirty();
  const uint64_t snapshot = ctx.txn_.SnapshotTimestamp();
  const uint64_t commit_ts = LastCatalogCommitTimestamp();
  const uint64_t epoch = SchemaEpoch();
  const bool cache_eligible = !catalog_dirty && snapshot >= commit_ts;
  if (cache_eligible) {
    std::shared_lock cache_lock(shared_table_cache_mu_);
    if (shared_table_cache_epoch_ == epoch &&
        shared_table_cache_commit_ts_ == commit_ts) {
      if (const Table* cached = shared_table_cache_.Peek(schema_name);
          cached != nullptr && (cached->IncarnationState() == nullptr ||
                                cached->IncarnationState()->IsLive())) {
        Table copy = *cached;
        cache_lock.unlock();
        RETURN_IF_FAIL(MaybeAttachBackingTlcs(copy));
        return copy;
      }
    }
  }
  ASSIGN_OR_RETURN(std::string, entry, ReadTableCatalogEntry(ctx, schema_name));
  Table table;
  if (!Deserialize(entry, &table)) {
    return Status::kCorrupt;
  }
  RETURN_IF_FAIL(BindTableIncarnation(table));
  RETURN_IF_FAIL(LoadTableForeignKeys(ctx.txn_, &table));
  RETURN_IF_FAIL(LoadTableCheckConstraints(ctx.txn_, &table));
  if (cache_eligible &&
      (table.IncarnationState() == nullptr ||
       table.IncarnationState()->IsLive()) &&
      SchemaEpoch() == epoch && LastCatalogCommitTimestamp() == commit_ts) {
    std::unique_lock cache_lock(shared_table_cache_mu_);
    if (SchemaEpoch() == epoch && LastCatalogCommitTimestamp() == commit_ts) {
      if (shared_table_cache_epoch_ != epoch ||
          shared_table_cache_commit_ts_ != commit_ts) {
        shared_table_cache_.Clear();
        shared_table_cache_epoch_ = epoch;
        shared_table_cache_commit_ts_ = commit_ts;
      }
      shared_table_cache_.PutIfAbsent(table.GetSchema().Name(), table);
    }
  }
  return table;
}

StatusOr<std::vector<std::string>> Database::TryListTables(
    TransactionContext& ctx) {
  std::vector<std::string> names;
  BPlusTreeIterator iter = catalog_.Begin(ctx.txn_);
  for (; iter.IsValid(); ++iter) {
    if (!IsTempTablePhysicalName(iter.Key())) {
      names.push_back(iter.Key());
    }
  }
  RETURN_IF_FAIL(iter.GetStatus());
  return names;
}

std::vector<std::string> Database::ListTables(TransactionContext& ctx) {
  StatusOr<std::vector<std::string>> tables = TryListTables(ctx);
  if (!tables.HasValue()) {
    LOG(WARN) << "ListTables: catalog scan failed: "
              << tables.GetStatus().GetMessage();
    return {};
  }
  return tables.MoveValue();
}

[[maybe_unused]] void Database::DebugDump(Transaction& txn, std::ostream& o) {
  BPlusTreeIterator iter = catalog_.Begin(txn);
  for (; iter.IsValid(); ++iter) {
    Table tbl;
    if (!Deserialize(iter.Value(), &tbl)) {
      o << "(corrupt catalog entry)\n";
    } else {
      o << tbl << "\n";
    }
  }
  if (iter.GetStatus() != Status::kSuccess) {
    o << "(catalog scan error: " << iter.GetStatus().GetMessage() << ")\n";
  }
}

void Database::InvalidateSharedStatsCache(uint64_t commit_ts,
                                          std::span<const std::string> tables) {
  std::scoped_lock cache_lock(shared_stats_cache_mu_);
  shared_stats_cache_max_commit_ts_ =
      std::max(shared_stats_cache_max_commit_ts_, commit_ts);
  if (tables.empty() || tables.size() > kMaxSharedStatsTableVersions ||
      shared_stats_table_versions_.size() >
          kMaxSharedStatsTableVersions - tables.size()) {
    shared_stats_cache_lru_.clear();
    shared_stats_cache_index_.clear();
    shared_stats_cache_bytes_ = 0;
    shared_stats_table_versions_.clear();
    ++shared_stats_cache_gen_;
    shared_stats_cache_min_commit_ts_ = std::max(
        {shared_stats_cache_min_commit_ts_, shared_stats_cache_max_commit_ts_,
         LastStatsCommitTimestamp()});
    return;
  }
  for (const std::string& key : tables) {
    if (auto it = shared_stats_cache_index_.find(key);
        it != shared_stats_cache_index_.end()) {
      shared_stats_cache_bytes_ -= it->second->bytes;
      shared_stats_cache_lru_.erase(it->second);
      shared_stats_cache_index_.erase(it);
    }
    auto& ver = shared_stats_table_versions_[key];
    ++ver.version;
    ver.commit_ts = std::max(ver.commit_ts, commit_ts);
  }
}

namespace {

// Must match kMaxIndexPrefixHlls in table/table_statistics.cpp.
constexpr size_t kMaxIndexPrefixHlls = 64;

void HydrateIndexStatsKeyCols(const Table& tbl, uint64_t row_count,
                              bool is_measured,
                              const std::vector<ColumnStats>& columns,
                              std::vector<IndexStats>* index_stats) {
  if (index_stats == nullptr || index_stats->empty()) {
    return;
  }
  for (IndexStats& is : *index_stats) {
    is.key_cols.clear();
  }
  if (!is_measured || row_count == 0) {
    return;
  }
  // Without persisting per-prefix provenance in TLSTMT10, we can only prove
  // every non-unique prefix length >= 2 had a measured joint HLL/sample NDV
  // when total composite prefix lengths fit inside kMaxIndexPrefixHlls. If
  // exceeded, only full non-NULL unique keys remain provable on reload.
  size_t total_prefix_hlls = 0;
  bool hll_budget_exceeded = false;
  for (const IndexStats& is : *index_stats) {
    if (is.kind == IndexStatKind::kLsm && is.prefix_ndv.size() >= 2) {
      const size_t extra = is.prefix_ndv.size() - 1;
      if (extra > kMaxIndexPrefixHlls - total_prefix_hlls) {
        hll_budget_exceeded = true;
        break;
      }
      total_prefix_hlls += extra;
    }
  }
  const size_t col_count = columns.size();
  for (IndexStats& is : *index_stats) {
    if (is.kind != IndexStatKind::kLsm || is.root_pid == 0 ||
        is.prefix_ndv.empty()) {
      continue;
    }
    const Index* matched = nullptr;
    for (size_t i = 0; i < tbl.IndexCount(); ++i) {
      const Index& candidate = tbl.GetIndex(i);
      if (candidate.Root() == is.root_pid &&
          candidate.sc_.name_ == is.index_name &&
          candidate.IsUnique() == is.is_unique) {
        matched = &candidate;
        break;
      }
    }
    if (matched == nullptr) {
      continue;
    }
    const size_t klen = std::min(matched->sc_.key_.size(), kMaxIndexPrefixLen);
    if (klen == 0 || is.prefix_ndv.size() != klen) {
      continue;
    }
    // Mirror PopulatePhysicalIndexAndSynopsisStats: an out-of-range key slot
    // invalidates the entire prefix list.
    bool keys_in_range = true;
    for (size_t k = 0; k < klen; ++k) {
      if (matched->sc_.key_[k] >= col_count) {
        keys_in_range = false;
        break;
      }
    }
    if (!keys_in_range) {
      continue;
    }
    is.key_cols.reserve(klen);
    bool all_non_null = true;
    for (size_t k = 0; k < klen; ++k) {
      const slot_t kc = matched->sc_.key_[k];
      const ColumnStats& cs = columns[kc];
      if (cs.NullCount() > 0) {
        all_non_null = false;
      }
      if (cs.Unmeasured() || static_cast<uint8_t>(matched->sc_.KeyCollation(
                                 k)) != cs.CollationId()) {
        break;
      }
      const bool full_unique_non_null =
          is.is_unique && k + 1 == matched->sc_.key_.size() && all_non_null &&
          is.prefix_ndv[k] == row_count;
      const bool has_measured_joint =
          (k == 0) || !hll_budget_exceeded || full_unique_non_null;
      const bool invalid_zero_ndv =
          is.prefix_ndv[k] == 0 && (k > 0 || cs.NullCount() == 0);
      if (!has_measured_joint || invalid_zero_ndv) {
        break;
      }
      is.key_cols.push_back(kc);
    }
  }
}

}  // namespace

StatusOr<TableStatistics> Database::GetStatistics(
    TransactionContext& ctx, std::string_view schema_name) {
  const bool catalog_dirty = ctx.txn_.IsCatalogDirty();
  const bool stats_dirty = ctx.txn_.IsStatsDirty();
  const uint64_t epoch = SchemaEpoch();
  const uint64_t catalog_commit_ts = LastCatalogCommitTimestamp();
  const uint64_t snapshot = ctx.txn_.SnapshotTimestamp();
  const std::string lookup_key = AsciiToLower(schema_name);
  bool cache_eligible =
      !catalog_dirty && !stats_dirty && snapshot >= catalog_commit_ts;
  uint64_t cache_gen = 0;
  uint64_t tbl_ver = 0;
  uint64_t tbl_commit_ts = 0;
  std::optional<TableStatistics> cached_hit;
  std::string cached_canonical;
  if (cache_eligible) {
    std::scoped_lock cache_lock(shared_stats_cache_mu_);
    cache_gen = shared_stats_cache_gen_;
    tbl_commit_ts = shared_stats_cache_min_commit_ts_;
    if (const auto vit = shared_stats_table_versions_.find(lookup_key);
        vit != shared_stats_table_versions_.end()) {
      tbl_ver = vit->second.version;
      tbl_commit_ts = std::max(tbl_commit_ts, vit->second.commit_ts);
    }
    if (snapshot < tbl_commit_ts) {
      cache_eligible = false;
    } else if (shared_stats_cache_epoch_ == epoch &&
               shared_stats_cache_commit_ts_ == catalog_commit_ts) {
      if (auto it = shared_stats_cache_index_.find(lookup_key);
          it != shared_stats_cache_index_.end() &&
          snapshot >= it->second->commit_ts) {
        shared_stats_cache_lru_.splice(shared_stats_cache_lru_.begin(),
                                       shared_stats_cache_lru_, it->second);
        cached_hit = it->second->stats;
        cached_canonical = it->second->canonical;
      }
    }
  }
  if (cached_hit.has_value()) {
    // Overlay unflushed in-memory committed DML count outside
    // shared_stats_cache_mu_ so OOR extrapolation sees live appends before the
    // next checkpoint flush (planner-only hint; cached entry stays unchanged).
    const PendingMutationCounts pending =
        TablePendingMutationCounts(lookup_key);
    if (pending.committed_mutations >= cached_hit->ModificationCount()) {
      cached_hit->SetModificationCount(pending.committed_mutations);
      cached_hit->SetDeletedModificationCount(
          pending.committed_deleted_mutations);
    }
    cached_hit->SetUnanalyzedDeltaUpper(TableUnanalyzedDeltaUpper(
        cached_canonical, cached_hit->LayoutGeneration()));
    return std::move(*cached_hit);
  }
  ASSIGN_OR_RETURN(Table, tbl, GetTable(ctx, schema_name));
  const std::string canonical(tbl.GetSchema().Name());
  const Schema& schema = tbl.GetSchema();
  const slot_t col_count = schema.ColumnCount();
  ASSIGN_OR_RETURN(StatisticsMetaV9, meta, ReadStatisticsMeta(ctx, canonical));
  if (meta.column_count != col_count) {
    return Status::kCorrupt;
  }
  std::vector<ColumnStats> columns(col_count);
  std::vector<bool> loaded_col(col_count, false);
  size_t loaded_col_count = 0;
  std::vector<ValueType> expected_types;
  expected_types.reserve(col_count);
  for (slot_t c = 0; c < col_count; ++c) {
    expected_types.push_back(schema.GetColumn(c).Type());
  }
  std::vector<StatsColumnSpec> col_specs(col_count);
  std::shared_ptr<const std::vector<stats::FunctionalDependencyStat>> fds;
  bool loaded_fd = false;
  std::shared_ptr<RowSampleData> row_sample =
      meta.sample_chunks > 0 ? std::make_shared<RowSampleData>() : nullptr;
  std::vector<bool> loaded_chunk(meta.sample_chunks, false);
  size_t total_sample_bytes = 0;
  std::shared_ptr<std::vector<ExtendedStatEntry>> ext_entries =
      meta.ext_count > 0
          ? std::make_shared<std::vector<ExtendedStatEntry>>(meta.ext_count)
          : nullptr;
  std::vector<bool> loaded_ext(meta.ext_count, false);
  std::unordered_set<std::string> seen_ext_names;
  size_t total_ext_bytes = 0;

  const std::string prefix = StatisticsSubkeyPrefix(canonical);
  const std::string end = StatisticsSubkeyEnd(canonical);
  BPlusTreeIterator iter =
      statistics_.Begin(ctx.txn_, prefix, end, /*ascending=*/true);
  for (; iter.IsValid(); ++iter) {
    const std::string_view key = iter.KeyView();
    if (!key.starts_with(prefix)) {
      break;
    }
    const std::string_view suffix = key.substr(prefix.size());
    if (suffix.empty()) {
      return Status::kCorrupt;
    }
    const char tag = suffix[0];
    if (tag == 'C' && suffix.size() == 3) {
      const auto col = static_cast<slot_t>(
          (static_cast<unsigned>(static_cast<unsigned char>(suffix[1])) << 8U) |
          static_cast<unsigned>(static_cast<unsigned char>(suffix[2])));
      if (col >= col_count || loaded_col[col]) {
        return Status::kCorrupt;
      }
      const std::string val(iter.Value());
      if (val.size() > kMaxStatsColBytes) {
        return Status::kCorrupt;
      }
      ColumnStats stats;
      if (!Deserialize(val, &stats) || stats.Type() != expected_types[col] ||
          !ColumnStatsMatchesMetaProofs(stats, meta.is_sampled,
                                        meta.layout_generation)) {
        return Status::kCorrupt;
      }
      col_specs[col] = stats.ColumnSpec();
      columns[col] = std::move(stats);
      loaded_col[col] = true;
      ++loaded_col_count;
    } else if (tag == 'E' && suffix.size() == 3) {
      // Ascending scan visits all 'C' (0x43) before 'E' (0x45).
      const auto idx = static_cast<slot_t>(
          (static_cast<unsigned>(static_cast<unsigned char>(suffix[1])) << 8U) |
          static_cast<unsigned>(static_cast<unsigned char>(suffix[2])));
      if (loaded_col_count != col_count || idx >= meta.ext_count ||
          loaded_ext[idx] || ext_entries == nullptr) {
        return Status::kCorrupt;
      }
      const std::string val(iter.Value());
      if (val.size() > kMaxExtendedStatBytes ||
          total_ext_bytes > kMaxExtendedStatsTotalBytes - val.size()) {
        return Status::kCorrupt;
      }
      total_ext_bytes += val.size();
      auto ext_or =
          DecodeExtendedStatV9(val, col_specs, meta.row_count, meta.is_sampled);
      if (!ext_or.HasValue()) {
        return Status::kCorrupt;
      }
      ExtendedStatEntry entry = ext_or.MoveValue();
      if (!entry.stat_name.empty() &&
          !seen_ext_names.insert(entry.stat_name).second) {
        return Status::kCorrupt;
      }
      (*ext_entries)[idx] = std::move(entry);
      loaded_ext[idx] = true;
    } else if (tag == 'F' && suffix.size() == 1) {
      if (meta.fd_count == 0 || loaded_fd) {
        return Status::kCorrupt;
      }
      auto fds_or =
          DecodeFunctionalDepsV9(iter.Value(), col_count, meta.is_sampled);
      if (!fds_or.HasValue() || fds_or.Value().size() != meta.fd_count) {
        return Status::kCorrupt;
      }
      fds = std::make_shared<std::vector<stats::FunctionalDependencyStat>>(
          fds_or.MoveValue());
      loaded_fd = true;
    } else if (tag == 'S' && suffix.size() == 3) {
      const auto idx = static_cast<slot_t>(
          (static_cast<unsigned>(static_cast<unsigned char>(suffix[1])) << 8U) |
          static_cast<unsigned>(static_cast<unsigned char>(suffix[2])));
      if (loaded_col_count != col_count || idx >= meta.sample_chunks ||
          loaded_chunk[idx] || row_sample == nullptr) {
        return Status::kCorrupt;
      }
      const std::string val(iter.Value());
      if (val.size() > kMaxRowSampleChunkBytes ||
          total_sample_bytes > kMaxRowSampleTotalBytes - val.size()) {
        return Status::kCorrupt;
      }
      total_sample_bytes += val.size();
      if (!DecodeRowSampleChunkV9(val, col_specs, row_sample.get()).ok()) {
        return Status::kCorrupt;
      }
      loaded_chunk[idx] = true;
    } else {
      return Status::kCorrupt;
    }
  }
  RETURN_IF_FAIL(iter.GetStatus());
  if (loaded_col_count != col_count) {
    return Status::kCorrupt;
  }
  if (meta.fd_count > 0 && !loaded_fd) {
    return Status::kCorrupt;
  }
  for (slot_t idx = 0; idx < meta.sample_chunks; ++idx) {
    if (!loaded_chunk[idx]) {
      return Status::kCorrupt;
    }
  }
  for (slot_t idx = 0; idx < meta.ext_count; ++idx) {
    if (!loaded_ext[idx]) {
      return Status::kCorrupt;
    }
  }
  const size_t decoded_sample_rows =
      row_sample != nullptr ? row_sample->rows.size() : 0;
  if (decoded_sample_rows != meta.sample_rows) {
    return Status::kCorrupt;
  }
  if (row_sample != nullptr) {
    row_sample->NormalizeMask();
  }

  HydrateIndexStatsKeyCols(tbl, meta.row_count, meta.is_measured, columns,
                           &meta.index_stats);
  TableStatistics ts(schema);
  ts.Assign(static_cast<size_t>(meta.row_count), std::move(columns),
            meta.layout_generation, meta.is_measured, std::move(row_sample),
            std::move(fds), std::move(ext_entries));
  ts.SetSampling(meta.is_sampled, meta.sample_rate);
  ts.SetPhysicalStats(std::move(meta.physical));
  ts.SetIndexStats(std::move(meta.index_stats));
  ts.SetAnalyzedAtMs(meta.analyzed_at_ms);
  ts.SetModificationCount(meta.modification_count);
  ts.SetDeletedModificationCount(meta.deleted_modification_count);

  if (cache_eligible && SchemaEpoch() == epoch &&
      LastCatalogCommitTimestamp() == catalog_commit_ts) {
    const size_t entry_bytes = ts.EstimatedMemoryBytes();
    std::string cache_key = AsciiToLower(canonical);
    if (entry_bytes <= kMaxSharedStatsCacheBytes && cache_key == lookup_key) {
      std::scoped_lock cache_lock(shared_stats_cache_mu_);
      uint64_t cur_ver = 0;
      uint64_t cur_ts = shared_stats_cache_min_commit_ts_;
      if (const auto vit = shared_stats_table_versions_.find(cache_key);
          vit != shared_stats_table_versions_.end()) {
        cur_ver = vit->second.version;
        cur_ts = std::max(cur_ts, vit->second.commit_ts);
      }
      if (SchemaEpoch() == epoch &&
          LastCatalogCommitTimestamp() == catalog_commit_ts &&
          shared_stats_cache_gen_ == cache_gen && cur_ver == tbl_ver &&
          snapshot >= cur_ts) {
        bool allow_insert = true;
        if (shared_stats_cache_epoch_ != epoch ||
            shared_stats_cache_commit_ts_ != catalog_commit_ts) {
          const uint64_t latest_stats_ts = std::max(
              {shared_stats_cache_min_commit_ts_,
               shared_stats_cache_max_commit_ts_, LastStatsCommitTimestamp()});
          shared_stats_cache_lru_.clear();
          shared_stats_cache_index_.clear();
          shared_stats_cache_bytes_ = 0;
          shared_stats_table_versions_.clear();
          ++shared_stats_cache_gen_;
          shared_stats_cache_epoch_ = epoch;
          shared_stats_cache_commit_ts_ = catalog_commit_ts;
          shared_stats_cache_min_commit_ts_ = latest_stats_ts;
          cur_ts = std::max(cur_ts, latest_stats_ts);
          allow_insert = snapshot >= latest_stats_ts;
        }
        if (allow_insert) {
          if (auto it = shared_stats_cache_index_.find(cache_key);
              it != shared_stats_cache_index_.end()) {
            shared_stats_cache_bytes_ -= it->second->bytes;
            shared_stats_cache_lru_.erase(it->second);
            shared_stats_cache_index_.erase(it);
          }
          while (
              !shared_stats_cache_lru_.empty() &&
              (shared_stats_cache_lru_.size() >= kMaxSharedStatsCacheEntries ||
               shared_stats_cache_bytes_ >
                   kMaxSharedStatsCacheBytes - entry_bytes)) {
            const auto& victim = shared_stats_cache_lru_.back();
            shared_stats_cache_bytes_ -= victim.bytes;
            shared_stats_cache_index_.erase(victim.key);
            shared_stats_cache_lru_.pop_back();
          }
          shared_stats_cache_lru_.push_front(
              SharedStatsCacheEntry{.key = cache_key,
                                    .canonical = canonical,
                                    .stats = ts,
                                    .bytes = entry_bytes,
                                    .commit_ts = cur_ts});
          shared_stats_cache_index_.emplace(std::move(cache_key),
                                            shared_stats_cache_lru_.begin());
          shared_stats_cache_bytes_ += entry_bytes;
        }
      }
    }
  }
  if (!stats_dirty && snapshot >= catalog_commit_ts) {
    const PendingMutationCounts pending =
        TablePendingMutationCounts(lookup_key);
    if (pending.committed_mutations >= ts.ModificationCount()) {
      ts.SetModificationCount(pending.committed_mutations);
      ts.SetDeletedModificationCount(pending.committed_deleted_mutations);
    }
  }
  ts.SetUnanalyzedDeltaUpper(
      tbl.UnanalyzedMutationUpperBound(ts.LayoutGeneration()));
  return ts;
}

std::optional<uint64_t> Database::TableUnanalyzedDeltaUpper(
    std::string_view canonical, uint64_t stats_layout_gen) const noexcept {
  if (canonical.empty() || stats_layout_gen == 0) {
    return std::nullopt;
  }
  std::shared_ptr<TableIncarnation> inc;
  {
    std::shared_lock lock(table_incarnations_mu_);
    if (const auto it = table_incarnations_.find(canonical);
        it != table_incarnations_.end()) {
      inc = it->second;
    }
  }
  return inc != nullptr ? inc->UnanalyzedMutationUpperBound(stats_layout_gen)
                        : std::nullopt;
}

StatusOr<StatisticsMetaV9> Database::ReadStatisticsMeta(
    TransactionContext& ctx, std::string_view canonical) {
  ASSIGN_OR_RETURN(std::string, meta_bytes,
                   statistics_.ReadVisible(ctx.txn_, canonical));
  return DecodeStatsMetaV9(meta_bytes);
}

Status Database::RewriteSameTxnStatsLayoutGen(TransactionContext& ctx,
                                              std::string_view canonical,
                                              page_id_t first_pid,
                                              uint64_t analyzed_gen,
                                              uint64_t* published_gen_out) {
  std::scoped_lock lock(catalog_mu_);
  if (!ctx.txn_.CanPreBumpSameTxnStats(first_pid, analyzed_gen)) {
    return Status::kSuccess;
  }
  auto tbl_or = GetTable(ctx, canonical);
  if (!tbl_or.HasValue()) {
    return tbl_or.GetStatus() == Status::kNotExists ? Status::kSuccess
                                                    : tbl_or.GetStatus();
  }
  if (tbl_or.Value().FirstPageId() != first_pid) {
    return Status::kSuccess;
  }
  const std::string resolved(tbl_or.Value().GetSchema().Name());
  auto meta_or = ReadStatisticsMeta(ctx, resolved);
  if (!meta_or.HasValue()) {
    return meta_or.GetStatus() == Status::kNotExists ? Status::kSuccess
                                                     : meta_or.GetStatus();
  }
  StatisticsMetaV9 meta = meta_or.MoveValue();
  if (!meta.is_measured || meta.is_sampled || meta.modification_count != 0 ||
      meta.layout_generation != analyzed_gen) {
    return Status::kSuccess;
  }
  const uint64_t next_gen = analyzed_gen + 1;
  meta.layout_generation = next_gen;
  ASSIGN_OR_RETURN(std::string, encoded, EncodeStatsMetaV9(meta));
  const Status updated =
      UpsertStatistics(statistics_, ctx.txn_, resolved, encoded);
  if (!updated.ok()) {
    ctx.txn_.MarkFailed();
    ctx.txn_.MarkStatsDirty(AsciiToLower(resolved));
    ctx.EraseCachedRelation(resolved);
    return updated;
  }
  ctx.txn_.MarkStatsPreBumped(first_pid, analyzed_gen);
  if (const auto& inc = tbl_or.Value().IncarnationState(); inc != nullptr) {
    inc->AliasAnalyzedStatsBaseline(analyzed_gen, next_gen);
  }
  ctx.EraseCachedRelation(resolved);
  if (published_gen_out != nullptr) {
    *published_gen_out = next_gen;
  }
  return Status::kSuccess;
}

Status Database::UpdateStatistics(TransactionContext& ctx,
                                  std::string_view schema_name,
                                  const TableStatistics& ts) {
  return UpdateStatisticsInternal(ctx, schema_name, ts,
                                  /*auto_analyze_run_token=*/0);
}

Status Database::UpdateStatisticsInternal(TransactionContext& ctx,
                                          std::string_view schema_name,
                                          const TableStatistics& ts,
                                          uint64_t auto_analyze_run_token,
                                          bool bump_same_ms_analyzed_at) {
  std::scoped_lock lock(catalog_mu_);
  ASSIGN_OR_RETURN(Table, tbl, GetTable(ctx, schema_name));
  const Schema& schema = tbl.GetSchema();
  if (ts.Columns() != schema.ColumnCount()) {
    return Err(StatusCode::kInvalidArgument,
               "TableStatistics column count does not match schema");
  }
  for (slot_t c = 0; c < schema.ColumnCount(); ++c) {
    if (ts.Column(c).Type() != schema.GetColumn(c).Type()) {
      return Err(StatusCode::kInvalidArgument,
                 "TableStatistics column type does not match schema");
    }
  }
  const std::string canonical(schema.Name());
  const std::string lower_canonical = AsciiToLower(canonical);
  int64_t prev_analyzed_at_ms = 0;
  {
    std::scoped_lock f_lock(stats_freshness_mu_);
    if (auto it = stats_freshness_.find(lower_canonical);
        it != stats_freshness_.end()) {
      prev_analyzed_at_ms = it->second.persisted_analyzed_at_ms;
    }
  }
  int64_t persisted_analyzed_at_ms = ts.AnalyzedAtMs();
  if (bump_same_ms_analyzed_at && prev_analyzed_at_ms > 0 &&
      persisted_analyzed_at_ms > 0 &&
      persisted_analyzed_at_ms <= prev_analyzed_at_ms) {
    persisted_analyzed_at_ms = prev_analyzed_at_ms + 1;
  }
  std::optional<TableStatistics> bumped_ts;
  const TableStatistics* to_write = &ts;
  if (persisted_analyzed_at_ms != ts.AnalyzedAtMs()) {
    bumped_ts.emplace(ts);
    bumped_ts->SetAnalyzedAtMs(persisted_analyzed_at_ms);
    to_write = &*bumped_ts;
  }
  bool any_written = false;
  const Status updated = WriteSplitStatistics(statistics_, ctx.txn_, canonical,
                                              *to_write, &any_written);
  if (updated == Status::kSuccess) {
    // Statistics updates are not schema changes: mark the transaction stats-
    // dirty rather than calling MarkCatalogMutated so global SchemaEpoch stays
    // stable for unrelated tables while stats caches remain MVCC-isolated.
    ctx.txn_.MarkStatsDirty(lower_canonical);
    ctx.txn_.NoteTableStatsReset(
        tbl.FirstPageId(), tbl.IncarnationState(), to_write->LayoutGeneration(),
        to_write->ModificationCount(), to_write->DeletedModificationCount());
    ctx.EraseCachedRelation(canonical);
    if (schema_name != canonical) {
      ctx.EraseCachedRelation(schema_name);
    }
    // A rolled-back ANALYZE must not clear pending work for committed rows or
    // advance TableStatsEpoch.
    auto published_gen =
        std::make_shared<uint64_t>(to_write->LayoutGeneration());
    if (to_write->IsMeasured() && !to_write->IsSampled() &&
        to_write->ModificationCount() == 0 &&
        to_write->LayoutGeneration() != 0 && !tbl.RowsRewrittenInPlace() &&
        ctx.txn_.CanPreBumpSameTxnStats(tbl.FirstPageId(),
                                        to_write->LayoutGeneration())) {
      ctx.NotePendingStatsGenRewrite(canonical, tbl.FirstPageId(),
                                     to_write->LayoutGeneration(),
                                     published_gen);
    }
    ctx.txn_.AddFinishHook(
        MakeFinishHook([this, canonical, pid = tbl.FirstPageId(),
                        published_gen = std::move(published_gen),
                        rows = to_write->Rows(), auto_analyze_run_token,
                        persisted_analyzed_at_ms](TransactionStatus status) {
          if (status == TransactionStatus::kCommitted) {
            MarkTableStatsPublished(canonical, pid, *published_gen, rows,
                                    auto_analyze_run_token,
                                    persisted_analyzed_at_ms);
          }
        }));
  } else if (any_written) {
    ctx.txn_.MarkFailed();
    ctx.txn_.MarkStatsDirty(lower_canonical);
    ctx.EraseCachedRelation(canonical);
    if (schema_name != canonical) {
      ctx.EraseCachedRelation(schema_name);
    }
  }
  return updated;
}

void Database::SetExprStatCompiler(ExprStatCompilerFn fn) {
  std::scoped_lock lock(expr_compiler_mu_);
  has_expr_stat_compiler_.store(static_cast<bool>(fn),
                                std::memory_order_release);
  expr_stat_compiler_ = std::move(fn);
}

namespace {
bool HasUncompiledExprStatDef(const std::vector<ExtendedStatDefinition>& defs) {
  return std::ranges::any_of(defs, [](const ExtendedStatDefinition& def) {
    return def.IsExpressionStat() &&
           std::ranges::any_of(def.expr_defs, [](const ExpressionStatDef& ed) {
             return ed.compiled_expr == nullptr;
           });
  });
}
}  // namespace

void Database::CompileExtendedStatExprs(
    const Schema& schema, std::vector<ExtendedStatDefinition>* defs) const {
  if (defs == nullptr || defs->empty()) {
    return;
  }
  bool any_need = false;
  for (const ExtendedStatDefinition& def : *defs) {
    for (const ExpressionStatDef& ed : def.expr_defs) {
      if (ed.compiled_expr == nullptr) {
        any_need = true;
        break;
      }
    }
    if (any_need) {
      break;
    }
  }
  if (!any_need) {
    return;
  }
  ExprStatCompilerFn compiler;
  {
    std::scoped_lock lock(expr_compiler_mu_);
    compiler = expr_stat_compiler_;
  }
  if (!compiler) {
    return;
  }
  for (ExtendedStatDefinition& def : *defs) {
    for (ExpressionStatDef& ed : def.expr_defs) {
      if (ed.compiled_expr != nullptr || ed.expr_sql.empty()) {
        continue;
      }
      if (auto expr_or = compiler(schema, ed.expr_sql); expr_or.HasValue()) {
        ed.compiled_expr = expr_or.MoveValue();
        if (auto k = TableStatistics::CanonicalizeExpressionKey(
                schema, ed.compiled_expr);
            k.has_value()) {
          ed.canonical_key = std::move(*k);
        }
      }
    }
  }
}

Status Database::RefreshStatistics(TransactionContext& ctx,
                                   std::string_view schema_name,
                                   const AnalyzeOptions& options) {
  ASSIGN_OR_RETURN(Table, tbl,
                   GetTableWithNotFoundMsg(*this, ctx, schema_name));
  const std::string canonical(tbl.GetSchema().Name());
  const std::string key = AsciiToLower(canonical);
  if (ctx.txn_.WriteSetEmpty() && options.ext_stats_defs.empty() &&
      !options.HasCustomScan()) {
    bool coalesced = false;
    {
      std::unique_lock lock(stats_freshness_mu_);
      auto it = stats_freshness_.find(key);
      if (it != stats_freshness_.end() && it->second.in_flight) {
        const uint64_t gen_before = it->second.analyze_generation;
        stats_freshness_cv_.wait(lock, [&] {
          const auto cur = stats_freshness_.find(key);
          return cur == stats_freshness_.end() || !cur->second.in_flight;
        });
        const auto after = stats_freshness_.find(key);
        coalesced = after != stats_freshness_.end() &&
                    after->second.analyze_generation > gen_before &&
                    after->second.has_last_analyzed &&
                    !after->second.needs_auto_analyze &&
                    after->second.committed_mutations == 0 &&
                    after->second.last_failure_reason.empty();
      }
    }
    if (coalesced) {
      ctx.EraseCachedRelation(canonical);
      if (schema_name != canonical) {
        ctx.EraseCachedRelation(schema_name);
      }
      return Status::kSuccess;
    }
  }
  AnalyzeOptions effective = options;
  if (effective.ext_stats_defs.empty()) {
    ASSIGN_OR_RETURN(std::vector<ExtendedStatDefinition>, defs,
                     ListExtendedStatisticsForTable(ctx, canonical));
    effective.ext_stats_defs = std::move(defs);
  }
  CompileExtendedStatExprs(tbl.GetSchema(), &effective.ext_stats_defs);
  TableStatistics stats(tbl.GetSchema());
  std::optional<TableStatistics> prev_for_uncompiled_exprs;
  const bool preserve_uncompiled_exprs =
      !HasExprStatCompiler() &&
      HasUncompiledExprStatDef(effective.ext_stats_defs);
  // Seed `stats` from existing measured stats even on full ANALYZE so
  // BuildAutoExtendedSpecs can rank CondLp columns using prior NDV and
  // histogram splits without an extra scan (`is_subset == false` still
  // recomputes every column and extended stat entry).
  if (auto existing = GetStatistics(ctx, canonical);
      existing.HasValue() && existing.Value().IsMeasured() &&
      existing.Value().Columns() == tbl.GetSchema().ColumnCount()) {
    if (preserve_uncompiled_exprs) {
      prev_for_uncompiled_exprs = existing.Value();
    }
    stats = existing.MoveValue();
  }
  RETURN_IF_FAIL(stats.Update(ctx.txn_, tbl, nullptr, effective));
  if (prev_for_uncompiled_exprs.has_value()) {
    stats.PreserveUncompiledExpressionStats(*prev_for_uncompiled_exprs,
                                            effective.ext_stats_defs);
  }
  return UpdateStatisticsInternal(ctx, schema_name, stats,
                                  /*auto_analyze_run_token=*/0,
                                  /*bump_same_ms_analyzed_at=*/true);
}

void Database::MarkTableStatsMetaChanged(std::string_view canonical_name,
                                         bool mark_needs_auto_analyze) {
  const std::string key = AsciiToLower(canonical_name);
  std::scoped_lock lock(stats_freshness_mu_);
  auto& entry = stats_freshness_[key];
  ++entry.analyze_generation;
  if (mark_needs_auto_analyze && !entry.needs_auto_analyze) {
    entry.needs_auto_analyze = true;
    entry.pending_since_steady_ms = SteadyNowMs();
    pending_auto_analyze_hint_.fetch_add(1, std::memory_order_relaxed);
  }
}

Status Database::CreateExtendedStatistics(TransactionContext& ctx,
                                          const ExtendedStatDefinition& def,
                                          bool if_not_exists) {
  std::scoped_lock lock(catalog_mu_);
  if (def.stat_name.empty() || def.stat_name.size() > 256) {
    return Err(StatusCode::kInvalidArgument, "invalid statistics name");
  }
  if (def.kinds_mask == 0 || (def.kinds_mask & ~kExtStatKindAll) != 0) {
    return Err(StatusCode::kInvalidArgument, "invalid statistics kind");
  }
  const bool is_expr = !def.expr_defs.empty();
  const bool is_cols = !def.col_names.empty();
  if (is_expr && is_cols) {
    return Err(StatusCode::kInvalidArgument,
               "CREATE STATISTICS cannot mix bare columns and expressions");
  }
  if (!is_expr && (def.col_names.size() < 2 || def.col_names.size() > 16)) {
    return Err(StatusCode::kInvalidArgument,
               "CREATE STATISTICS requires between 2 and 16 columns");
  }
  if (is_expr && def.expr_defs.size() > 16) {
    return Err(StatusCode::kInvalidArgument,
               "CREATE STATISTICS supports at most 16 expressions");
  }
  ASSIGN_OR_RETURN(Table, tbl,
                   GetTableWithNotFoundMsg(*this, ctx, def.table_canonical));
  const Schema& schema = tbl.GetSchema();
  const std::string canonical(schema.Name());
  ExtendedStatDefinition normalized;
  normalized.stat_name = AsciiToLower(def.stat_name);
  normalized.table_canonical = canonical;
  normalized.kinds_mask = def.kinds_mask;
  if (!is_expr) {
    normalized.col_names.reserve(def.col_names.size());
    for (const std::string& cn : def.col_names) {
      const int off = schema.Offset(ColumnName("", cn));
      if (off < 0) {
        return Err(StatusCode::kNotExists,
                   "column " + cn + " not found in " + canonical);
      }
      const Column& col = schema.GetColumn(static_cast<size_t>(off));
      if (col.IsVector()) {
        return Err(StatusCode::kInvalidArgument,
                   "CREATE STATISTICS does not support VECTOR column " + cn);
      }
      const std::string col_canon(col.Name().name);
      if (std::ranges::any_of(normalized.col_names,
                              [&](const std::string& prev) {
                                return IdentifierEquals(prev, col_canon);
                              })) {
        return Err(StatusCode::kInvalidArgument,
                   "duplicate column " + cn + " in CREATE STATISTICS");
      }
      normalized.col_names.push_back(col_canon);
    }
  } else {
    normalized.expr_defs.reserve(def.expr_defs.size());
    for (const ExpressionStatDef& ed : def.expr_defs) {
      if (ed.expr_sql.empty() ||
          ed.expr_sql.size() > kMaxExpressionStatExprBytes ||
          ed.canonical_key.empty() || ed.canonical_key.size() > 4096 ||
          ed.ref_cols.empty() || ed.ref_cols.size() > 16) {
        return Err(StatusCode::kInvalidArgument,
                   "invalid expression definition in CREATE STATISTICS");
      }
      if (std::ranges::any_of(normalized.expr_defs,
                              [&](const ExpressionStatDef& prev) {
                                return prev.canonical_key == ed.canonical_key;
                              })) {
        return Err(StatusCode::kInvalidArgument,
                   "duplicate expression in CREATE STATISTICS");
      }
      ExpressionStatDef norm_ed;
      norm_ed.expr_sql = ed.expr_sql;
      norm_ed.canonical_key = ed.canonical_key;
      norm_ed.ref_cols.reserve(ed.ref_cols.size());
      for (const std::string& rc : ed.ref_cols) {
        const int off = schema.Offset(ColumnName("", rc));
        if (off < 0) {
          return Err(StatusCode::kNotExists,
                     "column " + rc + " not found in " + canonical);
        }
        const Column& col = schema.GetColumn(static_cast<size_t>(off));
        if (col.IsVector()) {
          return Err(StatusCode::kInvalidArgument,
                     "CREATE STATISTICS does not support VECTOR column " + rc);
        }
        const std::string col_canon(col.Name().name);
        if (std::ranges::none_of(norm_ed.ref_cols,
                                 [&](const std::string& prev) {
                                   return IdentifierEquals(prev, col_canon);
                                 })) {
          norm_ed.ref_cols.push_back(col_canon);
        }
      }
      if (norm_ed.ref_cols.empty()) {
        return Err(StatusCode::kInvalidArgument,
                   "expression statistics target must reference a column");
      }
      normalized.expr_defs.push_back(std::move(norm_ed));
    }
  }
  if (IsTempTablePhysicalName(canonical)) {
    const uint64_t scope = ctx.TempSessionScope();
    const std::string mkey = TempExtStatMapKey(scope, normalized.stat_name);
    const std::string scope_prefix = std::to_string(scope) + ":";
    std::scoped_lock tlock(temp_meta_mu_);
    if (temp_ext_stats_.contains(mkey)) {
      return if_not_exists
                 ? Status::kSuccess
                 : Err(StatusCode::kAlreadyExists,
                       "statistics " + def.stat_name + " already exists");
    }
    size_t table_count = 0;
    for (const auto& [k, v] : temp_ext_stats_) {
      if (k.starts_with(scope_prefix) &&
          IdentifierEquals(v.table_canonical, canonical)) {
        ++table_count;
      }
    }
    if (table_count >= kMaxUserExtendedStatsPerTable) {
      return Err(StatusCode::kInvalidArgument,
                 "too many extended statistics objects on table " + canonical);
    }
    temp_ext_stats_.emplace(mkey, normalized);
    ctx.txn_.AddFinishHook(
        MakeFinishHook([this, mkey, canonical](TransactionStatus status) {
          if (status == TransactionStatus::kCommitted) {
            MarkTableStatsMetaChanged(canonical,
                                      /*mark_needs_auto_analyze=*/true);
          } else {
            std::scoped_lock tl(temp_meta_mu_);
            temp_ext_stats_.erase(mkey);
          }
        }));
    ctx.txn_.MarkStatsDirty(AsciiToLower(canonical));
    return Status::kSuccess;
  }
  const std::string key = ExtStatKey(normalized.stat_name);
  const auto existing = functions_.ReadVisible(ctx.txn_, key);
  if (existing.HasValue()) {
    return if_not_exists
               ? Status::kSuccess
               : Err(StatusCode::kAlreadyExists,
                     "statistics " + def.stat_name + " already exists");
  }
  if (existing.GetStatus() != Status::kNotExists) {
    return existing.GetStatus();
  }
  size_t table_count = 0;
  BPlusTreeIterator iter = functions_.Begin(ctx.txn_);
  for (; iter.IsValid(); ++iter) {
    const std::string& k = iter.Key();
    if (!k.starts_with(kExtStatKeyPrefix)) continue;
    ASSIGN_OR_RETURN(ExtendedStatDefinition, cur,
                     DecodeExtendedStatDefV2(iter.Value()));
    if (IdentifierEquals(cur.table_canonical, canonical)) {
      ++table_count;
    }
  }
  RETURN_IF_FAIL(iter.GetStatus());
  if (table_count >= kMaxUserExtendedStatsPerTable) {
    return Err(StatusCode::kInvalidArgument,
               "too many extended statistics objects on table " + canonical);
  }
  ASSIGN_OR_RETURN(std::string, encoded, EncodeExtendedStatDefV2(normalized));
  RETURN_IF_FAIL(functions_.Insert(ctx.txn_, key, encoded));
  ctx.txn_.MarkStatsDirty(AsciiToLower(canonical));
  ctx.txn_.AddFinishHook(
      MakeFinishHook([this, canonical](TransactionStatus status) {
        if (status == TransactionStatus::kCommitted) {
          MarkTableStatsMetaChanged(canonical,
                                    /*mark_needs_auto_analyze=*/true);
        }
      }));
  return Status::kSuccess;
}

StatusOr<std::string> Database::DropExtendedStatistics(
    TransactionContext& ctx, std::string_view stat_name, bool if_exists) {
  std::scoped_lock lock(catalog_mu_);
  if (stat_name.empty()) {
    return Err(StatusCode::kInvalidArgument, "invalid statistics name");
  }
  const std::string lower_name = AsciiToLower(stat_name);
  std::string table_canonical;
  const uint64_t scope = ctx.TempSessionScope();
  const std::string temp_key = TempExtStatMapKey(scope, lower_name);
  bool found_temp = false;
  ExtendedStatDefinition prev_temp;
  {
    std::scoped_lock tlock(temp_meta_mu_);
    if (auto it = temp_ext_stats_.find(temp_key); it != temp_ext_stats_.end()) {
      found_temp = true;
      prev_temp = std::move(it->second);
      table_canonical = prev_temp.table_canonical;
      temp_ext_stats_.erase(it);
    }
  }
  if (!found_temp) {
    const std::string key = ExtStatKey(lower_name);
    const auto existing = functions_.ReadVisible(ctx.txn_, key);
    if (existing.GetStatus() == Status::kNotExists) {
      if (if_exists) {
        return std::string();
      }
      return Err(StatusCode::kNotExists,
                 "statistics " + std::string(stat_name) + " does not exist");
    }
    if (!existing.HasValue()) {
      return existing.GetStatus();
    }
    ASSIGN_OR_RETURN(ExtendedStatDefinition, def,
                     DecodeExtendedStatDefV2(existing.Value()));
    table_canonical = def.table_canonical;
    RETURN_IF_FAIL(functions_.Delete(ctx.txn_, key));
  }
  // Remove matching TLSTEXT9 entry if statistics currently exist for the table.
  auto tbl_or = GetTable(ctx, table_canonical);
  if (tbl_or.HasValue()) {
    auto st_or = GetStatistics(ctx, table_canonical);
    if (st_or.HasValue() && st_or.Value().ExtendedStats() != nullptr) {
      TableStatistics updated = st_or.MoveValue();
      std::vector<ExtendedStatEntry> kept;
      bool removed = false;
      for (const ExtendedStatEntry& e : *updated.ExtendedStats()) {
        if (e.user_declared && IdentifierEquals(e.stat_name, lower_name)) {
          removed = true;
        } else {
          kept.push_back(e);
        }
      }
      if (removed) {
        updated.SetExtendedStats(std::move(kept));
        bool any_written = false;
        const Status wst = WriteSplitStatistics(
            statistics_, ctx.txn_, table_canonical, updated, &any_written);
        if (!wst.ok()) {
          if (found_temp) {
            std::scoped_lock tlock(temp_meta_mu_);
            temp_ext_stats_.emplace(temp_key, std::move(prev_temp));
          }
          if (any_written) ctx.txn_.MarkFailed();
          return wst;
        }
      }
    }
  }
  ctx.EraseCachedRelation(table_canonical);
  ctx.txn_.MarkStatsDirty(AsciiToLower(table_canonical));
  if (found_temp) {
    ctx.txn_.AddFinishHook(
        MakeFinishHook([this, temp_key, prev_temp = std::move(prev_temp),
                        table_canonical](TransactionStatus status) {
          if (status == TransactionStatus::kCommitted) {
            MarkTableStatsMetaChanged(table_canonical,
                                      /*mark_needs_auto_analyze=*/false);
          } else {
            std::scoped_lock tl(temp_meta_mu_);
            temp_ext_stats_.emplace(temp_key, prev_temp);
          }
        }));
  } else {
    ctx.txn_.AddFinishHook(
        MakeFinishHook([this, table_canonical](TransactionStatus status) {
          if (status == TransactionStatus::kCommitted) {
            MarkTableStatsMetaChanged(table_canonical,
                                      /*mark_needs_auto_analyze=*/false);
          }
        }));
  }
  return table_canonical;
}

StatusOr<std::vector<ExtendedStatDefinition>>
Database::ListExtendedStatisticsForTable(TransactionContext& ctx,
                                         std::string_view table_name) {
  std::vector<ExtendedStatDefinition> out;
  if (IsTempTablePhysicalName(table_name)) {
    const std::string scope_prefix =
        std::to_string(ctx.TempSessionScope()) + ":";
    std::scoped_lock tlock(temp_meta_mu_);
    for (const auto& [k, v] : temp_ext_stats_) {
      if (k.starts_with(scope_prefix) &&
          IdentifierEquals(v.table_canonical, table_name)) {
        out.push_back(v);
      }
    }
    std::ranges::sort(out, {}, &ExtendedStatDefinition::stat_name);
    return out;
  }
  BPlusTreeIterator iter = functions_.Begin(ctx.txn_);
  for (; iter.IsValid(); ++iter) {
    const std::string& k = iter.Key();
    if (!k.starts_with(kExtStatKeyPrefix)) continue;
    auto vis = functions_.ReadVisible(ctx.txn_, k);
    if (vis.GetStatus() == Status::kNotExists) continue;
    if (!vis.HasValue()) return vis.GetStatus();
    ASSIGN_OR_RETURN(ExtendedStatDefinition, def,
                     DecodeExtendedStatDefV2(vis.Value()));
    if (IdentifierEquals(def.table_canonical, table_name)) {
      out.push_back(std::move(def));
    }
  }
  RETURN_IF_FAIL(iter.GetStatus());
  std::ranges::sort(out, {}, &ExtendedStatDefinition::stat_name);
  return out;
}

Status Database::DeleteExtendedStatisticsForTableLocked(
    TransactionContext& ctx, std::string_view canonical, bool* any_mutated) {
  if (IsTempTablePhysicalName(canonical)) {
    std::vector<std::pair<std::string, ExtendedStatDefinition>> removed;
    {
      std::scoped_lock tlock(temp_meta_mu_);
      for (auto it = temp_ext_stats_.begin(); it != temp_ext_stats_.end();) {
        if (IdentifierEquals(it->second.table_canonical, canonical)) {
          removed.emplace_back(it->first, std::move(it->second));
          it = temp_ext_stats_.erase(it);
        } else {
          ++it;
        }
      }
    }
    if (!removed.empty()) {
      ctx.txn_.AddFinishHook(MakeFinishHook(
          [this, removed = std::move(removed)](TransactionStatus status) {
            if (status != TransactionStatus::kCommitted) {
              std::scoped_lock tl(temp_meta_mu_);
              for (const auto& [k, v] : removed) {
                temp_ext_stats_.try_emplace(k, v);
              }
            }
          }));
    }
    return Status::kSuccess;
  }
  std::vector<std::string> keys;
  BPlusTreeIterator iter = functions_.Begin(ctx.txn_);
  for (; iter.IsValid(); ++iter) {
    const std::string& k = iter.Key();
    if (!k.starts_with(kExtStatKeyPrefix)) continue;
    ASSIGN_OR_RETURN(ExtendedStatDefinition, def,
                     DecodeExtendedStatDefV2(iter.Value()));
    if (IdentifierEquals(def.table_canonical, canonical)) {
      keys.push_back(k);
    }
  }
  RETURN_IF_FAIL(iter.GetStatus());
  for (const std::string& k : keys) {
    RETURN_IF_FAIL(DeleteTreeKeyIfPresent(functions_, ctx.txn_, k));
    if (any_mutated != nullptr) *any_mutated = true;
  }
  return Status::kSuccess;
}

Status Database::RenameExtendedStatisticsTableLocked(
    TransactionContext& ctx, std::string_view old_canonical,
    std::string_view new_canonical) {
  if (IsTempTablePhysicalName(old_canonical)) {
    std::vector<std::string> keys;
    {
      std::scoped_lock tlock(temp_meta_mu_);
      for (auto& [k, v] : temp_ext_stats_) {
        if (IdentifierEquals(v.table_canonical, old_canonical)) {
          v.table_canonical = std::string(new_canonical);
          keys.push_back(k);
        }
      }
    }
    if (!keys.empty()) {
      ctx.txn_.AddFinishHook(MakeFinishHook(
          [this, keys = std::move(keys),
           old_name = std::string(old_canonical)](TransactionStatus status) {
            if (status != TransactionStatus::kCommitted) {
              std::scoped_lock tl(temp_meta_mu_);
              for (const std::string& k : keys) {
                if (auto it = temp_ext_stats_.find(k);
                    it != temp_ext_stats_.end()) {
                  it->second.table_canonical = old_name;
                }
              }
            }
          }));
    }
    return Status::kSuccess;
  }
  std::vector<std::pair<std::string, ExtendedStatDefinition>> to_update;
  BPlusTreeIterator iter = functions_.Begin(ctx.txn_);
  for (; iter.IsValid(); ++iter) {
    const std::string& k = iter.Key();
    if (!k.starts_with(kExtStatKeyPrefix)) continue;
    ASSIGN_OR_RETURN(ExtendedStatDefinition, def,
                     DecodeExtendedStatDefV2(iter.Value()));
    if (IdentifierEquals(def.table_canonical, old_canonical)) {
      def.table_canonical = std::string(new_canonical);
      to_update.emplace_back(k, std::move(def));
    }
  }
  RETURN_IF_FAIL(iter.GetStatus());
  for (const auto& [k, def] : to_update) {
    ASSIGN_OR_RETURN(std::string, enc, EncodeExtendedStatDefV2(def));
    RETURN_IF_FAIL(ReplaceTreeKey(functions_, ctx.txn_, k, enc));
  }
  return Status::kSuccess;
}

Status Database::RenameExtendedStatisticsColumnLocked(
    TransactionContext& ctx, std::string_view canonical,
    std::string_view old_column, std::string_view new_column) {
  auto rewrite = [&](ExtendedStatDefinition& def) -> bool {
    bool changed = false;
    for (std::string& cn : def.col_names) {
      if (IdentifierEquals(cn, old_column)) {
        cn = std::string(new_column);
        changed = true;
      }
    }
    for (ExpressionStatDef& ed : def.expr_defs) {
      bool ref_hit = false;
      for (std::string& rc : ed.ref_cols) {
        if (IdentifierEquals(rc, old_column)) {
          rc = std::string(new_column);
          ref_hit = true;
        }
      }
      if (ref_hit) {
        ed.expr_sql =
            RewriteSqlColumnIdent(ed.expr_sql, old_column, new_column);
        changed = true;
      }
    }
    return changed;
  };
  if (IsTempTablePhysicalName(canonical)) {
    std::vector<std::pair<std::string, ExtendedStatDefinition>> prevs;
    {
      std::scoped_lock tlock(temp_meta_mu_);
      for (auto& [k, v] : temp_ext_stats_) {
        if (!IdentifierEquals(v.table_canonical, canonical)) continue;
        ExtendedStatDefinition copy = v;
        if (rewrite(v)) {
          prevs.emplace_back(k, std::move(copy));
        }
      }
    }
    if (!prevs.empty()) {
      ctx.txn_.AddFinishHook(MakeFinishHook(
          [this, prevs = std::move(prevs)](TransactionStatus status) {
            if (status != TransactionStatus::kCommitted) {
              std::scoped_lock tl(temp_meta_mu_);
              for (const auto& [k, v] : prevs) {
                temp_ext_stats_.insert_or_assign(k, v);
              }
            }
          }));
    }
    return Status::kSuccess;
  }
  std::vector<std::pair<std::string, ExtendedStatDefinition>> to_update;
  BPlusTreeIterator iter = functions_.Begin(ctx.txn_);
  for (; iter.IsValid(); ++iter) {
    const std::string& k = iter.Key();
    if (!k.starts_with(kExtStatKeyPrefix)) continue;
    ASSIGN_OR_RETURN(ExtendedStatDefinition, def,
                     DecodeExtendedStatDefV2(iter.Value()));
    if (IdentifierEquals(def.table_canonical, canonical) && rewrite(def)) {
      to_update.emplace_back(k, std::move(def));
    }
  }
  RETURN_IF_FAIL(iter.GetStatus());
  for (const auto& [k, def] : to_update) {
    ASSIGN_OR_RETURN(std::string, enc, EncodeExtendedStatDefV2(def));
    RETURN_IF_FAIL(ReplaceTreeKey(functions_, ctx.txn_, k, enc));
  }
  return Status::kSuccess;
}

Status Database::LoadTableForeignKeys(Transaction& txn, Table* table) const {
  if (table == nullptr) {
    return Status::kSuccess;
  }
  const std::string canonical(table->GetSchema().Name());
  if (IsTempTablePhysicalName(canonical)) {
    const std::string lkey = AsciiToLower(canonical);
    std::vector<TableForeignKey> loaded;
    {
      std::scoped_lock tlock(temp_meta_mu_);
      if (auto it = temp_foreign_keys_.find(lkey);
          it != temp_foreign_keys_.end()) {
        loaded = it->second;
      }
    }
    table->SetForeignKeys(std::move(loaded));
    return Status::kSuccess;
  }
  const auto vis = const_cast<BPlusTree&>(functions_)
                       .ReadVisible(txn, ForeignKeyCatalogKey(canonical));
  if (vis.GetStatus() == Status::kNotExists) {
    table->SetForeignKeys({});
    return Status::kSuccess;
  }
  if (!vis.HasValue()) {
    return vis.GetStatus();
  }
  ASSIGN_OR_RETURN(std::vector<TableForeignKey>, fks,
                   DecodeForeignKeysV1(vis.Value()));
  table->SetForeignKeys(std::move(fks));
  return Status::kSuccess;
}

Status Database::SetTableForeignKeys(TransactionContext& ctx,
                                     std::string_view table_name,
                                     std::vector<TableForeignKey> fks) {
  std::scoped_lock lock(catalog_mu_);
  ASSIGN_OR_RETURN(Table, tbl, GetTableWithNotFoundMsg(*this, ctx, table_name));
  const Schema& schema = tbl.GetSchema();
  const std::string canonical(schema.Name());
  if (fks.size() > kMaxForeignKeysPerTable) {
    return Err(StatusCode::kInvalidArgument,
               "too many FOREIGN KEY constraints on table " + canonical);
  }
  const bool child_is_temp = IsTempTablePhysicalName(canonical);
  std::vector<TableLease> parent_leases;
  std::vector<TableForeignKey> normalized;
  normalized.reserve(fks.size());
  for (const TableForeignKey& raw : fks) {
    if (raw.child_columns.empty() || raw.child_columns.size() > 16 ||
        raw.parent_columns.size() != raw.child_columns.size() ||
        raw.parent_table.empty()) {
      return Err(StatusCode::kInvalidArgument,
                 "invalid FOREIGN KEY definition on " + canonical);
    }
    TableForeignKey fk;
    fk.name = raw.name;
    fk.enforced = raw.enforced;
    std::vector<ValueType> child_types;
    std::vector<bool> child_unsigned;
    std::vector<decltype(std::declval<const Column&>().GetCollation())>
        child_collations;
    for (const std::string& cn : raw.child_columns) {
      const int off = schema.Offset(ColumnName("", cn));
      if (off < 0) {
        return Err(StatusCode::kInvalidArgument,
                   "FOREIGN KEY on unknown column " + cn);
      }
      const Column& col = schema.GetColumn(static_cast<size_t>(off));
      if (std::ranges::any_of(fk.child_columns, [&](const std::string& p) {
            return IdentifierEquals(p, col.Name().name);
          })) {
        return Err(StatusCode::kInvalidArgument,
                   "duplicate child column " + cn + " in FOREIGN KEY");
      }
      fk.child_columns.push_back(col.Name().name);
      child_types.push_back(col.Type());
      child_unsigned.push_back(col.IsUnsigned());
      child_collations.push_back(col.GetCollation());
    }
    const Schema* parent_schema = &schema;
    Table parent_obj;
    if (IdentifierEquals(raw.parent_table, canonical)) {
      fk.parent_table = AsciiToLower(canonical);
    } else {
      auto p_or = GetTable(ctx, raw.parent_table);
      if (!p_or.HasValue()) {
        return p_or.GetStatus() == Status::kNotExists
                   ? Err(StatusCode::kInvalidArgument,
                         "FOREIGN KEY references missing table " +
                             raw.parent_table)
                   : p_or.GetStatus();
      }
      parent_obj = p_or.MoveValue();
      const std::string pcanon(parent_obj.GetSchema().Name());
      if (!child_is_temp && IsTempTablePhysicalName(pcanon)) {
        return Err(StatusCode::kInvalidArgument,
                   "FOREIGN KEY of persistent table cannot reference "
                   "temporary table " +
                       raw.parent_table);
      }
      if (fk.enforced) {
        auto lease = parent_obj.AcquireLease(ctx.txn_.ID());
        if (!lease.HasValue()) {
          return Err(StatusCode::kConflicts,
                     "FOREIGN KEY references a table being dropped: " +
                         raw.parent_table);
        }
        parent_leases.push_back(std::move(lease).MoveValue());
        ctx.txn_.AddLiveIncarnationCheck(parent_obj.incarnation_state_);
      }
      fk.parent_table = AsciiToLower(pcanon);
      parent_schema = &parent_obj.GetSchema();
    }
    for (size_t i = 0; i < raw.parent_columns.size(); ++i) {
      const int poff =
          parent_schema->Offset(ColumnName("", raw.parent_columns[i]));
      if (poff < 0) {
        return Err(StatusCode::kInvalidArgument,
                   "FOREIGN KEY references missing column " + raw.parent_table +
                       "." + raw.parent_columns[i]);
      }
      const Column& pcol = parent_schema->GetColumn(static_cast<size_t>(poff));
      if (std::ranges::any_of(fk.parent_columns, [&](const std::string& p) {
            return IdentifierEquals(p, pcol.Name().name);
          })) {
        return Err(StatusCode::kInvalidArgument, "duplicate parent column " +
                                                     raw.parent_columns[i] +
                                                     " in FOREIGN KEY");
      }
      if (pcol.Type() != child_types[i]) {
        return Err(StatusCode::kInvalidArgument,
                   "FOREIGN KEY has a type mismatch with " + raw.parent_table +
                       "." + raw.parent_columns[i]);
      }
      if (pcol.IsUnsigned() != child_unsigned[i]) {
        return Err(StatusCode::kInvalidArgument,
                   "FOREIGN KEY has a signedness mismatch with " +
                       raw.parent_table + "." + raw.parent_columns[i]);
      }
      if (pcol.GetCollation() != child_collations[i]) {
        return Err(StatusCode::kInvalidArgument,
                   "FOREIGN KEY has a collation mismatch with " +
                       raw.parent_table + "." + raw.parent_columns[i]);
      }
      fk.parent_columns.push_back(pcol.Name().name);
    }
    normalized.push_back(std::move(fk));
  }
  if (child_is_temp) {
    const std::string lkey = AsciiToLower(canonical);
    std::optional<std::vector<TableForeignKey>> prev;
    {
      std::scoped_lock tlock(temp_meta_mu_);
      if (auto it = temp_foreign_keys_.find(lkey);
          it != temp_foreign_keys_.end()) {
        prev = std::move(it->second);
      }
      if (normalized.empty()) {
        temp_foreign_keys_.erase(lkey);
      } else {
        temp_foreign_keys_.insert_or_assign(lkey, normalized);
      }
    }
    ctx.txn_.AddFinishHook(MakeFinishHook(
        [this, lkey, prev = std::move(prev)](TransactionStatus status) {
          if (status != TransactionStatus::kCommitted) {
            std::scoped_lock tl(temp_meta_mu_);
            if (prev.has_value()) {
              temp_foreign_keys_.insert_or_assign(lkey, *prev);
            } else {
              temp_foreign_keys_.erase(lkey);
            }
          }
        }));
  } else {
    const std::string key = ForeignKeyCatalogKey(canonical);
    if (normalized.empty()) {
      RETURN_IF_FAIL(DeleteTreeKeyIfPresent(functions_, ctx.txn_, key));
    } else {
      ASSIGN_OR_RETURN(std::string, enc, EncodeForeignKeysV1(normalized));
      RETURN_IF_FAIL(ReplaceTreeKey(functions_, ctx.txn_, key, enc));
    }
  }
  ctx.EraseCachedRelation(canonical);
  MarkCatalogMutated(ctx);
  return Status::kSuccess;
}

Status Database::DeleteForeignKeysForDroppedTableLocked(
    TransactionContext& ctx, std::string_view canonical, bool* any_mutated) {
  const std::string lcanon = AsciiToLower(canonical);
  if (!IsTempTablePhysicalName(canonical)) {
    const Status st =
        functions_.Delete(ctx.txn_, ForeignKeyCatalogKey(canonical));
    if (st == Status::kSuccess) {
      if (any_mutated != nullptr) *any_mutated = true;
    } else if (st != Status::kNotExists) {
      return st;
    }
  }
  // Remove NOT ENFORCED FK edges on other tables pointing at the dropped
  // parent.
  std::vector<std::pair<std::string, std::vector<TableForeignKey>>> persist_upd;
  BPlusTreeIterator iter = functions_.Begin(ctx.txn_);
  for (; iter.IsValid(); ++iter) {
    const std::string& k = iter.Key();
    if (!k.starts_with(kForeignKeyPrefix)) continue;
    ASSIGN_OR_RETURN(std::vector<TableForeignKey>, fks,
                     DecodeForeignKeysV1(iter.Value()));
    const size_t before = fks.size();
    std::erase_if(fks, [&](const TableForeignKey& fk) {
      return !fk.enforced && IdentifierEquals(fk.parent_table, canonical);
    });
    if (fks.size() != before) {
      persist_upd.emplace_back(k, std::move(fks));
    }
  }
  RETURN_IF_FAIL(iter.GetStatus());
  for (const auto& [k, fks] : persist_upd) {
    if (fks.empty()) {
      RETURN_IF_FAIL(DeleteTreeKeyIfPresent(functions_, ctx.txn_, k));
    } else {
      ASSIGN_OR_RETURN(std::string, enc, EncodeForeignKeysV1(fks));
      RETURN_IF_FAIL(ReplaceTreeKey(functions_, ctx.txn_, k, enc));
    }
    ctx.EraseCachedRelation(k.substr(kForeignKeyPrefix.size()));
    if (any_mutated != nullptr) *any_mutated = true;
  }
  std::vector<std::pair<std::string, std::vector<TableForeignKey>>> temp_prev;
  {
    std::scoped_lock tlock(temp_meta_mu_);
    for (auto it = temp_foreign_keys_.begin();
         it != temp_foreign_keys_.end();) {
      if (it->first == lcanon) {
        temp_prev.emplace_back(it->first, std::move(it->second));
        it = temp_foreign_keys_.erase(it);
        continue;
      }
      auto copy = it->second;
      const size_t before = it->second.size();
      std::erase_if(it->second, [&](const TableForeignKey& fk) {
        return !fk.enforced && IdentifierEquals(fk.parent_table, canonical);
      });
      if (it->second.size() != before) {
        temp_prev.emplace_back(it->first, std::move(copy));
        if (it->second.empty()) {
          it = temp_foreign_keys_.erase(it);
          continue;
        }
      }
      ++it;
    }
  }
  if (!temp_prev.empty()) {
    ctx.txn_.AddFinishHook(MakeFinishHook(
        [this, temp_prev = std::move(temp_prev)](TransactionStatus status) {
          if (status != TransactionStatus::kCommitted) {
            std::scoped_lock tl(temp_meta_mu_);
            for (const auto& [k, v] : temp_prev) {
              temp_foreign_keys_.insert_or_assign(k, v);
            }
          }
        }));
  }
  return Status::kSuccess;
}

Status Database::RenameForeignKeysTableLocked(TransactionContext& ctx,
                                              std::string_view old_canonical,
                                              std::string_view new_canonical) {
  const std::string lold = AsciiToLower(old_canonical);
  const std::string lnew = AsciiToLower(new_canonical);
  auto rewrite_parents = [&](std::vector<TableForeignKey>& fks,
                             bool include_self) -> bool {
    bool changed = false;
    for (TableForeignKey& fk : fks) {
      if ((include_self || !fk.enforced) &&
          IdentifierEquals(fk.parent_table, old_canonical)) {
        fk.parent_table = lnew;
        changed = true;
      }
    }
    return changed;
  };
  const bool is_temp = IsTempTablePhysicalName(old_canonical);
  if (!is_temp) {
    const std::string old_k = ForeignKeyCatalogKey(old_canonical);
    const std::string new_k = ForeignKeyCatalogKey(new_canonical);
    auto cur = functions_.ReadVisible(ctx.txn_, old_k);
    if (cur.HasValue()) {
      ASSIGN_OR_RETURN(std::vector<TableForeignKey>, fks,
                       DecodeForeignKeysV1(cur.Value()));
      rewrite_parents(fks, /*include_self=*/true);
      ASSIGN_OR_RETURN(std::string, enc, EncodeForeignKeysV1(fks));
      RETURN_IF_FAIL(ReplaceTreeKey(functions_, ctx.txn_, new_k, enc));
      if (old_k != new_k) {
        RETURN_IF_FAIL(DeleteTreeKeyIfPresent(functions_, ctx.txn_, old_k));
      }
    } else if (cur.GetStatus() != Status::kNotExists) {
      return cur.GetStatus();
    }
    std::vector<std::pair<std::string, std::vector<TableForeignKey>>> upd;
    BPlusTreeIterator iter = functions_.Begin(ctx.txn_);
    for (; iter.IsValid(); ++iter) {
      const std::string& k = iter.Key();
      if (!k.starts_with(kForeignKeyPrefix) || k == new_k) continue;
      ASSIGN_OR_RETURN(std::vector<TableForeignKey>, fks,
                       DecodeForeignKeysV1(iter.Value()));
      if (rewrite_parents(fks, /*include_self=*/false)) {
        upd.emplace_back(k, std::move(fks));
      }
    }
    RETURN_IF_FAIL(iter.GetStatus());
    for (const auto& [k, fks] : upd) {
      ASSIGN_OR_RETURN(std::string, enc, EncodeForeignKeysV1(fks));
      RETURN_IF_FAIL(ReplaceTreeKey(functions_, ctx.txn_, k, enc));
      ctx.EraseCachedRelation(k.substr(kForeignKeyPrefix.size()));
    }
  }
  std::optional<std::vector<TableForeignKey>> moved_prev;
  std::vector<std::pair<std::string, std::vector<TableForeignKey>>> other_prev;
  {
    std::scoped_lock tlock(temp_meta_mu_);
    if (is_temp) {
      if (auto it = temp_foreign_keys_.find(lold);
          it != temp_foreign_keys_.end()) {
        moved_prev = it->second;
        auto moved = std::move(it->second);
        temp_foreign_keys_.erase(it);
        rewrite_parents(moved, /*include_self=*/true);
        temp_foreign_keys_.insert_or_assign(lnew, std::move(moved));
      }
    }
    for (auto& [k, fks] : temp_foreign_keys_) {
      if (is_temp && k == lnew) continue;
      auto copy = fks;
      if (rewrite_parents(fks, /*include_self=*/false)) {
        other_prev.emplace_back(k, std::move(copy));
      }
    }
  }
  if (moved_prev.has_value() || !other_prev.empty()) {
    ctx.txn_.AddFinishHook(MakeFinishHook(
        [this, lold, lnew, moved_prev = std::move(moved_prev),
         other_prev = std::move(other_prev)](TransactionStatus status) {
          if (status != TransactionStatus::kCommitted) {
            std::scoped_lock tl(temp_meta_mu_);
            if (moved_prev.has_value()) {
              temp_foreign_keys_.erase(lnew);
              temp_foreign_keys_.insert_or_assign(lold, *moved_prev);
            }
            for (const auto& [k, v] : other_prev) {
              temp_foreign_keys_.insert_or_assign(k, v);
            }
          }
        }));
  }
  return Status::kSuccess;
}

Status Database::RenameForeignKeysColumnLocked(TransactionContext& ctx,
                                               std::string_view canonical,
                                               std::string_view old_column,
                                               std::string_view new_column) {
  auto rewrite = [&](std::vector<TableForeignKey>& fks,
                     bool is_child_table) -> bool {
    bool changed = false;
    for (TableForeignKey& fk : fks) {
      if (is_child_table) {
        for (std::string& cn : fk.child_columns) {
          if (IdentifierEquals(cn, old_column)) {
            cn = std::string(new_column);
            changed = true;
          }
        }
      }
      if ((is_child_table || !fk.enforced) &&
          IdentifierEquals(fk.parent_table, canonical)) {
        for (std::string& pn : fk.parent_columns) {
          if (IdentifierEquals(pn, old_column)) {
            pn = std::string(new_column);
            changed = true;
          }
        }
      }
    }
    return changed;
  };
  const std::string lcanon = AsciiToLower(canonical);
  std::vector<std::pair<std::string, std::vector<TableForeignKey>>> upd;
  BPlusTreeIterator iter = functions_.Begin(ctx.txn_);
  for (; iter.IsValid(); ++iter) {
    const std::string& k = iter.Key();
    if (!k.starts_with(kForeignKeyPrefix)) continue;
    const bool is_child = k.substr(kForeignKeyPrefix.size()) == lcanon;
    ASSIGN_OR_RETURN(std::vector<TableForeignKey>, fks,
                     DecodeForeignKeysV1(iter.Value()));
    if (rewrite(fks, is_child)) {
      upd.emplace_back(k, std::move(fks));
    }
  }
  RETURN_IF_FAIL(iter.GetStatus());
  for (const auto& [k, fks] : upd) {
    ASSIGN_OR_RETURN(std::string, enc, EncodeForeignKeysV1(fks));
    RETURN_IF_FAIL(ReplaceTreeKey(functions_, ctx.txn_, k, enc));
    ctx.EraseCachedRelation(k.substr(kForeignKeyPrefix.size()));
  }
  std::vector<std::pair<std::string, std::vector<TableForeignKey>>> temp_prev;
  {
    std::scoped_lock tlock(temp_meta_mu_);
    for (auto& [k, fks] : temp_foreign_keys_) {
      auto copy = fks;
      if (rewrite(fks, k == lcanon)) {
        temp_prev.emplace_back(k, std::move(copy));
      }
    }
  }
  if (!temp_prev.empty()) {
    ctx.txn_.AddFinishHook(MakeFinishHook(
        [this, temp_prev = std::move(temp_prev)](TransactionStatus status) {
          if (status != TransactionStatus::kCommitted) {
            std::scoped_lock tl(temp_meta_mu_);
            for (const auto& [k, v] : temp_prev) {
              temp_foreign_keys_.insert_or_assign(k, v);
            }
          }
        }));
  }
  return Status::kSuccess;
}

Status Database::LoadTableCheckConstraints(Transaction& txn,
                                           Table* table) const {
  if (table == nullptr) {
    return Status::kSuccess;
  }
  const std::string canonical(table->GetSchema().Name());
  if (IsTempTablePhysicalName(canonical)) {
    const std::string lkey = AsciiToLower(canonical);
    std::vector<TableCheckConstraint> loaded;
    {
      std::scoped_lock tlock(temp_meta_mu_);
      if (auto it = temp_check_constraints_.find(lkey);
          it != temp_check_constraints_.end()) {
        loaded = it->second;
      }
    }
    table->SetEnforcedCheckConstraints(std::move(loaded));
    return Status::kSuccess;
  }
  const auto vis = const_cast<BPlusTree&>(functions_)
                       .ReadVisible(txn, CheckConstraintCatalogKey(canonical));
  if (vis.GetStatus() == Status::kNotExists) {
    table->SetEnforcedCheckConstraints({});
    return Status::kSuccess;
  }
  if (!vis.HasValue()) {
    return vis.GetStatus();
  }
  ASSIGN_OR_RETURN(std::vector<TableCheckConstraint>, checks,
                   DecodeCheckConstraintsV1(vis.Value()));
  table->SetEnforcedCheckConstraints(std::move(checks));
  return Status::kSuccess;
}

Status Database::SetTableCheckConstraints(
    TransactionContext& ctx, std::string_view table_name,
    std::vector<TableCheckConstraint> checks) {
  std::scoped_lock lock(catalog_mu_);
  ASSIGN_OR_RETURN(Table, tbl, GetTableWithNotFoundMsg(*this, ctx, table_name));
  const std::string canonical(tbl.GetSchema().Name());
  if (checks.size() > kMaxCheckConstraintsPerTable) {
    return Err(StatusCode::kInvalidArgument,
               "too many CHECK constraints on table " + canonical);
  }
  for (const TableCheckConstraint& ck : checks) {
    if (ck.name.size() > kMaxCheckConstraintNameBytes || ck.expr_sql.empty() ||
        ck.expr_sql.size() > kMaxCheckConstraintSqlBytes ||
        ck.expr_blob.empty() ||
        ck.expr_blob.size() > kMaxCheckConstraintBlobBytes) {
      return Err(StatusCode::kInvalidArgument,
                 "invalid CHECK constraint definition on " + canonical);
    }
  }
  if (IsTempTablePhysicalName(canonical)) {
    const std::string lkey = AsciiToLower(canonical);
    std::optional<std::vector<TableCheckConstraint>> prev;
    {
      std::scoped_lock tlock(temp_meta_mu_);
      if (auto it = temp_check_constraints_.find(lkey);
          it != temp_check_constraints_.end()) {
        prev = std::move(it->second);
      }
      if (checks.empty()) {
        temp_check_constraints_.erase(lkey);
      } else {
        temp_check_constraints_.insert_or_assign(lkey, std::move(checks));
      }
    }
    ctx.txn_.AddFinishHook(MakeFinishHook(
        [this, lkey, prev = std::move(prev)](TransactionStatus status) {
          if (status != TransactionStatus::kCommitted) {
            std::scoped_lock tl(temp_meta_mu_);
            if (prev.has_value()) {
              temp_check_constraints_.insert_or_assign(lkey, *prev);
            } else {
              temp_check_constraints_.erase(lkey);
            }
          }
        }));
  } else {
    const std::string key = CheckConstraintCatalogKey(canonical);
    if (checks.empty()) {
      RETURN_IF_FAIL(DeleteTreeKeyIfPresent(functions_, ctx.txn_, key));
    } else {
      ASSIGN_OR_RETURN(std::string, enc, EncodeCheckConstraintsV1(checks));
      RETURN_IF_FAIL(ReplaceTreeKey(functions_, ctx.txn_, key, enc));
    }
  }
  ctx.EraseCachedRelation(canonical);
  MarkCatalogMutated(ctx);
  return Status::kSuccess;
}

Status Database::DeleteCheckConstraintsForTableLocked(
    TransactionContext& ctx, std::string_view canonical, bool* any_mutated) {
  if (!IsTempTablePhysicalName(canonical)) {
    const Status st =
        functions_.Delete(ctx.txn_, CheckConstraintCatalogKey(canonical));
    if (st == Status::kSuccess) {
      if (any_mutated != nullptr) *any_mutated = true;
    } else if (st != Status::kNotExists) {
      return st;
    }
    return Status::kSuccess;
  }
  const std::string lcanon = AsciiToLower(canonical);
  std::optional<std::vector<TableCheckConstraint>> prev;
  {
    std::scoped_lock tlock(temp_meta_mu_);
    if (auto it = temp_check_constraints_.find(lcanon);
        it != temp_check_constraints_.end()) {
      prev = std::move(it->second);
      temp_check_constraints_.erase(it);
    }
  }
  if (prev.has_value()) {
    ctx.txn_.AddFinishHook(MakeFinishHook(
        [this, lcanon, prev = std::move(*prev)](TransactionStatus status) {
          if (status != TransactionStatus::kCommitted) {
            std::scoped_lock tl(temp_meta_mu_);
            temp_check_constraints_.insert_or_assign(lcanon, prev);
          }
        }));
  }
  return Status::kSuccess;
}

Status Database::RenameCheckConstraintsTableLocked(
    TransactionContext& ctx, std::string_view old_canonical,
    std::string_view new_canonical) {
  const std::string lold = AsciiToLower(old_canonical);
  const std::string lnew = AsciiToLower(new_canonical);
  if (lold == lnew) {
    return Status::kSuccess;
  }
  if (!IsTempTablePhysicalName(old_canonical)) {
    const std::string old_k = CheckConstraintCatalogKey(old_canonical);
    const std::string new_k = CheckConstraintCatalogKey(new_canonical);
    auto cur = functions_.ReadVisible(ctx.txn_, old_k);
    if (cur.HasValue()) {
      RETURN_IF_FAIL(DecodeCheckConstraintsV1(cur.Value()).GetStatus());
      RETURN_IF_FAIL(ReplaceTreeKey(functions_, ctx.txn_, new_k, cur.Value()));
      RETURN_IF_FAIL(DeleteTreeKeyIfPresent(functions_, ctx.txn_, old_k));
    } else if (cur.GetStatus() != Status::kNotExists) {
      return cur.GetStatus();
    }
    return Status::kSuccess;
  }
  std::optional<std::vector<TableCheckConstraint>> moved_prev;
  {
    std::scoped_lock tlock(temp_meta_mu_);
    if (auto it = temp_check_constraints_.find(lold);
        it != temp_check_constraints_.end()) {
      moved_prev = it->second;
      auto moved = std::move(it->second);
      temp_check_constraints_.erase(it);
      temp_check_constraints_.insert_or_assign(lnew, std::move(moved));
    }
  }
  if (moved_prev.has_value()) {
    ctx.txn_.AddFinishHook(
        MakeFinishHook([this, lold, lnew, prev = std::move(*moved_prev)](
                           TransactionStatus status) {
          if (status != TransactionStatus::kCommitted) {
            std::scoped_lock tl(temp_meta_mu_);
            temp_check_constraints_.erase(lnew);
            temp_check_constraints_.insert_or_assign(lold, prev);
          }
        }));
  }
  return Status::kSuccess;
}

void Database::MarkTableStatsPublished(std::string_view canonical_name,
                                       page_id_t first_pid,
                                       uint64_t layout_generation,
                                       uint64_t rows,
                                       uint64_t auto_analyze_run_token,
                                       int64_t analyzed_at_ms) {
  const int64_t now_ms = SteadyNowMs();
  const std::string key = AsciiToLower(canonical_name);
  {
    std::scoped_lock lock(stats_freshness_mu_);
    auto& entry = stats_freshness_[key];
    const bool was_dirty = entry.committed_mutations > 0;
    const bool was_pending = entry.needs_auto_analyze;
    const bool retain_delta =
        auto_analyze_run_token != 0 && entry.in_flight &&
        entry.in_flight_token == auto_analyze_run_token &&
        entry.pending_publish_run_token == auto_analyze_run_token;
    entry.first_pid = first_pid;
    entry.analyzed_rows = rows;
    if (retain_delta) {
      const uint64_t captured = entry.pending_publish_captured_mods;
      const uint64_t captured_del = entry.pending_publish_captured_del_mods;
      entry.committed_mutations = entry.committed_mutations >= captured
                                      ? (entry.committed_mutations - captured)
                                      : 0;
      entry.committed_deleted_mutations =
          entry.committed_deleted_mutations >= captured_del
              ? (entry.committed_deleted_mutations - captured_del)
              : 0;
      entry.committed_deleted_mutations = std::min(
          entry.committed_deleted_mutations, entry.committed_mutations);
    } else {
      entry.committed_mutations = 0;
      entry.committed_deleted_mutations = 0;
    }
    entry.ce_drift_base_mutations = 0;
    entry.ce_drift_base_deleted = 0;
    entry.pending_publish_run_token = 0;
    entry.pending_publish_captured_mods = 0;
    entry.pending_publish_captured_del_mods = 0;
    const bool is_dirty = entry.committed_mutations > 0;
    if (was_dirty && !is_dirty) {
      DecrementPendingHint(dirty_tables_hint_);
    } else if (!was_dirty && is_dirty) {
      dirty_tables_hint_.fetch_add(1, std::memory_order_relaxed);
    }
    entry.layout_generation = layout_generation;
    if (analyzed_at_ms > 0) {
      entry.persisted_analyzed_at_ms = analyzed_at_ms;
    }
    entry.last_analyzed_steady_ms = now_ms;
    entry.has_last_analyzed = true;
    entry.next_retry_ms = 0;
    entry.consecutive_failures = 0;
    entry.consecutive_timeouts = 0;
    entry.last_failure_reason.clear();
    const uint64_t threshold = std::max<uint64_t>(256, rows / 5);
    const bool now_pending =
        retain_delta && entry.committed_mutations >= threshold;
    entry.needs_auto_analyze = now_pending;
    entry.pending_since_steady_ms =
        now_pending
            ? (entry.pending_since_steady_ms > 0 ? entry.pending_since_steady_ms
                                                 : now_ms)
            : 0;
    ++entry.analyze_generation;
    if (was_pending && !now_pending) {
      DecrementPendingHint(pending_auto_analyze_hint_);
    } else if (!was_pending && now_pending) {
      pending_auto_analyze_hint_.fetch_add(1, std::memory_order_relaxed);
    }
  }
  InvalidateSharedCeFeedbackTable(key);
  if (!shutting_down_.load(std::memory_order_acquire)) {
    if (const Status st = PersistSharedCeFeedback(); !st.ok()) {
      LOG(WARN) << "MarkTableStatsPublished: failed to persist CE feedback: "
                << st.GetMessage();
    }
  }
}

void Database::RecordTableDmlCommitted(std::string_view table_name,
                                       uint64_t mutated_rows, bool is_delete) {
  if (mutated_rows == 0 || table_name.empty()) {
    return;
  }
  const int64_t now_ms = SteadyNowMs();
  const std::string key = AsciiToLower(table_name);
  uint64_t analyzed_rows = 0;
  bool drift_crossed = false;
  {
    std::scoped_lock lock(stats_freshness_mu_);
    auto& entry = stats_freshness_[key];
    analyzed_rows = entry.analyzed_rows;
    const bool was_dirty = entry.committed_mutations > 0;
    constexpr uint64_t kMax = std::numeric_limits<uint64_t>::max();
    entry.committed_mutations = entry.committed_mutations > kMax - mutated_rows
                                    ? kMax
                                    : entry.committed_mutations + mutated_rows;
    if (is_delete) {
      entry.committed_deleted_mutations =
          entry.committed_deleted_mutations > kMax - mutated_rows
              ? kMax
              : entry.committed_deleted_mutations + mutated_rows;
    }
    if (!was_dirty && entry.committed_mutations > 0) {
      dirty_tables_hint_.fetch_add(1, std::memory_order_relaxed);
    }
    dml_mutation_epoch_.fetch_add(1, std::memory_order_release);
    const uint64_t threshold = std::max<uint64_t>(256, entry.analyzed_rows / 5);
    if (entry.committed_mutations >= threshold) {
      if (!entry.needs_auto_analyze) {
        entry.needs_auto_analyze = true;
        entry.pending_since_steady_ms = now_ms;
        pending_auto_analyze_hint_.fetch_add(1, std::memory_order_relaxed);
      }
    }
    const uint64_t drift_total =
        entry.committed_mutations >= entry.ce_drift_base_mutations
            ? entry.committed_mutations - entry.ce_drift_base_mutations
            : entry.committed_mutations;
    const uint64_t drift_deleted =
        entry.committed_deleted_mutations >= entry.ce_drift_base_deleted
            ? entry.committed_deleted_mutations - entry.ce_drift_base_deleted
            : entry.committed_deleted_mutations;
    const uint64_t ce_threshold = std::max<uint64_t>(
        kSharedCeDmlDriftMinRows, analyzed_rows / kSharedCeDmlDriftDenominator);
    const bool wiped_all =
        is_delete && analyzed_rows > 0 &&
        (drift_deleted >= analyzed_rows || mutated_rows >= analyzed_rows);
    if (drift_total >= ce_threshold || mutated_rows >= ce_threshold ||
        wiped_all) {
      drift_crossed = true;
      entry.ce_drift_base_mutations = entry.committed_mutations;
      entry.ce_drift_base_deleted = entry.committed_deleted_mutations;
    }
  }
  const bool template_evicted = RecordSharedCeFeedbackDml(
      key, mutated_rows, analyzed_rows, is_delete, drift_crossed);
  if (template_evicted || drift_crossed) {
    BumpTableCeFeedbackDriftEpoch(key);
  }
}

void Database::RecordTableDmlOnCommit(TransactionContext& ctx,
                                      std::string_view table_name,
                                      uint64_t mutated_rows, bool is_delete) {
  if (mutated_rows == 0 || table_name.empty()) {
    return;
  }
  if (auto tbl_or = ctx.GetTable(table_name);
      tbl_or.HasValue() && tbl_or.Value() != nullptr) {
    ctx.txn_.NoteTableMutationDelta(tbl_or.Value()->FirstPageId(), mutated_rows,
                                    is_delete ? mutated_rows : 0);
  }
  std::string name = AsciiToLower(table_name);
  ctx.txn_.AddFinishHook(
      MakeFinishHook([this, name = std::move(name), mutated_rows,
                      is_delete](TransactionStatus status) {
        if (status == TransactionStatus::kCommitted) {
          RecordTableDmlCommitted(name, mutated_rows, is_delete);
        }
      }));
}

bool Database::TableNeedsAutoAnalyze(std::string_view table_name) const {
  const int64_t now_ms = SteadyNowMs();
  const std::string key = AsciiToLower(table_name);
  std::scoped_lock lock(stats_freshness_mu_);
  const auto it = stats_freshness_.find(key);
  if (it == stats_freshness_.end()) {
    return false;
  }
  if (it->second.needs_auto_analyze) {
    return true;
  }
  // Age-based staleness applies ONLY when uncommitted-to-stats mutations exist.
  return it->second.committed_mutations > 0 && it->second.has_last_analyzed &&
         (now_ms - it->second.last_analyzed_steady_ms) >=
             kAutoAnalyzeStaleAgeMs;
}

CatalogReader::PendingMutationCounts Database::TablePendingMutationCounts(
    std::string_view table_name) const {
  const std::string key = AsciiToLower(table_name);
  std::scoped_lock lock(stats_freshness_mu_);
  const auto it = stats_freshness_.find(key);
  if (it == stats_freshness_.end()) {
    return {};
  }
  const uint64_t mods = it->second.committed_mutations;
  return PendingMutationCounts{
      .committed_mutations = mods,
      .committed_deleted_mutations =
          std::min(it->second.committed_deleted_mutations, mods),
  };
}

uint64_t Database::TablePendingMutations(std::string_view table_name) const {
  return TablePendingMutationCounts(table_name).committed_mutations;
}

uint64_t Database::TableStatsEpoch(std::string_view canonical) const {
  const std::string key = AsciiToLower(canonical);
  std::scoped_lock lock(stats_freshness_mu_);
  const auto it = stats_freshness_.find(key);
  return it != stats_freshness_.end() ? it->second.analyze_generation : 0;
}

uint64_t Database::TableAnalyzedRows(std::string_view canonical) const {
  const std::string key = AsciiToLower(canonical);
  std::scoped_lock lock(stats_freshness_mu_);
  const auto it = stats_freshness_.find(key);
  return it != stats_freshness_.end() ? it->second.analyzed_rows : 0;
}

uint64_t Database::TableCeFeedbackDriftEpoch(std::string_view canonical) const {
  const std::string key = AsciiToLower(canonical);
  std::scoped_lock lock(stats_freshness_mu_);
  const auto it = stats_freshness_.find(key);
  return it != stats_freshness_.end() ? it->second.ce_feedback_drift_epoch : 0;
}

void Database::BumpTableCeFeedbackDriftEpoch(std::string_view canonical) {
  if (canonical.empty()) {
    return;
  }
  const std::string key = AsciiToLower(canonical);
  {
    std::scoped_lock lock(stats_freshness_mu_);
    auto& entry = stats_freshness_[key];
    ++entry.ce_feedback_drift_epoch;
    entry.ce_drift_base_mutations = entry.committed_mutations;
    entry.ce_drift_base_deleted = entry.committed_deleted_mutations;
  }
  ce_feedback_drift_events_.fetch_add(1, std::memory_order_release);
}

uint64_t Database::TableLayoutEpoch(page_id_t first_pid) const {
  if (storage_ != nullptr && storage_->pm_ != nullptr && first_pid != 0) {
    if (const auto lm = storage_->pm_->GetTableLayoutMeta(first_pid);
        lm.has_value() && lm->layout_epoch != 0) {
      return lm->layout_epoch;
    }
  }
  return 1;
}

int64_t Database::TablePersistedAnalyzedAtMs(std::string_view canonical) const {
  const std::string key = AsciiToLower(canonical);
  std::scoped_lock lock(stats_freshness_mu_);
  const auto it = stats_freshness_.find(key);
  return it != stats_freshness_.end() ? it->second.persisted_analyzed_at_ms : 0;
}

Database::TableCeFreshnessSnapshot Database::ReadTableCeFreshness(
    std::string_view canonical) const {
  const std::string key = AsciiToLower(canonical);
  std::scoped_lock lock(stats_freshness_mu_);
  const auto it = stats_freshness_.find(key);
  if (it == stats_freshness_.end()) {
    return {};
  }
  const TableStatsFreshness& e = it->second;
  return TableCeFreshnessSnapshot{
      .analyzed_rows = e.analyzed_rows,
      .committed_mutations = e.committed_mutations,
      .committed_deleted_mutations =
          std::min(e.committed_deleted_mutations, e.committed_mutations),
      .stats_epoch = e.analyze_generation,
      .drift_epoch = e.ce_feedback_drift_epoch,
      .analyzed_at_ms = e.persisted_analyzed_at_ms,
  };
}

std::string Database::TableLastAutoAnalyzeError(
    std::string_view table_name) const {
  const std::string key = AsciiToLower(table_name);
  std::scoped_lock lock(stats_freshness_mu_);
  const auto it = stats_freshness_.find(key);
  return it != stats_freshness_.end() ? it->second.last_failure_reason
                                      : std::string{};
}

Status Database::RunAutoAnalyzeTable(std::string_view table_name) {
  return RunAutoAnalyzeTableWithPolicy(
      table_name, AutoAnalyzePolicy{},
      TransactionStats().active_transactions > 0);
}

Status Database::RunAutoAnalyzeTableWithPolicy(
    std::string_view table_name, const AutoAnalyzePolicy& policy, bool is_busy,
    std::optional<TableStatistics>* published_out,
    page_id_t* published_pid_out) {
  if (storage_ == nullptr || storage_->pm_ == nullptr || table_name.empty()) {
    return Status::kInvalidArgument;
  }
  if (!IsAutoAnalyzeEnabled() ||
      shutting_down_.load(std::memory_order_acquire)) {
    return StatusError(StatusCode::kQueryCanceled,
                       "auto-analyze disabled or shutting down");
  }
  const int64_t now_ms = SteadyNowMs();
  const std::string key = AsciiToLower(table_name);
  uint64_t expected_gen = 0;
  uint64_t snapshot_mutations = 0;
  uint64_t snapshot_del_mutations = 0;
  uint64_t run_token = 0;
  uint32_t prior_timeouts = 0;
  {
    std::scoped_lock lock(stats_freshness_mu_);
    auto it = stats_freshness_.find(key);
    if (it == stats_freshness_.end()) {
      return Status::kSuccess;
    }
    const bool age_stale =
        it->second.committed_mutations > 0 && it->second.has_last_analyzed &&
        (now_ms - it->second.last_analyzed_steady_ms) >= kAutoAnalyzeStaleAgeMs;
    if ((!it->second.needs_auto_analyze && !age_stale) ||
        it->second.in_flight ||
        (it->second.next_retry_ms > 0 && now_ms < it->second.next_retry_ms)) {
      return Status::kSuccess;
    }
    run_token = ++next_auto_analyze_token_;
    if (run_token == 0) {
      run_token = ++next_auto_analyze_token_;
    }
    it->second.in_flight = true;
    it->second.in_flight_token = run_token;
    it->second.last_attempt_seq = ++next_auto_analyze_attempt_seq_;
    expected_gen = it->second.analyze_generation;
    snapshot_mutations = it->second.committed_mutations;
    snapshot_del_mutations = it->second.committed_deleted_mutations;
    prior_timeouts = it->second.consecutive_timeouts;
  }
  ScopeExit clear_inflight([&] {
    {
      std::scoped_lock lock(stats_freshness_mu_);
      if (auto it = stats_freshness_.find(key);
          it != stats_freshness_.end() &&
          it->second.in_flight_token == run_token) {
        it->second.in_flight = false;
        it->second.in_flight_token = 0;
        it->second.pending_publish_run_token = 0;
        it->second.pending_publish_captured_mods = 0;
        it->second.pending_publish_captured_del_mods = 0;
      }
    }
    stats_freshness_cv_.notify_all();
  });

  const auto record_failure = [&](std::string reason, bool is_timeout = false) {
    std::scoped_lock lock(stats_freshness_mu_);
    if (auto it = stats_freshness_.find(key);
        it != stats_freshness_.end() &&
        it->second.in_flight_token == run_token) {
      ++it->second.consecutive_failures;
      if (is_timeout) {
        ++it->second.consecutive_timeouts;
      }
      it->second.last_failure_reason = std::move(reason);
      const int64_t backoff =
          std::min<int64_t>(60000, int64_t{250} << std::min<uint32_t>(
                                       it->second.consecutive_failures, 8));
      it->second.next_retry_ms = now_ms + backoff;
    }
  };

  // Acquire a bounded non-blocking (when busy) query grant so background
  // auto-analyze never queues behind or starves foreground queries.
  const auto& budget = ProcessMemoryBudget::Global();
  const size_t q_max =
      budget.Unlimited() ? (size_t{32} << 20)
                         : budget.EffectivePoolMaxBytes(MemoryPoolKind::kQuery);
  const size_t preferred =
      budget.Unlimited()
          ? (size_t{32} << 20)
          : std::min<size_t>(
                q_max, std::min<size_t>(
                           size_t{32} << 20,
                           std::max<size_t>(size_t{1} << 20, q_max / 10)));
  const size_t min_bytes = std::min<size_t>(size_t{1} << 20, q_max);
  auto grant_or = QueryMemoryCoordinator::Global().AcquireGrant(
      preferred, min_bytes, /*wait_timeout_ms=*/is_busy ? 0 : 100);
  if (!grant_or.HasValue()) {
    record_failure("grant_denied");
    return grant_or.GetStatus();
  }
  QueryMemoryGrant grant = grant_or.MoveValue();

  // Collect outside AutoCompactTableForAnalyze (never recurse into compaction)
  // and close the read-only snapshot before opening pub_ctx.
  page_id_t captured_pid = 0;
  uint64_t captured_layout = 0;
  uint64_t captured_incarnation = 0;
  Schema captured_schema("", {});
  std::optional<TableStatistics> collected_stats;
  {
    TransactionContext scan_ctx = BeginReadOnlyContext();
    const int64_t timeout_ms =
        is_busy ? policy.busy_timeout_ms : policy.idle_timeout_ms;
    if (timeout_ms > 0) {
      scan_ctx.txn_.SetStatementTimeout(std::chrono::milliseconds(timeout_ms));
      scan_ctx.txn_.BeginStatementTimer();
    }
    ScopedStatementDeadline deadline_scope(scan_ctx.txn_.StatementDeadlineNs(),
                                           &shutting_down_);
    static const std::atomic<size_t> kSingleWorker{1};
    std::optional<ScopedQueryParallelismBudget> busy_worker_guard;
    if (is_busy) {
      busy_worker_guard.emplace(&kSingleWorker, 1);
    }
    auto tbl_or = GetTable(scan_ctx, table_name);
    if (!tbl_or.HasValue()) {
      (void)scan_ctx.PreCommit();
      {
        std::scoped_lock lock(stats_freshness_mu_);
        if (auto it = stats_freshness_.find(key);
            it != stats_freshness_.end() &&
            it->second.in_flight_token == run_token) {
          if (it->second.needs_auto_analyze) {
            DecrementPendingHint(pending_auto_analyze_hint_);
          }
          if (it->second.committed_mutations > 0) {
            DecrementPendingHint(dirty_tables_hint_);
          }
          stats_freshness_.erase(it);
        }
      }
      stats_freshness_cv_.notify_all();
      return Status::kSuccess;
    }
    const Table& tbl = tbl_or.Value();
    if (tbl.IncarnationState() != nullptr &&
        !tbl.IncarnationState()->IsLive()) {
      (void)scan_ctx.PreCommit();
      return Status::kSuccess;
    }
    captured_pid = tbl.FirstPageId();
    captured_layout = tbl.LayoutGeneration();
    captured_incarnation = tbl.Incarnation();
    captured_schema = tbl.GetSchema();
    AnalyzeOptions opts;
    if (prior_timeouts >= 2) {
      opts.sample_rate = 0.1;
    }
    std::optional<TableStatistics> prev_for_uncompiled_exprs;
    if (auto ext_or =
            ListExtendedStatisticsForTable(scan_ctx, captured_schema.Name());
        ext_or.HasValue()) {
      opts.ext_stats_defs = ext_or.MoveValue();
      CompileExtendedStatExprs(captured_schema, &opts.ext_stats_defs);
      if (!HasExprStatCompiler() &&
          HasUncompiledExprStatDef(opts.ext_stats_defs)) {
        if (auto existing = GetStatistics(scan_ctx, captured_schema.Name());
            existing.HasValue() && existing.Value().IsMeasured() &&
            existing.Value().Columns() == captured_schema.ColumnCount()) {
          prev_for_uncompiled_exprs = existing.MoveValue();
        }
      }
    }
    collected_stats.emplace(captured_schema);
    const Status collect_st =
        collected_stats->Update(scan_ctx.txn_, tbl, &grant, opts);
    if (collect_st.ok() && prev_for_uncompiled_exprs.has_value()) {
      collected_stats->PreserveUncompiledExpressionStats(
          *prev_for_uncompiled_exprs, opts.ext_stats_defs);
    }
    (void)scan_ctx.PreCommit();
    if (!collect_st.ok()) {
      const bool canceled =
          collect_st.GetCode() == StatusCode::kQueryCanceled &&
          !shutting_down_.load(std::memory_order_acquire);
      record_failure(
          "collect:" + std::to_string(static_cast<int>(collect_st.GetCode())),
          canceled);
      return collect_st;
    }
  }
  grant.ReleaseGrant();
  TableStatistics& stats = *collected_stats;

  std::function<void()> before_publish_hook;
  {
    std::scoped_lock hook_lock(test_hook_mu_);
    before_publish_hook = before_auto_analyze_publish_hook_for_test_;
  }
  if (before_publish_hook) {
    before_publish_hook();
  }
  if (shutting_down_.load(std::memory_order_acquire)) {
    return StatusError(StatusCode::kQueryCanceled,
                       "auto-analyze shutting down");
  }

  // Re-verify in-flight ownership, table identity, full schema (names, types,
  // collations), incarnation, layout generation, and analyze_generation before
  // publishing.
  {
    std::scoped_lock lock(stats_freshness_mu_);
    auto it = stats_freshness_.find(key);
    if (it == stats_freshness_.end() ||
        it->second.in_flight_token != run_token ||
        it->second.analyze_generation != expected_gen) {
      return Status::kSuccess;
    }
  }
  TransactionContext pub_ctx = BeginContext();
  pub_ctx.txn_.MarkStatsOnly();
  auto latest_or = GetTable(pub_ctx, table_name);
  auto schemas_match = [](const Schema& a, const Schema& b) {
    if (a.ColumnCount() != b.ColumnCount()) {
      return false;
    }
    for (size_t i = 0; i < a.ColumnCount(); ++i) {
      const Column& ca = a.GetColumn(i);
      const Column& cb = b.GetColumn(i);
      if (ca.Name().name != cb.Name().name || ca.Type() != cb.Type() ||
          ca.GetCollation() != cb.GetCollation()) {
        return false;
      }
    }
    return true;
  };
  if (!latest_or.HasValue() ||
      latest_or.Value().FirstPageId() != captured_pid ||
      latest_or.Value().Incarnation() != captured_incarnation ||
      !schemas_match(latest_or.Value().GetSchema(), captured_schema)) {
    (void)pub_ctx.txn_.Abort();
    record_failure("publish:schema_or_identity_changed");
    return Status::kConflicts;
  }
  if (latest_or.Value().LayoutGeneration() != captured_layout) {
    // Concurrent DML moved the layout while scanning on a consistent MVCC
    // snapshot: drop physical-order and exact-norm proofs and still publish
    // the fresh distribution instead of starving under continuous writes.
    stats.ClearLayoutProofs();
  }
  // Arm atomic delta subtraction (consumed by MarkTableStatsPublished under
  // stats_freshness_mu_) so mutations committing between snapshot capture and
  // pub_ctx commit are never dropped.
  uint64_t during_scan = 0;
  uint64_t during_scan_del = 0;
  bool ownership_lost = false;
  {
    std::scoped_lock lock(stats_freshness_mu_);
    auto it = stats_freshness_.find(key);
    if (it == stats_freshness_.end() ||
        it->second.in_flight_token != run_token ||
        it->second.analyze_generation != expected_gen) {
      ownership_lost = true;
    } else {
      during_scan = it->second.committed_mutations > snapshot_mutations
                        ? it->second.committed_mutations - snapshot_mutations
                        : 0;
      during_scan_del =
          it->second.committed_deleted_mutations > snapshot_del_mutations
              ? it->second.committed_deleted_mutations - snapshot_del_mutations
              : 0;
      during_scan_del = std::min(during_scan_del, during_scan);
      it->second.pending_publish_run_token = run_token;
      it->second.pending_publish_captured_mods = snapshot_mutations;
      it->second.pending_publish_captured_del_mods = snapshot_del_mutations;
    }
  }
  if (ownership_lost) {
    (void)pub_ctx.txn_.Abort();
    return Status::kSuccess;
  }
  stats.SetModificationCount(during_scan);
  stats.SetDeletedModificationCount(during_scan_del);
  const Status upd_st =
      UpdateStatisticsInternal(pub_ctx, table_name, stats, run_token,
                               /*bump_same_ms_analyzed_at=*/true);
  if (!upd_st.ok()) {
    (void)pub_ctx.txn_.Abort();
    record_failure("publish_update:" +
                   std::to_string(static_cast<int>(upd_st.GetCode())));
    return upd_st;
  }
  const Status commit_st = pub_ctx.PreCommit();
  if (!commit_st.ok()) {
    record_failure("publish_commit:" +
                   std::to_string(static_cast<int>(commit_st.GetCode())));
    return commit_st;
  }
  if (published_out != nullptr) {
    *published_out = std::move(stats);
  }
  if (published_pid_out != nullptr) {
    *published_pid_out = captured_pid;
  }
  return Status::kSuccess;
}

std::vector<std::string> Database::SelectAutoAnalyzeCandidates(
    const AutoAnalyzePolicy& policy, bool is_busy, int64_t now_ms) {
  struct Cand {
    std::string name;
    uint64_t last_attempt_seq{0};
    double priority{0.0};
  };
  std::vector<Cand> cands;
  {
    std::scoped_lock lock(stats_freshness_mu_);
    for (auto& [name, st] : stats_freshness_) {
      const bool age_stale =
          st.committed_mutations > 0 && st.has_last_analyzed &&
          (now_ms - st.last_analyzed_steady_ms) >= kAutoAnalyzeStaleAgeMs;
      if (age_stale && !st.needs_auto_analyze) {
        st.needs_auto_analyze = true;
        st.pending_since_steady_ms = now_ms;
        pending_auto_analyze_hint_.fetch_add(1, std::memory_order_relaxed);
      }
      if (!st.needs_auto_analyze || st.in_flight ||
          (st.next_retry_ms > 0 && now_ms < st.next_retry_ms)) {
        continue;
      }
      const uint64_t threshold = std::max<uint64_t>(256, st.analyzed_rows / 5);
      const uint64_t double_thresh =
          threshold <= std::numeric_limits<uint64_t>::max() / 2
              ? threshold * 2
              : std::numeric_limits<uint64_t>::max();
      const int64_t waited_ms =
          st.pending_since_steady_ms > 0
              ? std::max<int64_t>(0, now_ms - st.pending_since_steady_ms)
              : policy.max_defer_ms;
      if (is_busy && waited_ms < policy.max_defer_ms &&
          st.committed_mutations < double_thresh) {
        continue;
      }
      const double staleness = static_cast<double>(st.committed_mutations) /
                               static_cast<double>(threshold);
      const double age_boost = static_cast<double>(waited_ms) / 1000.0;
      cands.push_back(Cand{
          .name = name,
          .last_attempt_seq = st.last_attempt_seq,
          .priority = staleness + age_boost,
      });
    }
  }
  // Round-robin by last_attempt_seq (never starves cooler stale tables under a
  // continuously mutated hot table), breaking ties by staleness + age boost.
  std::ranges::stable_sort(cands, [](const Cand& a, const Cand& b) {
    if (a.last_attempt_seq != b.last_attempt_seq) {
      return a.last_attempt_seq < b.last_attempt_seq;
    }
    if (a.priority != b.priority) {
      return a.priority > b.priority;
    }
    return a.name < b.name;
  });
  const size_t limit = std::min(cands.size(), policy.max_tables);
  std::vector<std::string> out;
  out.reserve(limit);
  for (size_t i = 0; i < limit; ++i) {
    out.push_back(std::move(cands[i].name));
  }
  return out;
}

size_t Database::RunPendingAutoAnalyze(size_t max_tables) {
  if (max_tables == 0 || !IsAutoAnalyzeEnabled() ||
      shutting_down_.load(std::memory_order_acquire)) {
    return 0;
  }
  const int64_t now_ms = SteadyNowMs();
  const bool is_busy = TransactionStats().active_transactions > 0;
  const AutoAnalyzePolicy policy{.max_tables = max_tables, .max_defer_ms = 0};
  const std::vector<std::string> pending =
      SelectAutoAnalyzeCandidates(policy, is_busy, now_ms);
  if (pending.empty()) {
    return 0;
  }
  if (pending.size() == 1 || is_busy) {
    size_t ran = 0;
    for (const std::string& name : pending) {
      if (RunAutoAnalyzeTableWithPolicy(name, policy, is_busy).ok()) {
        ++ran;
      }
    }
    return ran;
  }
  std::atomic<size_t> ran{0};
  (void)RunParallelTasks(pending.size(), [&](size_t idx) {
    if (RunAutoAnalyzeTableWithPolicy(pending[idx], policy, /*is_busy=*/false)
            .ok()) {
      ran.fetch_add(1, std::memory_order_relaxed);
    }
  });
  return ran.load(std::memory_order_relaxed);
}

namespace {
constexpr int64_t kAutoAnalyzeIdleScanIntervalMs = 5000;

bool IsAutoAnalyzeMemoryTight() noexcept {
  const auto& budget = ProcessMemoryBudget::Global();
  const size_t rss_hard = budget.RssHardLimit();
  return rss_hard > 0 && budget.TotalUsed() >= rss_hard - (rss_hard / 5);
}
}  // namespace

void Database::FlushPendingStatsModificationCounts() {
  if (storage_ == nullptr || storage_->pm_ == nullptr ||
      dirty_tables_hint_.load(std::memory_order_relaxed) == 0 ||
      TransactionStats().active_transactions != 0) {
    return;
  }
  std::vector<std::string> dirty;
  {
    // Snapshot candidate names under stats_freshness_mu_ and release before
    // opening a transaction or taking catalog_mu_ (strict leaf lock).
    std::scoped_lock lock(stats_freshness_mu_);
    for (const auto& [name, st] : stats_freshness_) {
      if (st.committed_mutations > 0 && !st.in_flight) {
        dirty.push_back(name);
      }
    }
  }
  if (dirty.empty()) {
    return;
  }
  bool any_written = false;
  bool ok = true;
  std::vector<std::string> flushed_keys;
  {
    TransactionContext flush_ctx = BeginContext();
    {
      std::scoped_lock cat_lock(catalog_mu_);
      if (flush_ctx.txn_.HasOtherCatalogDirtyTransactions() ||
          flush_ctx.txn_.SnapshotTimestamp() < LastCatalogCommitTimestamp()) {
        ok = false;
      } else {
        for (const std::string& name : dirty) {
          // Re-read under stats_freshness_mu_ (leaf lock below catalog_mu_) so
          // a concurrent ANALYZE that reset committed_mutations before we
          // acquired catalog_mu_ is never overwritten with a stale count.
          uint64_t mods = 0;
          uint64_t del = 0;
          {
            std::scoped_lock lock(stats_freshness_mu_);
            const auto it = stats_freshness_.find(name);
            if (it == stats_freshness_.end() || it->second.in_flight ||
                it->second.committed_mutations == 0) {
              continue;
            }
            mods = it->second.committed_mutations;
            del = std::min(it->second.committed_deleted_mutations, mods);
          }
          auto tbl_or = GetTable(flush_ctx, name);
          if (!tbl_or.HasValue()) {
            continue;
          }
          const std::string canonical(tbl_or.Value().GetSchema().Name());
          auto meta_or = ReadStatisticsMeta(flush_ctx, canonical);
          if (!meta_or.HasValue() ||
              (meta_or.Value().modification_count == mods &&
               meta_or.Value().deleted_modification_count == del)) {
            continue;
          }
          StatisticsMetaV9 meta = meta_or.MoveValue();
          meta.modification_count = mods;
          meta.deleted_modification_count = del;
          auto enc_or = EncodeStatsMetaV9(meta);
          if (!enc_or.HasValue() ||
              !UpsertStatistics(statistics_, flush_ctx.txn_, canonical,
                                enc_or.Value())
                   .ok()) {
            ok = false;
            break;
          }
          flushed_keys.push_back(AsciiToLower(canonical));
          any_written = true;
        }
      }
    }
    if (!ok || !any_written) {
      (void)flush_ctx.txn_.Abort();
      return;
    }
    // Meta-only flush: intentionally avoids rewriting TLSTCOL9/TLSTSMP9/
    // TLSTEXT9 or bumping SchemaEpoch (PlanCache) on routine DML checkpoints.
    if (!flush_ctx.PreCommit().ok()) {
      return;
    }
  }
  InvalidateSharedStatsCache(0, flushed_keys);
}

size_t Database::MaybeTriggerAutoAnalyze(const AutoAnalyzePolicy& policy) {
  if (storage_ == nullptr || storage_->pm_ == nullptr ||
      policy.max_tables == 0 || !IsAutoAnalyzeEnabled() ||
      shutting_down_.load(std::memory_order_acquire)) {
    return 0;
  }
  const int64_t now_ms = SteadyNowMs();
  const bool has_pending =
      pending_auto_analyze_hint_.load(std::memory_order_relaxed) > 0;
  if (!has_pending) {
    if (dirty_tables_hint_.load(std::memory_order_relaxed) == 0) {
      return 0;
    }
    const int64_t last_ms =
        last_idle_check_steady_ms_.load(std::memory_order_relaxed);
    if (last_ms != 0 && (now_ms - last_ms) < kAutoAnalyzeIdleScanIntervalMs) {
      return 0;
    }
  }
  const bool is_busy = TransactionStats().active_transactions > 0;
  if (is_busy && !policy.allow_while_busy) {
    return 0;
  }
  if (IsAutoAnalyzeMemoryTight()) {
    return 0;
  }
  bool expected = false;
  if (!auto_analyze_running_.compare_exchange_strong(
          expected, true, std::memory_order_acq_rel)) {
    return 0;
  }
  ScopeExit release([this] {
    auto_analyze_running_.store(false, std::memory_order_release);
  });
  if (!has_pending) {
    last_idle_check_steady_ms_.store(now_ms, std::memory_order_relaxed);
  }
  AutoAnalyzePolicy effective = policy;
  if (is_busy) {
    effective.max_tables = 1;
  }
  const std::vector<std::string> pending =
      SelectAutoAnalyzeCandidates(effective, is_busy, now_ms);
  if (pending.empty()) {
    return 0;
  }
  if (pending.size() == 1 || is_busy) {
    size_t ran = 0;
    for (const std::string& name : pending) {
      if (RunAutoAnalyzeTableWithPolicy(name, effective, is_busy).ok()) {
        ++ran;
      }
    }
    return ran;
  }
  std::atomic<size_t> ran{0};
  (void)RunParallelTasks(pending.size(), [&](size_t idx) {
    if (RunAutoAnalyzeTableWithPolicy(pending[idx], effective,
                                      /*is_busy=*/false)
            .ok()) {
      ran.fetch_add(1, std::memory_order_relaxed);
    }
  });
  return ran.load(std::memory_order_relaxed);
}

size_t Database::MaybeTriggerAutoAnalyzeIfIdle(size_t max_tables) {
  return MaybeTriggerAutoAnalyze(AutoAnalyzePolicy{.max_tables = max_tables});
}

size_t Database::MaybeTriggerAutoAnalyzeForTables(
    TransactionContext& ctx, std::span<const std::string> tables,
    size_t max_tables) {
  if (storage_ == nullptr || storage_->pm_ == nullptr || max_tables == 0 ||
      tables.empty() || !IsAutoAnalyzeEnabled() ||
      shutting_down_.load(std::memory_order_acquire) ||
      !HasPendingAutoAnalyze() || !ctx.txn_.WriteSetEmpty() ||
      ctx.txn_.IsCatalogDirty() || ctx.txn_.IsStatsDirty() ||
      ctx.txn_.IsFinished() || IsAutoAnalyzeMemoryTight()) {
    return 0;
  }
  const int64_t now_ms = SteadyNowMs();
  std::vector<std::string> picked;
  std::unordered_set<std::string> seen;
  {
    std::scoped_lock lock(stats_freshness_mu_);
    for (const std::string& raw : tables) {
      const std::string key = AsciiToLower(raw);
      if (key.empty() || !seen.insert(key).second) {
        continue;
      }
      const auto it = stats_freshness_.find(key);
      if (it == stats_freshness_.end() || it->second.in_flight ||
          (it->second.next_retry_ms > 0 && now_ms < it->second.next_retry_ms)) {
        continue;
      }
      const bool severely_stale =
          (!it->second.has_last_analyzed &&
           it->second.committed_mutations >= 256) ||
          it->second.committed_mutations >=
              std::max<uint64_t>(1024, it->second.analyzed_rows);
      if (!severely_stale) {
        continue;
      }
      picked.push_back(raw);
      if (picked.size() >= max_tables) {
        break;
      }
    }
  }
  if (picked.empty()) {
    return 0;
  }
  bool expected = false;
  if (!auto_analyze_running_.compare_exchange_strong(
          expected, true, std::memory_order_acq_rel)) {
    return 0;
  }
  ScopeExit release([this] {
    auto_analyze_running_.store(false, std::memory_order_release);
  });
  AutoAnalyzePolicy policy;
  policy.max_tables = picked.size();
  policy.max_defer_ms = 0;
  const auto cancel_sig = ctx.txn_.CancelSignal();
  ScopedStatementDeadline caller_deadline(ctx.txn_.StatementDeadlineNs(),
                                          cancel_sig.get());
  size_t ran = 0;
  for (const std::string& raw : picked) {
    auto tbl_or = ctx.GetTable(raw);
    if (!tbl_or.HasValue() || !tbl_or.Value()) {
      continue;
    }
    const std::string_view canonical = tbl_or.Value()->GetSchema().Name();
    if (IsTempTablePhysicalName(canonical)) {
      continue;
    }
    std::optional<TableStatistics> published;
    page_id_t published_pid = 0;
    if (RunAutoAnalyzeTableWithPolicy(canonical, policy, /*is_busy=*/true,
                                      &published, &published_pid)
            .ok() &&
        published.has_value()) {
      if (tbl_or.Value()->FirstPageId() == published_pid &&
          tbl_or.Value()->GetSchema().ColumnCount() == published->Columns()) {
        // pub_ctx always commits after ctx's snapshot began, so layout/norm
        // proofs certified on pub_ctx's newer view cannot be trusted for ctx's
        // older MVCC snapshot (e.g. a concurrent DELETE that restored order).
        published->ClearLayoutProofs();
        ctx.CacheStats(
            raw, std::make_shared<TableStatistics>(std::move(*published)));
      }
      ++ran;
    }
  }
  return ran;
}

Database::~Database() {
  if (!shutting_down_.load(std::memory_order_acquire)) {
    if (const Status st = PersistSharedCeFeedback(); !st.ok()) {
      LOG(WARN) << "Database::~Database: failed to persist CE feedback: "
                << st.GetMessage();
    }
  }
  shutting_down_.store(true, std::memory_order_release);
  if (storage_ != nullptr && storage_->tm_ != nullptr) {
    storage_->tm_->SetCatalogCommitCallback({});
    storage_->tm_->SetStatsCommitCallback({});
  }
  std::vector<std::shared_ptr<TableIncarnation>> incarnations;
  {
    std::scoped_lock incarnation_lock(table_incarnations_mu_);
    for (auto& [name, incarnation] : table_incarnations_) {
      if (incarnation != nullptr) {
        incarnations.push_back(incarnation);
      }
    }
  }
  for (auto& incarnation : incarnations) {
    Table::ClearPersistedHnswAnchor(incarnation.get());
    incarnation->DropColumnarCaches();
  }
}

void Database::EmulateCrash() {
  shutting_down_.store(true, std::memory_order_release);
  if (storage_ != nullptr) {
    storage_->DiscardAllUpdates();
  }
}

OutOfLineStore* Database::GetOutOfLineStore() noexcept {
  return (storage_ != nullptr && storage_->pm_ != nullptr)
             ? &storage_->pm_->GetOutOfLineStore()
             : nullptr;
}

const OutOfLineStore* Database::GetOutOfLineStore() const noexcept {
  return (storage_ != nullptr && storage_->pm_ != nullptr)
             ? &storage_->pm_->GetOutOfLineStore()
             : nullptr;
}

namespace {

void ScanOutOfLineRefsFromRowImage(
    std::string_view image,
    std::unordered_set<OutOfLineValueId, OutOfLineValueIdHash>* out_ids) {
  if (!Row::HasOutOfLineRefs(image) ||
      image.size() < sizeof(slot_t) + 1 + sizeof(slot_t) + sizeof(slot_t)) {
    return;
  }
  size_t offset = sizeof(slot_t);
  if (static_cast<uint8_t>(image[offset++]) != kRowOutOfLineFormatVersion) {
    return;
  }
  slot_t encoded_count = 0;
  offset += DeserializeSlot(image.data() + offset, &encoded_count);
  const auto col_count =
      static_cast<slot_t>(encoded_count & kRowColumnCountMask);
  if ((encoded_count & kRowNullBitmapFlag) != 0) {
    const size_t bmp_bytes = (static_cast<size_t>(col_count) + 7) / 8;
    if (image.size() - offset < bmp_bytes) {
      return;
    }
    offset += bmp_bytes;
  }
  if (image.size() - offset < sizeof(slot_t)) {
    return;
  }
  slot_t ref_count = 0;
  offset += DeserializeSlot(image.data() + offset, &ref_count);
  if (ref_count == 0 || ref_count > col_count ||
      image.size() - offset <
          static_cast<size_t>(ref_count) * OutOfLineRef::kWireBytes) {
    return;
  }
  for (slot_t i = 0; i < ref_count; ++i) {
    slot_t col = 0;
    offset += DeserializeSlot(image.data() + offset, &col);
    OutOfLineValueId id;
    std::memcpy(id.bytes.data(), image.data() + offset,
                OutOfLineValueId::kByteSize);
    offset += OutOfLineValueId::kByteSize;
    uint64_t logical_length = 0;
    offset += DeserializeU64(image.data() + offset, &logical_length);
    if (col < col_count && !id.IsZero() && logical_length > 0) {
      out_ids->insert(id);
    }
  }
}

std::mutex& VsplitCheckpointMutexFor(const std::string& db_name) {
  static std::array<std::mutex, 16> mus;
  return mus[std::hash<std::string>{}(db_name) % mus.size()];
}

}  // namespace

StatusOr<OutOfLineGcResult> Database::CollectOutOfLineGarbage(
    size_t move_budget_bytes,
    const std::unordered_set<uint64_t>& extra_pinned_segments) {
  if (storage_ == nullptr || storage_->pm_ == nullptr ||
      storage_->cm_ == nullptr) {
    return Err(StatusCode::kInvalidArgument, "database storage is closed");
  }
  if (storage_->tm_ != nullptr) {
    storage_->tm_->SweepCommittedVersionChains();
  }
  const uint64_t gc_cutoff_epoch =
      storage_->pm_->GetOutOfLineStore().CurrentCommitEpoch();

  // Keep `ctx` alive across BOTH the table scan and VisitLiveVersionImages so
  // concurrent updates moving pre-images to version chains cannot race (DB-01).
  std::unordered_set<OutOfLineValueId, OutOfLineValueIdHash> live_ids;
  {
    TransactionContext ctx = BeginReadOnlyContext();
    const auto visit_live_versions = [&] {
      if (storage_->tm_ != nullptr) {
        storage_->tm_->VisitLiveVersionImages([&](std::string_view raw_image) {
          ScanOutOfLineRefsFromRowImage(raw_image, &live_ids);
        });
      }
    };
    visit_live_versions();
    if (before_ool_gc_table_scan_hook_for_test_) {
      before_ool_gc_table_scan_hook_for_test_();
    }
    std::vector<std::string> tables;
    {
      BPlusTreeIterator iter = catalog_.Begin(ctx.txn_);
      for (; iter.IsValid(); ++iter) {
        tables.push_back(iter.Key());
      }
      RETURN_IF_FAIL(iter.GetStatus());
    }
    struct OolCandidate {
      std::shared_ptr<Table> table;
      TableLease lease;
    };
    const auto has_ool_column = [](const Schema& schema) noexcept {
      for (slot_t c = 0; c < schema.ColumnCount(); ++c) {
        const Column& col = schema.GetColumn(c);
        if (col.Type() == ValueType::kBytes ||
            col.Type() == ValueType::kVarChar) {
          return true;
        }
      }
      return false;
    };
    std::vector<OolCandidate> ool_tables;
    ool_tables.reserve(tables.size());
    for (const std::string& tname : tables) {
      auto tbl_or = ctx.GetTable(tname);
      if (!tbl_or.HasValue()) {
        if (tbl_or.GetStatus() == Status::kNotExists) {
          continue;
        }
        return tbl_or.GetStatus();
      }
      const auto& tbl = tbl_or.Value();
      if (!has_ool_column(tbl->GetSchema())) {
        continue;
      }
      auto lease = tbl->AcquireLease(ctx.txn_.ID());
      if (!lease.HasValue()) {
        if (lease.GetStatus() == Status::kNotExists) {
          continue;
        }
        return lease.GetStatus();
      }
      ool_tables.push_back({tbl, std::move(lease).MoveValue()});
    }
    auto scan_table =
        [&](const Table& tbl,
            std::unordered_set<OutOfLineValueId, OutOfLineValueIdHash>* out_ids)
        -> Status {
      std::unordered_set<page_id_t> visited;
      for (page_id_t pid = tbl.FirstPageId();
           pid != 0 && visited.insert(pid).second;) {
        ASSIGN_OR_RETURN(PageRef, ref,
                         storage_->pm_->GetPage(pid, /*shared=*/true));
        if (ref.IsNull() || ref->Type() != PageType::kRowPage) {
          break;
        }
        const RowPage& rp = ref->body.row_page;
        if (!rp.IsColumnarStub()) {
          const PackedSlots& committed = rp.CommittedPacked();
          for (size_t s = 0; s < committed.size(); ++s) {
            if (committed.EmptySlot(s)) {
              continue;
            }
            const std::string_view img = committed.View(s);
            if (!Row::HasOutOfLineRefs(img)) {
              continue;
            }
            ASSIGN_OR_RETURN(std::vector<OutOfLineRef>, refs,
                             Row::ExtractOutOfLineRefs(img, tbl.GetSchema()));
            for (const OutOfLineRef& r : refs) {
              out_ids->insert(r.id);
            }
          }
        }
        pid = rp.committed_next_page_id_ != 0 ? rp.committed_next_page_id_
                                              : rp.next_page_id_;
      }
      return Status::kSuccess;
    };
    if (ool_tables.size() == 1) {
      RETURN_IF_FAIL(scan_table(*ool_tables[0].table, &live_ids));
    } else if (!ool_tables.empty()) {
      const size_t workers = std::max<size_t>(
          1,
          std::min(ParallelWorkerCount(ool_tables.size()), ool_tables.size()));
      std::vector<std::unordered_set<OutOfLineValueId, OutOfLineValueIdHash>>
          worker_ids(workers);
      std::vector<Status> worker_status(workers, Status::kSuccess);
      std::atomic<size_t> next_table{0};
      RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t tid) {
        for (;;) {
          const size_t idx = next_table.fetch_add(1, std::memory_order_relaxed);
          if (idx >= ool_tables.size()) {
            return;
          }
          if (const Status st =
                  scan_table(*ool_tables[idx].table, &worker_ids[tid]);
              !st.ok()) {
            worker_status[tid] = st;
            return;
          }
        }
      }));
      for (const Status& st : worker_status) {
        RETURN_IF_FAIL(st);
      }
      for (const auto& ids : worker_ids) {
        live_ids.insert(ids.begin(), ids.end());
      }
    }
    visit_live_versions();
  }

  ASSIGN_OR_RETURN(
      OutOfLineGcResult, gc_res,
      storage_->pm_->GetOutOfLineStore().CompactForGc(
          live_ids, move_budget_bytes, extra_pinned_segments, gc_cutoff_epoch));
  ASSIGN_OR_RETURN(lsn_t, ckpt_lsn,
                   WriteCheckpoint(/*allow_auto_compaction=*/false));
  (void)ckpt_lsn;
  storage_->pm_->GetOutOfLineStore().UnlinkReclaimableSegments(
      gc_res.reclaimable_segment_ids);
  return gc_res;
}

namespace {

bool StubPagesMatchTlcs(
    const TlcsFile& candidate, page_id_t first_pid,
    const std::vector<std::pair<page_id_t, slot_t>>& stub_pages) {
  if (candidate.FirstPageId() != first_pid) {
    return false;
  }
  TlcsFile::MmapReadContext read_ctx;
  for (const auto& [spid, expected_rows] : stub_pages) {
    const uint32_t bidx = candidate.FindBlockIndex(spid);
    if (bidx == LSTableStore::kInvalidBlockIndex) {
      return false;
    }
    const StatusOr<uint32_t> rc = candidate.BlockRowCount(bidx, &read_ctx);
    if (!rc.HasValue() || rc.Value() != expected_rows) {
      return false;
    }
  }
  return true;
}

std::shared_ptr<TlcsFile> RestoreMatchingTlcsBackup(
    const std::string& path, const Schema& schema, page_id_t first_pid,
    const std::vector<std::pair<page_id_t, slot_t>>& stub_pages,
    bool* renamed_ok = nullptr) {
  if (renamed_ok != nullptr) {
    *renamed_ok = false;
  }
  const std::filesystem::path p(path);
  const std::filesystem::path dir =
      p.parent_path().empty() ? std::filesystem::path(".") : p.parent_path();
  const std::string bak_prefix = p.filename().string() + ".bak.";
  std::error_code dir_ec;
  for (std::filesystem::directory_iterator it(dir, dir_ec), end;
       !dir_ec && it != end; it.increment(dir_ec)) {
    if (!it->path().filename().string().starts_with(bak_prefix)) {
      continue;
    }
    auto bak_opened = TlcsFile::Open(it->path().string(), schema);
    if (!bak_opened.HasValue()) {
      continue;
    }
    std::shared_ptr<TlcsFile> bak_candidate = bak_opened.MoveValue();
    if (!StubPagesMatchTlcs(*bak_candidate, first_pid, stub_pages)) {
      continue;
    }
    std::error_code ren_ec;
    std::filesystem::rename(it->path(), p, ren_ec);
    if (ren_ec) {
      LOG(WARN) << "Failed to restore backup tlcs " << it->path().string()
                << " to " << path << ": " << ren_ec.message();
    } else if (renamed_ok != nullptr) {
      *renamed_ok = true;
    }
    return bak_candidate;
  }
  return nullptr;
}

Status VersionMismatchStubError(const std::string& path) {
  return Err(StatusCode::kCorrupt,
             "TLCS file " + path +
                 " has incompatible format version and table pages are "
                 "columnar stubs; file preserved on disk");
}

Status VersionMismatchIncompleteScanError(const std::string& path,
                                          std::string_view table_name,
                                          const Status& scan_status) {
  return Err(StatusCode::kCorrupt,
             "TLCS file " + path +
                 " has incompatible format version and page-chain scan for "
                 "table " +
                 std::string(table_name) + " was incomplete (" +
                 scan_status.GetMessage() + "); file preserved on disk");
}

// Walks the row-page chain starting at `start_pid` until `pid == 0`. Returns
// kSuccess only when every page in the chain was readable, was a kRowPage, and
// no cycle was encountered; callers must treat any error as an incomplete scan
// and never discard or overwrite a backing `.tlcs` file based on a partial
// `stub_pages` list (AGENTS.md §3.11).
[[nodiscard]] Status ScanStubPageChain(
    PageManager& pm, page_id_t start_pid, std::unordered_set<page_id_t>& seen,
    std::vector<std::pair<page_id_t, slot_t>>& stub_pages,
    bool& all_pages_are_stubs, uint64_t& total_stub_rows) {
  for (page_id_t pid = start_pid; pid != 0;) {
    if (!seen.insert(pid).second) {
      all_pages_are_stubs = false;
      return Err(StatusCode::kCorrupt,
                 "page-chain cycle detected at page " + std::to_string(pid));
    }
    StatusOr<PageRef> page = pm.GetPage(pid, /*shared=*/true);
    if (!page.HasValue()) {
      all_pages_are_stubs = false;
      std::string detail(ToString(page.GetStatus()));
      if (!page.GetStatus().GetMessage().empty()) {
        detail += " (" + page.GetStatus().GetMessage() + ")";
      }
      return Err(StatusCode::kCorrupt,
                 "failed to read page " + std::to_string(pid) + ": " + detail);
    }
    if (page.Value().IsNull() || page.Value()->Type() != PageType::kRowPage) {
      all_pages_are_stubs = false;
      return Err(
          StatusCode::kCorrupt,
          "page " + std::to_string(pid) +
              (page.Value().IsNull() ? " is null" : " is not a row page"));
    }
    const RowPage& rp = page.Value()->body.row_page;
    if (rp.IsColumnarStub()) {
      stub_pages.emplace_back(pid, rp.RowCount());
      total_stub_rows += rp.RowCount();
    } else {
      all_pages_are_stubs = false;
    }
    const page_id_t next_pid = rp.next_page_id_;
    page.Value().PageUnlock();
    pid = next_pid;
  }
  return Status::kSuccess;
}

Status RebuildIndexesFromTlcs(Transaction& index_txn, const Table& tbl,
                              const TlcsFile& tlcs) {
  const size_t num_indexes = tbl.IndexCount();
  if (num_indexes == 0) {
    return Status::kSuccess;
  }
  std::vector<page_id_t> index_roots;
  index_roots.reserve(num_indexes);
  for (size_t i = 0; i < num_indexes; ++i) {
    index_roots.push_back(tbl.GetIndex(i).Root());
  }
  auto index_guards = index_txn.AcquireIndexWriteGuards(index_roots);
  constexpr size_t kMaxIndexKeyBytes = size_t{16} << 20;

  for (size_t i = 0; i < num_indexes; ++i) {
    const Index& idx = tbl.GetIndex(i);
    const bool use_composite = Table::CompositeNonUniqueIndexWritesEnabled() &&
                               !idx.RetainsDeletedEntries();
    std::map<std::string, std::string> single_map;
    std::map<std::string, std::vector<IndexValueType>> multi_map;
    size_t reserved_bytes = 0;
    auto release_budget = [&] {
      if (reserved_bytes > 0) {
        ProcessMemoryBudget::Global().Release(MemoryPoolKind::kStorage,
                                              reserved_bytes);
        reserved_bytes = 0;
      }
    };
    ScopeExit budget_guard([&] { release_budget(); });
    bool stream_fallback = false;
    auto emit_row = [&](page_id_t pid, slot_t slot, const Row& row,
                        const auto& on_single, const auto& on_multi) -> Status {
      const RowPosition pos(pid, slot);
      const bool key_has_null = std::ranges::any_of(
          idx.sc_.key_, [&row](slot_t col) { return row[col].IsNull(); });
      Row include_row;
      include_row.values_.reserve(idx.sc_.include_.size());
      for (slot_t col : idx.sc_.include_) {
        include_row.values_.push_back(row[col]);
      }
      std::string key = idx.GenerateKey(row);
      if (idx.StoresSingleValue() && !key_has_null) {
        ASSIGN_OR_RETURN(std::string, enc,
                         TryEncode(IndexValueType{
                             .pos = pos, .include = std::move(include_row)}));
        return on_single(std::move(key), std::move(enc));
      }
      if (use_composite) {
        std::string comp_key = LsmIndex::EncodeSqlCompositeKey(key, pos);
        if (comp_key.size() > kMaxIndexKeyBytes) {
          return Err(StatusCode::kTooBigData, "index key exceeds maximum size");
        }
        std::string enc_inc;
        if (!include_row.values_.empty()) {
          ASSIGN_OR_RETURN(std::string, enc, TryEncode(include_row));
          enc_inc = std::move(enc);
        }
        return on_single(std::move(comp_key), std::move(enc_inc));
      }
      return on_multi(
          std::move(key),
          IndexValueType{.pos = pos, .include = std::move(include_row)});
    };
    auto reserve = [&](size_t est) -> Status {
      if (!ProcessMemoryBudget::Global().TryReserve(MemoryPoolKind::kStorage,
                                                    est)) {
        stream_fallback = true;
        return StatusCode::kMemoryLimitExceeded;
      }
      reserved_bytes += est;
      return Status::kSuccess;
    };
    const Status collect_status = tlcs.ForEachBlockRow(
        tbl.GetSchema(),
        [&](page_id_t pid, slot_t slot, const Row& row) -> Status {
          return emit_row(
              pid, slot, row,
              [&](std::string k, std::string payload) -> Status {
                RETURN_IF_FAIL(reserve(k.size() + payload.size() + 64));
                single_map.emplace(std::move(k), std::move(payload));
                return Status::kSuccess;
              },
              [&](std::string k, IndexValueType e) -> Status {
                RETURN_IF_FAIL(
                    reserve(k.size() + sizeof(IndexValueType) +
                            (idx.sc_.include_.size() * sizeof(Value)) + 64));
                multi_map[std::move(k)].push_back(std::move(e));
                return Status::kSuccess;
              });
        });
    if (!stream_fallback) {
      RETURN_IF_FAIL(collect_status);
    }

    LsmIndex lsm(idx.Root());
    if (stream_fallback) {
      single_map.clear();
      multi_map.clear();
      release_budget();
      {
        LsmIndexIterator existing = lsm.Begin(index_txn, "", "");
        for (; existing.IsValid(); ++existing) {
          RETURN_IF_FAIL(lsm.Delete(index_txn, existing.Key()));
        }
        RETURN_IF_FAIL(existing.GetStatus());
      }

      struct SortItem {
        std::string key;
        std::string encoded_entry;
      };
      constexpr size_t kRunBufferBytes = size_t{512} << 10;
      std::vector<SortItem> run_buf;
      size_t run_bytes = 0;
      std::unique_ptr<SpillStore> spill_store;
      std::vector<SpillSegmentId> run_segments;
      auto flush_sorted_run = [&]() -> Status {
        if (run_buf.empty()) {
          return Status::kSuccess;
        }
        std::ranges::stable_sort(
            run_buf,
            [](const SortItem& a, const SortItem& b) { return a.key < b.key; });
        if (!spill_store) {
          spill_store = std::make_unique<SpillStore>();
        }
        SpillSegmentWriter writer(spill_store.get(), size_t{64} << 10);
        for (const SortItem& item : run_buf) {
          for (const std::string* s : {&item.key, &item.encoded_entry}) {
            RETURN_IF_FAIL(writer.WritePod(static_cast<uint32_t>(s->size())));
            if (!s->empty()) {
              RETURN_IF_FAIL(writer.Write(*s));
            }
          }
        }
        ASSIGN_OR_RETURN(SpillSegmentId, seg_id, writer.Finish());
        run_segments.push_back(seg_id);
        run_buf.clear();
        run_bytes = 0;
        return Status::kSuccess;
      };
      RETURN_IF_FAIL(tlcs.ForEachBlockRow(
          tbl.GetSchema(),
          [&](page_id_t pid, slot_t slot, const Row& row) -> Status {
            return emit_row(
                pid, slot, row,
                [&](const std::string& k, const std::string& payload)
                    -> Status { return lsm.Insert(index_txn, k, payload); },
                [&](std::string k, const IndexValueType& e) -> Status {
                  ASSIGN_OR_RETURN(std::string, enc, TryEncode(e));
                  run_bytes += k.size() + enc.size() + sizeof(SortItem);
                  run_buf.push_back({std::move(k), std::move(enc)});
                  return run_bytes >= kRunBufferBytes ? flush_sorted_run()
                                                      : Status::kSuccess;
                });
          }));

      std::string cur_key;
      std::vector<IndexValueType> cur_vec;
      auto push_entry = [&](std::string_view k,
                            std::string_view enc) -> Status {
        if (!cur_vec.empty() && k != cur_key) {
          RETURN_IF_FAIL(lsm.Insert(index_txn, cur_key, Encode(cur_vec)));
          cur_vec.clear();
        }
        if (cur_vec.empty()) {
          cur_key.assign(k);
        }
        ASSIGN_OR_RETURN(IndexValueType, decoded, Decode<IndexValueType>(enc));
        cur_vec.push_back(std::move(decoded));
        return Status::kSuccess;
      };
      if (run_segments.empty()) {
        std::ranges::stable_sort(
            run_buf,
            [](const SortItem& a, const SortItem& b) { return a.key < b.key; });
        for (const SortItem& item : run_buf) {
          RETURN_IF_FAIL(push_entry(item.key, item.encoded_entry));
        }
      } else {
        RETURN_IF_FAIL(flush_sorted_run());
        std::vector<SortItem>().swap(run_buf);
        struct RunCursor {
          std::unique_ptr<SpillSegmentReader> reader;
          std::string key;
          std::string encoded_entry;
          bool valid{false};
          Status Advance() {
            if (reader->Eof()) {
              valid = false;
              return Status::kSuccess;
            }
            for (std::string* dst : {&key, &encoded_entry}) {
              uint32_t len = 0;
              RETURN_IF_FAIL(reader->ReadPod(&len));
              dst->resize(len);
              if (len > 0) {
                RETURN_IF_FAIL(reader->ReadExact(dst->data(), len));
              }
            }
            valid = true;
            return Status::kSuccess;
          }
        };
        std::vector<RunCursor> cursors;
        cursors.reserve(run_segments.size());
        for (SpillSegmentId seg_id : run_segments) {
          RunCursor c;
          c.reader = std::make_unique<SpillSegmentReader>(
              spill_store.get(), seg_id, size_t{16} << 10);
          RETURN_IF_FAIL(c.reader->Open());
          RETURN_IF_FAIL(c.Advance());
          if (c.valid) {
            cursors.push_back(std::move(c));
          }
        }
        auto cmp = [&cursors](size_t a, size_t b) {
          return cursors[a].key != cursors[b].key
                     ? cursors[a].key > cursors[b].key
                     : a > b;
        };
        std::priority_queue<size_t, std::vector<size_t>, decltype(cmp)> pq(cmp);
        for (size_t ri = 0; ri < cursors.size(); ++ri) {
          pq.push(ri);
        }
        while (!pq.empty()) {
          const size_t ri = pq.top();
          pq.pop();
          RETURN_IF_FAIL(
              push_entry(cursors[ri].key, cursors[ri].encoded_entry));
          RETURN_IF_FAIL(cursors[ri].Advance());
          if (cursors[ri].valid) {
            pq.push(ri);
          }
        }
      }
      if (!cur_vec.empty()) {
        RETURN_IF_FAIL(lsm.Insert(index_txn, cur_key, Encode(cur_vec)));
      }
      continue;
    }

    for (auto& [k, vec] : multi_map) {
      single_map.emplace(k, Encode(vec));
    }
    multi_map.clear();
    LsmIndexIterator existing = lsm.Begin(index_txn, "", "");
    auto tit = single_map.begin();
    while (existing.IsValid() || tit != single_map.end()) {
      const bool have_ex = existing.IsValid();
      const bool have_t = tit != single_map.end();
      const std::string cur_key = have_ex ? existing.Key() : std::string{};
      if (have_ex && (!have_t || cur_key < tit->first)) {
        RETURN_IF_FAIL(lsm.Delete(index_txn, cur_key));
        ++existing;
      } else if (have_t && (!have_ex || tit->first < cur_key)) {
        RETURN_IF_FAIL(lsm.Insert(index_txn, tit->first, tit->second));
        ++tit;
      } else {
        if (existing.Value() != tit->second) {
          RETURN_IF_FAIL(lsm.Update(index_txn, cur_key, tit->second));
        }
        ++existing;
        ++tit;
      }
    }
    RETURN_IF_FAIL(existing.GetStatus());
  }
  return Status::kSuccess;
}

}  // namespace

void Database::PersistVectorArtifactsForTable(const std::string& name,
                                              const Table& tbl) {
  constexpr int kMaxAttempts = 3;
  const auto& incarnation = tbl.IncarnationState();
  if (incarnation == nullptr || storage_ == nullptr) {
    return;
  }
  const std::string& db_name = storage_->DBName();
  if (!tbl.vector_indexes_.empty() && tbl.FirstPageId() != 0 &&
      !db_name.empty() && storage_->logger_ != nullptr) {
    for (const VectorIndexEntry& vec_idx : tbl.vector_indexes_) {
      for (int attempt = 0; attempt < kMaxAttempts; ++attempt) {
        const uint64_t scan_gen = incarnation->LayoutGeneration();
        uint64_t built_gen = 0;
        auto graph = std::static_pointer_cast<const HnswIndex>(
            incarnation->GetVectorIndexGraphRaw(vec_idx.sc.name_, &built_gen));
        if (graph == nullptr || built_gen != scan_gen) {
          graph.reset();
          const slot_t col_slot = vec_idx.sc.key_[0];
          std::vector<std::pair<RowPosition, std::string>> rows;
          ProcessMemoryCharge rows_charge(MemoryPoolKind::kStorage);
          Status build_st = Status::kSuccess;
          bool clean = false;
          {
            TransactionContext scan_ctx = BeginReadOnlyContext();
            size_t accounted = 0;
            size_t str_bytes = 0;
            Iterator it = tbl.BeginFullScan(scan_ctx.txn_);
            for (; it.IsValid(); ++it) {
              const Row& row = *it;
              if (col_slot < row.values_.size() && !row[col_slot].IsNull() &&
                  row[col_slot].IsVector()) {
                const std::string_view p = row[col_slot].value.varchar_value;
                const size_t sa = p.size() > 15 ? p.size() + 1 : 0;
                const size_t approx =
                    ((rows.size() + 1) * sizeof(rows[0])) + str_bytes + sa;
                if (approx > accounted + (size_t{64} << 10)) {
                  const size_t delta = approx - accounted;
                  if (!rows_charge.TryAddWithReclaim(delta)) {
                    build_st =
                        Err(StatusCode::kMemoryLimitExceeded,
                            "WriteCheckpoint HNSW staging exceeded budget");
                    break;
                  }
                  accounted += delta;
                }
                rows.emplace_back(it.Position(), std::string(p));
                str_bytes += sa;
              }
            }
            if (build_st.ok()) {
              build_st = it.GetStatus();
            }
            clean = build_st.ok() && !scan_ctx.txn_.HasAnyPageVersionChains() &&
                    !scan_ctx.txn_.HasCommitsAfterSnapshot();
          }
          if (!build_st.ok()) {
            LOG(WARN) << "WriteCheckpoint: HNSW scan failed for " << name << "."
                      << vec_idx.sc.name_ << ": " << build_st.GetMessage();
            break;
          }
          auto built = HnswIndex::Build(vec_idx.dim, rows, vec_idx.params);
          std::vector<std::pair<RowPosition, std::string>>().swap(rows);
          rows_charge.ReleaseAll();
          if (!built.HasValue()) {
            LOG(WARN) << "WriteCheckpoint: HNSW build failed for " << name
                      << "." << vec_idx.sc.name_ << ": "
                      << built.GetStatus().GetMessage();
            break;
          }
          graph = built.MoveValue();
          if (clean && incarnation->LayoutGeneration() == scan_gen) {
            incarnation->SetVectorIndexGraphRaw(vec_idx.sc.name_, graph,
                                                scan_gen);
          }
        }
        const lsn_t wal_lsn = storage_->logger_->BufferedLSN();
        const std::string hnsw_path = Table::HnswSidecarPath(
            db_name, tbl.FirstPageId(), vec_idx.sc.name_);
        if (incarnation->LayoutGeneration() != scan_gen || wal_lsn <= 0) {
          if (incarnation->LayoutGeneration() != scan_gen &&
              attempt + 1 < kMaxAttempts) {
            continue;
          }
          RemoveSilent(hnsw_path);
          break;
        }
        const Status wst = Table::WriteHnswSidecar(
            hnsw_path, *graph, vec_idx.dim, vec_idx.params,
            static_cast<uint64_t>(wal_lsn));
        if (!wst.ok() || incarnation->LayoutGeneration() != scan_gen) {
          RemoveSilent(hnsw_path);
          if (incarnation->LayoutGeneration() != scan_gen &&
              attempt + 1 < kMaxAttempts) {
            continue;
          }
          if (!wst.ok()) {
            LOG(WARN) << "WriteCheckpoint: failed to write HNSW sidecar "
                      << hnsw_path << ": " << wst.GetMessage();
          }
        }
        break;
      }
    }
  }

  const Schema& schema = tbl.GetSchema();
  const std::vector<slot_t> vec_cols = CollectVectorColumns(schema);
  const std::string prefix = incarnation->SplitVectorPrefix();
  if (vec_cols.empty() || prefix.empty()) {
    return;
  }
  for (int attempt = 0; attempt < kMaxAttempts; ++attempt) {
    const uint64_t scan_gen = incarnation->LayoutGeneration();
    std::vector<std::pair<uint64_t, uint32_t>> row_keys;
    std::vector<Row> rows;
    Status scan_status = Status::kSuccess;
    {
      TransactionContext scan_ctx = BeginReadOnlyContext();
      Iterator it = tbl.BeginFullScan(scan_ctx.txn_);
      for (; it.IsValid(); ++it) {
        const RowPosition pos = it.Position();
        row_keys.emplace_back(static_cast<uint64_t>(pos.page_id),
                              static_cast<uint32_t>(pos.slot));
        rows.push_back(*it);
      }
      scan_status = it.GetStatus();
    }
    if (!scan_status.ok()) {
      LOG(WARN) << "WriteCheckpoint: split-vector scan failed for " << name
                << ": " << scan_status.GetMessage();
      return;
    }
    const lsn_t wal_lsn = storage_->logger_->BufferedLSN();
    if (incarnation->LayoutGeneration() != scan_gen) {
      if (attempt + 1 < kMaxAttempts) {
        continue;
      }
      ClearIncarnationVectorState(*incarnation, vec_cols);
      LOG(INFO) << "WriteCheckpoint: skipping split-vector publication for "
                << name << " due to concurrent layout mutations";
      return;
    }
    const uint64_t vsplit_lsn =
        wal_lsn > 0 ? static_cast<uint64_t>(wal_lsn) : 0ULL;
    bool all_written = true;
    for (const slot_t col_idx : vec_cols) {
      std::vector<std::optional<std::string_view>> payloads;
      payloads.reserve(rows.size());
      for (const Row& row : rows) {
        payloads.push_back((col_idx < row.values_.size() &&
                            !row[col_idx].IsNull() && row[col_idx].IsVector())
                               ? std::optional<std::string_view>(
                                     row[col_idx].value.varchar_value)
                               : std::nullopt);
      }
      auto blk_or = SplitVectorBlock::Build(
          schema.GetColumn(col_idx).VectorDimension(), payloads);
      const std::string path = prefix + std::to_string(col_idx);
      const Status wst = blk_or.HasValue() ? blk_or.Value().WriteToFile(
                                                 path, row_keys, vsplit_lsn)
                                           : blk_or.GetStatus();
      if (!wst.ok()) {
        LOG(WARN) << "WriteCheckpoint: split-vector col " << col_idx << " ("
                  << path << ") failed: " << wst.GetMessage();
        all_written = false;
        continue;
      }
      incarnation->SetSplitVectorReaderRaw(static_cast<uint32_t>(col_idx),
                                           nullptr);
    }
    if (all_written && incarnation->LayoutGeneration() == scan_gen) {
      incarnation->SetSplitVectorBuiltGen(scan_gen);
      return;
    }
    if (all_written && attempt + 1 < kMaxAttempts) {
      continue;
    }
    ClearIncarnationVectorState(*incarnation, vec_cols);
    RemoveVsplitFiles(prefix, vec_cols);
    LOG(INFO) << "WriteCheckpoint: invalidated split-vector sidecar for "
              << name
              << (all_written ? " (concurrent mutation)" : " (write failure)");
    return;
  }
}

StatusOr<lsn_t> Database::WriteCheckpoint(bool allow_auto_compaction) {
  if (storage_ == nullptr || storage_->cm_ == nullptr) {
    return Err(StatusCode::kInvalidArgument, "database storage is closed");
  }
  if (allow_auto_compaction && AutoTlcsEnabled() && storage_->pm_ != nullptr &&
      !auto_tlcs_in_progress_.exchange(true, std::memory_order_acq_rel)) {
    ScopeExit guard([&] {
      auto_tlcs_in_progress_.store(false, std::memory_order_release);
    });
    // A checkpoint may run inside an existing session. Do not introduce
    // a catalog commit past its snapshot just to publish optimizer stats.
    const bool defer_stats = TransactionStats().active_transactions != 0;
    TransactionContext ctx = BeginContext();
    ctx.txn_.SweepCommittedVersionChains();
    if (!ctx.txn_.HasOtherCatalogDirtyTransactions() &&
        !ctx.txn_.HasAnyPageVersionChains()) {
      StatusOr<std::vector<std::string>> tables_or = TryListTables(ctx);
      if (!tables_or.HasValue()) {
        LOG(WARN) << "WriteCheckpoint: skipping auto-compaction: "
                  << tables_or.GetStatus().GetMessage();
      } else {
        for (const std::string& name : tables_or.Value()) {
          if (ctx.txn_.HasOtherCatalogDirtyTransactions() ||
              ctx.txn_.HasAnyPageVersionChains()) {
            break;
          }
          if (defer_stats) {
            if (TryAutoCompactTable(ctx, name,
                                    CompactStats::kCallerWillRefresh)) {
              // Layout changes require a refresh even without new DML.
              const std::string f_key = AsciiToLower(name);
              std::scoped_lock lock(stats_freshness_mu_);
              auto& f = stats_freshness_[f_key];
              if (!f.needs_auto_analyze) {
                f.needs_auto_analyze = true;
                pending_auto_analyze_hint_.fetch_add(1,
                                                     std::memory_order_relaxed);
              }
            }
            continue;
          }
          // Publishing statistics writes the catalog. Do not carry that write
          // set into the next table's quiescence check.
          TransactionContext compact = BeginContext();
          std::ignore = TryAutoCompactTable(compact, name);
          RETURN_IF_FAIL(compact.PreCommit());
        }
      }
    }
    RETURN_IF_FAIL(ctx.PreCommit());
    if (!defer_stats && TransactionStats().active_transactions == 0 &&
        !IsAutoAnalyzeMemoryTight()) {
      RunPendingAutoAnalyze();
    }
  }
  FlushPendingStatsModificationCounts();
  ASSIGN_OR_RETURN(lsn_t, ckpt_lsn, storage_->cm_->WriteCheckpoint());
  if (storage_->pm_ != nullptr) {
    std::scoped_lock vsplit_lock(VsplitCheckpointMutexFor(storage_->DBName()));
    std::vector<std::pair<std::string, Table>> candidate_tables;
    {
      TransactionContext list_ctx = BeginReadOnlyContext();
      if (auto tables_or = TryListTables(list_ctx); tables_or.HasValue()) {
        for (const std::string& name : tables_or.Value()) {
          if (auto tbl_or = GetTable(list_ctx, name); tbl_or.HasValue()) {
            candidate_tables.emplace_back(name, tbl_or.MoveValue());
          }
        }
      }
    }
    for (const auto& [name, tbl] : candidate_tables) {
      PersistVectorArtifactsForTable(name, tbl);
    }
  }
  if (!shutting_down_.load(std::memory_order_acquire)) {
    if (const Status st = PersistSharedCeFeedback(); !st.ok()) {
      LOG(WARN) << "WriteCheckpoint: failed to persist CE feedback: "
                << st.GetMessage();
    }
  }
  return ckpt_lsn;
}

Status Database::ReconcileVersionMismatchedTlcsOnOpen() {
  if (storage_ == nullptr || storage_->pm_ == nullptr) {
    return Status::kSuccess;
  }
  struct TableCandidate {
    std::string name;
    Schema schema;
    page_id_t first_pid{0};
  };
  std::vector<TableCandidate> candidates;
  {
    TransactionContext scan_ctx = BeginReadOnlyContext();
    BPlusTreeIterator iter = catalog_.Begin(scan_ctx.txn_);
    for (; iter.IsValid(); ++iter) {
      if (IsTempTablePhysicalName(iter.Key())) {
        continue;
      }
      Table tbl;
      if (!Deserialize(iter.Value(), &tbl)) {
        return Status::kCorrupt;
      }
      if (tbl.FirstPageId() != 0) {
        candidates.push_back({std::string(tbl.GetSchema().Name()),
                              tbl.GetSchema(), tbl.FirstPageId()});
      }
    }
    RETURN_IF_FAIL(iter.GetStatus());
    RETURN_IF_FAIL(scan_ctx.PreCommit());
  }

  for (const TableCandidate& cand : candidates) {
    const std::string path =
        TlcsPathForTable(storage_->DBName(), cand.first_pid);
    if (!TlcsFile::IsVersionMismatch(path)) {
      continue;
    }
    std::vector<std::pair<page_id_t, slot_t>> stub_pages;
    Status scan_status = Status::kSuccess;
    {
      std::unordered_set<page_id_t> seen;
      bool all_stubs = true;
      uint64_t stub_rows = 0;
      scan_status = ScanStubPageChain(*storage_->pm_, cand.first_pid, seen,
                                      stub_pages, all_stubs, stub_rows);
    }
    if (!scan_status.ok()) {
      // Fail closed: an unreadable tail or cycle may hide columnar stub pages,
      // so neither delete `path` nor overwrite it from a `.bak.*` matched only
      // against a partial prefix of `stub_pages`.
      return VersionMismatchIncompleteScanError(path, cand.name, scan_status);
    }
    if (stub_pages.empty()) {
      LOG(WARN) << "Discarding version-mismatched TLCS file " << path
                << " and rebuilding table " << cand.name;
      std::error_code rm_ec;
      std::filesystem::remove(path, rm_ec);
      if (rm_ec) {
        return Err(StatusCode::kIOError,
                   "failed to remove version-mismatched TLCS file " + path +
                       ": " + rm_ec.message());
      }
      TransactionContext rebuild_ctx = BeginContext();
      Status rebuild_st =
          CompactTableToTlcs(rebuild_ctx, cand.name, /*write_checkpoint=*/true,
                             /*refresh_statistics=*/false);
      if (rebuild_st == Status::kSuccess) {
        RETURN_IF_FAIL(rebuild_ctx.PreCommit());
      } else {
        const Status abort_st = rebuild_ctx.Abort();
        if (rebuild_st != Status::kNotImplemented) {
          if (!abort_st.ok()) {
            LOG(WARN) << "Failed to abort TLCS rebuild: " << abort_st;
          }
          return rebuild_st;
        }
        RETURN_IF_FAIL(abort_st);
      }
      continue;
    }
    bool restored_backup = false;
    RestoreMatchingTlcsBackup(path, cand.schema, cand.first_pid, stub_pages,
                              &restored_backup);
    if (!restored_backup) {
      return VersionMismatchStubError(path);
    }
  }
  return Status::kSuccess;
}

Status Database::MaybeAttachBackingTlcs(Table& table) {
  const page_id_t first_pid = table.FirstPageId();
  if (first_pid == 0 || table.GetBackingTlcsStore() != nullptr ||
      storage_ == nullptr || storage_->pm_ == nullptr) {
    return Status::kSuccess;
  }
  if (table.IncarnationState() != nullptr &&
      (!table.IncarnationState()->IsLive() ||
       table.IncarnationState()->TlcsProbed())) {
    return Status::kSuccess;
  }
  {
    std::shared_lock attach_lock(tlcs_attach_mu_);
    if (table.GetBackingTlcsStore() != nullptr) {
      return Status::kSuccess;
    }
    if (tlcs_probed_pids_.contains(first_pid)) {
      if (table.IncarnationState() != nullptr) {
        table.IncarnationState()->MarkTlcsProbed();
      }
      return Status::kSuccess;
    }
  }

  const std::string path = TlcsPathForTable(storage_->DBName(), first_pid);
  ASSIGN_OR_RETURN(bool, exists, PathExistsOrIoErr(path, "backing tlcs file"));
  const uint64_t gen_before = table.LayoutGeneration();
  bool first_is_stub = false;
  page_id_t second_pid = 0;
  slot_t first_rows = 0;
  {
    StatusOr<PageRef> first_page =
        storage_->pm_->GetPage(first_pid, /*shared=*/true);
    if (!first_page.HasValue() || first_page.Value().IsNull() ||
        first_page.Value()->Type() != PageType::kRowPage) {
      const Status first_err =
          Err(StatusCode::kCorrupt,
              !first_page.HasValue()
                  ? "failed to read first page " + std::to_string(first_pid) +
                        ": " + std::string(ToString(first_page.GetStatus()))
                  : "first page " + std::to_string(first_pid) +
                        (first_page.Value().IsNull() ? " is null"
                                                     : " is not a row page"));
      if (first_page.HasValue() && !first_page.Value().IsNull()) {
        first_page.Value().PageUnlock();
      }
      if (exists && TlcsFile::IsVersionMismatch(path)) {
        return VersionMismatchIncompleteScanError(
            path, table.GetSchema().Name(), first_err);
      }
      return Status::kSuccess;
    }
    const RowPage& rp = first_page.Value()->body.row_page;
    first_is_stub = rp.IsColumnarStub();
    first_rows = rp.RowCount();
    second_pid = rp.next_page_id_;
  }
  if (!exists && !first_is_stub) {
    RecordTlcsProbed(first_pid, table.IncarnationState());
    return Status::kSuccess;
  }

  std::vector<std::pair<page_id_t, slot_t>> stub_pages;
  bool all_pages_are_stubs = first_is_stub;
  uint64_t total_stub_rows = 0;
  if (first_is_stub) {
    stub_pages.emplace_back(first_pid, first_rows);
    total_stub_rows += first_rows;
  }
  Status scan_status = Status::kSuccess;
  {
    std::unordered_set<page_id_t> seen{first_pid};
    scan_status =
        ScanStubPageChain(*storage_->pm_, second_pid, seen, stub_pages,
                          all_pages_are_stubs, total_stub_rows);
  }
  if (stub_pages.empty()) {
    if (!scan_status.ok()) {
      // Never discard a version-mismatched `.tlcs` or cache the table as
      // probed when the chain scan could not prove 0 columnar stub pages.
      if (exists && TlcsFile::IsVersionMismatch(path)) {
        return VersionMismatchIncompleteScanError(
            path, table.GetSchema().Name(), scan_status);
      }
      return Status::kSuccess;
    }
    if (TlcsFile::IsVersionMismatch(path)) {
      LOG(WARN) << "Discarding version-mismatched backing tlcs file " << path
                << " for table " << table.GetSchema().Name();
      RemoveSilent(path);
    }
    RecordTlcsProbed(first_pid, table.IncarnationState());
    return Status::kSuccess;
  }

  std::shared_ptr<TlcsFile> tlcs;
  bool open_failed = false;
  Status open_status = Status::kSuccess;
  bool version_mismatch = false;
  if (exists) {
    if (auto opened = TlcsFile::Open(path, table.GetSchema());
        opened.HasValue()) {
      std::shared_ptr<TlcsFile> candidate = opened.MoveValue();
      if (StubPagesMatchTlcs(*candidate, first_pid, stub_pages)) {
        tlcs = std::move(candidate);
      } else {
        LOG(WARN) << "Backing tlcs file " << path
                  << " mismatches stub row counts; checking backup";
      }
    } else {
      open_failed = true;
      open_status = opened.GetStatus();
      version_mismatch = TlcsFile::IsVersionMismatch(path);
      LOG(WARN) << "Failed to open backing tlcs file " << path << ": "
                << open_status;
    }
  }
  if (tlcs == nullptr && scan_status.ok()) {
    tlcs = RestoreMatchingTlcsBackup(path, table.GetSchema(), first_pid,
                                     stub_pages);
  }
  if (tlcs == nullptr && open_failed) {
    if (version_mismatch) {
      return scan_status.ok()
                 ? VersionMismatchStubError(path)
                 : VersionMismatchIncompleteScanError(
                       path, table.GetSchema().Name(), scan_status);
    }
    return open_status;
  }
  if (tlcs == nullptr && !scan_status.ok()) {
    return scan_status;
  }

  std::unique_lock attach_lock(tlcs_attach_mu_);
  const bool live_incarnation =
      table.IncarnationState() == nullptr || table.IncarnationState()->IsLive();
  if (table.GetBackingTlcsStore() == nullptr && tlcs != nullptr &&
      live_incarnation) {
    const bool full_stub_match = scan_status.ok() && all_pages_are_stubs &&
                                 tlcs->BlockCount() > 0 &&
                                 stub_pages.size() == tlcs->BlockCount() &&
                                 total_stub_rows == tlcs->TotalRows() &&
                                 tlcs->FirstPageId() == first_pid;
    if (gen_before != 0 && !table.RowsRewrittenInPlace() && full_stub_match &&
        table.LayoutGeneration() == gen_before) {
      tlcs->BindLayoutGeneration(gen_before);
    }
    table.SetBackingTLCSStore(std::move(tlcs));
  }
  if (live_incarnation) {
    tlcs_probed_pids_.insert(first_pid);
    if (table.IncarnationState() != nullptr) {
      table.IncarnationState()->MarkTlcsProbed();
    }
  }
  return Status::kSuccess;
}

Status Database::CompactTableToTlcs(TransactionContext& ctx,
                                    std::string_view schema_name,
                                    bool write_checkpoint,
                                    bool refresh_statistics,
                                    bool non_blocking_quiescence) {
  return CompactTableImpl(
      ctx, schema_name, write_checkpoint,
      refresh_statistics ? CompactStats::kRefresh : CompactStats::kInline,
      non_blocking_quiescence, {});
}

Status Database::ImportOfflineTable(TransactionContext& ctx,
                                    std::string_view name,
                                    const ImportRowReader& next) {
  if (!next || ctx.txn_.IsReadOnly() || ctx.txn_.HasLogRecord()) {
    return Status::kInvalidArgument;
  }
  return CompactTableImpl(ctx, name, false, CompactStats::kRefresh, false,
                          next);
}

Status Database::ImportOfflineTable(TransactionContext& ctx,
                                    std::string_view name,
                                    const TlcsImportSource& source) {
  if (!source.read || source.workers == 0 || ctx.txn_.IsReadOnly() ||
      ctx.txn_.HasLogRecord()) {
    return Status::kInvalidArgument;
  }
  return CompactTableImpl(ctx, name, false, CompactStats::kRefresh, false, {},
                          &source);
}

Status Database::CompactTableImpl(TransactionContext& ctx,
                                  std::string_view schema_name,
                                  bool write_checkpoint, CompactStats stats,
                                  bool non_blocking_quiescence,
                                  const ImportRowReader& next,
                                  const TlcsImportSource* chunks) {
  const uint64_t before_schema_epoch = SchemaEpoch();
  ASSIGN_OR_RETURN(Table, tbl, GetTable(ctx, schema_name));
  if (tbl.FirstPageId() == 0) {
    return Status::kNotExists;
  }
  if (tbl.SearchIndexCount() > 0 || tbl.VectorIndexCount() > 0) {
    return Status::kNotImplemented;
  }
  const std::shared_ptr<TableIncarnation> incarnation = tbl.incarnation_state_;
  if (incarnation == nullptr) {
    return Status::kInvalidArgument;
  }

  const bool force_recompact =
      ::tinylamb::platform::GetEnv("TINYLAMB_FORCE_TLCS_RECOMPACT") != nullptr;
  std::shared_ptr<const TlcsFile> existing_tlcs = tbl.GetBackingTlcsStore();
  if (next || chunks != nullptr) {
    if (existing_tlcs || tbl.IndexCount() != 0) {
      return Status::kInvalidArgument;
    }
    for (slot_t i = 0; i < tbl.GetSchema().ColumnCount(); ++i) {
      const Column& column = tbl.GetSchema().GetColumn(i);
      if (!column.GetConstraint().IsNothing() || column.IsNotNull() ||
          column.HasDefault()) {
        return Status::kInvalidArgument;
      }
    }
  }
  const auto refresh_or_ok = [&] {
    return (stats == CompactStats::kRefresh && !ctx.txn_.IsReadOnly())
               ? RefreshStatistics(ctx, schema_name)
               : Status::kSuccess;
  };
  constexpr size_t kMaxParachuteParentRows = 262144;
  constexpr size_t kChargeBatchRows = 64;
  auto parachute_needs_refresh = [&](const TlcsFile& tlcs) -> StatusOr<bool> {
    if (next || chunks != nullptr || tlcs.TotalRows() == 0 ||
        tbl.EnforcedForeignKeys().empty() ||
        (ctx.txn_.IsReadOnly() && tbl.IndexCount() > 0)) {
      return false;
    }
    ctx.txn_.SweepCommittedVersionChains();
    TransactionContext parent_ctx = BeginReadOnlyContext();
    ScopeExit close_parent_ctx([&] {
      if (!parent_ctx.txn_.IsFinished()) {
        std::ignore = parent_ctx.Abort();
      }
    });
    if (parent_ctx.txn_.HasAnyPageVersionChains()) {
      return false;
    }
    std::shared_ptr<const ParachuteIndex> existing_idx;
    if (tlcs.HasAuxSection(TlcsFile::kAuxTagParachute)) {
      auto idx_or = tlcs.GetOrDecodeParachute();
      if (!idx_or.HasValue()) {
        const StatusCode code = idx_or.GetStatus().GetCode();
        if (code == StatusCode::kQueryCanceled ||
            code == StatusCode::kMemoryLimitExceeded) {
          return idx_or.GetStatus();
        }
        return true;
      }
      if (idx_or.Value() == nullptr) {
        return true;
      }
      existing_idx = idx_or.MoveValue();
    }
    size_t matched_entries = 0;
    bool has_unmatched_eligible = false;
    const Schema& child_schema = tbl.GetSchema();
    for (const TableForeignKey& fk : tbl.EnforcedForeignKeys()) {
      if (!fk.enforced || fk.child_columns.size() != 1 ||
          fk.parent_columns.size() != 1) {
        continue;
      }
      const int child_fk_off =
          child_schema.Offset(ColumnName("", fk.child_columns[0]));
      if (child_fk_off < 0) {
        continue;
      }
      const Column& child_fk_col =
          child_schema.GetColumn(static_cast<size_t>(child_fk_off));
      if (!IsParachuteSupportedType(child_fk_col.Type())) {
        continue;
      }
      StatusOr<Table> parent_or = GetTable(parent_ctx, fk.parent_table);
      if (!parent_or.HasValue()) {
        const StatusCode code = parent_or.GetStatus().GetCode();
        if (code == StatusCode::kQueryCanceled ||
            code == StatusCode::kMemoryLimitExceeded) {
          return parent_or.GetStatus();
        }
        continue;
      }
      const Table& parent_tbl = parent_or.Value();
      if (parent_tbl.FirstPageId() == tbl.FirstPageId() ||
          parent_tbl.LayoutGeneration() == 0 ||
          parent_tbl.RowsRewrittenInPlace() ||
          (parent_tbl.IncarnationState() != nullptr &&
           !parent_tbl.IncarnationState()->IsLive())) {
        continue;
      }
      const Schema& parent_schema = parent_tbl.GetSchema();
      const int parent_pk_off =
          parent_schema.Offset(ColumnName("", fk.parent_columns[0]));
      if (parent_pk_off < 0) {
        continue;
      }
      const Column& parent_pk_col =
          parent_schema.GetColumn(static_cast<size_t>(parent_pk_off));
      if (!IsParachuteSupportedType(parent_pk_col.Type()) ||
          parent_pk_col.Type() != child_fk_col.Type() ||
          parent_pk_col.IsBool() != child_fk_col.IsBool() ||
          parent_pk_col.IsUnsigned() != child_fk_col.IsUnsigned()) {
        continue;
      }
      bool has_attr = false;
      for (slot_t c = 0; c < parent_schema.ColumnCount(); ++c) {
        if (c != static_cast<slot_t>(parent_pk_off) &&
            IsParachuteSupportedType(parent_schema.GetColumn(c).Type())) {
          has_attr = true;
          break;
        }
      }
      if (!has_attr) {
        continue;
      }
      bool matched_entry = false;
      if (existing_idx != nullptr) {
        for (const ParachuteEntry& e : existing_idx->entries) {
          if (e.child_fk_col == static_cast<slot_t>(child_fk_off) &&
              e.parent_first_pid == parent_tbl.FirstPageId() &&
              e.parent_pk_col == static_cast<slot_t>(parent_pk_off)) {
            matched_entry = true;
            ++matched_entries;
            if (e.parent_layout_generation != parent_tbl.LayoutGeneration()) {
              return true;
            }
          }
        }
      }
      if (!matched_entry) {
        auto stats_or = parent_ctx.GetStats(fk.parent_table);
        if (stats_or.HasValue() && stats_or.Value() != nullptr &&
            stats_or.Value()->IsMeasured() &&
            stats_or.Value()->Rows() > kMaxParachuteParentRows) {
          continue;
        }
        has_unmatched_eligible = true;
      }
    }
    return has_unmatched_eligible && matched_entries < kMaxParachuteEntries;
  };
  if (!force_recompact && existing_tlcs != nullptr &&
      existing_tlcs->FormatVersion() >= TlcsFile::kFormatVersion) {
    if (existing_tlcs->LayoutGeneration() == tbl.LayoutGeneration() &&
        existing_tlcs->FirstPageId() == tbl.FirstPageId()) {
      ASSIGN_OR_RETURN(bool, need_prch,
                       parachute_needs_refresh(*existing_tlcs));
      if (!need_prch) {
        return refresh_or_ok();
      }
    } else {
      bool all_stub_pages = true;
      size_t chain_count = 0;
      std::unordered_set<page_id_t> seen;
      for (page_id_t pid = tbl.FirstPageId(); pid != 0;) {
        if (!seen.insert(pid).second) {
          return Err(StatusCode::kCorrupt,
                     "cycle detected while inspecting table chain");
        }
        ASSIGN_OR_RETURN(PageRef, page,
                         storage_->pm_->GetPage(pid, /*shared=*/true));
        if (page.IsNull() || page->Type() != PageType::kRowPage) {
          return Err(StatusCode::kCorrupt,
                     "invalid page type during tlcs compaction check");
        }
        const RowPage& rp = page->body.row_page;
        const page_id_t next_pid = rp.next_page_id_;
        if (!rp.IsColumnarStub() &&
            (existing_tlcs->TotalRows() != 0 || pid != tbl.FirstPageId() ||
             next_pid != 0 || rp.RowMax() != 0)) {
          all_stub_pages = false;
          break;
        }
        ++chain_count;
        pid = next_pid;
      }
      if (all_stub_pages &&
          ((existing_tlcs->TotalRows() == 0 && chain_count == 1) ||
           chain_count == existing_tlcs->BlockCount())) {
        ASSIGN_OR_RETURN(bool, need_prch,
                         parachute_needs_refresh(*existing_tlcs));
        if (!need_prch) {
          return refresh_or_ok();
        }
      }
    }
  }

  const uint64_t before_gen = tbl.LayoutGeneration();
  const std::string final_path =
      TlcsPathForTable(storage_->DBName(), tbl.FirstPageId());
  static std::atomic<uint64_t> compaction_temp_seq{0};
  const std::string attempt_tag =
      std::to_string(platform::GetPid()) + "." +
      std::to_string(std::chrono::duration_cast<std::chrono::nanoseconds>(
                         std::chrono::system_clock::now().time_since_epoch())
                         .count()) +
      "." +
      std::to_string(
          compaction_temp_seq.fetch_add(1, std::memory_order_relaxed));
  const std::string temp_path = final_path + ".tmp." + attempt_tag;
  const std::string backup_path = final_path + ".bak." + attempt_tag;

  if (ctx.txn_.IsReadOnly() && tbl.IndexCount() > 0) {
    return Err(StatusCode::kInvalidArgument,
               "cannot compact table with secondary indexes in read-only txn");
  }
  if (ctx.txn_.HasOtherCatalogDirtyTransactions() ||
      (non_blocking_quiescence && ctx.txn_.HasAnyPageVersionChains())) {
    return Status::kConflicts;
  }

  std::optional<ParachuteCollector> parachute_collector;
  std::vector<ProcessMemoryCharge> parachute_parent_charges;
  if (!tbl.EnforcedForeignKeys().empty()) {
    ctx.txn_.SweepCommittedVersionChains();
    TransactionContext parent_ctx = BeginReadOnlyContext();
    ScopeExit close_parent_ctx([&] {
      if (!parent_ctx.txn_.IsFinished()) {
        std::ignore = parent_ctx.Abort();
      }
    });
    if (!parent_ctx.txn_.HasAnyPageVersionChains()) {
      ParachuteCollector collector(existing_tlcs ? existing_tlcs->TotalRows()
                                                 : 0);
      size_t total_entries = 0;
      const Schema& child_schema = tbl.GetSchema();
      for (const TableForeignKey& fk : tbl.EnforcedForeignKeys()) {
        if (total_entries >= kMaxParachuteEntries) {
          break;
        }
        if (!fk.enforced || fk.child_columns.size() != 1 ||
            fk.parent_columns.size() != 1) {
          continue;
        }
        const int child_fk_off =
            child_schema.Offset(ColumnName("", fk.child_columns[0]));
        if (child_fk_off < 0) {
          continue;
        }
        const Column& child_fk_col =
            child_schema.GetColumn(static_cast<size_t>(child_fk_off));
        if (!IsParachuteSupportedType(child_fk_col.Type())) {
          continue;
        }
        StatusOr<Table> parent_or = GetTable(parent_ctx, fk.parent_table);
        if (!parent_or.HasValue()) {
          if (parent_or.GetStatus().GetCode() == StatusCode::kQueryCanceled ||
              parent_or.GetStatus().GetCode() ==
                  StatusCode::kMemoryLimitExceeded) {
            return parent_or.GetStatus();
          }
          continue;
        }
        const Table& parent_tbl = parent_or.Value();
        if (parent_tbl.FirstPageId() == tbl.FirstPageId()) {
          continue;
        }
        const uint64_t before_pgen = parent_tbl.LayoutGeneration();
        if (before_pgen == 0 || parent_tbl.RowsRewrittenInPlace() ||
            parent_ctx.txn_.HasAnyPageVersionChains() ||
            (parent_tbl.IncarnationState() != nullptr &&
             !parent_tbl.IncarnationState()->IsLive())) {
          continue;
        }
        const Schema& parent_schema = parent_tbl.GetSchema();
        const int parent_pk_off =
            parent_schema.Offset(ColumnName("", fk.parent_columns[0]));
        if (parent_pk_off < 0) {
          continue;
        }
        const Column& parent_pk_col =
            parent_schema.GetColumn(static_cast<size_t>(parent_pk_off));
        if (!IsParachuteSupportedType(parent_pk_col.Type()) ||
            parent_pk_col.Type() != child_fk_col.Type() ||
            parent_pk_col.IsBool() != child_fk_col.IsBool() ||
            parent_pk_col.IsUnsigned() != child_fk_col.IsUnsigned()) {
          continue;
        }
        ParachuteFkGroup group;
        group.child_fk_col = static_cast<slot_t>(child_fk_off);
        group.parent_pk_col = static_cast<slot_t>(parent_pk_off);
        group.parent_first_pid = parent_tbl.FirstPageId();
        group.parent_layout_generation = before_pgen;
        group.fk_is_unsigned = child_fk_col.IsUnsigned();
        group.pk_is_unsigned = parent_pk_col.IsUnsigned();
        const size_t remaining_entries = kMaxParachuteEntries - total_entries;
        const size_t max_attrs =
            std::min(kMaxParachuteAttrsPerFk, remaining_entries);
        for (slot_t c = 0;
             c < parent_schema.ColumnCount() && group.attrs.size() < max_attrs;
             ++c) {
          if (c == group.parent_pk_col) {
            continue;
          }
          const Column& attr_col = parent_schema.GetColumn(c);
          if (!IsParachuteSupportedType(attr_col.Type())) {
            continue;
          }
          group.attrs.push_back(
              {.parent_attr_col = c, .is_unsigned = attr_col.IsUnsigned()});
        }
        if (group.attrs.empty()) {
          continue;
        }
        const size_t per_row_bytes =
            32U + (group.attrs.size() * sizeof(ParachuteAttrValue));
        ProcessMemoryCharge group_charge(MemoryPoolKind::kColumnar);
        size_t charged_rows = 0;
        bool ok = true;
        size_t parent_rows = 0;
        std::vector<ParachuteAttrValue> attr_vals(group.attrs.size());
        Iterator pit = parent_tbl.BeginFullScan(parent_ctx.txn_);
        for (; pit.IsValid(); ++pit) {
          if (++parent_rows > kMaxParachuteParentRows) {
            ok = false;
            break;
          }
          if (parent_rows > charged_rows) {
            if (!group_charge.TryAdd(kChargeBatchRows * per_row_bytes)) {
              ok = false;
              break;
            }
            charged_rows += kChargeBatchRows;
          }
          const Row& prow = *pit;
          if (group.parent_pk_col >= prow.Count()) {
            ok = false;
            break;
          }
          const Value& pk_v = prow[group.parent_pk_col];
          if (pk_v.IsNull()) {
            continue;
          }
          if (pk_v.type != parent_pk_col.Type()) {
            ok = false;
            break;
          }
          for (size_t ai = 0; ai < group.attrs.size(); ++ai) {
            const slot_t ac = group.attrs[ai].parent_attr_col;
            if (ac >= prow.Count() || prow[ac].IsNull()) {
              attr_vals[ai] = {.value = 0, .is_null = true};
            } else if (prow[ac].type != parent_schema.GetColumn(ac).Type()) {
              ok = false;
              break;
            } else {
              attr_vals[ai] = {.value = prow[ac].value.int_value,
                               .is_null = false};
            }
          }
          if (!ok || !group.AddParentRow(pk_v.value.int_value, attr_vals)) {
            ok = false;
            break;
          }
        }
        const Status scan_st = pit.GetStatus();
        if (scan_st.GetCode() == StatusCode::kQueryCanceled ||
            scan_st.GetCode() == StatusCode::kMemoryLimitExceeded) {
          return scan_st;
        }
        if (!ok || !scan_st.ok() ||
            parent_tbl.LayoutGeneration() != before_pgen ||
            parent_tbl.RowsRewrittenInPlace() ||
            parent_ctx.txn_.HasAnyPageVersionChains() ||
            (parent_tbl.IncarnationState() != nullptr &&
             !parent_tbl.IncarnationState()->IsLive())) {
          continue;
        }
        const size_t n_attrs = group.attrs.size();
        if (collector.AddFkGroup(std::move(group))) {
          parachute_parent_charges.push_back(std::move(group_charge));
          total_entries += n_attrs;
        }
      }
      if (!collector.Empty()) {
        parachute_collector.emplace(std::move(collector));
      }
    }
  }

  ASSIGN_OR_RETURN(
      PendingTlcsCommit, pending,
      WriteTlcsTempFile(
          ctx.txn_, tbl, existing_tlcs.get(), temp_path, next, chunks,
          parachute_collector.has_value() ? &*parachute_collector : nullptr));

  if (!incarnation->BeginDrop()) {
    return Status::kConflicts;
  }
  ScopeExit resume_guard([&] { incarnation->AbortDrop(); });

  if (!incarnation->WaitForQuiescence(ctx.txn_.ID(), non_blocking_quiescence) ||
      tbl.LayoutGeneration() != before_gen) {
    return Status::kConflicts;
  }
  RETURN_IF_FAIL(storage_->pm_->WaitForTableTailQuiescence(tbl.FirstPageId(),
                                                           ctx.txn_.ID()));
  if (tbl.LayoutGeneration() != before_gen) {
    return Status::kConflicts;
  }
  {
    std::scoped_lock catalog_lock(catalog_mu_);
    if (ctx.txn_.HasOtherCatalogDirtyTransactions()) {
      return Status::kConflicts;
    }
    if (SchemaEpoch() != before_schema_epoch) {
      TransactionContext fresh_ctx = BeginReadOnlyContext();
      StatusOr<Table> latest = GetTable(fresh_ctx, tbl.GetSchema().Name());
      if (!latest.HasValue() ||
          !TableCatalogMatches(latest.Value(), tbl, 0, 0, 0)) {
        return Status::kConflicts;
      }
    }
  }
  bool swept_committed_chains = false;
  for (page_id_t chain_pid : pending.old_pids) {
    if (ctx.txn_.HasPageVersionChains(chain_pid)) {
      if (!non_blocking_quiescence && !swept_committed_chains) {
        ctx.txn_.SweepCommittedVersionChains();
        swept_committed_chains = true;
      }
      if (ctx.txn_.HasPageVersionChains(chain_pid)) {
        return Status::kConflicts;
      }
    }
  }

  const bool had_existing_tlcs = (existing_tlcs != nullptr);
  const size_t target_count =
      std::max<size_t>(1, pending.block_row_counts.size());
  lsn_t compaction_lsn = pending.max_chain_lsn;
  std::vector<page_id_t> planned_stub_pids;
  std::vector<page_id_t> extra_stub_pids;
  if (target_count <= pending.old_pids.size()) {
    planned_stub_pids.assign(
        pending.old_pids.begin(),
        pending.old_pids.begin() + static_cast<ptrdiff_t>(target_count));
  } else {
    planned_stub_pids = pending.old_pids;
    extra_stub_pids = storage_->pm_->ReserveFreshPageIds(
        target_count - pending.old_pids.size());
    planned_stub_pids.insert(planned_stub_pids.end(), extra_stub_pids.begin(),
                             extra_stub_pids.end());
  }

  std::vector<TlcsAuxSectionInput> aux_sections;
  if (parachute_collector.has_value()) {
    if (auto payload = parachute_collector->Finish(); payload.has_value()) {
      aux_sections.push_back(
          {.tag = TlcsFile::kAuxTagParachute, .payload = std::move(*payload)});
    }
  }
  RETURN_IF_FAIL(FinalizeTlcsTempFile(pending, planned_stub_pids,
                                      before_gen + 1, aux_sections));

  std::optional<TransactionContext> compact_ctx;
  auto abort_compact_ctx = [&] {
    if (compact_ctx.has_value()) {
      if (!compact_ctx->txn_.IsFinished()) {
        if (const Status st = compact_ctx->Abort(); !st.ok()) {
          LOG(WARN) << "CompactTableImpl: failed to abort index rebuild txn: "
                    << st;
        }
      }
      compact_ctx.reset();
    }
  };
  ScopeExit compact_guard([&] { abort_compact_ctx(); });
  if (tbl.IndexCount() > 0) {
    ASSIGN_OR_RETURN(std::shared_ptr<TlcsFile>, temp_tlcs,
                     TlcsFile::Open(pending.temp_path, tbl.GetSchema()));
    compact_ctx.emplace(BeginContext());
    RETURN_IF_FAIL(RebuildIndexesFromTlcs(compact_ctx->txn_, tbl, *temp_tlcs));
  }

  enum class BackupAction : uint8_t { kRevert, kKeepBackup, kRemoveBackup };
  bool has_backup = false;
  bool published_new = false;
  BackupAction backup_action = BackupAction::kRevert;
  ScopeExit backup_guard([&] {
    std::error_code ec;
    const auto warn = [&](std::string_view op, const std::string& p) {
      if (ec) {
        LOG(WARN) << "BackupGuard: failed to " << op << " " << p << ": "
                  << ec.message();
      }
    };
    if (backup_action == BackupAction::kRemoveBackup && has_backup) {
      std::filesystem::remove(backup_path, ec);
      warn("remove backup", backup_path);
    } else if (backup_action == BackupAction::kRevert) {
      if (has_backup) {
        std::filesystem::rename(backup_path, final_path, ec);
        warn("restore backup", backup_path);
      } else if (published_new) {
        std::filesystem::remove(final_path, ec);
        warn("remove unpublished", final_path);
      }
    }
  });
  {
    ASSIGN_OR_RETURN(bool, final_exists,
                     PathExistsOrIoErr(final_path, "existing tlcs file"));
    if (final_exists) {
      RemoveSilent(backup_path);
      std::error_code ec;
      std::filesystem::create_hard_link(final_path, backup_path, ec);
      if (ec) {
        return Err(StatusCode::kIOError, "failed to create backup link " +
                                             backup_path + " for " +
                                             final_path + ": " + ec.message());
      }
      has_backup = true;
    }
  }
  if (Status rename_st = RenameFinalizedTlcsTemp(pending, final_path);
      !rename_st.ok()) {
    std::error_code tmp_ec;
    if (!has_backup && !std::filesystem::exists(pending.temp_path, tmp_ec) &&
        !tmp_ec) {
      published_new = true;
    }
    return rename_st;
  }
  published_new = true;

  ASSIGN_OR_RETURN(std::shared_ptr<TlcsFile>, opened,
                   TlcsFile::Open(final_path, tbl.GetSchema()));

  auto begin_stub_replacement =
      [&]() -> StatusOr<PageManager::ColumnarStubInstallGuard> {
    compaction_lsn = std::max(compaction_lsn, storage_->logger_->BufferedLSN());
    return storage_->pm_->BeginColumnarStubReplacement(
        tbl.FirstPageId(), pending.old_pids, pending.block_row_counts,
        compaction_lsn, extra_stub_pids);
  };
  auto commit_stubs_only = [&]() -> Status {
    abort_compact_ctx();
    ASSIGN_OR_RETURN(PageManager::ColumnarStubInstallGuard, stub_guard,
                     begin_stub_replacement());
    stub_guard.Commit();
    backup_action = BackupAction::kKeepBackup;
    return Status::kSuccess;
  };
  if (!compact_ctx.has_value() || !compact_ctx->txn_.HasLogRecord()) {
    RETURN_IF_FAIL(commit_stubs_only());
  } else {
    for (int retry = 0; retry <= 16; ++retry) {
      ASSIGN_OR_RETURN(PageManager::ColumnarStubInstallGuard, stub_guard,
                       begin_stub_replacement());
      Status commit_st = before_compact_index_commit_hook_for_test_
                             ? before_compact_index_commit_hook_for_test_()
                             : Status::kSuccess;
      if (commit_st.ok()) {
        commit_st = compact_ctx->txn_.PreCommit();
      }
      if (commit_st.ok()) {
        stub_guard.Commit();
        backup_action = BackupAction::kKeepBackup;
        compact_ctx.reset();
        break;
      }
      RETURN_IF_FAIL(stub_guard.Rollback());
      if (commit_st != Status::kConflicts || retry == 16 || opened == nullptr) {
        return commit_st;
      }
      std::this_thread::yield();
      abort_compact_ctx();
      compact_ctx.emplace(BeginContext());
      RETURN_IF_FAIL(RebuildIndexesFromTlcs(compact_ctx->txn_, tbl, *opened));
      if (!compact_ctx->txn_.HasLogRecord()) {
        RETURN_IF_FAIL(commit_stubs_only());
        break;
      }
    }
  }
  compact_guard.Dismiss();
  incarnation->BumpLayoutGeneration();
  if (storage_ != nullptr && storage_->pm_ != nullptr) {
    storage_->pm_->AdvanceTableLayoutEpoch(tbl.FirstPageId(),
                                           incarnation->LayoutGeneration());
  }
  incarnation->ResetPendingColumnarRows();
  tbl.SetBackingTLCSStore(nullptr);
  existing_tlcs.reset();
  tbl.SetBackingTLCSStore(opened);
  RecordTlcsProbed(tbl.FirstPageId(), incarnation);
  incarnation->AbortDrop();
  resume_guard.Dismiss();

  if (write_checkpoint || tbl.IndexCount() > 0 || had_existing_tlcs) {
    RETURN_IF_FAIL(storage_->cm_->WriteCheckpoint().GetStatus());
  }
  backup_action = BackupAction::kRemoveBackup;

  const bool has_inline_tlcs_stats =
      opened != nullptr && opened->HasSerializedColumnStats();
  // Publishing in a separate transaction advances the catalog past the
  // caller's snapshot. ANALYZE and bulk compaction own their refresh.
  if (!ctx.txn_.IsReadOnly() &&
      (stats == CompactStats::kRefresh ||
       (stats == CompactStats::kInline && has_inline_tlcs_stats))) {
    RETURN_IF_FAIL(RefreshStatistics(ctx, schema_name));
  } else {
    BumpSchemaEpoch();
  }
  return Status::kSuccess;
}

bool Database::TryAutoCompactTable(TransactionContext& ctx,
                                   std::string_view schema_name,
                                   CompactStats stats) {
  if (storage_ == nullptr || storage_->pm_ == nullptr ||
      !ctx.txn_.WriteSetEmpty() || ctx.txn_.HasLogRecord()) {
    return false;
  }
  ctx.txn_.SweepCommittedVersionChains();
  if (ctx.txn_.HasOtherCatalogDirtyTransactions() ||
      ctx.txn_.HasAnyPageVersionChains()) {
    return false;
  }
  auto tbl_or = GetTable(ctx, schema_name);
  if (!tbl_or.HasValue()) {
    return false;
  }
  const Table& tbl = tbl_or.Value();
  const page_id_t first_pid = tbl.FirstPageId();
  if (first_pid == 0 || !LSTableStore::SupportsSchema(tbl.GetSchema())) {
    return false;
  }
  if (const auto existing = tbl.GetBackingTlcsStore();
      existing != nullptr &&
      existing->LayoutGeneration() == tbl.LayoutGeneration() &&
      existing->FirstPageId() == first_pid) {
    return false;
  }
  {
    StatusOr<PageRef> first_page =
        storage_->pm_->GetPage(first_pid, /*shared=*/true);
    if (!first_page.HasValue() || first_page.Value().IsNull() ||
        first_page.Value()->Type() != PageType::kRowPage) {
      return false;
    }
    const RowPage& rp = first_page.Value()->body.row_page;
    if (rp.next_page_id_ == 0 && rp.RowMax() == 0) {
      return false;
    }
    if (rp.IsColumnarStub()) {
      const page_id_t last_pid = tbl.LastPageId();
      if (last_pid == 0 || last_pid == first_pid) {
        return false;
      }
      StatusOr<PageRef> last_page =
          storage_->pm_->GetPage(last_pid, /*shared=*/true);
      if (!last_page.HasValue() || last_page.Value().IsNull() ||
          last_page.Value()->Type() != PageType::kRowPage) {
        return false;
      }
      const RowPage& tail = last_page.Value()->body.row_page;
      if (tail.IsColumnarStub() || tail.RowMax() == 0) {
        return false;
      }
    }
  }
  // Persist the newly installed columnar stubs and retired page IDs before
  // any subsequent DML can reuse retired PIDs or log against stub layouts.
  const Status st =
      CompactTableImpl(ctx, schema_name, /*write_checkpoint=*/true, stats,
                       /*non_blocking_quiescence=*/true, {});
  if (st == Status::kSuccess) {
    return true;
  }
  if (st != Status::kConflicts && st != Status::kNotImplemented &&
      st != Status::kInvalidArgument && st != Status::kMemoryLimitExceeded) {
    LOG(WARN) << "Auto-TLCS skipped for " << schema_name << ": " << st;
  }
  return false;
}

bool Database::AutoCompactTableForAnalyze(TransactionContext& ctx,
                                          std::string_view schema_name) {
  const char* analyze_tlcs =
      ::tinylamb::platform::GetEnv("TINYLAMB_ANALYZE_AUTO_TLCS");
  const bool enabled =
      analyze_tlcs == nullptr || analyze_tlcs[0] == '\0' ||
      ::tinylamb::platform::EnvTruthy("TINYLAMB_ANALYZE_AUTO_TLCS");
  return enabled && AutoTlcsEnabled() &&
         TryAutoCompactTable(ctx, schema_name,
                             CompactStats::kCallerWillRefresh);
}

void Database::OnBulkInsertCommitted(std::string_view table_name) {
  if (!AutoTlcsEnabled() || storage_ == nullptr || storage_->pm_ == nullptr) {
    return;
  }
  if (auto_tlcs_in_progress_.exchange(true, std::memory_order_acq_rel)) {
    return;
  }
  ScopeExit guard(
      [&] { auto_tlcs_in_progress_.store(false, std::memory_order_release); });
  TransactionContext post_ctx = BeginContext();
  auto tbl_or = GetTable(post_ctx, table_name);
  if (!tbl_or.HasValue()) {
    (void)post_ctx.PreCommit();
    return;
  }
  const Table& tbl = tbl_or.Value();
  const auto existing_tlcs = tbl.GetBackingTlcsStore();
  const uint64_t existing_rows =
      existing_tlcs != nullptr ? existing_tlcs->TotalRows() : 0;
  // Geometric LSM-style growth (1.5x) avoids O(N^2) write amplification on
  // large multi-batch loads while still flushing the first RowGroup promptly
  // at kAutoColumnarRowGroupThreshold (16,384 rows).
  const uint64_t threshold = std::max<uint64_t>(
      TableIncarnation::kAutoColumnarRowGroupThreshold, existing_rows / 2);
  if (tbl.PendingColumnarRows() < threshold) {
    (void)post_ctx.PreCommit();
    return;
  }
  (void)TryAutoCompactTable(post_ctx, table_name);
  (void)post_ctx.PreCommit();
}

Status Database::CompactAllTablesToTlcs() {
  if (storage_ == nullptr || storage_->pm_ == nullptr) {
    return Status::kInvalidArgument;
  }
  std::vector<std::string> tables;
  {
    TransactionContext list_ctx = BeginContext();
    ASSIGN_OR_RETURN(std::vector<std::string>, listed, TryListTables(list_ctx));
    tables = std::move(listed);
    RETURN_IF_FAIL(list_ctx.PreCommit());
  }
  std::vector<std::string> compacted;
  for (const std::string& name : tables) {
    TransactionContext ctx = BeginContext();
    const Status st = CompactTableImpl(ctx, name, /*write_checkpoint=*/false,
                                       CompactStats::kCallerWillRefresh,
                                       /*non_blocking_quiescence=*/false, {});
    if (st == Status::kNotImplemented) {
      RETURN_IF_FAIL(ctx.PreCommit());
      continue;
    }
    RETURN_IF_FAIL(st);
    RETURN_IF_FAIL(ctx.PreCommit());
    compacted.push_back(name);
  }
  RETURN_IF_FAIL(storage_->cm_->WriteCheckpoint().GetStatus());
  for (const std::string& name : compacted) {
    TransactionContext sctx = BeginContext();
    RETURN_IF_FAIL(RefreshStatistics(sctx, name));
    RETURN_IF_FAIL(sctx.PreCommit());
  }
  return Status::kSuccess;
}

Status Database::TryDeleteAll() {
  if (storage_ == nullptr) {
    return Status::kSuccess;
  }
  EmulateCrash();
  const std::string database_name = storage_->DBName();
  const std::string log_name = storage_->LogName();
  const std::string master_record_name = storage_->MasterRecordName();
  storage_.reset();

  auto remove_path = [](const std::string& path) -> bool {
    std::error_code ec;
    std::filesystem::remove(path, ec);
    if (ec) {
      LOG(WARN) << "Database::TryDeleteAll: failed to remove " << path << ": "
                << ec.message();
      return false;
    }
    return true;
  };

  bool all_ok = true;
  for (std::string_view suffix :
       {"", ".tmp", ".ckpt", ".ckpt.tmp", ".cefb", ".cefb.tmp"}) {
    all_ok &= remove_path(database_name + std::string(suffix));
  }
  all_ok &= database_files::RemoveCompanionStorageFiles(database_name);
  const std::string base_name =
      database_name.ends_with(".db")
          ? database_name.substr(0, database_name.size() - 3)
          : database_name;
  if (database_name.ends_with(".db")) {
    all_ok &= database_files::RemoveCompanionStorageFiles(base_name);
  }
  for (const std::string& path :
       {log_name, log_name + ".meta", log_name + ".meta.tmp",
        master_record_name, master_record_name + ".tmp"}) {
    all_ok &= remove_path(path);
  }
  all_ok &= database_files::RemoveWalSegmentFiles(log_name);

  if (all_ok) {
    database_files::UnregisterCreated(base_name);
    return Status::kSuccess;
  }
  database_files::RegisterCreated(base_name);
  return Err(
      StatusCode::kIOError,
      "failed to remove one or more database files for " + database_name);
}

void Database::DeleteAll() { std::ignore = TryDeleteAll(); }

namespace {

constexpr std::string_view kCeFeedbackMagic = "TLCEFB01";
constexpr uint32_t kCeFeedbackFormatVersion = 2;
constexpr size_t kMaxCeFeedbackFileBytes = size_t{16} << 20;
constexpr size_t kMaxCeFeedbackTableNameBytes = 512;
constexpr size_t kMaxCeFeedbackTableMetas = 4096;

uint64_t CeFeedbackMapKey(uint64_t plan_signature, uint64_t layout_generation) {
  return plan_signature ^
         ((layout_generation + 0x9E3779B97F4A7C15ULL) * 0xBF58476D1CE4E5B9ULL);
}

}  // namespace

uint64_t Database::BumpSchemaEpoch() noexcept {
  const uint64_t next =
      schema_epoch_.fetch_add(1, std::memory_order_acq_rel) + 1;
  ClearSharedCeFeedback();
  return next;
}

Database::SharedCeFeedbackSnapshot Database::ExportSharedCeFeedback() const {
  SharedCeFeedbackSnapshot snap;
  snap.has_schema_epoch = true;
  snap.schema_epoch = SchemaEpoch();
  std::scoped_lock lock(shared_ce_feedback_mu_);
  snap.table_metas.reserve(shared_ce_table_metas_.size());
  for (const auto& [_, m] : shared_ce_table_metas_) {
    snap.table_metas.push_back(m);
  }
  snap.exact_entries.reserve(shared_ce_exact_lru_.size());
  for (const SharedCeFeedbackExactEntry& e : shared_ce_exact_lru_) {
    snap.exact_entries.push_back(e);
  }
  snap.template_entries.reserve(shared_ce_template_lru_.size());
  for (const SharedCeFeedbackTemplateEntry& e : shared_ce_template_lru_) {
    snap.template_entries.push_back(e);
  }
  return snap;
}

void Database::MergeSharedCeFeedback(const SharedCeFeedbackSnapshot& snap) {
  if (!snap.has_schema_epoch || snap.schema_epoch != SchemaEpoch()) {
    return;
  }
  if (snap.exact_entries.empty() && snap.template_entries.empty()) {
    return;
  }
  // Validate table metadata against live layout_epoch & freshness epochs
  // outside shared_ce_feedback_mu_ so shared_ce_feedback_mu_ stays a strict
  // leaf lock. Exact entries require matching layout_epoch; template entries
  // survive small DML across layout_epoch changes as long as (stats_epoch,
  // analyzed_at_ms, drift_epoch) still match.
  std::unordered_map<std::string, SharedCeFeedbackTableMeta> exact_valid_metas;
  std::unordered_map<std::string, SharedCeFeedbackTableMeta>
      template_valid_metas;
  std::unordered_set<std::string> exact_invalid_tables;
  std::unordered_set<std::string> template_invalid_tables;
  for (const SharedCeFeedbackTableMeta& m : snap.table_metas) {
    if (m.table.empty() || m.table.size() > kMaxCeFeedbackTableNameBytes) {
      continue;
    }
    const std::string lower = AsciiToLower(m.table);
    const uint64_t live_layout = TableLayoutEpoch(m.first_pid);
    const TableCeFreshnessSnapshot fresh = ReadTableCeFreshness(lower);
    if (fresh.stats_epoch != m.stats_epoch ||
        fresh.analyzed_at_ms != m.analyzed_at_ms ||
        fresh.drift_epoch != m.drift_epoch) {
      exact_invalid_tables.insert(lower);
      template_invalid_tables.insert(lower);
      continue;
    }
    SharedCeFeedbackTableMeta copy = m;
    copy.table = lower;
    template_valid_metas.insert_or_assign(lower, copy);
    if (live_layout == m.layout_epoch) {
      exact_valid_metas.insert_or_assign(lower, std::move(copy));
    } else {
      exact_invalid_tables.insert(lower);
    }
  }
  auto tables_valid =
      [](const std::vector<std::string>& tables,
         const std::unordered_map<std::string, SharedCeFeedbackTableMeta>&
             valid,
         const std::unordered_set<std::string>& invalid) -> bool {
    if (tables.empty() || tables.size() > kMaxSharedCeFeedbackTablesPerEntry) {
      return false;
    }
    for (const std::string& t : tables) {
      const std::string lower = AsciiToLower(t);
      if (invalid.contains(lower) || !valid.contains(lower)) {
        return false;
      }
    }
    return true;
  };
  if (snap.schema_epoch != SchemaEpoch()) {
    return;
  }
  std::scoped_lock lock(shared_ce_feedback_mu_);
  if (shared_ce_feedback_schema_epoch_ != snap.schema_epoch) {
    shared_ce_exact_lru_.clear();
    shared_ce_exact_index_.clear();
    shared_ce_template_lru_.clear();
    shared_ce_template_index_.clear();
    shared_ce_table_metas_.clear();
    shared_ce_dml_deltas_.clear();
    shared_ce_feedback_schema_epoch_ = snap.schema_epoch;
  }
  bool changed = false;
  for (auto it = snap.exact_entries.rbegin(); it != snap.exact_entries.rend();
       ++it) {
    if (!std::isfinite(it->observed_rows) || it->observed_rows < 0.0 ||
        !std::isfinite(it->estimated_rows) || it->estimated_rows < 0.0 ||
        it->sample_count == 0 ||
        !tables_valid(it->tables, exact_valid_metas, exact_invalid_tables)) {
      continue;
    }
    SharedCeFeedbackExactEntry entry = *it;
    for (std::string& t : entry.tables) {
      t = AsciiToLower(t);
    }
    const uint64_t mk =
        CeFeedbackMapKey(entry.plan_signature, entry.layout_generation);
    if (auto ex = shared_ce_exact_index_.find(mk);
        ex != shared_ce_exact_index_.end() &&
        ex->second->plan_signature == entry.plan_signature &&
        ex->second->layout_generation == entry.layout_generation) {
      const double next_obs =
          0.5 * ex->second->observed_rows + 0.5 * entry.observed_rows;
      const uint64_t next_cnt =
          std::max(ex->second->sample_count, entry.sample_count);
      if (next_obs != ex->second->observed_rows ||
          entry.estimated_rows != ex->second->estimated_rows ||
          next_cnt != ex->second->sample_count ||
          entry.tables != ex->second->tables) {
        ex->second->observed_rows = next_obs;
        ex->second->estimated_rows = entry.estimated_rows;
        ex->second->sample_count = next_cnt;
        ex->second->tables = std::move(entry.tables);
        changed = true;
      }
      shared_ce_exact_lru_.splice(shared_ce_exact_lru_.begin(),
                                  shared_ce_exact_lru_, ex->second);
    } else {
      if (ex != shared_ce_exact_index_.end()) {
        shared_ce_exact_lru_.erase(ex->second);
        shared_ce_exact_index_.erase(ex);
      } else if (shared_ce_exact_lru_.size() >= kMaxSharedCeFeedbackEntries) {
        const auto& back = shared_ce_exact_lru_.back();
        shared_ce_exact_index_.erase(
            CeFeedbackMapKey(back.plan_signature, back.layout_generation));
        shared_ce_exact_lru_.pop_back();
      }
      shared_ce_exact_lru_.push_front(std::move(entry));
      shared_ce_exact_index_[mk] = shared_ce_exact_lru_.begin();
      changed = true;
    }
    for (const std::string& t : shared_ce_exact_lru_.front().tables) {
      if (shared_ce_table_metas_.size() < kMaxCeFeedbackTableMetas ||
          shared_ce_table_metas_.contains(t)) {
        shared_ce_table_metas_.insert_or_assign(t, exact_valid_metas.at(t));
      }
    }
  }
  for (auto it = snap.template_entries.rbegin();
       it != snap.template_entries.rend(); ++it) {
    if (!std::isfinite(it->log_ratio_ema) || it->sample_count == 0 ||
        !tables_valid(it->tables, template_valid_metas,
                      template_invalid_tables)) {
      continue;
    }
    SharedCeFeedbackTemplateEntry entry = *it;
    for (std::string& t : entry.tables) {
      t = AsciiToLower(t);
    }
    const uint64_t mk =
        CeFeedbackMapKey(entry.plan_signature, entry.layout_generation);
    if (auto ex = shared_ce_template_index_.find(mk);
        ex != shared_ce_template_index_.end() &&
        ex->second->plan_signature == entry.plan_signature &&
        ex->second->layout_generation == entry.layout_generation) {
      const double next_ema =
          0.5 * ex->second->log_ratio_ema + 0.5 * entry.log_ratio_ema;
      const uint64_t next_cnt =
          std::max(ex->second->sample_count, entry.sample_count);
      if (next_ema != ex->second->log_ratio_ema ||
          next_cnt != ex->second->sample_count ||
          entry.tables != ex->second->tables) {
        ex->second->log_ratio_ema = next_ema;
        ex->second->sample_count = next_cnt;
        ex->second->tables = std::move(entry.tables);
        changed = true;
      }
      shared_ce_template_lru_.splice(shared_ce_template_lru_.begin(),
                                     shared_ce_template_lru_, ex->second);
    } else {
      if (ex != shared_ce_template_index_.end()) {
        shared_ce_template_lru_.erase(ex->second);
        shared_ce_template_index_.erase(ex);
      } else if (shared_ce_template_lru_.size() >=
                 kMaxSharedCeFeedbackEntries) {
        const auto& back = shared_ce_template_lru_.back();
        std::vector<std::string> evicted_tables;
        if (!shared_ce_dml_deltas_.empty()) {
          evicted_tables = back.tables;
        }
        shared_ce_template_index_.erase(
            CeFeedbackMapKey(back.plan_signature, back.layout_generation));
        shared_ce_template_lru_.pop_back();
        for (const std::string& t : evicted_tables) {
          if (!shared_ce_dml_deltas_.contains(t)) {
            continue;
          }
          const bool still_used = std::ranges::any_of(
              shared_ce_template_lru_, [&](const auto& tmpl) {
                return std::find(tmpl.tables.begin(), tmpl.tables.end(), t) !=
                       tmpl.tables.end();
              });
          if (!still_used) {
            shared_ce_dml_deltas_.erase(t);
          }
        }
      }
      shared_ce_template_lru_.push_front(std::move(entry));
      shared_ce_template_index_[mk] = shared_ce_template_lru_.begin();
      changed = true;
    }
    for (const std::string& t : shared_ce_template_lru_.front().tables) {
      const SharedCeFeedbackTableMeta& cand = template_valid_metas.at(t);
      auto mit = shared_ce_table_metas_.find(t);
      if (mit == shared_ce_table_metas_.end()) {
        if (shared_ce_table_metas_.size() < kMaxCeFeedbackTableMetas) {
          shared_ce_table_metas_.emplace(t, cand);
        }
      } else if (mit->second.first_pid != cand.first_pid ||
                 mit->second.stats_epoch != cand.stats_epoch ||
                 mit->second.analyzed_at_ms != cand.analyzed_at_ms ||
                 mit->second.drift_epoch != cand.drift_epoch ||
                 mit->second.layout_epoch < cand.layout_epoch) {
        mit->second = cand;
      }
    }
  }
  if (changed) {
    shared_ce_feedback_dirty_ = true;
    ++shared_ce_feedback_gen_;
  }
}

void Database::InvalidateSharedCeFeedbackTable(std::string_view canonical,
                                               bool exact_only) {
  if (canonical.empty()) {
    return;
  }
  const std::string lower = AsciiToLower(canonical);
  std::scoped_lock lock(shared_ce_feedback_mu_);
  bool removed = false;
  for (auto it = shared_ce_exact_lru_.begin();
       it != shared_ce_exact_lru_.end();) {
    if (std::find(it->tables.begin(), it->tables.end(), lower) !=
        it->tables.end()) {
      shared_ce_exact_index_.erase(
          CeFeedbackMapKey(it->plan_signature, it->layout_generation));
      it = shared_ce_exact_lru_.erase(it);
      removed = true;
    } else {
      ++it;
    }
  }
  bool keep_template_meta = false;
  if (!exact_only) {
    for (auto it = shared_ce_template_lru_.begin();
         it != shared_ce_template_lru_.end();) {
      if (std::find(it->tables.begin(), it->tables.end(), lower) !=
          it->tables.end()) {
        shared_ce_template_index_.erase(
            CeFeedbackMapKey(it->plan_signature, it->layout_generation));
        it = shared_ce_template_lru_.erase(it);
        removed = true;
      } else {
        ++it;
      }
    }
    shared_ce_dml_deltas_.erase(lower);
  } else {
    keep_template_meta =
        std::ranges::any_of(shared_ce_template_lru_, [&](const auto& tmpl) {
          return std::find(tmpl.tables.begin(), tmpl.tables.end(), lower) !=
                 tmpl.tables.end();
        });
    if (!keep_template_meta) {
      shared_ce_dml_deltas_.erase(lower);
    }
  }
  const bool meta_erased =
      !keep_template_meta && shared_ce_table_metas_.erase(lower) > 0;
  if (meta_erased || removed) {
    shared_ce_feedback_dirty_ = true;
    ++shared_ce_feedback_gen_;
  }
}

bool Database::RecordSharedCeFeedbackDml(std::string_view canonical,
                                         uint64_t mutated_rows,
                                         uint64_t baseline_rows, bool is_delete,
                                         bool force_evict_templates) {
  if (canonical.empty() || mutated_rows == 0) {
    return false;
  }
  const std::string lower = AsciiToLower(canonical);
  std::scoped_lock lock(shared_ce_feedback_mu_);
  bool removed = false;
  for (auto it = shared_ce_exact_lru_.begin();
       it != shared_ce_exact_lru_.end();) {
    if (std::find(it->tables.begin(), it->tables.end(), lower) !=
        it->tables.end()) {
      shared_ce_exact_index_.erase(
          CeFeedbackMapKey(it->plan_signature, it->layout_generation));
      it = shared_ce_exact_lru_.erase(it);
      removed = true;
    } else {
      ++it;
    }
  }
  const bool has_template =
      std::ranges::any_of(shared_ce_template_lru_, [&](const auto& tmpl) {
        return std::find(tmpl.tables.begin(), tmpl.tables.end(), lower) !=
               tmpl.tables.end();
      });
  bool template_evicted = false;
  bool keep_template_meta = has_template;
  auto erase_table_templates = [&]() {
    for (auto it = shared_ce_template_lru_.begin();
         it != shared_ce_template_lru_.end();) {
      if (std::find(it->tables.begin(), it->tables.end(), lower) !=
          it->tables.end()) {
        shared_ce_template_index_.erase(
            CeFeedbackMapKey(it->plan_signature, it->layout_generation));
        it = shared_ce_template_lru_.erase(it);
        template_evicted = true;
      } else {
        ++it;
      }
    }
    shared_ce_dml_deltas_.erase(lower);
    keep_template_meta = false;
  };
  if (!has_template) {
    shared_ce_dml_deltas_.erase(lower);
  } else if (force_evict_templates) {
    erase_table_templates();
  } else if (!shared_ce_dml_deltas_.contains(lower) &&
             shared_ce_dml_deltas_.size() >= kMaxCeFeedbackTableMetas) {
    template_evicted = !shared_ce_template_lru_.empty();
    shared_ce_template_lru_.clear();
    shared_ce_template_index_.clear();
    shared_ce_dml_deltas_.clear();
    keep_template_meta = false;
    for (auto mit = shared_ce_table_metas_.begin();
         mit != shared_ce_table_metas_.end();) {
      const bool used_by_exact =
          std::ranges::any_of(shared_ce_exact_lru_, [&](const auto& ex) {
            return std::find(ex.tables.begin(), ex.tables.end(), mit->first) !=
                   ex.tables.end();
          });
      mit = used_by_exact ? std::next(mit) : shared_ce_table_metas_.erase(mit);
    }
  } else {
    constexpr uint64_t kMax = std::numeric_limits<uint64_t>::max();
    SharedCeDmlDelta& delta = shared_ce_dml_deltas_[lower];
    delta.total =
        delta.total > kMax - mutated_rows ? kMax : delta.total + mutated_rows;
    if (is_delete) {
      delta.deleted = delta.deleted > kMax - mutated_rows
                          ? kMax
                          : delta.deleted + mutated_rows;
    }
    const uint64_t threshold = std::max<uint64_t>(
        kSharedCeDmlDriftMinRows, baseline_rows / kSharedCeDmlDriftDenominator);
    const bool wiped_all =
        is_delete && baseline_rows > 0 && delta.deleted >= baseline_rows;
    if (delta.total >= threshold || wiped_all) {
      erase_table_templates();
    }
  }
  const bool meta_erased =
      !keep_template_meta && shared_ce_table_metas_.erase(lower) > 0;
  if (removed || template_evicted || meta_erased) {
    shared_ce_feedback_dirty_ = true;
    ++shared_ce_feedback_gen_;
  }
  return template_evicted;
}

void Database::InvalidateSharedCeFeedbackTables(
    std::span<const std::string> tables) {
  for (const std::string& t : tables) {
    InvalidateSharedCeFeedbackTable(t);
  }
}

void Database::ClearSharedCeFeedback() {
  std::scoped_lock lock(shared_ce_feedback_mu_);
  const bool had_data = !shared_ce_exact_lru_.empty() ||
                        !shared_ce_template_lru_.empty() ||
                        !shared_ce_table_metas_.empty();
  shared_ce_exact_lru_.clear();
  shared_ce_exact_index_.clear();
  shared_ce_template_lru_.clear();
  shared_ce_template_index_.clear();
  shared_ce_table_metas_.clear();
  shared_ce_dml_deltas_.clear();
  shared_ce_feedback_schema_epoch_ = SchemaEpoch();
  if (had_data) {
    shared_ce_feedback_dirty_ = true;
    ++shared_ce_feedback_gen_;
  }
}

Status Database::PersistSharedCeFeedback() {
  if (storage_ == nullptr) {
    return Status::kSuccess;
  }
  const std::string path = CeFeedbackPathForDb(storage_->DBName());
  if (path.empty()) {
    return Status::kSuccess;
  }
  std::scoped_lock io_lock(shared_ce_feedback_io_mu_);
  uint64_t snap_gen = 0;
  std::vector<SharedCeFeedbackTableMeta> metas;
  std::vector<SharedCeFeedbackExactEntry> exact_entries;
  std::vector<SharedCeFeedbackTemplateEntry> template_entries;
  {
    std::scoped_lock lock(shared_ce_feedback_mu_);
    if (!shared_ce_feedback_dirty_) {
      return Status::kSuccess;
    }
    snap_gen = shared_ce_feedback_gen_;
    metas.reserve(shared_ce_table_metas_.size());
    for (const auto& [_, m] : shared_ce_table_metas_) {
      metas.push_back(m);
    }
    exact_entries.assign(shared_ce_exact_lru_.begin(),
                         shared_ce_exact_lru_.end());
    template_entries.assign(shared_ce_template_lru_.begin(),
                            shared_ce_template_lru_.end());
  }
  auto mark_persisted = [&]() {
    std::scoped_lock lock(shared_ce_feedback_mu_);
    if (shared_ce_feedback_gen_ == snap_gen) {
      shared_ce_feedback_dirty_ = false;
    }
  };
  if (exact_entries.empty() && template_entries.empty()) {
    std::error_code ec;
    std::filesystem::remove(path, ec);
    if (ec) {
      return Err(StatusCode::kIOError,
                 "failed to remove empty CE feedback sidecar: " + ec.message());
    }
    std::ignore = database_files::RemoveCeFeedbackTempFiles(path);
    mark_persisted();
    return Status::kSuccess;
  }
  std::string payload;
  payload.append(kCeFeedbackMagic.data(), kCeFeedbackMagic.size());
  Encoder enc(payload);
  enc << kCeFeedbackFormatVersion;
  enc << static_cast<uint32_t>(metas.size());
  for (const SharedCeFeedbackTableMeta& m : metas) {
    enc << m.table << m.first_pid << m.layout_epoch << m.analyzed_at_ms;
  }
  enc << static_cast<uint32_t>(exact_entries.size());
  for (const SharedCeFeedbackExactEntry& e : exact_entries) {
    enc << e.plan_signature << e.layout_generation << e.observed_rows
        << e.estimated_rows << e.sample_count
        << static_cast<uint32_t>(e.tables.size());
    for (const std::string& t : e.tables) {
      enc << t;
    }
  }
  enc << static_cast<uint32_t>(template_entries.size());
  for (const SharedCeFeedbackTemplateEntry& e : template_entries) {
    enc << e.plan_signature << e.layout_generation << e.log_ratio_ema
        << e.sample_count << static_cast<uint32_t>(e.tables.size());
    for (const std::string& t : e.tables) {
      enc << t;
    }
  }
  RETURN_IF_FAIL(enc.GetStatus());
  const uint32_t crc = Crc32C(payload.data(), payload.size());
  enc << crc;
  RETURN_IF_FAIL(enc.GetStatus());
  if (payload.size() > kMaxCeFeedbackFileBytes) {
    return Err(StatusCode::kTooBigData,
               "CE feedback snapshot exceeds max file size");
  }
  const uint64_t seq =
      ce_feedback_tmp_seq_.fetch_add(1, std::memory_order_relaxed);
#ifndef _WIN32
  const std::string tmp_path = path + ".tmp." +
                               std::to_string(static_cast<long>(::getpid())) +
                               "." + std::to_string(seq);
  const int fd = ::open(tmp_path.c_str(), O_WRONLY | O_CREAT | O_EXCL, 0644);
  if (fd < 0) {
    return Err(StatusCode::kIOError,
               "failed to open CE feedback temp file for write");
  }
  size_t off = 0;
  bool write_ok = true;
  while (off < payload.size()) {
    const ssize_t n = ::write(fd, payload.data() + off, payload.size() - off);
    if (n < 0) {
      if (errno == EINTR) {
        continue;
      }
      write_ok = false;
      break;
    }
    if (n == 0) {
      write_ok = false;
      break;
    }
    off += static_cast<size_t>(n);
  }
  if (write_ok && ::fsync(fd) != 0) {
    write_ok = false;
  }
  if (::close(fd) != 0) {
    write_ok = false;
  }
  if (!write_ok) {
    RemoveSilent(tmp_path);
    return Err(StatusCode::kIOError, "failed to write CE feedback temp file");
  }
  std::error_code ec;
  std::filesystem::rename(tmp_path, path, ec);
  if (ec) {
    RemoveSilent(tmp_path);
    return Err(StatusCode::kIOError, "failed to rename CE feedback sidecar");
  }
  const std::filesystem::path parent =
      std::filesystem::path(path).parent_path();
  const std::string dir_path = parent.empty() ? "." : parent.string();
  const int dir_fd = ::open(dir_path.c_str(), O_RDONLY | O_DIRECTORY);
  if (dir_fd >= 0) {
    const int dir_rc = ::fsync(dir_fd);
    const int dir_err = errno;
    ::close(dir_fd);
    if (dir_rc != 0 && dir_err != EINVAL && dir_err != ENOTSUP &&
        dir_err != EROFS) {
      return Err(StatusCode::kIOError,
                 "failed to fsync CE feedback parent directory");
    }
  }
#else
  const std::string tmp_path = path + ".tmp." + std::to_string(seq);
  std::FILE* fp = std::fopen(tmp_path.c_str(), "wb");
  if (fp == nullptr) {
    return Err(StatusCode::kIOError,
               "failed to open CE feedback temp file for write");
  }
  const size_t written = std::fwrite(payload.data(), 1, payload.size(), fp);
  const int flush_rc = std::fflush(fp);
  const int close_rc = std::fclose(fp);
  if (written != payload.size() || flush_rc != 0 || close_rc != 0) {
    RemoveSilent(tmp_path);
    return Err(StatusCode::kIOError, "failed to write CE feedback temp file");
  }
  std::error_code ec;
  std::filesystem::rename(tmp_path, path, ec);
  if (ec) {
    RemoveSilent(tmp_path);
    return Err(StatusCode::kIOError, "failed to rename CE feedback sidecar");
  }
#endif
  mark_persisted();
  return Status::kSuccess;
}

Status Database::LoadSharedCeFeedback() {
  if (storage_ == nullptr) {
    return Status::kSuccess;
  }
  const std::string path = CeFeedbackPathForDb(storage_->DBName());
  if (path.empty()) {
    return Status::kSuccess;
  }
  std::error_code ec;
  if (!std::filesystem::exists(path, ec)) {
    return ec ? Err(StatusCode::kIOError,
                    "failed to stat CE feedback sidecar: " + ec.message())
              : Status::kSuccess;
  }
  const uintmax_t fsize = std::filesystem::file_size(path, ec);
  if (ec || fsize < kCeFeedbackMagic.size() + 8 ||
      fsize > kMaxCeFeedbackFileBytes) {
    return Err(StatusCode::kCorrupt,
               "CE feedback sidecar has invalid file size");
  }
  std::string bytes(static_cast<size_t>(fsize), '\0');
  std::FILE* fp = std::fopen(path.c_str(), "rb");
  if (fp == nullptr) {
    return Err(StatusCode::kIOError, "failed to open CE feedback sidecar");
  }
  const size_t nread = std::fread(bytes.data(), 1, bytes.size(), fp);
  std::fclose(fp);
  if (nread != bytes.size()) {
    return Err(StatusCode::kCorrupt, "CE feedback sidecar read truncated");
  }
  const std::string_view body(bytes.data(), bytes.size() - 4);
  if (body.size() < kCeFeedbackMagic.size() + 4 ||
      body.substr(0, kCeFeedbackMagic.size()) != kCeFeedbackMagic) {
    return Err(StatusCode::kCorrupt, "CE feedback sidecar magic mismatch");
  }
  detail::StringViewBuffer crc_buf(
      std::string_view(bytes.data() + body.size(), 4));
  std::istream crc_is(&crc_buf);
  Decoder crc_dec(crc_is);
  uint32_t stored_crc = 0;
  crc_dec >> stored_crc;
  if (crc_dec.Failed() || stored_crc != Crc32C(body.data(), body.size())) {
    return Err(StatusCode::kCorrupt, "CE feedback sidecar CRC32C mismatch");
  }
  detail::StringViewBuffer body_buf(body.substr(kCeFeedbackMagic.size()));
  std::istream is(&body_buf);
  Decoder dec(is);
  uint32_t version = 0;
  dec >> version;
  if (dec.Failed() || version != kCeFeedbackFormatVersion) {
    return Err(StatusCode::kCorrupt, "CE feedback sidecar version mismatch");
  }
  uint32_t meta_count = 0;
  dec >> meta_count;
  if (dec.Failed() || meta_count > kMaxCeFeedbackTableMetas) {
    return Err(StatusCode::kCorrupt, "CE feedback sidecar invalid meta count");
  }
  std::vector<SharedCeFeedbackTableMeta> persisted_metas;
  persisted_metas.reserve(meta_count);
  for (uint32_t i = 0; i < meta_count; ++i) {
    SharedCeFeedbackTableMeta m;
    dec >> m.table >> m.first_pid >> m.layout_epoch >> m.analyzed_at_ms;
    if (dec.Failed() || m.table.empty() ||
        m.table.size() > kMaxCeFeedbackTableNameBytes) {
      return Err(StatusCode::kCorrupt,
                 "CE feedback sidecar corrupt table metadata");
    }
    m.table = AsciiToLower(m.table);
    persisted_metas.push_back(std::move(m));
  }
  auto read_tables = [&](std::vector<std::string>* out) -> bool {
    uint32_t tcount = 0;
    dec >> tcount;
    if (dec.Failed() || tcount > kMaxSharedCeFeedbackTablesPerEntry) {
      return false;
    }
    out->reserve(tcount);
    for (uint32_t j = 0; j < tcount; ++j) {
      std::string t;
      dec >> t;
      if (dec.Failed() || t.empty() ||
          t.size() > kMaxCeFeedbackTableNameBytes) {
        return false;
      }
      out->push_back(AsciiToLower(t));
    }
    return true;
  };
  uint32_t exact_count = 0;
  dec >> exact_count;
  if (dec.Failed() || exact_count > kMaxSharedCeFeedbackEntries) {
    return Err(StatusCode::kCorrupt, "CE feedback sidecar invalid exact count");
  }
  std::vector<SharedCeFeedbackExactEntry> exact_entries;
  exact_entries.reserve(exact_count);
  for (uint32_t i = 0; i < exact_count; ++i) {
    SharedCeFeedbackExactEntry e;
    dec >> e.plan_signature >> e.layout_generation >> e.observed_rows >>
        e.estimated_rows >> e.sample_count;
    if (dec.Failed() || !std::isfinite(e.observed_rows) ||
        e.observed_rows < 0.0 || !std::isfinite(e.estimated_rows) ||
        e.estimated_rows < 0.0 || e.sample_count == 0 ||
        !read_tables(&e.tables)) {
      return Err(StatusCode::kCorrupt,
                 "CE feedback sidecar corrupt exact entry");
    }
    exact_entries.push_back(std::move(e));
  }
  uint32_t tmpl_count = 0;
  dec >> tmpl_count;
  if (dec.Failed() || tmpl_count > kMaxSharedCeFeedbackEntries) {
    return Err(StatusCode::kCorrupt,
               "CE feedback sidecar invalid template count");
  }
  std::vector<SharedCeFeedbackTemplateEntry> template_entries;
  template_entries.reserve(tmpl_count);
  for (uint32_t i = 0; i < tmpl_count; ++i) {
    SharedCeFeedbackTemplateEntry e;
    dec >> e.plan_signature >> e.layout_generation >> e.log_ratio_ema >>
        e.sample_count;
    if (dec.Failed() || !std::isfinite(e.log_ratio_ema) ||
        e.sample_count == 0 || !read_tables(&e.tables)) {
      return Err(StatusCode::kCorrupt,
                 "CE feedback sidecar corrupt template entry");
    }
    template_entries.push_back(std::move(e));
  }
  if (!dec.AtEnd()) {
    return Err(StatusCode::kCorrupt,
               "CE feedback sidecar has trailing garbage");
  }

  // Validate persisted tables against current catalog and freshness state; drop
  // stale entries cleanly without failing DB open. Exact entries require a
  // matching layout_epoch; template entries survive below the DML drift
  // threshold (and not all-deleted) and re-seed shared_ce_dml_deltas_.
  std::unordered_map<std::string, SharedCeFeedbackTableMeta> exact_valid_metas;
  std::unordered_map<std::string, SharedCeFeedbackTableMeta>
      template_valid_metas;
  std::unordered_set<std::string> exact_invalid_tables;
  std::unordered_set<std::string> template_invalid_tables;
  std::unordered_map<std::string, SharedCeDmlDelta> seeded_deltas;
  {
    TransactionContext ro = BeginReadOnlyContext();
    for (SharedCeFeedbackTableMeta& m : persisted_metas) {
      auto cat_or = ReadTableCatalogEntry(ro, m.table);
      if (!cat_or.HasValue()) {
        exact_invalid_tables.insert(m.table);
        template_invalid_tables.insert(m.table);
        continue;
      }
      Table tbl;
      if (!Deserialize(cat_or.Value(), &tbl) ||
          tbl.FirstPageId() != m.first_pid) {
        exact_invalid_tables.insert(m.table);
        template_invalid_tables.insert(m.table);
        continue;
      }
      const uint64_t live_layout = TableLayoutEpoch(m.first_pid);
      const TableCeFreshnessSnapshot fresh = ReadTableCeFreshness(m.table);
      if (fresh.analyzed_at_ms != m.analyzed_at_ms) {
        exact_invalid_tables.insert(m.table);
        template_invalid_tables.insert(m.table);
        continue;
      }
      m.stats_epoch = fresh.stats_epoch;
      m.drift_epoch = fresh.drift_epoch;
      const uint64_t ce_threshold = std::max<uint64_t>(
          kSharedCeDmlDriftMinRows,
          fresh.analyzed_rows / kSharedCeDmlDriftDenominator);
      const bool wiped_all =
          fresh.analyzed_rows > 0 &&
          fresh.committed_deleted_mutations >= fresh.analyzed_rows;
      if (fresh.committed_mutations < ce_threshold && !wiped_all) {
        template_valid_metas.insert_or_assign(m.table, m);
        if (fresh.committed_mutations > 0) {
          seeded_deltas.insert_or_assign(
              m.table,
              SharedCeDmlDelta{.total = fresh.committed_mutations,
                               .deleted = fresh.committed_deleted_mutations});
        }
      } else {
        template_invalid_tables.insert(m.table);
      }
      if (live_layout == m.layout_epoch) {
        exact_valid_metas.insert_or_assign(m.table, std::move(m));
      } else {
        exact_invalid_tables.insert(m.table);
      }
    }
  }
  auto tables_live =
      [](const std::vector<std::string>& tables,
         const std::unordered_map<std::string, SharedCeFeedbackTableMeta>&
             valid,
         const std::unordered_set<std::string>& invalid) {
        return !tables.empty() &&
               std::ranges::all_of(tables, [&](const std::string& t) {
                 return !invalid.contains(t) && valid.contains(t);
               });
      };
  std::scoped_lock lock(shared_ce_feedback_mu_);
  shared_ce_exact_lru_.clear();
  shared_ce_exact_index_.clear();
  shared_ce_template_lru_.clear();
  shared_ce_template_index_.clear();
  shared_ce_table_metas_.clear();
  shared_ce_dml_deltas_.clear();
  shared_ce_feedback_schema_epoch_ = SchemaEpoch();
  shared_ce_feedback_dirty_ = false;
  ++shared_ce_feedback_gen_;
  for (SharedCeFeedbackExactEntry& e : exact_entries) {
    if (!tables_live(e.tables, exact_valid_metas, exact_invalid_tables)) {
      continue;
    }
    const uint64_t mk = CeFeedbackMapKey(e.plan_signature, e.layout_generation);
    if (shared_ce_exact_index_.contains(mk) ||
        shared_ce_exact_lru_.size() >= kMaxSharedCeFeedbackEntries) {
      continue;
    }
    for (const std::string& t : e.tables) {
      shared_ce_table_metas_.insert_or_assign(t, exact_valid_metas.at(t));
    }
    shared_ce_exact_lru_.push_back(std::move(e));
    shared_ce_exact_index_[mk] = std::prev(shared_ce_exact_lru_.end());
  }
  for (SharedCeFeedbackTemplateEntry& e : template_entries) {
    if (!tables_live(e.tables, template_valid_metas, template_invalid_tables)) {
      continue;
    }
    const uint64_t mk = CeFeedbackMapKey(e.plan_signature, e.layout_generation);
    if (shared_ce_template_index_.contains(mk) ||
        shared_ce_template_lru_.size() >= kMaxSharedCeFeedbackEntries) {
      continue;
    }
    for (const std::string& t : e.tables) {
      shared_ce_table_metas_.try_emplace(t, template_valid_metas.at(t));
      if (auto dit = seeded_deltas.find(t);
          dit != seeded_deltas.end() &&
          (shared_ce_dml_deltas_.size() < kMaxCeFeedbackTableMetas ||
           shared_ce_dml_deltas_.contains(t))) {
        shared_ce_dml_deltas_.insert_or_assign(t, dit->second);
      }
    }
    shared_ce_template_lru_.push_back(std::move(e));
    shared_ce_template_index_[mk] = std::prev(shared_ce_template_lru_.end());
  }
  return Status::kSuccess;
}

}  // namespace tinylamb
