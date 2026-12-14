/**
 * Copyright 2023 KUMAZAKI Hiroki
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

#include "database.hpp"

#include <algorithm>
#include <array>
#include <cctype>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <filesystem>
#include <functional>
#include <limits>
#include <list>
#include <map>
#include <memory>
#include <mutex>
#include <ostream>
#include <queue>
#include <ranges>
#include <shared_mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>
#ifndef _WIN32
#include <sys/stat.h>
#endif

#include "common/platform/process.hpp"

#ifdef __GLIBC__
#include <malloc.h>
#endif

#include "common/constants.hpp"
#include "common/decoder.hpp"
#include "common/encoder.hpp"
#include "common/parallel_work.hpp"
#include "common/serdes.hpp"
#include "common/spill/spill_store.hpp"
#include "common/status_or.hpp"
#include "database/database_files.hpp"
#include "database/page_storage.hpp"
#include "index/lsm_index.hpp"
#include "page/page.hpp"
#include "page/page_manager.hpp"
#include "page/page_ref.hpp"
#include "page/page_type.hpp"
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

bool AutoTlcsEnabled() noexcept {
  const char* env = ::tinylamb::platform::GetEnv("TINYLAMB_AUTO_TLCS");
  if (env == nullptr || *env == '\0') {
    return true;
  }
  return ::tinylamb::platform::EnvTruthy("TINYLAMB_AUTO_TLCS");
}

#ifdef __GLIBC__
// Engine heap tuning.  Join/sort/aggregation row stores repeatedly grow and
// free multi-hundred-MB blocks; with the default glibc thresholds every such
// cycle bounced through mmap/munmap (or heap trims via mprotect), costing
// kernel time and fresh page faults on each regrow.  Raising both thresholds
// keeps those blocks in the brk heap where freed space is recycled in place.
// Mirrors the tuning PostgreSQL applies for the same reason.  Sanitizer and
// non-glibc builds replace malloc entirely and ignore mallopt.
struct MallocTuning {
  MallocTuning() {
    mallopt(M_MMAP_THRESHOLD, 512 << 20);  // NOLINT(concurrency-mt-unsafe)
    mallopt(M_TRIM_THRESHOLD, 512 << 20);  // NOLINT(concurrency-mt-unsafe)
  }
};
// Intentional static-initializer side effect: applies the heap tuning
// thresholds once at process start, before any big block churns.
const MallocTuning g_malloc_tuning;  // NOLINT(cert-err58-cpp)
#endif

// GoogleSQL identifiers are case-insensitive; table-name comparison folds
// ASCII case the same way GetTable()'s catalog fallback does.
bool EqualsIgnoreCase(std::string_view left, std::string_view right) {
  return left.size() == right.size() &&
         std::equal(left.begin(), left.end(), right.begin(),
                    [](char a, char b) {
                      return std::tolower(static_cast<unsigned char>(a)) ==
                             std::tolower(static_cast<unsigned char>(b));
                    });
}

template <typename Cache>
void EraseCaseVariants(Cache& cache, std::string_view name) {
  std::erase_if(cache, [&](const auto& entry) {
    return EqualsIgnoreCase(entry.first, name);
  });
}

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

std::vector<ViewSqlTok> TokenizeViewSql(std::string_view sql) {
  const auto is_word_start = [](unsigned char c) {
    return std::isalpha(c) != 0 || c == '_';
  };
  const auto is_word_char = [](unsigned char c) {
    return std::isalnum(c) != 0 || c == '_';
  };
  std::vector<ViewSqlTok> toks;
  size_t i = 0;
  const auto scan_triple_quoted = [&](char q, bool is_raw) {
    i += 3;
    while (i < sql.size()) {
      if (!is_raw && sql[i] == '\\' && i + 1 < sql.size()) {
        i += 2;
        continue;
      }
      if (sql[i] == q) {
        size_t run = 0;
        while (i + run < sql.size() && sql[i + run] == q) {
          ++run;
        }
        if (run >= 3) {
          i += (run <= 5) ? run : 3;
          break;
        }
        i += run;
        continue;
      }
      ++i;
    }
    toks.push_back(ViewSqlTok{.kind = ViewSqlTokKind::kLiteral, .text = {}});
  };
  const auto scan_quoted_string = [&](char q, bool is_raw) {
    ++i;
    while (i < sql.size()) {
      if (!is_raw && sql[i] == '\\' && i + 1 < sql.size()) {
        i += 2;
        continue;
      }
      if (sql[i++] == q) {
        if (!is_raw && i < sql.size() && sql[i] == q) {
          ++i;
        } else {
          break;
        }
      }
    }
    toks.push_back(ViewSqlTok{.kind = ViewSqlTokKind::kLiteral, .text = {}});
  };
  while (i < sql.size()) {
    const char c = sql[i];
    if (std::isspace(static_cast<unsigned char>(c)) != 0) {
      ++i;
      continue;
    }
    if (c == 'r' || c == 'R' || c == 'b' || c == 'B') {
      size_t p = i;
      bool has_r = false;
      bool has_b = false;
      while (p < sql.size() && p - i < 2) {
        const char ch = sql[p];
        if ((ch == 'r' || ch == 'R') && !has_r) {
          has_r = true;
          ++p;
        } else if ((ch == 'b' || ch == 'B') && !has_b) {
          has_b = true;
          ++p;
        } else {
          break;
        }
      }
      if (p < sql.size() && (sql[p] == '\'' || sql[p] == '"')) {
        const char q = sql[p];
        i = p;
        if (i + 2 < sql.size() && sql[i + 1] == q && sql[i + 2] == q) {
          scan_triple_quoted(q, has_r);
        } else {
          scan_quoted_string(q, has_r);
        }
        continue;
      }
    }
    if (c == '\'') {
      if (i + 2 < sql.size() && sql[i + 1] == '\'' && sql[i + 2] == '\'') {
        scan_triple_quoted('\'', /*is_raw=*/false);
      } else {
        scan_quoted_string('\'', /*is_raw=*/false);
      }
      continue;
    }
    if (c == '"' && i + 2 < sql.size() && sql[i + 1] == '"' &&
        sql[i + 2] == '"') {
      scan_triple_quoted('"', /*is_raw=*/false);
      continue;
    }
    if (c == '"' || c == '`') {
      const char q = c;
      ++i;
      std::string ident;
      while (i < sql.size()) {
        if (sql[i] == q) {
          ++i;
          if (i < sql.size() && sql[i] == q) {
            ident.push_back(q);
            ++i;
          } else {
            break;
          }
        } else {
          ident.push_back(sql[i++]);
        }
      }
      toks.push_back(ViewSqlTok{.kind = ViewSqlTokKind::kQuotedIdent,
                                .text = std::move(ident)});
      continue;
    }
    if ((c == '-' && i + 1 < sql.size() && sql[i + 1] == '-') || c == '#') {
      i += (c == '#') ? 1 : 2;
      while (i < sql.size() && sql[i] != '\n') {
        ++i;
      }
      continue;
    }
    if (c == '/' && i + 1 < sql.size() && sql[i + 1] == '*') {
      i += 2;
      size_t depth = 1;
      while (i < sql.size() && depth > 0) {
        if (i + 1 < sql.size() && sql[i] == '/' && sql[i + 1] == '*') {
          ++depth;
          i += 2;
        } else if (i + 1 < sql.size() && sql[i] == '*' && sql[i + 1] == '/') {
          --depth;
          i += 2;
        } else {
          ++i;
        }
      }
      continue;
    }
    if (std::isdigit(static_cast<unsigned char>(c)) != 0) {
      if (c == '0' && i + 1 < sql.size() &&
          (sql[i + 1] == 'x' || sql[i + 1] == 'X')) {
        i += 2;
        while (i < sql.size() &&
               std::isxdigit(static_cast<unsigned char>(sql[i])) != 0) {
          ++i;
        }
      } else {
        while (i < sql.size() &&
               std::isdigit(static_cast<unsigned char>(sql[i])) != 0) {
          ++i;
        }
        if (i < sql.size() && sql[i] == '.' && i + 1 < sql.size() &&
            std::isdigit(static_cast<unsigned char>(sql[i + 1])) != 0) {
          ++i;
          while (i < sql.size() &&
                 std::isdigit(static_cast<unsigned char>(sql[i])) != 0) {
            ++i;
          }
        }
        if (i < sql.size() && (sql[i] == 'e' || sql[i] == 'E')) {
          size_t exp = i + 1;
          if (exp < sql.size() && (sql[exp] == '+' || sql[exp] == '-')) {
            ++exp;
          }
          if (exp < sql.size() &&
              std::isdigit(static_cast<unsigned char>(sql[exp])) != 0) {
            i = exp;
            while (i < sql.size() &&
                   std::isdigit(static_cast<unsigned char>(sql[i])) != 0) {
              ++i;
            }
          }
        }
      }
      toks.push_back(ViewSqlTok{.kind = ViewSqlTokKind::kLiteral, .text = {}});
      continue;
    }
    if (is_word_start(static_cast<unsigned char>(c))) {
      const size_t start = i;
      while (i < sql.size() &&
             is_word_char(static_cast<unsigned char>(sql[i]))) {
        ++i;
      }
      toks.push_back(
          ViewSqlTok{.kind = ViewSqlTokKind::kWord,
                     .text = std::string(sql.substr(start, i - start))});
      continue;
    }
    if (c == ',' || c == '.' || c == '(' || c == ')' || c == ';' || c == '[' ||
        c == ']') {
      toks.push_back(ViewSqlTok{.kind = ViewSqlTokKind::kPunct,
                                .text = std::string(1, c)});
      ++i;
      continue;
    }
    toks.push_back(
        ViewSqlTok{.kind = ViewSqlTokKind::kOp, .text = std::string(1, c)});
    ++i;
  }
  return toks;
}

bool IsFromClauseTerminator(std::string_view word) {
  static constexpr auto kTerms = std::to_array<std::string_view>({
      "WHERE",
      "GROUP",
      "HAVING",
      "ORDER",
      "LIMIT",
      "OFFSET",
      "UNION",
      "INTERSECT",
      "EXCEPT",
      "WINDOW",
      "QUALIFY",
      "SELECT",
      "VALUES",
      "SET",
      "ON",
      "USING",
  });
  return std::ranges::any_of(kTerms, [word](std::string_view kw) {
    return EqualsIgnoreCase(word, kw);
  });
}

bool IsTableAliasStopWord(std::string_view word) {
  if (IsFromClauseTerminator(word)) {
    return true;
  }
  static constexpr auto kJoinWords = std::to_array<std::string_view>({
      "JOIN",
      "INNER",
      "LEFT",
      "RIGHT",
      "FULL",
      "OUTER",
      "CROSS",
      "NATURAL",
  });
  return std::ranges::any_of(kJoinWords, [word](std::string_view kw) {
    return EqualsIgnoreCase(word, kw);
  });
}

bool IsSelectListTerminator(std::string_view word);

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
  bool expect_cte_name{false};
  bool waiting_cte_as{false};
  bool waiting_cte_body{false};
  bool after_cte_body{false};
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
  std::vector<ViewQueryBlock> local_blocks(1);
  std::vector<size_t> local_token_block(toks.size(), 0);
  auto& blocks = blocks_out != nullptr ? *blocks_out : local_blocks;
  auto& token_block =
      token_block_out != nullptr ? *token_block_out : local_token_block;
  blocks.assign(1, ViewQueryBlock{});
  token_block.assign(toks.size(), 0);

  bool matched = false;
  std::vector<ViewParenFrame> frames(1);
  size_t depth = 0;
  bool expect_table = false;
  bool saw_lateral = false;

  const auto finalize_block = [&](ViewParenFrame& frame) {
    if (frame.block_id != 0 && blocks[frame.block_id].has_target &&
        blocks[frame.block_id].has_wildcard) {
      frame.forwards_wildcard = true;
    }
  };

  const auto find_cte = [&](size_t max_depth,
                            std::string_view name) -> const ViewCteEntry* {
    for (size_t d = max_depth + 1; d-- > 0;) {
      for (const ViewCteEntry& entry : frames[d].ctes) {
        if (EqualsIgnoreCase(entry.name, name)) {
          return &entry;
        }
      }
    }
    return nullptr;
  };

  const auto collect_alias = [&](size_t after_idx, bool record_alias,
                                 size_t target_block) {
    if (after_idx + 2 < toks.size() &&
        toks[after_idx + 1].kind == ViewSqlTokKind::kWord &&
        EqualsIgnoreCase(toks[after_idx + 1].text, "AS") &&
        IsIdentTok(toks[after_idx + 2])) {
      if (record_alias && target_block != 0) {
        blocks[target_block].target_aliases.push_back(toks[after_idx + 2].text);
      }
      (*is_table_pos)[after_idx + 2] = true;
    } else if (after_idx + 1 < toks.size() &&
               (toks[after_idx + 1].kind == ViewSqlTokKind::kQuotedIdent ||
                (toks[after_idx + 1].kind == ViewSqlTokKind::kWord &&
                 !IsTableAliasStopWord(toks[after_idx + 1].text)))) {
      if (record_alias && target_block != 0) {
        blocks[target_block].target_aliases.push_back(toks[after_idx + 1].text);
      }
      (*is_table_pos)[after_idx + 1] = true;
    }
  };

  for (size_t i = 0; i < toks.size(); ++i) {
    const ViewSqlTok& tok = toks[i];
    token_block[i] = frames[depth].block_id;
    if (tok.kind == ViewSqlTokKind::kPunct) {
      if (tok.text == "(") {
        ViewParenFrame& parent = frames[depth];
        ViewParenFrame child;
        child.block_id = parent.block_id;
        child.parent_block_id = parent.block_id;
        if (parent.waiting_cte_body) {
          parent.waiting_cte_body = false;
          child.is_cte_body = true;
          if (parent.with_recursive && !parent.pending_cte_name.empty()) {
            parent.ctes.push_back(ViewCteEntry{.name = parent.pending_cte_name,
                                               .references_table = false,
                                               .forwards_wildcard = false});
          }
        } else if (parent.waiting_cte_as) {
          child.is_cte_col_list = true;
        } else if (expect_table) {
          child.is_from_subquery = true;
          child.is_lateral = saw_lateral;
        }
        expect_table = false;
        saw_lateral = false;
        frames.push_back(std::move(child));
        ++depth;
      } else if (tok.text == ")") {
        expect_table = false;
        saw_lateral = false;
        if (depth > 0) {
          ViewParenFrame closed = std::move(frames.back());
          frames.pop_back();
          --depth;
          finalize_block(closed);
          ViewParenFrame& parent = frames[depth];
          if (closed.is_cte_body) {
            if (!parent.pending_cte_name.empty()) {
              if (parent.with_recursive && !parent.ctes.empty() &&
                  EqualsIgnoreCase(parent.ctes.back().name,
                                   parent.pending_cte_name)) {
                parent.ctes.back().references_table = closed.matched_table;
                parent.ctes.back().forwards_wildcard = closed.forwards_wildcard;
              } else {
                parent.ctes.push_back(ViewCteEntry{
                    .name = parent.pending_cte_name,
                    .references_table = closed.matched_table,
                    .forwards_wildcard = closed.forwards_wildcard});
              }
              parent.pending_cte_name.clear();
            }
            parent.after_cte_body = true;
          } else if (!closed.is_cte_col_list) {
            if (closed.matched_table) {
              parent.matched_table = true;
            }
            if (closed.is_from_subquery) {
              if (closed.forwards_wildcard && parent.block_id != 0) {
                blocks[parent.block_id].has_target = true;
              }
              collect_alias(i, closed.forwards_wildcard, parent.block_id);
            }
          }
        }
      } else if (tok.text == ",") {
        if (frames[depth].after_cte_body) {
          frames[depth].after_cte_body = false;
          frames[depth].expect_cte_name = true;
        } else if (frames[depth].in_from) {
          expect_table = true;
          saw_lateral = false;
        }
      } else if (tok.text == ";") {
        finalize_block(frames[depth]);
        frames[depth] = ViewParenFrame{};
        expect_table = false;
        saw_lateral = false;
      }
      continue;
    }
    if (tok.kind == ViewSqlTokKind::kLiteral ||
        tok.kind == ViewSqlTokKind::kOp) {
      if (tok.kind == ViewSqlTokKind::kOp && tok.text == "*" &&
          frames[depth].in_select_list && frames[depth].block_id != 0) {
        const bool is_wildcard =
            i > 0 && ((toks[i - 1].kind == ViewSqlTokKind::kPunct &&
                       (toks[i - 1].text == "," || toks[i - 1].text == ".")) ||
                      (toks[i - 1].kind == ViewSqlTokKind::kWord &&
                       (EqualsIgnoreCase(toks[i - 1].text, "SELECT") ||
                        EqualsIgnoreCase(toks[i - 1].text, "DISTINCT") ||
                        EqualsIgnoreCase(toks[i - 1].text, "ALL"))));
        if (is_wildcard) {
          blocks[frames[depth].block_id].has_wildcard = true;
        }
      }
      expect_table = false;
      saw_lateral = false;
      continue;
    }

    ViewParenFrame& cur = frames[depth];
    if (cur.is_cte_col_list) {
      (*is_table_pos)[i] = true;
      continue;
    }
    if (cur.after_cte_body) {
      cur.after_cte_body = false;
      cur.with_recursive = false;
    }
    if (cur.expect_cte_name) {
      if (tok.kind == ViewSqlTokKind::kWord &&
          EqualsIgnoreCase(tok.text, "RECURSIVE")) {
        cur.with_recursive = true;
        continue;
      }
      cur.pending_cte_name = tok.text;
      (*is_table_pos)[i] = true;
      cur.expect_cte_name = false;
      cur.waiting_cte_as = true;
      continue;
    }
    if (cur.waiting_cte_as) {
      if (tok.kind == ViewSqlTokKind::kWord &&
          EqualsIgnoreCase(tok.text, "AS")) {
        cur.waiting_cte_as = false;
        cur.waiting_cte_body = true;
        continue;
      }
      cur.waiting_cte_as = false;
    }
    if (cur.waiting_cte_body) {
      cur.waiting_cte_body = false;
    }
    if (tok.kind == ViewSqlTokKind::kWord &&
        EqualsIgnoreCase(tok.text, "WITH") && !cur.in_from) {
      cur.expect_cte_name = true;
      cur.with_recursive = false;
      continue;
    }
    if (tok.kind == ViewSqlTokKind::kWord &&
        EqualsIgnoreCase(tok.text, "SELECT")) {
      finalize_block(cur);
      const size_t parent_id =
          (cur.is_cte_body || (cur.is_from_subquery && !cur.is_lateral))
              ? 0
              : cur.parent_block_id;
      const size_t new_block_id = blocks.size();
      ViewQueryBlock new_block;
      new_block.parent = parent_id;
      blocks.push_back(std::move(new_block));
      cur.block_id = new_block_id;
      cur.in_select_list = true;
      cur.in_from = false;
      expect_table = false;
      saw_lateral = false;
      token_block[i] = new_block_id;
      continue;
    }
    if (cur.in_select_list && tok.kind == ViewSqlTokKind::kWord &&
        IsSelectListTerminator(tok.text)) {
      cur.in_select_list = false;
    }
    if (tok.kind == ViewSqlTokKind::kWord &&
        EqualsIgnoreCase(tok.text, "FROM")) {
      cur.in_from = true;
      expect_table = true;
      saw_lateral = false;
      continue;
    }
    if (tok.kind == ViewSqlTokKind::kWord &&
        EqualsIgnoreCase(tok.text, "JOIN")) {
      cur.in_from = true;
      expect_table = true;
      saw_lateral = false;
      continue;
    }
    if (expect_table) {
      if (tok.kind == ViewSqlTokKind::kWord &&
          EqualsIgnoreCase(tok.text, "LATERAL")) {
        saw_lateral = true;
        continue;
      }
      if (tok.kind == ViewSqlTokKind::kWord &&
          EqualsIgnoreCase(tok.text, "UNNEST")) {
        expect_table = false;
        saw_lateral = false;
        continue;
      }
      bool qualified = false;
      (*is_table_pos)[i] = true;
      while (i + 2 < toks.size() &&
             toks[i + 1].kind == ViewSqlTokKind::kPunct &&
             toks[i + 1].text == "." && IsIdentTok(toks[i + 2])) {
        qualified = true;
        i += 2;
        (*is_table_pos)[i] = true;
        token_block[i] = cur.block_id;
      }
      const ViewCteEntry* cte =
          qualified ? nullptr : find_cte(depth, toks[i].text);
      if (cte != nullptr) {
        if (cte->references_table) {
          cur.matched_table = true;
        }
        if (cte->forwards_wildcard) {
          if (cur.block_id != 0) {
            blocks[cur.block_id].has_target = true;
            blocks[cur.block_id].target_aliases.push_back(toks[i].text);
          }
          collect_alias(i, /*record_alias=*/true, cur.block_id);
        } else {
          collect_alias(i, /*record_alias=*/false, cur.block_id);
        }
      } else if (EqualsIgnoreCase(toks[i].text, table_name)) {
        matched = true;
        cur.matched_table = true;
        if (cur.block_id != 0) {
          blocks[cur.block_id].has_target = true;
          blocks[cur.block_id].target_aliases.push_back(toks[i].text);
        }
        collect_alias(i, /*record_alias=*/true, cur.block_id);
      }
      expect_table = false;
      saw_lateral = false;
      continue;
    }
    if (cur.in_from && tok.kind == ViewSqlTokKind::kWord &&
        IsFromClauseTerminator(tok.text)) {
      cur.in_from = false;
      expect_table = false;
      saw_lateral = false;
    }
  }
  return matched;
}

bool ViewSqlReferencesTable(std::string_view sql, std::string_view table_name) {
  const auto toks = TokenizeViewSql(sql);
  std::vector<bool> is_table_pos;
  return FindViewTableReferences(toks, table_name, &is_table_pos, nullptr,
                                 nullptr);
}

bool IsSelectListTerminator(std::string_view word) {
  static constexpr auto kTerms = std::to_array<std::string_view>({
      "FROM",
      "WHERE",
      "GROUP",
      "HAVING",
      "ORDER",
      "LIMIT",
      "OFFSET",
      "UNION",
      "INTERSECT",
      "EXCEPT",
      "WINDOW",
      "QUALIFY",
      "VALUES",
      "SET",
  });
  return std::ranges::any_of(kTerms, [word](std::string_view kw) {
    return EqualsIgnoreCase(word, kw);
  });
}

bool IsBareAliasDisallowedKeyword(std::string_view word) {
  static constexpr auto kKeywords = std::to_array<std::string_view>({
      "NULL",    "TRUE",   "FALSE", "UNKNOWN", "END",     "DISTINCT", "ALL",
      "AS",      "ASC",    "DESC",  "NULLS",   "FIRST",   "LAST",     "AND",
      "OR",      "NOT",    "IS",    "IN",      "BETWEEN", "LIKE",     "ILIKE",
      "RLIKE",   "REGEXP", "CASE",  "WHEN",    "THEN",    "ELSE",     "OVER",
      "COLLATE", "ESCAPE", "DIV",   "MOD",     "XOR",
  });
  return std::ranges::any_of(kKeywords, [word](std::string_view kw) {
    return EqualsIgnoreCase(word, kw);
  });
}

bool IsNonExprEndKeyword(std::string_view word) {
  static constexpr auto kKeywords = std::to_array<std::string_view>({
      "SELECT",     "DISTINCT",  "ALL",      "AS",      "AND",
      "OR",         "NOT",       "XOR",      "IS",      "IN",
      "LIKE",       "ILIKE",     "RLIKE",    "REGEXP",  "SIMILAR",
      "TO",         "BETWEEN",   "DIV",      "MOD",     "ESCAPE",
      "COLLATE",    "OVER",      "AT",       "ZONE",    "SOUNDS",
      "GLOB",       "MATCH",     "OF",       "FROM",    "CASE",
      "WHEN",       "THEN",      "ELSE",     "DATE",    "TIME",
      "TIMESTAMP",  "DATETIME",  "INTERVAL", "JSON",    "NUMERIC",
      "BIGNUMERIC", "STRUCT",    "ARRAY",    "EXISTS",  "CAST",
      "SAFE_CAST",  "EXTRACT",   "UNNEST",   "NEW",     "BY",
      "PARTITION",  "ORDER",     "ROWS",     "RANGE",   "GROUPS",
      "PRECEDING",  "FOLLOWING", "FILTER",   "WITHIN",  "RESPECT",
      "IGNORE",     "NULLS",     "EXCEPT",   "REPLACE",
  });
  return std::ranges::any_of(kKeywords, [word](std::string_view kw) {
    return EqualsIgnoreCase(word, kw);
  });
}

enum class ViewSelectClause : uint8_t {
  kNone,
  kSelectList,
  kGroupBy,
  kHaving,
  kQualify,
  kOrderBy,
};

struct ViewSelectScope {
  ViewSelectClause clause{ViewSelectClause::kNone};
  std::vector<std::string_view> output_aliases;
};

bool IsOutputAliasResolutionClause(ViewSelectClause clause) {
  return clause == ViewSelectClause::kGroupBy ||
         clause == ViewSelectClause::kHaving ||
         clause == ViewSelectClause::kQualify ||
         clause == ViewSelectClause::kOrderBy;
}

// Marks tokens that are SELECT-list output aliases (both explicit `AS alias`
// and bare aliases) as well as unqualified references to those output aliases
// in GROUP BY / HAVING / QUALIFY / ORDER BY of the same SELECT scope.
std::vector<bool> MarkSelectAliases(const std::vector<ViewSqlTok>& toks) {
  std::vector<bool> is_alias_pos(toks.size(), false);
  std::vector<ViewSelectScope> scopes(1);
  for (size_t i = 0; i < toks.size(); ++i) {
    const ViewSqlTok& tok = toks[i];
    if (tok.kind == ViewSqlTokKind::kPunct) {
      if (tok.text == "(") {
        // Inside a SELECT list, parenthesized expressions (e.g. function calls
        // or OVER (...)) start a fresh non-SELECT-list scope so arguments and
        // window clauses are never mistaken for bare aliases or outer output
        // aliases. In GROUP BY / HAVING / QUALIFY / ORDER BY, inherit the
        // enclosing clause and output aliases for grouped expressions like
        // `ORDER BY COALESCE(x, 0)`; a nested `SELECT` resets the scope below.
        if (IsOutputAliasResolutionClause(scopes.back().clause)) {
          scopes.push_back(scopes.back());
        } else {
          scopes.emplace_back();
        }
      } else if (tok.text == ")") {
        if (scopes.size() > 1) {
          scopes.pop_back();
        }
      } else if (tok.text == ";") {
        scopes.back().clause = ViewSelectClause::kNone;
        scopes.back().output_aliases.clear();
      }
      continue;
    }
    if (tok.kind == ViewSqlTokKind::kWord &&
        EqualsIgnoreCase(tok.text, "SELECT")) {
      scopes.back().clause = ViewSelectClause::kSelectList;
      scopes.back().output_aliases.clear();
      continue;
    }
    if (tok.kind == ViewSqlTokKind::kWord && IsSelectListTerminator(tok.text)) {
      if ((EqualsIgnoreCase(tok.text, "GROUP") ||
           EqualsIgnoreCase(tok.text, "ORDER")) &&
          i + 1 < toks.size() && toks[i + 1].kind == ViewSqlTokKind::kWord &&
          EqualsIgnoreCase(toks[i + 1].text, "BY")) {
        scopes.back().clause = EqualsIgnoreCase(tok.text, "GROUP")
                                   ? ViewSelectClause::kGroupBy
                                   : ViewSelectClause::kOrderBy;
        ++i;
      } else if (EqualsIgnoreCase(tok.text, "HAVING")) {
        scopes.back().clause = ViewSelectClause::kHaving;
      } else if (EqualsIgnoreCase(tok.text, "QUALIFY")) {
        scopes.back().clause = ViewSelectClause::kQualify;
      } else {
        scopes.back().clause = ViewSelectClause::kNone;
      }
      continue;
    }
    if (scopes.back().clause == ViewSelectClause::kSelectList && i > 0) {
      if (toks[i - 1].kind == ViewSqlTokKind::kWord &&
          EqualsIgnoreCase(toks[i - 1].text, "AS") && IsIdentTok(tok)) {
        is_alias_pos[i] = true;
        scopes.back().output_aliases.push_back(tok.text);
        continue;
      }
      const bool can_be_alias = tok.kind == ViewSqlTokKind::kQuotedIdent ||
                                (tok.kind == ViewSqlTokKind::kWord &&
                                 !IsBareAliasDisallowedKeyword(tok.text));
      if (!can_be_alias) {
        continue;
      }
      const bool followed_by_item_end =
          (i + 1 == toks.size()) ||
          (toks[i + 1].kind == ViewSqlTokKind::kPunct &&
           (toks[i + 1].text == "," || toks[i + 1].text == ")" ||
            toks[i + 1].text == ";")) ||
          (toks[i + 1].kind == ViewSqlTokKind::kWord &&
           IsSelectListTerminator(toks[i + 1].text));
      if (!followed_by_item_end) {
        continue;
      }
      const ViewSqlTok& prev = toks[i - 1];
      const bool prev_ends_expr = prev.kind == ViewSqlTokKind::kLiteral ||
                                  prev.kind == ViewSqlTokKind::kQuotedIdent ||
                                  (prev.kind == ViewSqlTokKind::kPunct &&
                                   (prev.text == ")" || prev.text == "]")) ||
                                  (prev.kind == ViewSqlTokKind::kWord &&
                                   !IsNonExprEndKeyword(prev.text));
      if (prev_ends_expr) {
        is_alias_pos[i] = true;
        scopes.back().output_aliases.push_back(tok.text);
      }
      continue;
    }
    if (IsOutputAliasResolutionClause(scopes.back().clause) &&
        IsIdentTok(tok)) {
      const bool preceded_by_dot = i > 0 &&
                                   toks[i - 1].kind == ViewSqlTokKind::kPunct &&
                                   toks[i - 1].text == ".";
      const bool followed_by_dot_or_call =
          i + 1 < toks.size() && toks[i + 1].kind == ViewSqlTokKind::kPunct &&
          (toks[i + 1].text == "." || toks[i + 1].text == "(");
      if (!preceded_by_dot && !followed_by_dot_or_call) {
        for (std::string_view alias : scopes.back().output_aliases) {
          if (EqualsIgnoreCase(tok.text, alias)) {
            is_alias_pos[i] = true;
            break;
          }
        }
      }
    }
  }
  return is_alias_pos;
}

bool IsTypeConstructorKeyword(std::string_view word) {
  static constexpr auto kKeywords = std::to_array<std::string_view>({
      "DATE",
      "TIME",
      "TIMESTAMP",
      "DATETIME",
      "INTERVAL",
      "JSON",
      "NUMERIC",
      "BIGNUMERIC",
      "RANGE",
  });
  return std::ranges::any_of(kKeywords, [word](std::string_view kw) {
    return EqualsIgnoreCase(word, kw);
  });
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
  const auto block_has_target = [&](size_t block_id) {
    for (size_t b = block_id; b != 0 && b < blocks.size();
         b = blocks[b].parent) {
      if (blocks[b].has_target) {
        return true;
      }
    }
    return false;
  };
  const auto block_has_qualifier = [&](size_t block_id, std::string_view qual) {
    for (size_t b = block_id; b != 0 && b < blocks.size();
         b = blocks[b].parent) {
      for (const std::string& alias : blocks[b].target_aliases) {
        if (EqualsIgnoreCase(qual, alias)) {
          return true;
        }
      }
    }
    return false;
  };
  for (size_t i = 0; i < toks.size(); ++i) {
    if (is_table_pos[i] || is_alias_pos[i] || !IsIdentTok(toks[i])) {
      continue;
    }
    if (i > 0 && toks[i - 1].kind == ViewSqlTokKind::kWord &&
        EqualsIgnoreCase(toks[i - 1].text, "AS")) {
      continue;
    }
    if (i + 1 < toks.size() && toks[i + 1].kind == ViewSqlTokKind::kPunct &&
        (toks[i + 1].text == "." || toks[i + 1].text == "(")) {
      continue;
    }
    if (toks[i].kind == ViewSqlTokKind::kWord && i + 1 < toks.size() &&
        toks[i + 1].kind == ViewSqlTokKind::kLiteral &&
        IsTypeConstructorKeyword(toks[i].text)) {
      continue;
    }
    if (!EqualsIgnoreCase(toks[i].text, col_name)) {
      continue;
    }
    const size_t block_id = token_block[i];
    if (i >= 2 && toks[i - 1].kind == ViewSqlTokKind::kPunct &&
        toks[i - 1].text == "." && IsIdentTok(toks[i - 2])) {
      const std::string_view qual = toks[i - 2].text;
      if (!block_has_qualifier(block_id, qual)) {
        continue;
      }
      return true;
    }
    if (!block_has_target(block_id)) {
      continue;
    }
    return true;
  }
  return false;
}

}  // namespace

StatusOr<uint64_t> Database::TryNextDatabaseEpochBase() {
  static std::atomic<uint64_t> base{0};
  constexpr uint64_t kStride = uint64_t{1} << 32;
  uint64_t current = base.load(std::memory_order_relaxed);
  while (true) {
    // 2^32 instances exhaust the 64-bit epoch space. Wrapping would reuse a
    // predecessor's range and revive its stale plans, so report the
    // exhaustion as a Status instead of aborting the whole process.
    if (current > std::numeric_limits<uint64_t>::max() - kStride) {
      return StatusError(StatusCode::kMemoryLimitExceeded,
                         "database epoch space exhausted");
    }
    if (base.compare_exchange_weak(current, current + kStride,
                                   std::memory_order_acq_rel,
                                   std::memory_order_relaxed)) {
      return current + 1;
    }
  }
}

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
  {
    BPlusTreeIterator iter = database->catalog_.Begin(ctx.txn_);
    for (; iter.IsValid(); ++iter) {
      if (IsTempTablePhysicalName(iter.Key())) {
        orphaned_temp_tables.push_back(iter.Key());
      }
    }
    RETURN_IF_FAIL(iter.GetStatus());
  }
  RETURN_IF_FAIL(ctx.txn_.PreCommit());
  if (!orphaned_temp_tables.empty()) {
    auto cleanup_ctx = database->BeginContext();
    std::vector<std::string> remaining = std::move(orphaned_temp_tables);
    bool progress = true;
    while (!remaining.empty() && progress) {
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
      return StatusError(StatusCode::kConflicts,
                         "failed to drop orphaned temporary tables on open");
    }
    RETURN_IF_FAIL(cleanup_ctx.PreCommit());
  }
  RETURN_IF_FAIL(database->ReconcileVersionMismatchedTlcsOnOpen());
  // Register only a successfully initialized database. If Create() fails
  // after opening a path, a later process may create a database with the same
  // name before this process exits; the exit-time sweep must not unlink that
  // other process's files. RemoveCreatedDatabaseFiles() unregisters bases
  // whose cleanup succeeds and retains failed/preserved bases (see
  // database.hpp); reopening via Create() re-registers the base name.
  database_files::RegisterCreated(dbname);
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
  o << ", catalogs=<BPlusTree; use DebugDump(txn, o) for details>)";
  return o;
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
  if (path.empty()) {
    return id;
  }
  struct stat st{};
  if (::stat(path.c_str(), &st) == 0) {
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
      FileIdentity id = CaptureFileIdentity(full_path);
      sidecars.push_back(
          TlcsSidecarTarget{.path = std::move(full_path), .id = id});
    }
  }
  return sidecars;
}

class TableDropFinishHook final : public TransactionFinishHook {
 public:
  TableDropFinishHook(std::shared_ptr<TableIncarnation> incarnation,
                      TableDropHookState state, std::string tlcs_path,
                      FileIdentity tlcs_id, Logger* logger, PageManager* pm,
                      page_id_t first_pid,
                      std::function<void()> on_commit_erase = nullptr,
                      std::string vsplit_prefix = {},
                      std::vector<slot_t> vsplit_cols = {},
                      std::vector<TlcsSidecarTarget> tlcs_sidecars = {})
      : incarnation_(std::move(incarnation)),
        state_(std::move(state)),
        tlcs_path_(std::move(tlcs_path)),
        tlcs_id_(tlcs_id),
        logger_(logger),
        pm_(pm),
        first_pid_(first_pid),
        on_commit_erase_(std::move(on_commit_erase)),
        vsplit_prefix_(std::move(vsplit_prefix)),
        vsplit_cols_(std::move(vsplit_cols)),
        tlcs_sidecars_(std::move(tlcs_sidecars)) {}

  void OnTransactionFinished(TransactionStatus status) noexcept override {
    if (incarnation_ == nullptr ||
        !state_->exchange(false, std::memory_order_acq_rel)) {
      return;
    }
    if (status == TransactionStatus::kCommitted) {
      incarnation_->CommitDrop();
      incarnation_->ClearTlcsProbed();
      incarnation_->SetBackingTLCSStoreRaw(nullptr);
      incarnation_->SetLSTableStoreRaw(nullptr);
      incarnation_->SetProjectedLSTableStoreRaw(nullptr);
      incarnation_->SetSplitVectorBuiltGen(
          std::numeric_limits<uint64_t>::max());
      for (const slot_t col_idx : vsplit_cols_) {
        try {
          incarnation_->SetSplitVectorReaderRaw(static_cast<uint32_t>(col_idx),
                                                nullptr);
        } catch (...) {  // NOLINT(bugprone-empty-catch): noexcept finish hook
        }
        if (!vsplit_prefix_.empty()) {
          try {
            const std::string path = vsplit_prefix_ + std::to_string(col_idx);
            std::error_code ec;
            std::filesystem::remove(path, ec);
            std::filesystem::remove(path + ".tmp", ec);
          } catch (...) {  // NOLINT(bugprone-empty-catch): noexcept finish hook
          }
        }
      }
      if (on_commit_erase_) {
        try {
          on_commit_erase_();
        } catch (...) {  // NOLINT(bugprone-empty-catch): noexcept finish hook
        }
      }
      if (pm_ != nullptr && first_pid_ != 0) {
        try {
          pm_->ForgetTableTail(first_pid_);
        } catch (...) {  // NOLINT(bugprone-empty-catch): noexcept finish hook
        }
      }
      if (!tlcs_path_.empty() || !tlcs_sidecars_.empty()) {
        // Never unlink the backing TLCS file (or its .bak/.tmp sidecars) until
        // the DROP commit is durable in the WAL; otherwise a crash before fsync
        // (or under async commit) would leave the recovered pre-DROP table
        // pointing at a missing file.
        bool durable = true;
        if (logger_ != nullptr) {
          try {
            const lsn_t target = logger_->BufferedLSN();
            if (target != 0) {
              durable = (logger_->WaitForDurable(target) == Status::kSuccess);
            }
          } catch (...) {
            durable = false;
          }
        }
        if (durable) {
          const auto unlink_if_same = [](const std::string& path,
                                         const FileIdentity& expected_id) {
            bool same_file = false;
#ifdef _WIN32
            (void)expected_id;
            same_file = !path.empty();
#else
            if (expected_id.valid) {
              const FileIdentity cur = CaptureFileIdentity(path);
              same_file = cur.valid && cur.dev == expected_id.dev &&
                          cur.ino == expected_id.ino;
            }
#endif
            if (same_file) {
              std::error_code ec;
              std::filesystem::remove(path, ec);
            }
          };
          if (!tlcs_path_.empty()) {
            unlink_if_same(tlcs_path_, tlcs_id_);
          }
          for (const auto& sidecar : tlcs_sidecars_) {
            unlink_if_same(sidecar.path, sidecar.id);
          }
        }
      }
    } else if (status == TransactionStatus::kAborted) {
      incarnation_->AbortDrop();
    }
  }

 private:
  std::shared_ptr<TableIncarnation> incarnation_;
  TableDropHookState state_;
  std::string tlcs_path_;
  FileIdentity tlcs_id_;
  Logger* logger_;
  PageManager* pm_;
  page_id_t first_pid_{0};
  std::function<void()> on_commit_erase_;
  std::string vsplit_prefix_;
  std::vector<slot_t> vsplit_cols_;
  std::vector<TlcsSidecarTarget> tlcs_sidecars_;
};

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

// Returns false when the payload was truncated/corrupt; a partially decoded
// object must never leak out as a valid catalog entry.
template <typename Deserializable>
bool Deserialize(std::string_view from, Deserializable* dst) {
  detail::StringViewBuffer buf(from);
  std::istream ss(&buf);
  Decoder ext(ss);
  try {
    ext >> *dst;
  } catch (const std::exception&) {
    // Corrupt catalog/statistics payloads (bad version, truncated legacy
    // image) must surface as `false`, not escape the StatusOr API.
    return false;
  }
  // eofbit alone is fine (payload fully consumed); failbit/badbit mean a
  // short read or an oversized length field, and trailing bytes mean corrupt
  // or mismatched payload boundaries.
  return !ss.fail() && ext.AtEnd();
}

bool Deserialize(std::string_view from, Table* dst) {
  const auto decode = [&](bool legacy) {
    detail::StringViewBuffer buf(from);
    std::istream ss(&buf);
    Decoder ext(ss);
    Table decoded;
    try {
      if (legacy) {
        DecodeLegacyTable(ext, decoded);
      } else {
        ext >> decoded;
      }
    } catch (const std::exception&) {
      return false;
    }
    if (ss.fail() || !ext.AtEnd()) {
      return false;
    }
    *dst = std::move(decoded);
    return true;
  };
  return decode(/*legacy=*/false) || decode(/*legacy=*/true);
}

constexpr uint64_t kStatisticsMetaMagic =
    0x544C53544D455441ULL;  // "TLSTMETA" (historical; do not change)

std::string StatisticsColumnKey(std::string_view table, slot_t column) {
  // slot_t is a 16-bit column id, so the two-byte big-endian suffix below is
  // exhaustive: there is no addressable column >= 65536 whose statistics key
  // could wrap onto an existing column's key.
  static_assert(sizeof(slot_t) == 2,
                "statistics key encodes a 16-bit column id");
  std::string key;
  key.reserve(table.size() + 3);
  key.append(table);
  key.push_back('\0');
  key.push_back(static_cast<char>((column >> 8) & 0xff));
  key.push_back(static_cast<char>(column & 0xff));
  return key;
}

// {magic, rows, layout_generation}. The generation is the clustering-proof
// stamp (TableStatistics::LayoutGeneration); readers tolerate its absence so a
// record written before v3 keeps working, and it decodes to 0 = "no proof".
// NOTE: unlike the TLSTATS payload this meta record has no explicit version;
// readers infer the presence of layout_generation from AtEnd(). Adding further
// fields requires a version bump here or old readers will silently drop them.
std::string EncodeStatisticsMeta(size_t rows, uint64_t layout_generation) {
  std::string encoded;
  encoded.reserve(3 * sizeof(uint64_t));
  Encoder encoder(encoded);
  encoder << kStatisticsMetaMagic << static_cast<uint64_t>(rows)
          << layout_generation;
  return encoded;
}

uint64_t PeekUint64(std::string_view payload) {
  if (payload.size() < sizeof(uint64_t)) {
    return 0;
  }
  uint64_t value = 0;
  // Deserializes exactly sizeof(uint64_t) bytes; the size guard above proves
  // the buffer is large enough.
  // NOLINTNEXTLINE(bugprone-suspicious-stringview-data-usage)
  DeserializeU64(payload.data(), &value);
  return value;
}

Status UpsertStatistics(BPlusTree& tree, Transaction& txn, std::string_view key,
                        std::string_view value) {
  Status updated = tree.Update(txn, key, value);
  if (updated == Status::kNotExists) {
    return tree.Insert(txn, key, value);
  }
  return updated;
}

Status WriteSplitStatistics(BPlusTree& tree, Transaction& txn,
                            std::string_view table_name,
                            const TableStatistics& stats,
                            bool* any_written = nullptr) {
  RETURN_IF_FAIL(UpsertStatistics(
      tree, txn, table_name,
      EncodeStatisticsMeta(stats.Rows(), stats.LayoutGeneration())));
  if (any_written != nullptr) {
    *any_written = true;
  }
  for (size_t column = 0; column < stats.Columns(); ++column) {
    ASSIGN_OR_RETURN(std::string, encoded, TryEncode(stats.Column(column)));
    RETURN_IF_FAIL(UpsertStatistics(
        tree, txn, StatisticsColumnKey(table_name, static_cast<slot_t>(column)),
        encoded));
  }
  return Status::kSuccess;
}

}  // namespace

void Database::BindPendingIncarnation(
    Transaction& txn, std::string_view name,
    std::shared_ptr<TableIncarnation> incarnation) {
  const txn_id_t txn_id = txn.ID();
  bool register_hook = false;
  {
    std::scoped_lock incarnation_lock(table_incarnations_mu_);
    auto [txn_it, inserted_txn] =
        pending_incarnation_restores_.try_emplace(txn_id);
    register_hook = inserted_txn;
    auto& restores = txn_it->second;
    const std::string name_str(name);
    auto restore_it = restores.find(name_str);
    if (restore_it == restores.end()) {
      std::optional<std::shared_ptr<TableIncarnation>> original;
      const auto existing_it = table_incarnations_.find(name);
      if (existing_it != table_incarnations_.end()) {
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
  if (register_hook) {
    class IncarnationRestoreFinishHook final : public TransactionFinishHook {
     public:
      IncarnationRestoreFinishHook(Database* db, txn_id_t txn_id)
          : db_(db), txn_id_(txn_id) {}

      void OnTransactionFinished(TransactionStatus status) noexcept override {
        if (db_ == nullptr) {
          return;
        }
        try {
          std::scoped_lock incarnation_lock(db_->table_incarnations_mu_);
          auto txn_it = db_->pending_incarnation_restores_.find(txn_id_);
          if (txn_it == db_->pending_incarnation_restores_.end()) {
            return;
          }
          if (status == TransactionStatus::kAborted) {
            for (const auto& [tbl_name, restore] : txn_it->second) {
              auto it = db_->table_incarnations_.find(tbl_name);
              if (it != db_->table_incarnations_.end() &&
                  it->second == restore.latest) {
                if (restore.original.has_value()) {
                  it->second = *restore.original;
                } else {
                  db_->table_incarnations_.erase(it);
                }
              }
            }
          }
          db_->pending_incarnation_restores_.erase(txn_it);
        } catch (...) {  // NOLINT(bugprone-empty-catch): noexcept finish hook
        }
      }

     private:
      Database* db_;
      txn_id_t txn_id_;
    };
    txn.AddFinishHook(
        std::make_shared<IncarnationRestoreFinishHook>(this, txn_id));
  }
}

// NOLINTNEXTLINE(readability-convert-member-functions-to-static)
void Database::MarkCatalogMutated(TransactionContext& ctx) {
  ctx.txn_.MarkCatalogDirty();
}

StatusOr<Table> Database::CreateTable(TransactionContext& ctx,
                                      const Schema& schema) {
  if (!schema.HasSupportedColumnCount()) {
    return StatusError(StatusCode::kTooBigData, "too many columns in table");
  }
  // Reject caller-supplied names under the reserved internal temp-table prefix
  // unless minted by MakeTempTablePhysicalName() for a session TEMP TABLE
  // (#38569). Otherwise Database::Create()'s orphan sweep would silently drop
  // the table on reopen.
  if (IsTempTablePhysicalName(AsciiToLower(schema.Name())) &&
      !ConsumeMintedTempTablePhysicalName(schema.Name())) {
    return StatusError(StatusCode::kInvalidArgument,
                       "table name prefix " +
                           std::string(kTempTablePhysicalPrefix) +
                           " is reserved for internal temporary tables");
  }
  // Serializes the existence check with the catalog insert within this
  // process. unique LSM index lookups reject duplicates; by the time Insert
  // fails the table page is already allocated, so close the race before the
  // allocation instead of compensating afterwards. (D3 made page reclaim
  // crash-safe, but the pre-check avoids allocating a page per losing CREATE
  // TABLE.)
  std::scoped_lock lock(catalog_mu_);
  // Existence must be checked case-insensitively: GetTable() resolves names
  // with a case-insensitive fallback, so an exact-match-only check here let
  // "CREATE TABLE foo" succeed while "Foo" already existed, creating an
  // ambiguous catalog.
  {
    auto read_result = catalog_.Read(ctx.txn_, schema.Name());
    bool exists = read_result.HasValue();
    if (!exists && read_result.GetStatus() == Status::kNotExists) {
      const std::string wanted(schema.Name());
      BPlusTreeIterator iter = catalog_.Begin(ctx.txn_);
      for (; iter.IsValid(); ++iter) {
        const std::string& name = iter.Key();
        if (name.size() == wanted.size() &&
            std::equal(name.begin(), name.end(), wanted.begin(),
                       [](char a, char b) {
                         return std::tolower(static_cast<unsigned char>(a)) ==
                                std::tolower(static_cast<unsigned char>(b));
                       })) {
          exists = true;
          break;
        }
      }
      if (!exists) {
        RETURN_IF_FAIL(iter.GetStatus());
      }
    }
    if (exists) {
      return StatusError(
          StatusCode::kAlreadyExists,
          "table " + std::string(schema.Name()) + " already exists");
    }
    const Status read_status = read_result.GetStatus();
    if (read_status != Status::kNotExists) {
      // A corrupt or unreadable catalog entry is not "table already
      // exists"; surface the real failure instead of a misleading
      // kAlreadyExists.
      return read_status;
    }
  }
  const auto view = GetViewDefinition(ctx, schema.Name());
  if (view.HasValue()) {
    return StatusError(
        StatusCode::kAlreadyExists,
        "view " + std::string(schema.Name()) + " already exists");
  }
  if (view.GetStatus() != Status::kNotExists) {
    return view.GetStatus();
  }
  // A materialized view also owns its name in the functions store; FROM
  // resolution checks ViewRegistry first, so shadowing it would silently
  // hide the view.
  const auto mv = GetMaterializedViewDefinition(ctx, schema.Name());
  if (mv.HasValue()) {
    return StatusError(
        StatusCode::kAlreadyExists,
        "materialized view " + std::string(schema.Name()) + " already exists");
  }
  if (mv.GetStatus() != Status::kNotExists) {
    return mv.GetStatus();
  }
  // FOREIGN KEY validation: every kForeign column must name an existing
  // parent table/column of the same type.  A self-reference resolves
  // against the schema being created (the table does not exist yet).
  // Uniqueness of the parent column is intentionally not required:
  // enforcement is an existence check, which stays well-defined with
  // duplicate parent keys.
  // Leases must outlive the catalog insert below: a DROP that flips the
  // parent to drop-pending while validation is in flight must not let this
  // CREATE register a child referencing a table already on its way out.
  std::vector<TableLease> parent_leases;
  for (slot_t i = 0; i < schema.ColumnCount(); ++i) {
    const Column& child = schema.GetColumn(i);
    const Constraint& constraint = child.GetConstraint();
    if (constraint.ctype != Constraint::kForeign) {
      continue;
    }
    const std::string child_name = child.Name().name;
    std::string parent_table;
    std::vector<std::string> parent_columns;
    if (!ParseForeignKeyReference(constraint, &parent_table, &parent_columns) ||
        parent_columns.size() != 1) {
      return Status(
          StatusCode::kInvalidArgument,
          "FOREIGN KEY on column " + child_name + " names an unknown or " +
              "multi-column reference; only single-column references of "
              "the form parent(col) are supported");
    }
    const Schema* parent_schema = &schema;
    Table parent_table_obj;
    if (!EqualsIgnoreCase(parent_table, schema.Name())) {
      StatusOr<Table> parent_result = GetTable(ctx, parent_table);
      if (!parent_result.HasValue()) {
        if (parent_result.GetStatus() == Status::kNotExists) {
          std::string message = "FOREIGN KEY on column " + child_name;
          message += " references missing table ";
          message += parent_table;
          return Status(StatusCode::kInvalidArgument, message);
        }
        return parent_result.GetStatus();
      }
      parent_table_obj = parent_result.MoveValue();
      if (!IsTempTablePhysicalName(AsciiToLower(schema.Name())) &&
          IsTempTablePhysicalName(
              AsciiToLower(parent_table_obj.GetSchema().Name()))) {
        std::string message = "FOREIGN KEY on column " + child_name;
        message += " of persistent table cannot reference temporary table ";
        message += parent_table;
        return StatusError(StatusCode::kInvalidArgument, message);
      }
      // DROP has already checked for referencing tables when it changes
      // the incarnation to drop-pending and releases catalog_mu_ to wait.
      // Do not register a new reference during that wait.
      StatusOr<TableLease> lease = parent_table_obj.AcquireLease(ctx.txn_.ID());
      if (!lease.HasValue()) {
        return StatusError(
            StatusCode::kConflicts,
            "FOREIGN KEY references a table being dropped: " + parent_table);
      }
      parent_leases.push_back(std::move(lease).MoveValue());
      // Keep the parent live through PreCommit so a concurrent DROP that
      // began after this CreateTable returned (releasing parent_leases) cannot
      // delete the parent while this child commits a dangling FK.
      ctx.txn_.AddLiveIncarnationCheck(parent_table_obj.incarnation_state_);
      parent_schema = &parent_table_obj.GetSchema();
    }
    const int parent_offset =
        parent_schema->Offset(ColumnName("", parent_columns[0]));
    if (parent_offset < 0) {
      std::string message = "FOREIGN KEY on column " + child_name;
      message += " references missing column ";
      message += parent_table;
      message += ".";
      message += parent_columns[0];
      return Status(StatusCode::kInvalidArgument, message);
    }
    const Column& parent_column =
        parent_schema->GetColumn(static_cast<size_t>(parent_offset));
    if (parent_column.Type() != child.Type()) {
      std::string message = "FOREIGN KEY on column " + child_name;
      message += " has a type mismatch with ";
      message += parent_table;
      message += ".";
      message += parent_columns[0];
      return Status(StatusCode::kInvalidArgument, message);
    }
  }
  ASSIGN_OR_RETURN(
      PageRef, table_page,
      storage_->pm_->AllocateNewPage(ctx.txn_, PageType::kRowPage));
  Table new_table(schema, table_page->PageID(), SchemaEpoch());
  TableStatistics new_stat(schema);
  // CreateIndex full-scans the table and reacquires this page latch.
  table_page.PageUnlock();
  {
    std::unique_lock attach_lock(tlcs_attach_mu_);
    tlcs_probed_pids_.erase(new_table.first_pid_);
  }
  // A failure after the allocation must not leak the fresh table page or
  // any already-built index tree: unwind them the way DropTable would.  No
  // rows were inserted, so the row-page chain is the single initial page.
  bool catalog_inserted = false;
  const auto unwind_allocation = [&](Status failure) -> Status {
    const auto record_cleanup = [&](std::string_view operation,
                                    const Status& status) {
      if (status != Status::kSuccess) {
        LOG(WARN) << "CreateTable compensation " << operation
                  << " failed: " << status;
        ctx.txn_.MarkFailed();
      }
    };
    // Keep attempting every independent compensation. If any fails, prevent
    // commit so transaction abort can undo the original allocations and writes.
    if (catalog_inserted) {
      record_cleanup("catalog", catalog_.Delete(ctx.txn_, schema.Name()));
      for (slot_t column = 0; column < schema.ColumnCount(); ++column) {
        const Status status = statistics_.Delete(
            ctx.txn_, StatisticsColumnKey(schema.Name(), column));
        if (status != Status::kNotExists) {
          record_cleanup("column statistics", status);
        }
      }
      const Status status = statistics_.Delete(ctx.txn_, schema.Name());
      if (status != Status::kNotExists) {
        record_cleanup("table statistics", status);
      }
    }
    for (size_t i = 0; i < new_table.IndexCount(); ++i) {
      record_cleanup("index",
                     LsmIndex(new_table.GetIndex(i).Root()).Destroy(ctx.txn_));
    }
    auto page = storage_->pm_->GetPage(new_table.first_pid_);
    if (page.HasValue()) {
      // DestroyPage() takes blocks_mu_; drop the exclusive page latch from
      // GetPage() first to keep the documented lock order. Keep the PageRef
      // owner alive so the raw pointer cannot dangle. This page was just
      // allocated by this txn and is not published to other writers.
      Page* target = &*page.Value();
      page.Value().PageReleaseLatch();
      record_cleanup("table page",
                     storage_->pm_->DestroyPage(ctx.txn_, target));
    } else {
      record_cleanup("table page lookup", page.GetStatus());
    }
    return failure;
  };

  // Prepare index for primary-key and unique-key.
  for (slot_t i = 0; i < schema.ColumnCount(); ++i) {
    const Column& col = schema.GetColumn(i);
    if (col.GetConstraint().IsUnique()) {
      // This is a descriptive label scoped to the owning table's catalog
      // entry (it is not a standalone catalog key): two tables whose
      // "table|column" strings happen to collide still keep separate indexes.
      std::string index_name(schema.Name());
      index_name.push_back('|');
      index_name += col.Name().ToString();
      IndexSchema new_idx(index_name, {i}, {});
      // A failed unique-index build (oversized key, conflicts) must fail the
      // CREATE TABLE instead of silently registering an unconstrained table.
      const Status index_status = new_table.CreateIndex(ctx.txn_, new_idx);
      if (index_status != Status::kSuccess) {
        return unwind_allocation(index_status);
      }
    }
  }

  {
    const auto encoded = TryEncode(new_table);
    if (!encoded.HasValue()) {
      return unwind_allocation(encoded.GetStatus());
    }
    const Status insert_status =
        catalog_.Insert(ctx.txn_, schema.Name(), encoded.Value());
    if (insert_status != Status::kSuccess) {
      return unwind_allocation(insert_status);
    }
    catalog_inserted = true;
  }
  {
    const Status stats_status =
        WriteSplitStatistics(statistics_, ctx.txn_, schema.Name(), new_stat);
    if (stats_status != Status::kSuccess) {
      return unwind_allocation(stats_status);
    }
  }
  {
    // Lock order: CreateTable holds catalog_mu_, and the incarnation registry
    // is always taken below it (docs/lock_order.md rule 1a). No path acquires
    // these two in the reverse order.
    if (storage_ != nullptr && new_table.incarnation_state_ != nullptr) {
      new_table.incarnation_state_->SetSplitVectorPrefix(
          storage_->DBName() + ".vsplit." + std::string(schema.Name()) + ".");
      new_table.incarnation_state_->SetSplitVectorBuiltGen(
          std::numeric_limits<uint64_t>::max());
    }
    BindPendingIncarnation(ctx.txn_, schema.Name(),
                           new_table.incarnation_state_);
  }
  // Compiled plans may reference the previous catalog shape; defer the
  // SchemaEpoch() advance until commit so clean concurrent readers cannot
  // populate epoch-keyed caches with pre-DDL state under the new epoch.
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
    BPlusTreeIterator iter = catalog_.Begin(ctx.txn_);
    for (; iter.IsValid(); ++iter) {
      if (EqualsIgnoreCase(iter.Key(), canonical)) {
        continue;
      }
      Table other;
      if (!Deserialize(iter.Value(), &other)) {
        return Status::kCorrupt;
      }
      const Schema& other_schema = other.GetSchema();
      for (slot_t i = 0; i < other_schema.ColumnCount(); ++i) {
        const Constraint& constraint =
            other_schema.GetColumn(i).GetConstraint();
        if (constraint.ctype != Constraint::kForeign) {
          continue;
        }
        std::string parent_table;
        std::vector<std::string> parent_columns;
        if (!ParseForeignKeyReference(constraint, &parent_table,
                                      &parent_columns)) {
          continue;
        }
        if (EqualsIgnoreCase(parent_table, canonical)) {
          return StatusError(StatusCode::kConflicts,
                             "cannot drop table " + canonical +
                                 " because table " +
                                 std::string(other_schema.Name()) +
                                 " has a FOREIGN KEY referencing it");
        }
      }
    }
    RETURN_IF_FAIL(iter.GetStatus());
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
    std::vector<slot_t> vsplit_cols;
    const Schema& drop_schema = tbl.GetSchema();
    for (slot_t c = 0; c < drop_schema.ColumnCount(); ++c) {
      if (drop_schema.GetColumn(c).IsVector()) {
        vsplit_cols.push_back(c);
      }
    }
    const std::string vsplit_prefix =
        storage_ != nullptr
            ? (storage_->DBName() + ".vsplit." + canonical + ".")
            : std::string();
    const page_id_t hook_first_pid = tbl.FirstPageId();
    const std::string hnsw_db_prefix =
        storage_ != nullptr ? storage_->DBName() : std::string();
    ctx.txn_.AddFinishHook(std::make_shared<TableDropFinishHook>(
        incarnation, hook_state, tlcs_path, tlcs_id, storage_->logger_.get(),
        storage_->pm_.get(), hook_first_pid,
        [this, canonical, incarnation, hook_first_pid,
         hnsw_db_prefix]() noexcept {
          {
            std::scoped_lock incarnation_lock(table_incarnations_mu_);
            auto it = table_incarnations_.find(canonical);
            if (it != table_incarnations_.end() && it->second == incarnation) {
              table_incarnations_.erase(it);
            }
          }
          if (hook_first_pid != 0) {
            std::unique_lock attach_lock(tlcs_attach_mu_);
            tlcs_probed_pids_.erase(hook_first_pid);
          }
          Table::ClearPersistedHnswAnchor(incarnation.get());
          Table::RemoveTableHnswSidecars(hnsw_db_prefix, hook_first_pid);
        },
        vsplit_prefix, std::move(vsplit_cols), std::move(tlcs_sidecars)));
    // T485: defer the SchemaEpoch() advance until commit (and invalidate on
    // abort) so clean concurrent readers cannot cache pre-DROP state under the
    // new epoch.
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
  // Once any destructive drop step executes, a mid-drop error must poison the
  // transaction so a caller ignoring the returned error can never commit a
  // partially destroyed table (DB-04).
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
    // Phase-2 FK re-scan under a fresh snapshot: a child table that committed
    // after ctx.txn_'s snapshot (before BeginDrop blocked new FK children via
    // AddLiveIncarnationCheck) was invisible in phase-1 and must block this
    // DROP.
    {
      Transaction fresh_ro = storage_->BeginReadOnly();
      BPlusTreeIterator iter = catalog_.Begin(fresh_ro);
      for (; iter.IsValid(); ++iter) {
        if (EqualsIgnoreCase(iter.Key(), canonical)) {
          continue;
        }
        StatusOr<std::string> visible =
            catalog_.ReadVisible(fresh_ro, iter.Key());
        if (!visible.HasValue()) {
          if (visible.GetStatus() == Status::kNotExists) {
            continue;
          }
          return visible.GetStatus();
        }
        Table other;
        if (!Deserialize(visible.Value(), &other)) {
          return Status::kCorrupt;
        }
        const Schema& other_schema = other.GetSchema();
        for (slot_t i = 0; i < other_schema.ColumnCount(); ++i) {
          const Constraint& constraint =
              other_schema.GetColumn(i).GetConstraint();
          if (constraint.ctype != Constraint::kForeign) {
            continue;
          }
          std::string parent_table;
          std::vector<std::string> parent_columns;
          if (!ParseForeignKeyReference(constraint, &parent_table,
                                        &parent_columns)) {
            continue;
          }
          if (EqualsIgnoreCase(parent_table, canonical)) {
            // A child table that ctx.txn_ already dropped earlier in the same
            // transaction is still committed in fresh_ro, but its incarnation
            // is drop-pending under ctx.txn_.ID(). Skip it so dropping child
            // then parent in one transaction (including orphaned temp cleanup
            // on open) succeeds while concurrent committed FK children still
            // conflict.
            std::shared_ptr<TableIncarnation> other_incarnation;
            {
              std::shared_lock incarnation_lock(table_incarnations_mu_);
              auto inc_it = table_incarnations_.find(other_schema.Name());
              if (inc_it != table_incarnations_.end()) {
                other_incarnation = inc_it->second;
              }
            }
            if (other_incarnation != nullptr && !other_incarnation->IsLive() &&
                other_incarnation->IsLiveOrDroppedBy(ctx.txn_.ID())) {
              break;
            }
            return StatusError(StatusCode::kConflicts,
                               "cannot drop table " + canonical +
                                   " because table " +
                                   std::string(other_schema.Name()) +
                                   " has a FOREIGN KEY referencing it");
          }
        }
      }
      RETURN_IF_FAIL(iter.GetStatus());
    }
    const Schema& schema = current.GetSchema();
    first_pid = current.first_pid_;
    index_roots.reserve(current.IndexCount() + current.SearchIndexCount());
    for (size_t index = 0; index < current.IndexCount(); ++index) {
      index_roots.push_back(current.GetIndex(index).Root());
    }
    for (size_t index = 0; index < current.SearchIndexCount(); ++index) {
      index_roots.push_back(current.GetSearchIndex(index).Root());
    }
    // Keep statistics/catalog deletion and TLCS-probe invalidation under short
    // catalog_mu_, then release catalog_mu_ before physical page/index
    // destruction so DDL on unrelated tables is never stalled by teardown I/O
    // (DB-04). TableDropRollback + MarkFailed ensure mid-destroy failures abort
    // the buffered catalog deletion instead of committing a partial drop.
    for (slot_t column = 0; column < schema.ColumnCount(); ++column) {
      const Status deleted =
          statistics_.Delete(ctx.txn_, StatisticsColumnKey(canonical, column));
      if (deleted == Status::kSuccess) {
        any_destructive_mutation = true;
      } else if (deleted != Status::kNotExists) {
        return fail_drop(deleted);
      }
    }
    {
      const Status deleted = statistics_.Delete(ctx.txn_, canonical);
      if (deleted == Status::kSuccess) {
        any_destructive_mutation = true;
      } else if (deleted != Status::kNotExists) {
        return fail_drop(deleted);
      }
    }
    if (const Status cst = catalog_.Delete(ctx.txn_, canonical);
        cst != Status::kSuccess) {
      return fail_drop(cst);
    }
    any_destructive_mutation = true;
  }
  {
    std::function<void()> hook;
    {
      std::scoped_lock hook_lock(test_hook_mu_);
      hook = before_drop_table_destroy_hook_for_test_;
    }
    if (hook) {
      hook();
    }
  }
  // Destroy row pages before acquiring index write gates so rank-2 page/block
  // latches are never taken under rank-3 index gates (docs/lock_order.md
  // rules 2 and 3).
  page_id_t pid = first_pid;
  std::unordered_set<page_id_t> seen;
  while (pid != 0) {
    // A corrupted next-page link can make the chain loop forever on the DDL
    // thread (which runs on the event loop), so refuse to follow a revisit.
    if (!seen.insert(pid).second) {
      return fail_drop(StatusError(
          StatusCode::kCorrupt, "cycle detected while dropping table chain"));
    }
    StatusOr<PageRef> page_or = storage_->pm_->GetPage(pid);
    if (!page_or.HasValue()) {
      return fail_drop(page_or.GetStatus());
    }
    PageRef page = page_or.MoveValue();
    if (!page.IsValid()) {
      break;
    }
    const page_id_t next = page->body.row_page.next_page_id_;
    // GetPage() latches the page exclusively by default, while DestroyPage()
    // takes blocks_mu_. Release the latch first so we never hold a page latch
    // while acquiring blocks_mu_ (docs/lock_order.md rule 2).
    // PageReleaseLatch() keeps the PageRef's owning shared_ptr alive, so the
    // raw pointer passed to DestroyPage() cannot dangle if the page is evicted
    // concurrently.
    Page* target = &*page;
    page.PageReleaseLatch();
    if (const Status dst = storage_->pm_->DestroyPage(ctx.txn_, target);
        dst != Status::kSuccess) {
      return fail_drop(dst);
    }
    any_destructive_mutation = true;
    pid = next;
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
  ctx.EraseCachedRelation(canonical);
  rollback->Dismiss();
  return Status::kSuccess;
}

namespace {

std::string MaterializedViewKey(std::string_view name) {
  std::string key;
  key.reserve(Database::kMaterializedViewKeyPrefix.size() + name.size());
  key.append(Database::kMaterializedViewKeyPrefix);
  for (char c : name) {
    key.push_back(
        static_cast<char>(std::tolower(static_cast<unsigned char>(c))));
  }
  return key;
}

}  // namespace

Status Database::PutMaterializedViewDefinition(TransactionContext& ctx,
                                               std::string_view name,
                                               std::string_view query_text) {
  std::scoped_lock lock(catalog_mu_);
  const auto view = GetViewDefinition(ctx, name);
  if (view.HasValue()) {
    return StatusError(StatusCode::kAlreadyExists,
                       "view " + std::string(name) + " already exists");
  }
  if (view.GetStatus() != Status::kNotExists) {
    return view.GetStatus();
  }
  const std::string key = MaterializedViewKey(name);
  // Re-putting an identical definition leaves every compiled plan valid, so
  // skip the catalog write (and the global plan-cache invalidation) for it.
  StatusOr<std::string> previous = functions_.ReadVisible(ctx.txn_, key);
  if (previous.GetStatus() != Status::kSuccess &&
      previous.GetStatus() != Status::kNotExists) {
    return previous.GetStatus();
  }
  if (previous.GetStatus() == Status::kNotExists) {
    // Reject attaching a new materialized view definition to an already-
    // committed plain table. SQL CREATE MATERIALIZED VIEW creates its backing
    // table in the same (uncommitted) transaction before calling here, so
    // checking a fresh read-only snapshot allows that protocol while blocking
    // direct-API hijacking of pre-existing committed tables.
    TransactionContext fresh_ro = BeginReadOnlyContext();
    const StatusOr<bool> committed_table = TableExists(fresh_ro, name);
    if (!committed_table.HasValue()) {
      return committed_table.GetStatus();
    }
    if (committed_table.Value()) {
      return StatusError(StatusCode::kAlreadyExists,
                         "table " + std::string(name) + " already exists");
    }
  }
  if (previous.GetStatus() == Status::kSuccess &&
      previous.Value() == query_text) {
    return Status::kSuccess;
  }
  Status existing = functions_.Delete(ctx.txn_, key);
  if (existing != Status::kSuccess && existing != Status::kNotExists) {
    return existing;
  }
  RETURN_IF_FAIL(functions_.Insert(ctx.txn_, key, std::string(query_text)));
  // The definition write is buffered in this txn until commit; advance the
  // epoch on commit (and invalidate on abort).
  MarkCatalogMutated(ctx);
  return Status::kSuccess;
}

StatusOr<std::string> Database::GetMaterializedViewDefinition(
    TransactionContext& ctx, std::string_view name) {
  StatusOr<std::string> value =
      functions_.ReadVisible(ctx.txn_, MaterializedViewKey(name));
  if (value.GetStatus() != Status::kSuccess &&
      value.GetStatus() != Status::kNotExists) {
    return value.GetStatus();
  }
  if (value.GetStatus() == Status::kNotExists) {
    return Status::kNotExists;
  }
  return value.MoveValue();
}

Status Database::DeleteMaterializedViewDefinition(TransactionContext& ctx,
                                                  std::string_view name) {
  std::scoped_lock lock(catalog_mu_);
  Status deleted = functions_.Delete(ctx.txn_, MaterializedViewKey(name));
  if (deleted != Status::kSuccess && deleted != Status::kNotExists) {
    return deleted;
  }
  // Mirror PutMaterializedViewDefinition: stale definitions must not survive
  // in epoch-keyed view registration or compiled-plan caches.
  MarkCatalogMutated(ctx);
  return Status::kSuccess;
}

StatusOr<std::vector<std::string>> Database::ListMaterializedViewDefinitions(
    TransactionContext& ctx) {
  std::vector<std::string> names;
  BPlusTreeIterator iter = functions_.Begin(ctx.txn_);
  for (; iter.IsValid(); ++iter) {
    const std::string& key = iter.Key();
    if (key.starts_with(kMaterializedViewKeyPrefix)) {
      names.emplace_back(key.substr(kMaterializedViewKeyPrefix.size()));
    }
  }
  RETURN_IF_FAIL(iter.GetStatus());
  return names;
}

namespace {

std::string ViewKey(std::string_view name) {
  std::string key(Database::kViewKeyPrefix);
  for (char c : name) {
    key.push_back(
        static_cast<char>(std::tolower(static_cast<unsigned char>(c))));
  }
  return key;
}

// The name index is one record: newline-joined lowercased view names.
// Views are DDL-rare, so a read-modify-write under catalog_mu_ is cheap and
// avoids needing a range-scan primitive on the functions tree.
StatusOr<std::vector<std::string>> DecodeViewIndex(std::string_view record) {
  std::vector<std::string> names;
  names.reserve(record.size());
  size_t start = 0;
  while (start <= record.size()) {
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

std::string EncodeViewIndex(const std::vector<std::string>& names) {
  std::string record;
  for (const std::string& name : names) {
    record += name;
    record += '\n';
  }
  return record;
}

Status WriteViewIndex(BPlusTree& functions, TransactionContext& ctx,
                      const std::vector<std::string>& names,
                      std::optional<std::string_view> previous_record) {
  Status deleted =
      functions.Delete(ctx.txn_, std::string(Database::kViewIndexKey));
  if (deleted != Status::kSuccess && deleted != Status::kNotExists) {
    return deleted;
  }
  Status inserted = functions.Insert(
      ctx.txn_, std::string(Database::kViewIndexKey), EncodeViewIndex(names));
  if (inserted != Status::kSuccess) {
    if (previous_record.has_value()) {
      const Status ignored =
          functions.Insert(ctx.txn_, std::string(Database::kViewIndexKey),
                           std::string(*previous_record));
      static_cast<void>(ignored);
    }
    return inserted;
  }
  return Status::kSuccess;
}

}  // namespace

Status Database::PutViewDefinition(TransactionContext& ctx,
                                   std::string_view name,
                                   std::string_view query_text,
                                   bool replace_existing) {
  std::scoped_lock lock(catalog_mu_);
  const auto table = GetTable(ctx, name);
  if (table.HasValue()) {
    return StatusError(StatusCode::kAlreadyExists,
                       "table " + std::string(name) + " already exists");
  }
  if (table.GetStatus() != Status::kNotExists) {
    return table.GetStatus();
  }
  const auto matview = GetMaterializedViewDefinition(ctx, name);
  if (matview.HasValue()) {
    return StatusError(
        StatusCode::kAlreadyExists,
        "materialized view " + std::string(name) + " already exists");
  }
  if (matview.GetStatus() != Status::kNotExists) {
    return matview.GetStatus();
  }
  const std::string key = ViewKey(name);
  const auto existing_view = functions_.ReadVisible(ctx.txn_, key);
  if (existing_view.HasValue()) {
    if (!replace_existing) {
      return StatusError(StatusCode::kAlreadyExists,
                         "view " + std::string(name) + " already exists");
    }
  } else if (existing_view.GetStatus() != Status::kNotExists) {
    return existing_view.GetStatus();
  }
  std::string lowered(name);
  for (char& c : lowered) {
    c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
  }
  std::vector<std::string> names;
  StatusOr<std::string> index =
      functions_.ReadVisible(ctx.txn_, std::string(kViewIndexKey));
  std::optional<std::string_view> previous_index;
  if (index.HasValue()) {
    previous_index = index.Value();
    ASSIGN_OR_RETURN(std::vector<std::string>, decoded,
                     DecodeViewIndex(index.Value()));
    names = std::move(decoded);
  } else if (index.GetStatus() != Status::kNotExists) {
    return index.GetStatus();
  }
  // Update the view name index before mutating the definition key so an index
  // write failure (e.g. kNoSpace) cannot leave a half-applied definition in
  // the transaction's write set.
  const bool index_changed = std::ranges::find(names, lowered) == names.end();
  if (index_changed) {
    names.push_back(lowered);
    Status stored = WriteViewIndex(functions_, ctx, names, previous_index);
    if (stored != Status::kSuccess) {
      MarkCatalogMutated(ctx);
      return stored;
    }
  }
  Status existing = functions_.Delete(ctx.txn_, key);
  if (existing != Status::kSuccess && existing != Status::kNotExists) {
    if (index_changed) {
      if (previous_index.has_value()) {
        const Status del_ignored =
            functions_.Delete(ctx.txn_, std::string(kViewIndexKey));
        const Status ins_ignored = functions_.Insert(
            ctx.txn_, std::string(kViewIndexKey), std::string(*previous_index));
        static_cast<void>(del_ignored);
        static_cast<void>(ins_ignored);
      } else {
        const Status del_ignored =
            functions_.Delete(ctx.txn_, std::string(kViewIndexKey));
        static_cast<void>(del_ignored);
      }
      MarkCatalogMutated(ctx);
    }
    return existing;
  }
  Status inserted = functions_.Insert(ctx.txn_, key, std::string(query_text));
  if (inserted != Status::kSuccess) {
    if (existing_view.HasValue()) {
      const Status restore_ignored =
          functions_.Insert(ctx.txn_, key, existing_view.Value());
      static_cast<void>(restore_ignored);
    }
    if (index_changed) {
      if (previous_index.has_value()) {
        const Status del_ignored =
            functions_.Delete(ctx.txn_, std::string(kViewIndexKey));
        const Status ins_ignored = functions_.Insert(
            ctx.txn_, std::string(kViewIndexKey), std::string(*previous_index));
        static_cast<void>(del_ignored);
        static_cast<void>(ins_ignored);
      } else {
        const Status del_ignored =
            functions_.Delete(ctx.txn_, std::string(kViewIndexKey));
        static_cast<void>(del_ignored);
      }
    }
    MarkCatalogMutated(ctx);
    return inserted;
  }
  // T485: defer the SchemaEpoch() advance until commit (and invalidate on
  // abort).
  MarkCatalogMutated(ctx);
  return Status::kSuccess;
}

StatusOr<std::string> Database::GetViewDefinition(TransactionContext& ctx,
                                                  std::string_view name) {
  StatusOr<std::string> value = functions_.ReadVisible(ctx.txn_, ViewKey(name));
  if (value.GetStatus() != Status::kSuccess &&
      value.GetStatus() != Status::kNotExists) {
    return value.GetStatus();
  }
  if (value.GetStatus() == Status::kNotExists) {
    return Status::kNotExists;
  }
  return value.MoveValue();
}

Status Database::DeleteViewDefinition(TransactionContext& ctx,
                                      std::string_view name) {
  std::scoped_lock lock(catalog_mu_);
  std::string lowered(name);
  for (char& c : lowered) {
    c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
  }
  StatusOr<std::string> index =
      functions_.ReadVisible(ctx.txn_, std::string(kViewIndexKey));
  if (!index.HasValue() && index.GetStatus() != Status::kNotExists) {
    return index.GetStatus();
  }
  std::vector<std::string> names;
  std::optional<std::string_view> previous_index;
  if (index.HasValue()) {
    previous_index = index.Value();
    ASSIGN_OR_RETURN(std::vector<std::string>, decoded,
                     DecodeViewIndex(index.Value()));
    names = std::move(decoded);
  }
  const size_t erased = std::erase(names, lowered);
  if (erased > 0) {
    Status stored = WriteViewIndex(functions_, ctx, names, previous_index);
    if (stored != Status::kSuccess) {
      MarkCatalogMutated(ctx);
      return stored;
    }
  }
  Status deleted = functions_.Delete(ctx.txn_, ViewKey(name));
  if (deleted != Status::kSuccess && deleted != Status::kNotExists) {
    if (erased > 0 && previous_index.has_value()) {
      const Status del_ignored =
          functions_.Delete(ctx.txn_, std::string(kViewIndexKey));
      const Status ins_ignored = functions_.Insert(
          ctx.txn_, std::string(kViewIndexKey), std::string(*previous_index));
      static_cast<void>(del_ignored);
      static_cast<void>(ins_ignored);
    }
    MarkCatalogMutated(ctx);
    return deleted;
  }
  // T485: a dropped view changes what SELECTs against its name resolve to;
  // advance the epoch on commit (and invalidate on abort).
  MarkCatalogMutated(ctx);
  return Status::kSuccess;
}

StatusOr<std::vector<std::string>> Database::ListViewDefinitions(
    TransactionContext& ctx) {
  StatusOr<std::string> index =
      functions_.ReadVisible(ctx.txn_, std::string(kViewIndexKey));
  if (index.GetStatus() == Status::kNotExists) {
    return std::vector<std::string>{};
  }
  if (!index.HasValue()) {
    return index.GetStatus();
  }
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
    return StatusError(StatusCode::kInvalidArgument,
                       "RENAME TO requires a non-empty name");
  }
  if (IsTempTablePhysicalName(AsciiToLower(target)) &&
      !(IsTempTablePhysicalName(AsciiToLower(canonical)) &&
        ConsumeMintedTempTablePhysicalName(target))) {
    return StatusError(StatusCode::kInvalidArgument,
                       "table name prefix " +
                           std::string(kTempTablePhysicalPrefix) +
                           " is reserved for internal temporary tables");
  }
  if (EqualsIgnoreCase(target, canonical)) {
    // Renaming to the same (case-variant) name keeps the canonical spelling
    // stable; nothing to move.
    return Status::kSuccess;
  }
  // Reject renaming a table whose drop is already in flight and keep a
  // short-lived lease across RenameTable so DropTable cannot quiesce
  // mid-rename. Registering the incarnation for PreCommit liveness verification
  // prevents a later DropTable from committing before this transaction and
  // letting our target catalog entry resurrect freed pages.
  StatusOr<TableLease> rename_lease = tbl.AcquireLease(ctx.txn_.ID());
  if (!rename_lease.HasValue()) {
    return StatusError(
        StatusCode::kConflicts,
        "cannot rename table " + canonical + " because it is being dropped");
  }
  ctx.txn_.AddLiveIncarnationCheck(tbl.incarnation_state_);
  // Target existence must be checked case-insensitively (same reasoning as
  // CreateTable).
  {
    BPlusTreeIterator iter = catalog_.Begin(ctx.txn_);
    for (; iter.IsValid(); ++iter) {
      const std::string& name = iter.Key();
      if (name.size() == target.size() &&
          std::equal(name.begin(), name.end(), target.begin(),
                     [](char a, char b) {
                       return std::tolower(static_cast<unsigned char>(a)) ==
                              std::tolower(static_cast<unsigned char>(b));
                     })) {
        return StatusError(StatusCode::kAlreadyExists,
                           "table " + target + " already exists");
      }
    }
    RETURN_IF_FAIL(iter.GetStatus());
  }
  // Views and materialized views share the object-name namespace with tables
  // during FROM resolution (ViewRegistry is consulted first).
  const auto view = GetViewDefinition(ctx, target);
  if (view.HasValue()) {
    return StatusError(StatusCode::kAlreadyExists,
                       "view " + target + " already exists");
  }
  if (view.GetStatus() != Status::kNotExists) {
    return view.GetStatus();
  }
  const auto matview = GetMaterializedViewDefinition(ctx, target);
  if (matview.HasValue()) {
    return StatusError(StatusCode::kAlreadyExists,
                       "materialized view " + target + " already exists");
  }
  if (matview.GetStatus() != Status::kNotExists) {
    return matview.GetStatus();
  }
  // A FOREIGN KEY stores its parent table name as a
  // string; renaming the parent would silently dangle it (DropTable refuses
  // for the same reason).
  {
    BPlusTreeIterator iter = catalog_.Begin(ctx.txn_);
    for (; iter.IsValid(); ++iter) {
      Table other;
      if (!Deserialize(iter.Value(), &other)) {
        return Status::kCorrupt;
      }
      const Schema& other_schema = other.GetSchema();
      for (slot_t i = 0; i < other_schema.ColumnCount(); ++i) {
        const Constraint& constraint =
            other_schema.GetColumn(i).GetConstraint();
        if (constraint.ctype != Constraint::kForeign) {
          continue;
        }
        std::string parent_table;
        std::vector<std::string> parent_columns;
        if (!ParseForeignKeyReference(constraint, &parent_table,
                                      &parent_columns)) {
          continue;
        }
        if (EqualsIgnoreCase(parent_table, canonical)) {
          return StatusError(StatusCode::kConflicts,
                             "cannot rename table " + canonical +
                                 " because table " +
                                 std::string(other_schema.Name()) +
                                 " has a FOREIGN KEY referencing it");
        }
      }
    }
    RETURN_IF_FAIL(iter.GetStatus());
  }
  // Persistent views store their defining SQL text by table name; reject a
  // rename that would silently leave a view dangling (matching FK policy).
  {
    ASSIGN_OR_RETURN(std::vector<std::string>, view_names,
                     ListViewDefinitions(ctx));
    for (const std::string& view_name : view_names) {
      const auto def = GetViewDefinition(ctx, view_name);
      if (def.GetStatus() == Status::kNotExists) {
        continue;
      }
      if (!def.HasValue()) {
        return def.GetStatus();
      }
      if (ViewSqlReferencesTable(def.Value(), canonical)) {
        std::string msg = "cannot rename table ";
        msg += canonical;
        msg += " because view ";
        msg += view_name;
        msg += " references it";
        return StatusError(StatusCode::kConflicts, std::move(msg));
      }
    }
    ASSIGN_OR_RETURN(std::vector<std::string>, mv_names,
                     ListMaterializedViewDefinitions(ctx));
    for (const std::string& mv_name : mv_names) {
      if (EqualsIgnoreCase(mv_name, canonical)) {
        continue;
      }
      const auto def = GetMaterializedViewDefinition(ctx, mv_name);
      if (def.GetStatus() == Status::kNotExists) {
        continue;
      }
      if (!def.HasValue()) {
        return def.GetStatus();
      }
      if (ViewSqlReferencesTable(def.Value(), canonical)) {
        std::string msg = "cannot rename table ";
        msg += canonical;
        msg += " because materialized view ";
        msg += mv_name;
        msg += " references it";
        return StatusError(StatusCode::kConflicts, std::move(msg));
      }
    }
  }
  Table renamed = tbl;
  renamed.schema_ = tbl.GetSchema().WithName(target);
  // Resolve statistics while the old catalog name still exists. Looking
  // them up after deleting it made migration depend on a warm thread cache.
  ASSIGN_OR_RETURN(TableStatistics, renamed_stats,
                   GetStatistics(ctx, canonical));
  // A materialized view is a table plus a defining-text record under the old
  // name. Keep them in sync: migrate the definition with the rename so DROP
  // MATERIALIZED VIEW keeps working on the new name and a new object can take
  // the old name.
  StatusOr<std::string> mv_definition =
      GetMaterializedViewDefinition(ctx, canonical);
  if (mv_definition.GetStatus() != Status::kSuccess &&
      mv_definition.GetStatus() != Status::kNotExists) {
    return mv_definition.GetStatus();
  }
  const bool has_mv_definition = mv_definition.HasValue();
  const std::string mv_text =
      has_mv_definition ? std::move(mv_definition.Value()) : std::string();
  ASSIGN_OR_RETURN(std::string, original_encoded, TryEncode(tbl));
  ASSIGN_OR_RETURN(std::string, encoded, TryEncode(renamed));

  bool catalog_target_inserted = false;
  bool catalog_old_deleted = false;
  bool mv_target_inserted = false;
  bool mv_old_deleted = false;
  bool stats_target_written = false;
  bool stats_old_mutated = false;

  const auto unwind_rename = [&](Status failure) -> Status {
    const auto record_cleanup = [&](std::string_view operation,
                                    const Status& status) {
      if (status != Status::kSuccess) {
        LOG(WARN) << "RenameTable compensation " << operation
                  << " failed: " << status;
        ctx.txn_.MarkFailed();
      }
    };
    if (stats_old_mutated) {
      record_cleanup("restore old statistics",
                     WriteSplitStatistics(statistics_, ctx.txn_, canonical,
                                          renamed_stats));
    }
    if (stats_target_written) {
      for (size_t column = 0; column < renamed_stats.Columns(); ++column) {
        const Status st = statistics_.Delete(
            ctx.txn_, StatisticsColumnKey(target, static_cast<slot_t>(column)));
        if (st != Status::kNotExists) {
          record_cleanup("delete target column statistics", st);
        }
      }
      const Status st = statistics_.Delete(ctx.txn_, target);
      if (st != Status::kNotExists) {
        record_cleanup("delete target statistics", st);
      }
    }
    if (mv_old_deleted) {
      record_cleanup(
          "restore old mv definition",
          functions_.Insert(ctx.txn_, MaterializedViewKey(canonical), mv_text));
    }
    if (mv_target_inserted) {
      const Status st =
          functions_.Delete(ctx.txn_, MaterializedViewKey(target));
      if (st != Status::kNotExists) {
        record_cleanup("delete target mv definition", st);
      }
    }
    if (catalog_old_deleted) {
      record_cleanup("restore old catalog entry",
                     catalog_.Insert(ctx.txn_, canonical, original_encoded));
    }
    if (catalog_target_inserted) {
      const Status st = catalog_.Delete(ctx.txn_, target);
      if (st != Status::kNotExists) {
        record_cleanup("delete target catalog entry", st);
      }
    }
    MarkCatalogMutated(ctx);
    return failure;
  };

  if (const Status st = catalog_.Insert(ctx.txn_, target, encoded); !st.ok()) {
    return st;
  }
  catalog_target_inserted = true;
  if (const Status st = catalog_.Delete(ctx.txn_, canonical); !st.ok()) {
    return unwind_rename(st);
  }
  catalog_old_deleted = true;
  if (has_mv_definition) {
    // Directly use functions_ here: the Put/Delete helpers take catalog_mu_,
    // which RenameTable already holds (non-recursive -> deadlock).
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
  }
  // Statistics entries are keyed by the canonical table name; carry them to
  // the new name so ANALYZE results survive a rename.
  {
    if (const Status st =
            WriteSplitStatistics(statistics_, ctx.txn_, target, renamed_stats);
        !st.ok()) {
      stats_target_written = true;
      return unwind_rename(st);
    }
    stats_target_written = true;
    for (size_t column = 0; column < renamed_stats.Columns(); ++column) {
      const Status deleted = statistics_.Delete(
          ctx.txn_,
          StatisticsColumnKey(canonical, static_cast<slot_t>(column)));
      if (deleted == Status::kSuccess) {
        stats_old_mutated = true;
      } else if (deleted != Status::kNotExists) {
        return unwind_rename(deleted);
      }
    }
    const Status deleted = statistics_.Delete(ctx.txn_, canonical);
    if (deleted == Status::kSuccess) {
      stats_old_mutated = true;
    } else if (deleted != Status::kNotExists) {
      return unwind_rename(deleted);
    }
  }
  // This map is procedural (not transactional): only rebind the incarnation
  // after every fallible catalog/statistics update has succeeded, so a failure
  // cannot leave the new name bound while the WAL rolls the catalog back.
  // Keep `canonical` aliased to `renamed_incarnation` until commit so
  // concurrent readers of the still-committed old catalog entry bind the real
  // incarnation instead of forging a split one (and avoiding iterator
  // invalidation from erasing after rehash).
  std::shared_ptr<TableIncarnation> renamed_incarnation;
  {
    // RenameTable holds catalog_mu_ for its whole body; the incarnation
    // registry is always taken below it (docs/lock_order.md rule 1a), never
    // in the reverse order.
    std::shared_lock incarnation_lock(table_incarnations_mu_);
    auto state = table_incarnations_.find(canonical);
    if (state != table_incarnations_.end()) {
      renamed_incarnation = state->second;
    }
  }
  if (renamed_incarnation != nullptr && target != canonical) {
    BindPendingIncarnation(ctx.txn_, target, renamed_incarnation);
    std::vector<slot_t> vsplit_cols;
    const Schema& rename_schema = tbl.GetSchema();
    for (slot_t c = 0; c < rename_schema.ColumnCount(); ++c) {
      if (rename_schema.GetColumn(c).IsVector()) {
        vsplit_cols.push_back(c);
      }
    }
    class TableRenameFinishHook final : public TransactionFinishHook {
     public:
      TableRenameFinishHook(Database* db, std::string old_name,
                            std::string new_name,
                            std::shared_ptr<TableIncarnation> incarnation,
                            std::vector<slot_t> vsplit_cols)
          : db_(db),
            old_name_(std::move(old_name)),
            new_name_(std::move(new_name)),
            incarnation_(std::move(incarnation)),
            vsplit_cols_(std::move(vsplit_cols)) {}

      void OnTransactionFinished(TransactionStatus status) noexcept override {
        if (db_ == nullptr || incarnation_ == nullptr ||
            old_name_ == new_name_) {
          return;
        }
        if (status != TransactionStatus::kCommitted) {
          // Target incarnation restoration on abort is handled by
          // BindPendingIncarnation's transaction-scoped finish hook.
          return;
        }
        try {
          {
            std::scoped_lock incarnation_lock(db_->table_incarnations_mu_);
            auto old_it = db_->table_incarnations_.find(old_name_);
            if (old_it != db_->table_incarnations_.end() &&
                old_it->second == incarnation_) {
              db_->table_incarnations_.erase(old_it);
            }
            incarnation_->SetSplitVectorBuiltGen(
                std::numeric_limits<uint64_t>::max());
            for (const slot_t col_idx : vsplit_cols_) {
              incarnation_->SetSplitVectorReaderRaw(
                  static_cast<uint32_t>(col_idx), nullptr);
            }
            if (db_->storage_ != nullptr) {
              incarnation_->SetSplitVectorPrefix(db_->storage_->DBName() +
                                                 ".vsplit." + new_name_ + ".");
            }
          }
          if (db_->storage_ != nullptr && !vsplit_cols_.empty()) {
            const std::string old_prefix =
                db_->storage_->DBName() + ".vsplit." + old_name_ + ".";
            for (const slot_t col_idx : vsplit_cols_) {
              const std::string old_path = old_prefix + std::to_string(col_idx);
              std::error_code ec;
              std::filesystem::remove(old_path, ec);
              std::filesystem::remove(old_path + ".tmp", ec);
            }
          }
        } catch (...) {  // NOLINT(bugprone-empty-catch): noexcept finish hook
        }
      }

     private:
      Database* db_;
      std::string old_name_;
      std::string new_name_;
      std::shared_ptr<TableIncarnation> incarnation_;
      std::vector<slot_t> vsplit_cols_;
    };
    ctx.txn_.AddFinishHook(std::make_shared<TableRenameFinishHook>(
        this, canonical, target, std::move(renamed_incarnation),
        std::move(vsplit_cols)));
  }
  ctx.EraseCachedRelation(canonical);
  ctx.EraseCachedRelation(target);
  // Like CreateIndex: the catalog/stats rename is buffered in this txn.
  // Advance the epoch on commit (and invalidate on abort).
  MarkCatalogMutated(ctx);
  return Status::kSuccess;
}

Status Database::RenameColumn(TransactionContext& ctx,
                              std::string_view table_name,
                              std::string_view old_column,
                              std::string_view new_column) {
  if (new_column.empty()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "RENAME COLUMN requires a non-empty new name");
  }
  std::scoped_lock lock(catalog_mu_);
  ASSIGN_OR_RETURN(Table, tbl, GetTable(ctx, table_name));
  const std::string canonical(tbl.GetSchema().Name());
  const ColumnName wanted("", old_column);
  const int offset = tbl.GetSchema().Offset(wanted);
  if (offset < 0) {
    return StatusError(
        StatusCode::kNotExists,
        "column " + std::string(old_column) + " not found in " + canonical);
  }
  for (size_t i = 0; i < tbl.GetSchema().ColumnCount(); ++i) {
    if (std::cmp_equal(i, offset)) {
      continue;
    }
    if (EqualsIgnoreCase(tbl.GetSchema().GetColumn(i).Name().name,
                         new_column)) {
      return StatusError(StatusCode::kAlreadyExists,
                         "column " + std::string(new_column) +
                             " already exists in " + canonical);
    }
  }
  // Reference payloads name parent columns. Match RenameTable's policy:
  // reject a rename that would leave another constraint dangling.
  {
    BPlusTreeIterator iter = catalog_.Begin(ctx.txn_);
    for (; iter.IsValid(); ++iter) {
      Table other;
      if (!Deserialize(iter.Value(), &other)) {
        return Status::kCorrupt;
      }
      const Schema& other_schema = other.GetSchema();
      for (size_t i = 0; i < other_schema.ColumnCount(); ++i) {
        const Column& column = other_schema.GetColumn(i);
        std::string parent_table;
        std::vector<std::string> parent_columns;
        if (!ParseForeignKeyReference(column.GetConstraint(), &parent_table,
                                      &parent_columns) ||
            !EqualsIgnoreCase(parent_table, canonical)) {
          continue;
        }
        if (!EqualsIgnoreCase(old_column, new_column) &&
            (parent_columns.empty() ||
             std::ranges::any_of(parent_columns, [&](const std::string& name) {
               return EqualsIgnoreCase(name, old_column);
             }))) {
          return StatusError(StatusCode::kConflicts,
                             "cannot rename column " + std::string(old_column) +
                                 " because a FOREIGN KEY references it");
        }
      }
    }
    RETURN_IF_FAIL(iter.GetStatus());
  }
  // Persistent views store their defining SQL text by table name; reject a
  // rename that would silently leave a view dangling (matching FK policy).
  // Case-only renames preserve SQL identifier resolution and cannot dangle.
  if (!EqualsIgnoreCase(old_column, new_column)) {
    ASSIGN_OR_RETURN(std::vector<std::string>, view_names,
                     ListViewDefinitions(ctx));
    for (const std::string& view_name : view_names) {
      const auto def = GetViewDefinition(ctx, view_name);
      if (def.GetStatus() == Status::kNotExists) {
        continue;
      }
      if (!def.HasValue()) {
        return def.GetStatus();
      }
      if (ViewSqlReferencesColumn(def.Value(), canonical, old_column)) {
        return StatusError(StatusCode::kConflicts,
                           "cannot rename column " + std::string(old_column) +
                               " because view " + view_name + " references it");
      }
    }
    ASSIGN_OR_RETURN(std::vector<std::string>, mv_names,
                     ListMaterializedViewDefinitions(ctx));
    for (const std::string& mv_name : mv_names) {
      if (EqualsIgnoreCase(mv_name, canonical)) {
        continue;
      }
      const auto def = GetMaterializedViewDefinition(ctx, mv_name);
      if (def.GetStatus() == Status::kNotExists) {
        continue;
      }
      if (!def.HasValue()) {
        return def.GetStatus();
      }
      if (ViewSqlReferencesColumn(def.Value(), canonical, old_column)) {
        return StatusError(StatusCode::kConflicts,
                           "cannot rename column " + std::string(old_column) +
                               " because materialized view " + mv_name +
                               " references it");
      }
    }
  }
  Table renamed = tbl;
  renamed.schema_ = tbl.GetSchema().WithRenamedColumn(
      static_cast<size_t>(offset), new_column);
  ASSIGN_OR_RETURN(std::string, encoded, TryEncode(renamed));
  RETURN_IF_FAIL(catalog_.Update(ctx.txn_, canonical, encoded));
  ctx.EraseCachedRelation(canonical);
  MarkCatalogMutated(ctx);
  return Status::kSuccess;
}

Status Database::CreateIndex(TransactionContext& ctx,
                             std::string_view schema_name,
                             const IndexSchema& idx) {
  if (idx.name_.size() > std::numeric_limits<bin_size_t>::max()) {
    return StatusError(StatusCode::kTooBigData,
                       "index name too long to encode");
  }
  // Run table lookup, full scan, and LSM index build outside catalog_mu_ so
  // concurrent DDL/ANALYZE/function registration on unrelated tables are not
  // blocked across the build scan (DB-04, matching CreateVectorIndex).
  const uint64_t before_schema_epoch = SchemaEpoch();
  ASSIGN_OR_RETURN(Table, tbl, GetTable(ctx, schema_name));
  const auto has_duplicate_index_name = [&](const Table& t) -> bool {
    for (size_t i = 0; i < t.IndexCount(); ++i) {
      if (EqualsIgnoreCase(t.GetIndex(i).sc_.name_, idx.name_)) {
        return true;
      }
    }
    for (size_t i = 0; i < t.SearchIndexCount(); ++i) {
      if (EqualsIgnoreCase(t.GetSearchIndex(i).sc_.name_, idx.name_)) {
        return true;
      }
    }
    for (size_t i = 0; i < t.VectorIndexCount(); ++i) {
      if (EqualsIgnoreCase(t.GetVectorIndex(i).sc.name_, idx.name_)) {
        return true;
      }
    }
    return false;
  };
  if (has_duplicate_index_name(tbl)) {
    return StatusError(StatusCode::kAlreadyExists,
                       "index already exists: " + idx.name_);
  }
  // Serialize catalog/cache updates under the canonical name: a differently
  // cased reference used to write a second, unreachable catalog entry.
  const std::string canonical(tbl.GetSchema().Name());
  const uint64_t pre_build_incarnation = tbl.incarnation_;
  std::shared_ptr<TableIncarnation> incarnation = tbl.IncarnationState();
  // CREATE SEARCH INDEX lands in Table::search_indexes_ (kSearchBigram).
  const bool search = idx.IsSearch();
  RETURN_IF_FAIL(search ? tbl.CreateSearchIndex(ctx.txn_, idx)
                        : tbl.CreateIndex(ctx.txn_, idx));
  const page_id_t created_root =
      search ? tbl.GetSearchIndex(tbl.SearchIndexCount() - 1).Root()
             : tbl.GetIndex(tbl.IndexCount() - 1).Root();
  {
    std::function<void()> hook;
    {
      std::scoped_lock hook_lock(test_hook_mu_);
      hook = before_create_index_catalog_commit_hook_for_test_;
    }
    if (hook) {
      hook();
    }
  }
  bool need_unwind = false;
  bool catalog_updated = false;
  Status failure_status = Status::kSuccess;
  {
    std::scoped_lock lock(catalog_mu_);
    if (ctx.txn_.HasOtherCatalogDirtyTransactions()) {
      need_unwind = true;
      failure_status =
          StatusError(StatusCode::kConflicts,
                      "concurrent DDL in progress while creating index; retry");
    } else if (incarnation != nullptr &&
               !incarnation->IsLiveOrDroppedBy(ctx.txn_.ID())) {
      need_unwind = true;
      failure_status =
          StatusError(StatusCode::kConflicts,
                      "table is being dropped while creating index; retry");
    } else if (ctx.txn_.IsCatalogDirty()) {
      if (SchemaEpoch() != before_schema_epoch) {
        need_unwind = true;
        failure_status = StatusError(
            StatusCode::kConflicts,
            "catalog changed concurrently while creating index; retry");
      }
    } else {
      TransactionContext fresh_ctx = BeginReadOnlyContext();
      StatusOr<Table> latest_or = GetTable(fresh_ctx, canonical);
      auto matches_pre_build = [&](const Table& latest) -> bool {
        if (latest.FirstPageId() != tbl.FirstPageId() ||
            latest.IncarnationState() != incarnation ||
            latest.incarnation_ != pre_build_incarnation ||
            latest.GetSchema() != tbl.GetSchema() ||
            latest.VectorIndexCount() != tbl.VectorIndexCount() ||
            latest.IndexCount() + (search ? 0U : 1U) != tbl.IndexCount() ||
            latest.SearchIndexCount() + (search ? 1U : 0U) !=
                tbl.SearchIndexCount() ||
            has_duplicate_index_name(latest)) {
          return false;
        }
        for (size_t i = 0; i < latest.IndexCount(); ++i) {
          if (latest.GetIndex(i).Root() != tbl.GetIndex(i).Root() ||
              latest.GetIndex(i).sc_ != tbl.GetIndex(i).sc_) {
            return false;
          }
        }
        for (size_t i = 0; i < latest.SearchIndexCount(); ++i) {
          if (latest.GetSearchIndex(i).Root() != tbl.GetSearchIndex(i).Root() ||
              latest.GetSearchIndex(i).sc_ != tbl.GetSearchIndex(i).sc_) {
            return false;
          }
        }
        for (size_t i = 0; i < latest.VectorIndexCount(); ++i) {
          if (latest.GetVectorIndex(i).sc != tbl.GetVectorIndex(i).sc) {
            return false;
          }
        }
        return true;
      };
      if (!latest_or.HasValue() || !matches_pre_build(latest_or.Value())) {
        need_unwind = true;
        failure_status = StatusError(
            StatusCode::kConflicts,
            "table metadata changed concurrently while creating index; retry");
      }
    }
    if (!need_unwind) {
      if (incarnation != nullptr) {
        ctx.txn_.AddLiveIncarnationCheck(incarnation);
      }
      tbl.incarnation_ = SchemaEpoch();
      StatusOr<std::string> encoded_or = TryEncode(tbl);
      if (!encoded_or.HasValue()) {
        need_unwind = true;
        failure_status = encoded_or.GetStatus();
      } else if (const Status st =
                     catalog_.Update(ctx.txn_, canonical, encoded_or.Value());
                 !st.ok()) {
        need_unwind = true;
        failure_status = st;
        catalog_updated = true;
      } else {
        // Refresh the cached image so later inserts maintain the new index.
        {
          std::scoped_lock cache_lock(ctx.CacheMutex());
          EraseCaseVariants(ctx.tables_, canonical);
          ctx.tables_[AsciiToLower(canonical)] =
              std::make_shared<Table>(std::move(tbl));
        }
        // New access paths may change plan choices; invalidate compiled plans
        // on commit (and on abort).
        MarkCatalogMutated(ctx);
      }
    }
  }
  if (need_unwind) {
    // Destroy the uncommitted index outside catalog_mu_ under its index write
    // gate (docs/lock_order.md rule 3).
    auto guard = ctx.txn_.AcquireIndexWriteGuard(created_root);
    const Status destroy_st = LsmIndex(created_root).Destroy(ctx.txn_);
    if (destroy_st != Status::kSuccess) {
      LOG(WARN) << "CreateIndex compensation failed to destroy index root "
                << created_root << ": " << destroy_st;
      ctx.txn_.MarkFailed();
    }
    if (catalog_updated) {
      MarkCatalogMutated(ctx);
    }
    return failure_status;
  }
  return Status::kSuccess;
}

Status Database::CreateVectorIndex(TransactionContext& ctx,
                                   std::string_view schema_name,
                                   const IndexSchema& idx,
                                   const HnswParams& params) {
  if (idx.name_.size() > std::numeric_limits<bin_size_t>::max()) {
    return StatusError(StatusCode::kTooBigData,
                       "index name too long to encode");
  }
  // Run table lookup, full scan, and HNSW build outside catalog_mu_ so
  // concurrent catalog operations are not blocked by the index build.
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

  {
    std::scoped_lock lock(catalog_mu_);
    if (ctx.txn_.HasOtherCatalogDirtyTransactions()) {
      return StatusError(
          StatusCode::kConflicts,
          "concurrent DDL in progress while creating vector index; retry");
    }
    if (ctx.txn_.IsCatalogDirty()) {
      if (SchemaEpoch() != before_schema_epoch) {
        return StatusError(
            StatusCode::kConflicts,
            "catalog changed concurrently while creating vector index; retry");
      }
    } else {
      // Re-read the latest committed table metadata so we never clobber a
      // concurrent DDL (CREATE/DROP INDEX, RENAME COLUMN, DROP TABLE, etc.)
      // that committed before or during the HNSW build.
      TransactionContext fresh_ctx = BeginReadOnlyContext();
      StatusOr<Table> latest_or = GetTable(fresh_ctx, canonical);
      auto matches_pre_build = [&](const Table& latest) -> bool {
        if (latest.FirstPageId() != tbl.FirstPageId() ||
            latest.IncarnationState() != incarnation ||
            latest.incarnation_ != pre_build_incarnation ||
            latest.GetSchema() != tbl.GetSchema() ||
            latest.IndexCount() != tbl.IndexCount() ||
            latest.SearchIndexCount() != tbl.SearchIndexCount() ||
            latest.VectorIndexCount() + 1 != tbl.VectorIndexCount()) {
          return false;
        }
        for (size_t i = 0; i < tbl.IndexCount(); ++i) {
          if (latest.GetIndex(i).Root() != tbl.GetIndex(i).Root() ||
              latest.GetIndex(i).sc_ != tbl.GetIndex(i).sc_) {
            return false;
          }
        }
        for (size_t i = 0; i < tbl.SearchIndexCount(); ++i) {
          if (latest.GetSearchIndex(i).Root() != tbl.GetSearchIndex(i).Root() ||
              latest.GetSearchIndex(i).sc_ != tbl.GetSearchIndex(i).sc_) {
            return false;
          }
        }
        for (size_t i = 0; i < latest.VectorIndexCount(); ++i) {
          if (latest.GetVectorIndex(i).sc != tbl.GetVectorIndex(i).sc) {
            return false;
          }
        }
        return true;
      };
      if (!latest_or.HasValue() || !matches_pre_build(latest_or.Value())) {
        return StatusError(
            StatusCode::kConflicts,
            "table metadata changed concurrently while creating vector index; "
            "retry");
      }
    }
    if (incarnation != nullptr) {
      ctx.txn_.AddLiveIncarnationCheck(incarnation);
    }
    tbl.incarnation_ = SchemaEpoch();
    ASSIGN_OR_RETURN(std::string, encoded, TryEncode(tbl));
    if (const Status st = catalog_.Update(ctx.txn_, canonical, encoded);
        !st.ok()) {
      MarkCatalogMutated(ctx);
      return st;
    }
    if (incarnation != nullptr && graph != nullptr) {
      class VectorIndexPublishHook final : public TransactionFinishHook {
       public:
        VectorIndexPublishHook(std::shared_ptr<TableIncarnation> inc,
                               std::string name,
                               std::shared_ptr<const HnswIndex> built_graph,
                               uint64_t gen, std::string db_prefix,
                               page_id_t first_pid, uint16_t dim,
                               HnswParams params, Logger* logger)
            : incarnation_(std::move(inc)),
              name_(std::move(name)),
              graph_(std::move(built_graph)),
              generation_(gen),
              db_prefix_(std::move(db_prefix)),
              first_pid_(first_pid),
              dim_(dim),
              params_(params),
              logger_(logger) {}

        void OnTransactionFinished(TransactionStatus status) noexcept override {
          if (status == TransactionStatus::kCommitted &&
              incarnation_ != nullptr && graph_ != nullptr) {
            try {
              incarnation_->SetVectorIndexGraphRaw(name_, graph_, generation_);
              if (logger_ != nullptr && !db_prefix_.empty() &&
                  first_pid_ != 0 &&
                  incarnation_->LayoutGeneration() == generation_) {
                const lsn_t wal_lsn = logger_->BufferedLSN();
                if (wal_lsn > 0 &&
                    incarnation_->LayoutGeneration() == generation_) {
                  const std::string path =
                      Table::HnswSidecarPath(db_prefix_, first_pid_, name_);
                  if (Table::WriteHnswSidecar(path, *graph_, dim_, params_,
                                              static_cast<uint64_t>(wal_lsn))
                          .ok() &&
                      incarnation_->LayoutGeneration() != generation_) {
                    std::error_code ec;
                    std::filesystem::remove(path, ec);
                  }
                }
              }
            } catch (...) {
              // Cache publication is best-effort; VectorSearch rebuilds on
              // miss.
              return;
            }
          }
        }

       private:
        std::shared_ptr<TableIncarnation> incarnation_;
        std::string name_;
        std::shared_ptr<const HnswIndex> graph_;
        uint64_t generation_{0};
        std::string db_prefix_;
        page_id_t first_pid_{0};
        uint16_t dim_{0};
        HnswParams params_{};
        Logger* logger_{nullptr};
      };
      ctx.txn_.AddFinishHook(std::make_shared<VectorIndexPublishHook>(
          std::move(incarnation), std::move(index_name), std::move(graph),
          generation, storage_ != nullptr ? storage_->DBName() : std::string(),
          table_first_pid, vec_dim, vec_params,
          storage_ != nullptr ? storage_->logger_.get() : nullptr));
    }
    {
      std::scoped_lock cache_lock(ctx.CacheMutex());
      EraseCaseVariants(ctx.tables_, canonical);
      ctx.tables_[AsciiToLower(canonical)] =
          std::make_shared<Table>(std::move(tbl));
    }
    MarkCatalogMutated(ctx);
  }
  return Status::kSuccess;
}

Status Database::DropIndex(TransactionContext& ctx, std::string_view index_name,
                           std::string_view table_name) {
  if (index_name.empty()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "DROP INDEX requires a non-empty index name");
  }
  std::scoped_lock lock(catalog_mu_);

  enum class IndexKind : uint8_t { kRegular, kSearch, kVector };
  struct Match {
    std::string table_canonical;
    IndexKind kind{IndexKind::kRegular};
    size_t offset{0};
  };

  auto inspect_table = [&](const Table& tbl, std::vector<Match>* matches) {
    const std::string canonical(tbl.GetSchema().Name());
    for (size_t i = 0; i < tbl.indexes_.size(); ++i) {
      if (EqualsIgnoreCase(tbl.indexes_[i].sc_.name_, index_name)) {
        matches->push_back(Match{.table_canonical = canonical,
                                 .kind = IndexKind::kRegular,
                                 .offset = i});
      }
    }
    for (size_t i = 0; i < tbl.search_indexes_.size(); ++i) {
      if (EqualsIgnoreCase(tbl.search_indexes_[i].sc_.name_, index_name)) {
        matches->push_back(Match{.table_canonical = canonical,
                                 .kind = IndexKind::kSearch,
                                 .offset = i});
      }
    }
    for (size_t i = 0; i < tbl.vector_indexes_.size(); ++i) {
      if (EqualsIgnoreCase(tbl.vector_indexes_[i].sc.name_, index_name)) {
        matches->push_back(Match{.table_canonical = canonical,
                                 .kind = IndexKind::kVector,
                                 .offset = i});
      }
    }
  };

  std::vector<Match> matches;
  if (!table_name.empty()) {
    StatusOr<Table> tbl_or = GetTable(ctx, table_name);
    if (!tbl_or.HasValue()) {
      if (tbl_or.GetStatus() == Status::kNotExists &&
          tbl_or.GetStatus().GetMessage().empty()) {
        return StatusError(StatusCode::kNotExists,
                           "table " + std::string(table_name) + " not found");
      }
      return tbl_or.GetStatus();
    }
    inspect_table(tbl_or.Value(), &matches);
  } else {
    BPlusTreeIterator iter = catalog_.Begin(ctx.txn_);
    for (; iter.IsValid(); ++iter) {
      Table candidate;
      if (!Deserialize(iter.Value(), &candidate)) {
        return Status::kCorrupt;
      }
      inspect_table(candidate, &matches);
    }
    RETURN_IF_FAIL(iter.GetStatus());
  }

  if (matches.empty()) {
    return StatusError(StatusCode::kNotExists,
                       "index " + std::string(index_name) + " does not exist");
  }
  if (matches.size() > 1) {
    return StatusError(
        StatusCode::kConflicts,
        "index " + std::string(index_name) + " exists on multiple tables");
  }

  const Match& target = matches[0];
  ASSIGN_OR_RETURN(Table, tbl, GetTable(ctx, target.table_canonical));
  const std::string canonical(tbl.GetSchema().Name());
  std::optional<page_id_t> destroy_root;
  std::optional<std::string> dropped_vector_index_name;
  std::shared_ptr<TableIncarnation> dropped_vector_incarnation;
  bool has_remaining_vector_indexes = false;
  switch (target.kind) {
    case IndexKind::kRegular:
      destroy_root = tbl.indexes_[target.offset].Root();
      tbl.indexes_.erase(tbl.indexes_.begin() +
                         static_cast<std::ptrdiff_t>(target.offset));
      break;
    case IndexKind::kSearch:
      destroy_root = tbl.search_indexes_[target.offset].Root();
      tbl.search_indexes_.erase(tbl.search_indexes_.begin() +
                                static_cast<std::ptrdiff_t>(target.offset));
      break;
    case IndexKind::kVector:
      dropped_vector_index_name = tbl.vector_indexes_[target.offset].sc.name_;
      dropped_vector_incarnation = tbl.IncarnationState();
      tbl.vector_indexes_.erase(tbl.vector_indexes_.begin() +
                                static_cast<std::ptrdiff_t>(target.offset));
      has_remaining_vector_indexes = !tbl.vector_indexes_.empty();
      break;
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
  if (dropped_vector_index_name.has_value() &&
      dropped_vector_incarnation != nullptr) {
    class VectorIndexDropHook final : public TransactionFinishHook {
     public:
      VectorIndexDropHook(std::shared_ptr<TableIncarnation> inc,
                          std::string name, bool has_remaining,
                          std::string db_prefix, page_id_t first_pid)
          : incarnation_(std::move(inc)),
            name_(std::move(name)),
            has_remaining_(has_remaining),
            db_prefix_(std::move(db_prefix)),
            first_pid_(first_pid) {}

      void OnTransactionFinished(TransactionStatus status) noexcept override {
        if (status == TransactionStatus::kCommitted &&
            incarnation_ != nullptr) {
          try {
            incarnation_->RemoveVectorIndexGraph(name_, has_remaining_);
            if (!db_prefix_.empty() && first_pid_ != 0) {
              const std::string path =
                  Table::HnswSidecarPath(db_prefix_, first_pid_, name_);
              std::error_code ec;
              std::filesystem::remove(path, ec);
              std::filesystem::remove(path + ".tmp", ec);
            }
          } catch (...) {
            return;
          }
        }
      }

     private:
      std::shared_ptr<TableIncarnation> incarnation_;
      std::string name_;
      bool has_remaining_{false};
      std::string db_prefix_;
      page_id_t first_pid_{0};
    };
    ctx.txn_.AddFinishHook(std::make_shared<VectorIndexDropHook>(
        std::move(dropped_vector_incarnation),
        std::move(*dropped_vector_index_name), has_remaining_vector_indexes,
        storage_ != nullptr ? storage_->DBName() : std::string(),
        tbl.FirstPageId()));
  }
  {
    std::scoped_lock cache_lock(ctx.CacheMutex());
    EraseCaseVariants(ctx.tables_, canonical);
    ctx.tables_[AsciiToLower(canonical)] =
        std::make_shared<Table>(std::move(tbl));
  }
  MarkCatalogMutated(ctx);
  return Status::kSuccess;
}

// #1100: see declaration.  Locking is kept strictly inside the per-database
// incarnation map; TableIncarnation::IsLive takes its own lock afterwards
// (docs/lock_order.md: no nesting between the two).
bool Database::IsCurrentIncarnation(
    std::string_view canonical_name,
    const std::shared_ptr<TableIncarnation>& state) const {
  if (state == nullptr) {
    return false;
  }
  bool bound = false;
  {
    std::shared_lock incarnation_lock(table_incarnations_mu_);
    auto it = table_incarnations_.find(canonical_name);
    bound = it != table_incarnations_.end() && it->second == state;
  }
  return bound && state->IsLive();
}

StatusOr<Function> Database::GetOrAddFunction(TransactionContext& ctx,
                                              std::string_view function_name,
                                              int argument_count) {
  if (argument_count < 0) {
    return StatusError(StatusCode::kInvalidArgument,
                       "function argument count must not be negative");
  }
  // Decode a serialized Function and extract its stored arity so overloads
  // (different argument_count for the same function name) are distinguished
  // without silently returning a mismatched arity.
  const auto decode_function_arity = [](std::string_view payload,
                                        int* arity_out) -> bool {
    detail::StringViewBuffer buf(payload);
    std::istream ss(&buf);
    Decoder ext(ss);
    std::string decoded_name;
    std::vector<Type> decoded_args;
    Type decoded_ret;
    int64_t decoded_arity = 0;
    try {
      ext >> decoded_name >> decoded_args >> decoded_ret >> decoded_arity;
    } catch (const std::exception&) {
      return false;
    }
    if (ss.fail() || !ext.AtEnd() || decoded_arity < 0 ||
        decoded_arity > std::numeric_limits<int>::max() ||
        (!decoded_args.empty() &&
         static_cast<size_t>(decoded_arity) != decoded_args.size())) {
      return false;
    }
    *arity_out = static_cast<int>(decoded_arity);
    return true;
  };
  // Same TOCTOU shape as CreateTable: hold the catalog mutex across the
  // Read→Insert pair so concurrent registrations cannot both take the
  // insert path. GoogleSQL function identifiers are case-insensitive, so
  // normalize new keys and key overloads by (canonical_name, argument_count)
  // while recognizing any legacy single-arity key whose arity matches.
  std::scoped_lock lock(catalog_mu_);
  std::string canonical_name(function_name);
  std::transform(
      canonical_name.begin(), canonical_name.end(), canonical_name.begin(),
      [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
  constexpr std::string_view kFunctionOverloadPrefix = "__tinylamb_fn__:";
  const std::string overload_key = std::string(kFunctionOverloadPrefix) +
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
        if (key.starts_with(kFunctionOverloadPrefix) ||
            key.starts_with(kMaterializedViewKeyPrefix) ||
            key.starts_with(kViewKeyPrefix) || key == kViewIndexKey) {
          continue;
        }
        if (key.size() == canonical_name.size() &&
            std::equal(key.begin(), key.end(), canonical_name.begin(),
                       [](unsigned char a, unsigned char b) {
                         return std::tolower(a) == std::tolower(b);
                       })) {
          legacy_val = functions_.ReadVisible(ctx.txn_, key);
          break;
        }
      }
      if (legacy_val.GetStatus() == Status::kNotExists) {
        RETURN_IF_FAIL(iter.GetStatus());
      }
    }
    if (legacy_val.GetStatus() != Status::kSuccess &&
        legacy_val.GetStatus() != Status::kNotExists) {
      return legacy_val.GetStatus();
    }
    if (legacy_val.GetStatus() == Status::kSuccess) {
      int stored_arity = -1;
      if (!decode_function_arity(legacy_val.Value(), &stored_arity)) {
        return Status::kCorrupt;
      }
      if (stored_arity == argument_count) {
        val = std::move(legacy_val);
      }
    }
  }
  if (val.GetStatus() != Status::kSuccess &&
      val.GetStatus() != Status::kNotExists) {
    return val.GetStatus();
  }
  if (val.GetStatus() == Status::kNotExists) {
    Function new_func{canonical_name, argument_count};
    ASSIGN_OR_RETURN(std::string, encoded, TryEncode(new_func));
    RETURN_IF_FAIL(functions_.Insert(ctx.txn_, overload_key, encoded));
    // A new signature can change plan validity and the thread-local UDF
    // registry; invalidate caches on commit (and on abort).
    MarkCatalogMutated(ctx);
    return new_func;
  }
  int stored_arity = -1;
  if (!decode_function_arity(val.Value(), &stored_arity) ||
      stored_arity != argument_count) {
    return Status::kCorrupt;
  }
  Function func;
  if (!Deserialize(val.Value(), &func)) {
    return Status::kCorrupt;
  }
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
    const std::string& candidate = iter.Key();
    if (candidate.size() == name.size() &&
        std::equal(candidate.begin(), candidate.end(), name.begin(),
                   [](char a, char b) {
                     return std::tolower(static_cast<unsigned char>(a)) ==
                            std::tolower(static_cast<unsigned char>(b));
                   })) {
      return catalog_.ReadVisible(ctx.txn_, candidate);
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
  if (entry.GetStatus() == Status::kNotExists) {
    return false;
  }
  return entry.GetStatus();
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
      if (const auto it = shared_table_cache_.find(schema_name);
          it != shared_table_cache_.end()) {
        const Table& cached = it->second.table;
        if (cached.IncarnationState() == nullptr ||
            cached.IncarnationState()->IsLive()) {
          Table copy = cached;
          cache_lock.unlock();
          RETURN_IF_FAIL(MaybeAttachBackingTlcs(copy));
          return copy;
        }
      }
    }
  }
  const auto bind_incarnation = [&](Table& table) -> Status {
    std::shared_ptr<TableIncarnation> state;
    bool newly_created_incarnation = false;
    bool need_vsplit_probe = false;
    std::string vsplit_prefix;
    uint64_t initial_gen = 0;
    const std::string_view tbl_name = table.GetSchema().Name();
    {
      // DB-05: shared_lock fast path for existing incarnations avoids exclusive
      // writer contention on concurrent GetTable calls.
      std::shared_lock incarnation_lock(table_incarnations_mu_);
      if (auto it = table_incarnations_.find(tbl_name);
          it != table_incarnations_.end() && it->second != nullptr) {
        state = it->second;
      }
    }
    if (state == nullptr) {
      auto fresh = std::make_shared<TableIncarnation>();
      fresh->SetSplitVectorBuiltGen(std::numeric_limits<uint64_t>::max());
      if (storage_ != nullptr) {
        fresh->SetSplitVectorPrefix(storage_->DBName() + ".vsplit." +
                                    std::string(tbl_name) + ".");
      }
      std::unique_lock incarnation_lock(table_incarnations_mu_);
      auto it = table_incarnations_.find(tbl_name);
      if (it == table_incarnations_.end()) {
        it = table_incarnations_.emplace(std::string(tbl_name), nullptr).first;
      }
      if (it->second == nullptr) {
        it->second = std::move(fresh);
        newly_created_incarnation = true;
      }
      state = it->second;
    }
    // TableIncarnation's own locks are leaf locks and must only be acquired
    // after table_incarnations_mu_ is released (docs/lock_order.md:12-13).
    if (storage_ != nullptr) {
      std::string existing_prefix = state->SplitVectorPrefix();
      if (existing_prefix.empty()) {
        existing_prefix =
            storage_->DBName() + ".vsplit." + std::string(tbl_name) + ".";
        state->SetSplitVectorPrefix(existing_prefix);
      }
      if (newly_created_incarnation &&
          (storage_->rm_ == nullptr ||
           !storage_->rm_->RecoveryTornTailTruncated()) &&
          storage_->RecoveredWalEndLSN() > 0 && !existing_prefix.empty()) {
        need_vsplit_probe = true;
        vsplit_prefix = std::move(existing_prefix);
        initial_gen = state->LayoutGeneration();
      }
    }
    table.SetIncarnationState(state);
    if (newly_created_incarnation && !table.vector_indexes_.empty() &&
        storage_ != nullptr &&
        (storage_->rm_ == nullptr ||
         !storage_->rm_->RecoveryTornTailTruncated()) &&
        storage_->RecoveredWalEndLSN() > 0 && !storage_->DBName().empty()) {
      Table::RegisterPersistedHnswAnchor(
          state, storage_->DBName(),
          static_cast<uint64_t>(storage_->RecoveredWalEndLSN()),
          state->LayoutGeneration());
    }
    // Probe split-vector sidecar headers outside table_incarnations_mu_ so
    // filesystem I/O cannot block concurrent GetTable / IsCurrentIncarnation
    // callers.
    if (need_vsplit_probe) {
      const Schema& schema = table.GetSchema();
      const auto expected_lsn =
          static_cast<uint64_t>(storage_->RecoveredWalEndLSN());
      bool has_vector_col = false;
      bool all_vsplit_fresh = true;
      bool any_vsplit_present = false;
      uint64_t mismatch_lsn = 0;
      for (slot_t c = 0; c < schema.ColumnCount(); ++c) {
        if (!schema.GetColumn(c).IsVector()) {
          continue;
        }
        has_vector_col = true;
        const std::string path = vsplit_prefix + std::to_string(c);
        StatusOr<uint64_t> file_lsn =
            SplitVectorFileReader::ReadCheckpointLSN(path);
        if (file_lsn.HasValue()) {
          any_vsplit_present = true;
          if (file_lsn.Value() != expected_lsn) {
            mismatch_lsn = file_lsn.Value();
            all_vsplit_fresh = false;
            break;
          }
        } else {
          if (file_lsn.GetStatus() != Status::kNotExists) {
            any_vsplit_present = true;
          }
          all_vsplit_fresh = false;
          break;
        }
      }
      if (has_vector_col && all_vsplit_fresh) {
        if (state->IsLive() && state->LayoutGeneration() == initial_gen) {
          state->SetSplitVectorBuiltGen(initial_gen);
        }
      } else if (has_vector_col && any_vsplit_present) {
        LOG(INFO) << "GetTable: split-vector sidecar for table "
                  << schema.Name()
                  << " not adopted on reopen (file_lsn=" << mismatch_lsn
                  << ", expected_lsn=" << expected_lsn
                  << "); vector fast path disabled until next checkpoint";
      }
    }
    return MaybeAttachBackingTlcs(table);
  };
  ASSIGN_OR_RETURN(std::string, entry, ReadTableCatalogEntry(ctx, schema_name));
  Table table;
  if (!Deserialize(entry, &table)) {
    return Status::kCorrupt;
  }
  RETURN_IF_FAIL(bind_incarnation(table));
  if (cache_eligible &&
      (table.IncarnationState() == nullptr ||
       table.IncarnationState()->IsLive()) &&
      SchemaEpoch() == epoch && LastCatalogCommitTimestamp() == commit_ts) {
    constexpr size_t kMaxSharedTableCacheEntries = 512;
    std::unique_lock cache_lock(shared_table_cache_mu_);
    if (SchemaEpoch() == epoch && LastCatalogCommitTimestamp() == commit_ts) {
      if (shared_table_cache_epoch_ != epoch ||
          shared_table_cache_commit_ts_ != commit_ts) {
        shared_table_cache_.clear();
        shared_table_cache_lru_.clear();
        shared_table_cache_epoch_ = epoch;
        shared_table_cache_commit_ts_ = commit_ts;
      }
      if (!shared_table_cache_.contains(table.GetSchema().Name())) {
        while (shared_table_cache_.size() >= kMaxSharedTableCacheEntries &&
               !shared_table_cache_lru_.empty()) {
          shared_table_cache_.erase(shared_table_cache_lru_.front());
          shared_table_cache_lru_.pop_front();
        }
        shared_table_cache_lru_.emplace_back(table.GetSchema().Name());
        shared_table_cache_.emplace(
            shared_table_cache_lru_.back(),
            SharedTableCacheEntry{
                .table = table,
                .lru_it = std::prev(shared_table_cache_lru_.end())});
      }
    }
  }
  return table;
}

StatusOr<std::vector<std::string>> Database::TryListTables(
    TransactionContext& ctx) {
  std::vector<std::string> names;
  BPlusTreeIterator iter = catalog_.Begin(ctx.txn_);
  for (; iter.IsValid(); ++iter) {
    if (IsTempTablePhysicalName(iter.Key())) {
      continue;
    }
    names.push_back(iter.Key());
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
  // Note: catalog_ is walked here; statistics live in a separate tree.
  BPlusTreeIterator iter = catalog_.Begin(txn);
  while (iter.IsValid()) {
    Table tbl;
    if (!Deserialize(iter.Value(), &tbl)) {
      o << "(corrupt catalog entry)\n";
      ++iter;
      continue;
    }
    o << tbl << "\n";
    ++iter;
  }
  if (iter.GetStatus() != Status::kSuccess) {
    o << "(catalog scan error: " << iter.GetStatus().GetMessage() << ")\n";
  }
}

StatusOr<TableStatistics> Database::GetStatistics(
    TransactionContext& ctx, std::string_view schema_name) {
  // Statistics are immutable between committed catalog/statistics mutations.
  // Clean transactions whose snapshot is at or after
  // LastCatalogCommitTimestamp() can share cached entries across fresh
  // contexts without re-scanning catalog/statistics trees; transactions with
  // older snapshots or dirty catalogs bypass the cache so MVCC isolation holds.
  constexpr size_t kMaxEntries = 256;
  struct ThreadStatsCache {
    struct Entry {
      TableStatistics stats;
      std::list<std::string>::iterator lru_it;
    };
    const Database* owner{nullptr};
    uint64_t owner_id{0};
    uint64_t epoch{0};
    uint64_t catalog_commit_ts{0};
    std::list<std::string> lru;
    std::unordered_map<std::string, Entry, CaseInsensitiveHash,
                       CaseInsensitiveEqual>
        entries;

    void Reset(const Database* new_owner, uint64_t new_owner_id,
               uint64_t new_epoch, uint64_t new_commit_ts) {
      owner = new_owner;
      owner_id = new_owner_id;
      epoch = new_epoch;
      catalog_commit_ts = new_commit_ts;
      entries.clear();
      lru.clear();
    }

    void Put(std::string_view key, const TableStatistics& value) {
      if (const auto it = entries.find(key); it != entries.end()) {
        it->second.stats = value;
        if (std::next(it->second.lru_it) != lru.end()) {
          lru.splice(lru.end(), lru, it->second.lru_it);
        }
        return;
      }
      while (entries.size() >= kMaxEntries && !lru.empty()) {
        entries.erase(lru.front());
        lru.pop_front();
      }
      lru.emplace_back(key);
      entries.emplace(lru.back(),
                      Entry{.stats = value, .lru_it = std::prev(lru.end())});
    }
  };
  thread_local ThreadStatsCache cache;
  const bool catalog_dirty = ctx.txn_.IsCatalogDirty();
  const uint64_t owner_id = CatalogInstanceId();
  const uint64_t epoch = SchemaEpoch();
  const uint64_t catalog_commit_ts = LastCatalogCommitTimestamp();
  const bool cache_eligible =
      !catalog_dirty && ctx.txn_.SnapshotTimestamp() >= catalog_commit_ts;
  if (cache_eligible) {
    if (cache.owner != this || cache.owner_id != owner_id ||
        cache.epoch != epoch || cache.catalog_commit_ts != catalog_commit_ts) {
      cache.Reset(this, owner_id, epoch, catalog_commit_ts);
    }
    if (const auto found = cache.entries.find(schema_name);
        found != cache.entries.end()) {
      if (std::next(found->second.lru_it) != cache.lru.end()) {
        cache.lru.splice(cache.lru.end(), cache.lru, found->second.lru_it);
      }
      return found->second.stats;
    }
  }
  ASSIGN_OR_RETURN(Table, tbl, GetTable(ctx, schema_name));
  // Statistics live under the canonical (declared) table name; a differently
  // cased reference used to miss the record and fail the whole lookup.
  const std::string canonical(tbl.GetSchema().Name());
  ASSIGN_OR_RETURN(std::string, meta,
                   statistics_.ReadVisible(ctx.txn_, canonical));
  const Schema& schema = tbl.GetSchema();
  TableStatistics ts(schema);
  if (PeekUint64(meta) != kStatisticsMetaMagic) {
    if (!Deserialize(meta, &ts)) {
      return Status::kCorrupt;
    }
    if (ts.Columns() != schema.ColumnCount()) {
      return Status::kCorrupt;
    }
    for (slot_t column = 0; column < schema.ColumnCount(); ++column) {
      if (ts.Column(column).Type() != schema.GetColumn(column).Type()) {
        return Status::kCorrupt;
      }
    }
    if (cache_eligible && SchemaEpoch() == epoch &&
        LastCatalogCommitTimestamp() == catalog_commit_ts) {
      cache.Put(canonical, ts);
    }
    return ts;
  }
  uint64_t magic = 0;
  uint64_t rows = 0;
  uint64_t layout_generation = 0;
  {
    detail::StringViewBuffer buf(meta);
    std::istream stream(&buf);
    Decoder decoder(stream);
    decoder >> magic >> rows;
    if (stream.fail()) {
      return Status::kCorrupt;
    }
    // Pre-v3 records stop after `rows`: they certify no physical order.
    if (!decoder.AtEnd()) {
      decoder >> layout_generation;
      if (stream.fail() || !decoder.AtEnd()) {
        return Status::kCorrupt;
      }
    }
  }
  std::vector<ColumnStats> columns;
  if (schema.ColumnCount() == 1) {
    columns.reserve(1);
    StatusOr<std::string> payload =
        statistics_.ReadVisible(ctx.txn_, StatisticsColumnKey(canonical, 0));
    if (!payload.HasValue()) {
      if (payload.GetStatus() != Status::kNotExists) {
        return payload.GetStatus();
      }
      columns.emplace_back(schema.GetColumn(0).Type());
    } else {
      ColumnStats stats;
      if (!Deserialize(payload.Value(), &stats) ||
          stats.Type() != schema.GetColumn(0).Type()) {
        return Status::kCorrupt;
      }
      columns.push_back(std::move(stats));
    }
  } else if (schema.ColumnCount() > 1) {
    // Column records sit contiguously in BE order `(canonical || '\0' || u16)`.
    // Scanning once replaces ColumnCount() independent LSM point lookups.
    const slot_t col_count = schema.ColumnCount();
    columns.resize(col_count);
    std::vector<bool> loaded(col_count, false);
    const std::string begin_key = StatisticsColumnKey(canonical, 0);
    const std::string end_key =
        StatisticsColumnKey(canonical, static_cast<slot_t>(col_count - 1));
    BPlusTreeIterator iter =
        statistics_.Begin(ctx.txn_, begin_key, end_key, /*ascending=*/true);
    for (; iter.IsValid(); ++iter) {
      const std::string_view key = iter.KeyView();
      if (key.size() != canonical.size() + 3 ||
          key.compare(0, canonical.size(), canonical) != 0 ||
          key[canonical.size()] != '\0') {
        continue;
      }
      const auto col = static_cast<slot_t>(
          (static_cast<unsigned>(
               static_cast<unsigned char>(key[canonical.size() + 1]))
           << 8U) |
          static_cast<unsigned>(
              static_cast<unsigned char>(key[canonical.size() + 2])));
      if (col >= col_count) {
        continue;
      }
      ColumnStats stats;
      if (!Deserialize(iter.Value(), &stats) ||
          stats.Type() != schema.GetColumn(col).Type()) {
        return Status::kCorrupt;
      }
      columns[col] = std::move(stats);
      loaded[col] = true;
    }
    RETURN_IF_FAIL(iter.GetStatus());
    for (slot_t column = 0; column < col_count; ++column) {
      if (!loaded[column]) {
        columns[column] = ColumnStats(schema.GetColumn(column).Type());
      }
    }
  }
  ts.Assign(rows, std::move(columns), layout_generation);
  if (cache_eligible && SchemaEpoch() == epoch &&
      LastCatalogCommitTimestamp() == catalog_commit_ts) {
    cache.Put(canonical, ts);
  }
  return ts;
}

Status Database::UpdateStatistics(TransactionContext& ctx,
                                  std::string_view schema_name,
                                  const TableStatistics& ts) {
  std::scoped_lock lock(catalog_mu_);
  // Statistics keys follow the canonical (declared) table name, exactly like
  // the readers (GetStatistics) and DropTable; writing under the caller's
  // raw spelling left the refresh invisible for differently-cased references.
  ASSIGN_OR_RETURN(Table, tbl, GetTable(ctx, schema_name));
  const Schema& schema = tbl.GetSchema();
  if (ts.Columns() != schema.ColumnCount()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "TableStatistics column count does not match schema");
  }
  for (slot_t c = 0; c < schema.ColumnCount(); ++c) {
    if (ts.Column(c).Type() != schema.GetColumn(c).Type()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "TableStatistics column type does not match schema");
    }
  }
  const std::string canonical(schema.Name());
  bool any_written = false;
  const Status updated =
      WriteSplitStatistics(statistics_, ctx.txn_, canonical, ts, &any_written);
  if (updated == Status::kSuccess) {
    // ANALYZE (and any other refresh) changes cost inputs for compiled plans.
    // Defer the SchemaEpoch() advance until commit (and invalidate on abort)
    // so clean concurrent readers cannot cache pre-ANALYZE stats under the new
    // epoch.
    MarkCatalogMutated(ctx);
    ctx.EraseCachedRelation(canonical);
    if (schema_name != canonical) {
      ctx.EraseCachedRelation(schema_name);
    }
  } else if (any_written) {
    // WriteSplitStatistics writes meta first and column stats sequentially;
    // a mid-loop failure leaves partial statistics staged in ctx.txn_.
    // Prevent commit so a caller ignoring the status cannot persist mixed
    // old/new statistics without an epoch bump.
    ctx.txn_.MarkFailed();
    MarkCatalogMutated(ctx);
  }
  return updated;
}

Status Database::RefreshStatistics(TransactionContext& ctx,
                                   std::string_view schema_name) {
  StatusOr<Table> tbl_or = GetTable(ctx, schema_name);
  if (!tbl_or.HasValue()) {
    if (tbl_or.GetStatus() == Status::kNotExists &&
        tbl_or.GetStatus().GetMessage().empty()) {
      return StatusError(StatusCode::kNotExists,
                         "table " + std::string(schema_name) + " not found");
    }
    return tbl_or.GetStatus();
  }
  Table tbl = tbl_or.MoveValue();
  // Build fresh statistics from the current table schema rather than loading
  // existing stats first, so ANALYZE can repair a corrupt on-disk stats record.
  TableStatistics stats(tbl.GetSchema());
  RETURN_IF_FAIL(stats.Update(ctx.txn_, tbl));
  return UpdateStatistics(ctx, schema_name, stats);
}

Database::~Database() {
  if (storage_ != nullptr && storage_->tm_ != nullptr) {
    storage_->tm_->SetCatalogCommitCallback({});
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
  // Release the registry lock before paying the (potentially large) cost of
  // unmapping/returning columnar stores; scans keep their own references.
  for (auto& incarnation : incarnations) {
    Table::ClearPersistedHnswAnchor(incarnation.get());
    incarnation->DropColumnarCaches();
  }
}

void Database::EmulateCrash() {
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
  if (!Row::HasOutOfLineRefs(image)) {
    return;
  }
  // Minimum: 2B sentinel + 1B version + 2B encoded_count + 2B ref_count.
  if (image.size() < sizeof(slot_t) + 1 + sizeof(slot_t) + sizeof(slot_t)) {
    return;
  }
  size_t offset = sizeof(slot_t);
  const auto ext_version = static_cast<uint8_t>(image[offset++]);
  if (ext_version != kRowOutOfLineFormatVersion) {
    return;
  }
  slot_t encoded_count = 0;
  offset += DeserializeSlot(image.data() + offset, &encoded_count);
  const bool has_null = (encoded_count & kRowNullBitmapFlag) != 0;
  const auto col_count =
      static_cast<slot_t>(encoded_count & kRowColumnCountMask);
  if (has_null) {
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
  if (ref_count == 0 || ref_count > col_count) {
    return;
  }
  const size_t table_bytes =
      static_cast<size_t>(ref_count) * OutOfLineRef::kWireBytes;
  if (image.size() - offset < table_bytes) {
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
    return StatusError(StatusCode::kInvalidArgument,
                       "database storage is closed");
  }
  // Sweep already-obsolete MVCC versions BEFORE capturing the commit-epoch
  // watermark and opening the GC mark snapshot so dead pre-images from prior
  // updates can be reclaimed while concurrent writers during marking stay
  // pinned until marking completes.
  if (storage_->tm_ != nullptr) {
    storage_->tm_->SweepCommittedVersionChains();
  }
  // Capture the commit-epoch watermark BEFORE starting the mark scan so any
  // out-of-line values committed concurrently during the scan are treated as
  // implicitly live by CompactForGc.
  const uint64_t gc_cutoff_epoch =
      storage_->pm_->GetOutOfLineStore().CurrentCommitEpoch();

  // 1. Mark all OutOfLineValueIds reachable from committed rows of every
  //    catalog table (including evicted blocks faulted in via GetPage) and from
  //    retained MVCC version chains.
  //
  //    Keep `ctx` (a read-only snapshot) alive across BOTH the CommittedPacked
  //    table scan and the post-scan VisitLiveVersionImages pass: if a
  //    concurrent writer updates/deletes a row after marking starts and before
  //    GC reaches its page, its pre-image moves into the MVCC version chain and
  //    cannot be swept while `ctx` holds a snapshot predating that commit.
  //    Visiting live version images AFTER the table scan therefore closes the
  //    VisitLiveVersionImages -> CommittedPacked TOCTOU window (DB-01).
  std::unordered_set<OutOfLineValueId, OutOfLineValueIdHash> live_ids;
  {
    TransactionContext ctx = BeginReadOnlyContext();
    if (storage_->tm_ != nullptr) {
      storage_->tm_->VisitLiveVersionImages([&](std::string_view raw_image) {
        ScanOutOfLineRefsFromRowImage(raw_image, &live_ids);
      });
    }
    if (before_ool_gc_table_scan_hook_for_test_) {
      before_ool_gc_table_scan_hook_for_test_();
    }
    // Enumerate the catalog directly (not TryListTables, which skips TEMP
    // tables for SQL listing semantics) so committed temp-table rows' OOL
    // values are marked live and never reclaimed by CompactForGc.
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
            (col.Type() == ValueType::kVarChar && !col.IsInterval())) {
          return true;
        }
      }
      return false;
    };
    std::vector<OolCandidate> ool_tables;
    ool_tables.reserve(tables.size());
    for (const std::string& tname : tables) {
      StatusOr<std::shared_ptr<Table>> tbl_or = ctx.GetTable(tname);
      if (!tbl_or.HasValue()) {
        if (tbl_or.GetStatus() == Status::kNotExists) {
          continue;
        }
        return tbl_or.GetStatus();
      }
      const std::shared_ptr<Table>& tbl = tbl_or.Value();
      if (!has_ool_column(tbl->GetSchema())) {
        continue;
      }
      StatusOr<TableLease> lease = tbl->AcquireLease(ctx.txn_.ID());
      if (!lease.HasValue()) {
        if (lease.GetStatus() == Status::kNotExists) {
          continue;
        }
        // Fail safely instead of skipping a quiescing table whose drop or
        // compaction might abort and still depend on its OOL blobs.
        return lease.GetStatus();
      }
      ool_tables.push_back(
          OolCandidate{.table = tbl, .lease = std::move(lease).MoveValue()});
    }
    auto scan_table =
        [&](const Table& tbl,
            std::unordered_set<OutOfLineValueId, OutOfLineValueIdHash>* out_ids)
        -> Status {
      std::unordered_set<page_id_t> visited;
      page_id_t pid = tbl.FirstPageId();
      while (pid != 0 && visited.insert(pid).second) {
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
          const Status st =
              scan_table(*ool_tables[idx].table, &worker_ids[tid]);
          if (!st.ok()) {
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
    if (storage_->tm_ != nullptr) {
      storage_->tm_->VisitLiveVersionImages([&](std::string_view raw_image) {
        ScanOutOfLineRefsFromRowImage(raw_image, &live_ids);
      });
    }
  }

  // 2. Drop dead entries, drop empty unpinned sealed segments, and selectively
  //    compact low-liveness segments (0 < L <= S/4) within move_budget_bytes.
  ASSIGN_OR_RETURN(
      OutOfLineGcResult, gc_res,
      storage_->pm_->GetOutOfLineStore().CompactForGc(
          live_ids, move_budget_bytes, extra_pinned_segments, gc_cutoff_epoch));

  // 3. Atomically publish a full checkpoint containing the updated directory
  //    and re-anchoring WAL before unlinking any unreachable segments.
  ASSIGN_OR_RETURN(lsn_t, ckpt_lsn,
                   WriteCheckpoint(/*allow_auto_compaction=*/false));
  (void)ckpt_lsn;

  // 4. Unlink segments no longer referenced by the published directory or any
  //    active generation pin.
  storage_->pm_->GetOutOfLineStore().UnlinkReclaimableSegments(
      gc_res.reclaimable_segment_ids);
  return gc_res;
}

StatusOr<lsn_t> Database::WriteCheckpoint(bool allow_auto_compaction) {
  if (storage_ == nullptr || storage_->cm_ == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "database storage is closed");
  }
  if (allow_auto_compaction && AutoTlcsEnabled() && storage_->pm_ != nullptr &&
      !auto_tlcs_in_progress_.exchange(true, std::memory_order_acq_rel)) {
    struct ResetGuard {  // NOLINT(cppcoreguidelines-special-member-functions):
                         // scope-owned cleanup.
      std::atomic<bool>& flag;
      ~ResetGuard() { flag.store(false, std::memory_order_release); }
    } guard{auto_tlcs_in_progress_};
    TransactionContext ctx = BeginContext();
    ctx.txn_.SweepCommittedVersionChains();
    if (!ctx.txn_.HasOtherCatalogDirtyTransactions() &&
        !ctx.txn_.HasAnyPageVersionChains()) {
      StatusOr<std::vector<std::string>> tables_or = TryListTables(ctx);
      if (!tables_or.HasValue()) {
        LOG(WARN) << "WriteCheckpoint: skipping auto-compaction because "
                     "catalog scan failed: "
                  << tables_or.GetStatus().GetMessage();
      } else {
        for (const std::string& name : tables_or.Value()) {
          if (ctx.txn_.HasOtherCatalogDirtyTransactions() ||
              ctx.txn_.HasAnyPageVersionChains()) {
            break;
          }
          // Best-effort: TryAutoCompactTable logs unexpected failures itself.
          (void)TryAutoCompactTable(ctx, name);
        }
      }
    }
    RETURN_IF_FAIL(ctx.PreCommit());
  }
  ASSIGN_OR_RETURN(lsn_t, ckpt_lsn, storage_->cm_->WriteCheckpoint());
  if (storage_->pm_ != nullptr) {
    // Serialize the vsplit publication phase per database so concurrent
    // WriteCheckpoint calls never race on the shared `<path>.tmp` file,
    // rename/remove ordering, or SetSplitVectorBuiltGen publication.
    std::scoped_lock vsplit_lock(VsplitCheckpointMutexFor(storage_->DBName()));
    std::vector<std::pair<std::string, Table>> candidate_tables;
    {
      TransactionContext list_ctx = BeginReadOnlyContext();
      if (StatusOr<std::vector<std::string>> tables_or =
              TryListTables(list_ctx);
          tables_or.HasValue()) {
        for (const std::string& name : tables_or.Value()) {
          StatusOr<Table> tbl_or = GetTable(list_ctx, name);
          if (tbl_or.HasValue()) {
            candidate_tables.emplace_back(name, tbl_or.MoveValue());
          }
        }
      }
    }
    constexpr int kMaxVsplitBuildAttempts = 3;
    for (const auto& [name, tbl] : candidate_tables) {
      if (!tbl.vector_indexes_.empty() && tbl.IncarnationState() != nullptr &&
          tbl.FirstPageId() != 0 && !storage_->DBName().empty() &&
          storage_->logger_ != nullptr) {
        const auto& incarnation = tbl.IncarnationState();
        for (const VectorIndexEntry& vec_idx : tbl.vector_indexes_) {
          for (int attempt = 0; attempt < kMaxVsplitBuildAttempts; ++attempt) {
            const uint64_t scan_gen = incarnation->LayoutGeneration();
            uint64_t built_gen = 0;
            std::shared_ptr<const HnswIndex> graph =
                std::static_pointer_cast<const HnswIndex>(
                    incarnation->GetVectorIndexGraphRaw(vec_idx.sc.name_,
                                                        &built_gen));
            if (graph == nullptr || built_gen != scan_gen) {
              graph.reset();
              const slot_t col_slot = vec_idx.sc.key_[0];
              std::vector<std::pair<RowPosition, std::string>> rows;
              ProcessMemoryCharge rows_charge(MemoryPoolKind::kStorage);
              Status build_st = Status::kSuccess;
              bool aborted_clean = false;
              {
                TransactionContext scan_ctx = BeginReadOnlyContext();
                size_t accounted_bytes = 0;
                size_t string_bytes = 0;
                Iterator it = tbl.BeginFullScan(scan_ctx.txn_);
                while (it.IsValid()) {
                  const Row& row = *it;
                  if (col_slot < row.values_.size() &&
                      !row[col_slot].IsNull() && row[col_slot].IsVector()) {
                    const std::string_view payload =
                        row[col_slot].value.varchar_value;
                    const size_t str_alloc =
                        payload.size() > 15 ? payload.size() + 1 : 0;
                    const size_t approx =
                        (rows.size() + 1) *
                            sizeof(std::pair<RowPosition, std::string>) +
                        string_bytes + str_alloc;
                    if (approx > accounted_bytes + (64ULL * 1024ULL)) {
                      const size_t delta = approx - accounted_bytes;
                      if (!rows_charge.TryAddWithReclaim(delta)) {
                        build_st = StatusError(
                            StatusCode::kMemoryLimitExceeded,
                            "WriteCheckpoint HNSW staging exceeded memory "
                            "budget");
                        break;
                      }
                      accounted_bytes += delta;
                    }
                    rows.emplace_back(it.Position(), std::string(payload));
                    string_bytes += str_alloc;
                  }
                  ++it;
                }
                if (build_st.ok()) {
                  build_st = it.GetStatus();
                }
                aborted_clean = build_st.ok() &&
                                !scan_ctx.txn_.HasAnyPageVersionChains() &&
                                !scan_ctx.txn_.HasCommitsAfterSnapshot();
              }
              if (!build_st.ok()) {
                LOG(WARN) << "WriteCheckpoint: HNSW scan failed for table "
                          << name << " index " << vec_idx.sc.name_ << ": "
                          << build_st.GetMessage();
                break;
              }
              StatusOr<std::shared_ptr<HnswIndex>> built_or =
                  HnswIndex::Build(vec_idx.dim, rows, vec_idx.params);
              {
                std::vector<std::pair<RowPosition, std::string>>().swap(rows);
                rows_charge.ReleaseAll();
              }
              if (!built_or.HasValue()) {
                LOG(WARN) << "WriteCheckpoint: HNSW build failed for table "
                          << name << " index " << vec_idx.sc.name_ << ": "
                          << built_or.GetStatus().GetMessage();
                break;
              }
              graph = built_or.MoveValue();
              if (aborted_clean &&
                  incarnation->LayoutGeneration() == scan_gen) {
                incarnation->SetVectorIndexGraphRaw(vec_idx.sc.name_, graph,
                                                    scan_gen);
              }
            }
            const lsn_t table_wal_lsn = storage_->logger_->BufferedLSN();
            const std::string hnsw_path = Table::HnswSidecarPath(
                storage_->DBName(), tbl.FirstPageId(), vec_idx.sc.name_);
            if (incarnation->LayoutGeneration() != scan_gen ||
                table_wal_lsn <= 0) {
              if (incarnation->LayoutGeneration() != scan_gen &&
                  attempt + 1 < kMaxVsplitBuildAttempts) {
                continue;
              }
              std::error_code rm_ec;
              std::filesystem::remove(hnsw_path, rm_ec);
              break;
            }
            const Status write_st = Table::WriteHnswSidecar(
                hnsw_path, *graph, vec_idx.dim, vec_idx.params,
                static_cast<uint64_t>(table_wal_lsn));
            if (!write_st.ok() || incarnation->LayoutGeneration() != scan_gen) {
              std::error_code rm_ec;
              std::filesystem::remove(hnsw_path, rm_ec);
              if (incarnation->LayoutGeneration() != scan_gen &&
                  attempt + 1 < kMaxVsplitBuildAttempts) {
                continue;
              }
              if (!write_st.ok()) {
                LOG(WARN) << "WriteCheckpoint: failed to write HNSW sidecar "
                          << hnsw_path << ": " << write_st.GetMessage();
              }
              break;
            }
            break;
          }
        }
      }

      const Schema& schema = tbl.GetSchema();
      std::vector<slot_t> vec_cols;
      for (slot_t c = 0; c < schema.ColumnCount(); ++c) {
        if (schema.GetColumn(c).IsVector()) {
          vec_cols.push_back(c);
        }
      }
      if (vec_cols.empty()) {
        continue;
      }
      const auto& incarnation = tbl.IncarnationState();
      if (incarnation == nullptr) {
        continue;
      }
      const std::string prefix = incarnation->SplitVectorPrefix();
      if (prefix.empty()) {
        continue;
      }
      for (int attempt = 0; attempt < kMaxVsplitBuildAttempts; ++attempt) {
        // Read scan_gen BEFORE freezing the scan snapshot. PreCommit publishes
        // visibility before BumpMutatedTableLayoutGenerations(), so every
        // commit reflected in scan_gen is visible to scan_ctx, while any commit
        // bumping LayoutGeneration() afterward is caught by the post-scan and
        // post-write generation checks.
        const uint64_t scan_gen = incarnation->LayoutGeneration();
        std::vector<std::pair<uint64_t, uint32_t>> row_keys;
        std::vector<Row> rows;
        Status scan_status = Status::kSuccess;
        {
          TransactionContext scan_ctx = BeginReadOnlyContext();
          Iterator it = tbl.BeginFullScan(scan_ctx.txn_);
          while (it.IsValid()) {
            const RowPosition pos = it.Position();
            row_keys.emplace_back(static_cast<uint64_t>(pos.page_id),
                                  static_cast<uint32_t>(pos.slot));
            rows.push_back(*it);
            ++it;
          }
          scan_status = it.GetStatus();
        }
        if (!scan_status.ok()) {
          LOG(WARN) << "WriteCheckpoint: split-vector scan failed for table "
                    << name << ": " << scan_status.GetMessage();
          break;
        }
        // Stamp with the table's post-scan WAL LSN rather than requiring exact
        // equality with ckpt_lsn: commits that landed during
        // cm_->WriteCheckpoint() or on unrelated tables are already reflected
        // (or irrelevant) to this table as long as its LayoutGeneration()
        // stayed at scan_gen.
        const lsn_t table_wal_lsn = storage_->logger_->BufferedLSN();
        if (incarnation->LayoutGeneration() != scan_gen) {
          if (attempt + 1 < kMaxVsplitBuildAttempts) {
            continue;
          }
          incarnation->SetSplitVectorBuiltGen(
              std::numeric_limits<uint64_t>::max());
          for (const slot_t col_idx : vec_cols) {
            incarnation->SetSplitVectorReaderRaw(static_cast<uint32_t>(col_idx),
                                                 nullptr);
          }
          LOG(INFO) << "WriteCheckpoint: skipping split-vector publication for "
                       "table "
                    << name << " after " << kMaxVsplitBuildAttempts
                    << " attempts due to concurrent layout mutations; vector "
                       "fast path disabled until next checkpoint";
          break;
        }
        const uint64_t table_vsplit_lsn =
            table_wal_lsn > 0 ? static_cast<uint64_t>(table_wal_lsn) : 0ULL;
        bool all_written = true;
        for (const slot_t col_idx : vec_cols) {
          const Column& col = schema.GetColumn(col_idx);
          std::vector<std::optional<std::string_view>> payloads;
          payloads.reserve(rows.size());
          for (const Row& row : rows) {
            if (col_idx < row.values_.size() && !row[col_idx].IsNull() &&
                row[col_idx].IsVector()) {
              payloads.emplace_back(row[col_idx].value.varchar_value);
            } else {
              payloads.emplace_back(std::nullopt);
            }
          }
          StatusOr<SplitVectorBlock> blk_or =
              SplitVectorBlock::Build(col.VectorDimension(), payloads);
          if (!blk_or.HasValue()) {
            LOG(WARN) << "WriteCheckpoint: SplitVectorBlock::Build failed for "
                      << name << " col " << col_idx << ": "
                      << blk_or.GetStatus().GetMessage();
            all_written = false;
            continue;
          }
          const std::string path = prefix + std::to_string(col_idx);
          if (const Status st =
                  blk_or.Value().WriteToFile(path, row_keys, table_vsplit_lsn);
              !st.ok()) {
            LOG(WARN)
                << "WriteCheckpoint: SplitVectorBlock::WriteToFile failed for "
                << path << ": " << st.GetMessage();
            all_written = false;
            continue;
          }
          incarnation->SetSplitVectorReaderRaw(static_cast<uint32_t>(col_idx),
                                               nullptr);
        }
        if (all_written && incarnation->LayoutGeneration() == scan_gen) {
          incarnation->SetSplitVectorBuiltGen(scan_gen);
          break;
        }
        if (all_written && attempt + 1 < kMaxVsplitBuildAttempts) {
          continue;
        }
        incarnation->SetSplitVectorBuiltGen(
            std::numeric_limits<uint64_t>::max());
        for (const slot_t col_idx : vec_cols) {
          incarnation->SetSplitVectorReaderRaw(static_cast<uint32_t>(col_idx),
                                               nullptr);
          std::error_code ec;
          std::filesystem::remove(prefix + std::to_string(col_idx), ec);
        }
        LOG(INFO) << "WriteCheckpoint: invalidated split-vector sidecar for "
                     "table "
                  << name
                  << (all_written
                          ? " due to concurrent layout mutations during write"
                          : " due to build/write failure")
                  << "; vector fast path disabled until next checkpoint";
        break;
      }
    }
  }
  return ckpt_lsn;
}

namespace {}  // namespace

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
        candidates.push_back(TableCandidate{
            .name = std::string(tbl.GetSchema().Name()),
            .schema = tbl.GetSchema(),
            .first_pid = tbl.FirstPageId(),
        });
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
    {
      std::unordered_set<page_id_t> seen;
      page_id_t pid = cand.first_pid;
      while (pid != 0 && seen.insert(pid).second) {
        StatusOr<PageRef> page = storage_->pm_->GetPage(pid, /*shared=*/true);
        if (!page.HasValue() || page.Value().IsNull() ||
            page.Value()->Type() != PageType::kRowPage) {
          break;
        }
        const RowPage& rp = page.Value()->body.row_page;
        if (rp.IsColumnarStub()) {
          stub_pages.emplace_back(pid, rp.RowCount());
        }
        const page_id_t next_pid = rp.next_page_id_;
        page.Value().PageUnlock();
        pid = next_pid;
      }
    }
    if (stub_pages.empty()) {
      LOG(WARN) << "ReconcileVersionMismatchedTlcsOnOpen: discarding "
                   "version-mismatched TLCS file "
                << path << " and rebuilding from row pages for table "
                << cand.name;
      std::error_code rm_ec;
      std::filesystem::remove(path, rm_ec);
      if (rm_ec) {
        return StatusError(StatusCode::kIOError,
                           "failed to remove version-mismatched TLCS file " +
                               path + ": " + rm_ec.message());
      }
      TransactionContext rebuild_ctx = BeginContext();
      Status rebuild_st =
          CompactTableToTlcs(rebuild_ctx, cand.name, /*write_checkpoint=*/false,
                             /*refresh_statistics=*/false);
      if (rebuild_st == Status::kSuccess) {
        RETURN_IF_FAIL(rebuild_ctx.PreCommit());
      } else {
        // Unsupported tables retain their row pages after discarding TLCS.
        Status abort_st = rebuild_ctx.Abort();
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

    // Table pages are columnar stubs; check whether a current-version `.bak.*`
    // backup matches the recovered stub chain before failing.
    bool restored_backup = false;
    const std::filesystem::path p(path);
    const std::filesystem::path dir =
        p.parent_path().empty() ? std::filesystem::path(".") : p.parent_path();
    const std::string bak_prefix = p.filename().string() + ".bak.";
    std::error_code dir_ec;
    for (std::filesystem::directory_iterator it(dir, dir_ec), end;
         !dir_ec && it != end; it.increment(dir_ec)) {
      const std::string fname = it->path().filename().string();
      if (!fname.starts_with(bak_prefix)) {
        continue;
      }
      StatusOr<std::shared_ptr<TlcsFile>> bak_opened =
          TlcsFile::Open(it->path().string(), cand.schema);
      if (!bak_opened.HasValue()) {
        continue;
      }
      const TlcsFile& bak = *bak_opened.Value();
      bool matches = bak.FirstPageId() == cand.first_pid;
      for (const auto& [spid, expected_rows] : stub_pages) {
        if (!matches) {
          break;
        }
        const uint32_t bidx = bak.FindBlockIndex(spid);
        if (bidx == LSTableStore::kInvalidBlockIndex) {
          matches = false;
          break;
        }
        StatusOr<uint32_t> rc = bak.BlockRowCount(bidx);
        if (!rc.HasValue() || rc.Value() != expected_rows) {
          matches = false;
        }
      }
      if (!matches) {
        continue;
      }
      std::error_code ren_ec;
      std::filesystem::rename(it->path(), p, ren_ec);
      if (!ren_ec) {
        restored_backup = true;
        break;
      }
    }
    if (!restored_backup) {
      // Once row pages have been replaced by columnar stubs, `.tlcs` is the
      // sole primary copy of the table data (not rebuildable derived cache).
      // Never delete it on format version mismatch: preserve the file on disk
      // and return an explicit error so the database can still be opened with a
      // matching binary version or migrated cleanly (DB-02).
      return StatusError(
          StatusCode::kCorrupt,
          "TLCS file " + path +
              " has incompatible format version and table pages are columnar "
              "stubs (cannot rebuild from row pages); file preserved on disk "
              "— reopen with matching binary version or reload database");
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
  if (table.IncarnationState() != nullptr) {
    if (!table.IncarnationState()->IsLive() ||
        table.IncarnationState()->TlcsProbed()) {
      return Status::kSuccess;
    }
  }
  {
    // DB-03: shared_lock fast path eliminates exclusive contention on probed
    // non-TLCS tables during concurrent GetTable calls.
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
  std::error_code ec;
  const bool exists = std::filesystem::exists(path, ec);
  if (ec) {
    LOG(WARN) << "Failed to stat backing tlcs file " << path << ": "
              << ec.message();
    return StatusError(
        StatusCode::kIOError,
        "failed to stat backing tlcs file " + path + ": " + ec.message());
  }

  // Probe the head page first outside tlcs_attach_mu_. Row-paged tables with
  // no `.tlcs` file on disk avoid walking the full page chain entirely.
  const uint64_t gen_before = table.LayoutGeneration();
  bool first_is_stub = false;
  page_id_t second_pid = 0;
  slot_t first_rows = 0;
  {
    StatusOr<PageRef> first_page =
        storage_->pm_->GetPage(first_pid, /*shared=*/true);
    if (!first_page.HasValue() || first_page.Value().IsNull() ||
        first_page.Value()->Type() != PageType::kRowPage) {
      return Status::kSuccess;
    }
    const RowPage& rp = first_page.Value()->body.row_page;
    first_is_stub = rp.IsColumnarStub();
    first_rows = rp.RowCount();
    second_pid = rp.next_page_id_;
    first_page.Value().PageUnlock();
  }

  if (!exists && !first_is_stub) {
    std::unique_lock attach_lock(tlcs_attach_mu_);
    if (table.IncarnationState() == nullptr ||
        table.IncarnationState()->IsLive()) {
      tlcs_probed_pids_.insert(first_pid);
      if (table.IncarnationState() != nullptr) {
        table.IncarnationState()->MarkTlcsProbed();
      }
    }
    return Status::kSuccess;
  }

  std::vector<std::pair<page_id_t, slot_t>> stub_pages;
  bool all_pages_are_stubs = first_is_stub;
  bool has_cycle = false;
  uint64_t total_stub_rows = 0;
  if (first_is_stub) {
    stub_pages.emplace_back(first_pid, first_rows);
    total_stub_rows += first_rows;
  }
  {
    std::unordered_set<page_id_t> seen;
    seen.insert(first_pid);
    page_id_t pid = second_pid;
    while (pid != 0) {
      if (!seen.insert(pid).second) {
        has_cycle = true;
        break;
      }
      StatusOr<PageRef> page = storage_->pm_->GetPage(pid, /*shared=*/true);
      if (!page.HasValue() || page.Value().IsNull() ||
          page.Value()->Type() != PageType::kRowPage) {
        all_pages_are_stubs = false;
        break;
      }
      const RowPage& rp = page.Value()->body.row_page;
      if (rp.IsColumnarStub()) {
        stub_pages.emplace_back(pid, rp.RowCount());
        total_stub_rows += rp.RowCount();
      } else {
        all_pages_are_stubs = false;
      }
      const page_id_t next_pid = rp.next_page_id_;
      // Release the page latch before advancing or inspecting `.tlcs` files.
      page.Value().PageUnlock();
      pid = next_pid;
    }
  }

  if (stub_pages.empty()) {
    if (TlcsFile::IsVersionMismatch(path)) {
      LOG(WARN) << "Discarding version-mismatched backing tlcs file " << path
                << " for row-paged table " << table.GetSchema().Name();
      std::error_code rm_ec;
      std::filesystem::remove(path, rm_ec);
    }
    std::unique_lock attach_lock(tlcs_attach_mu_);
    if (table.IncarnationState() == nullptr ||
        table.IncarnationState()->IsLive()) {
      tlcs_probed_pids_.insert(first_pid);
      if (table.IncarnationState() != nullptr) {
        table.IncarnationState()->MarkTlcsProbed();
      }
    }
    return Status::kSuccess;
  }

  const auto stub_pages_match = [&](const TlcsFile& candidate) -> bool {
    if (candidate.FirstPageId() != first_pid) {
      return false;
    }
    TlcsFile::MmapReadContext read_ctx;
    for (const auto& [spid, expected_rows] : stub_pages) {
      const uint32_t bidx = candidate.FindBlockIndex(spid);
      if (bidx == LSTableStore::kInvalidBlockIndex) {
        return false;
      }
      StatusOr<uint32_t> rc = candidate.BlockRowCount(bidx, &read_ctx);
      if (!rc.HasValue() || rc.Value() != expected_rows) {
        return false;
      }
    }
    return true;
  };

  std::shared_ptr<TlcsFile> tlcs;
  bool open_failed = false;
  Status open_status = Status::kSuccess;
  bool version_mismatch = false;
  if (exists) {
    StatusOr<std::shared_ptr<TlcsFile>> opened =
        TlcsFile::Open(path, table.GetSchema());
    if (opened.HasValue()) {
      std::shared_ptr<TlcsFile> candidate = opened.MoveValue();
      if (stub_pages_match(*candidate)) {
        tlcs = std::move(candidate);
      } else {
        LOG(WARN) << "Backing tlcs file " << path
                  << " does not match recovered columnar stub row counts; "
                     "checking for pre-recompaction backup";
      }
    } else {
      open_failed = true;
      open_status = opened.GetStatus();
      version_mismatch = TlcsFile::IsVersionMismatch(path);
      LOG(WARN) << "Failed to open backing tlcs file " << path << ": "
                << open_status;
    }
  }
  if (tlcs == nullptr) {
    // If a crash landed after RenameFinalizedTlcsTemp and before the
    // post-compaction checkpoint, the pre-recompaction `.bak.*` hard link
    // still holds the generation that matches the recovered stub chain.
    const std::filesystem::path p(path);
    const std::filesystem::path dir =
        p.parent_path().empty() ? std::filesystem::path(".") : p.parent_path();
    const std::string bak_prefix = p.filename().string() + ".bak.";
    std::error_code dir_ec;
    for (std::filesystem::directory_iterator it(dir, dir_ec), end;
         !dir_ec && it != end; it.increment(dir_ec)) {
      const std::string fname = it->path().filename().string();
      if (!fname.starts_with(bak_prefix)) {
        continue;
      }
      StatusOr<std::shared_ptr<TlcsFile>> bak_opened =
          TlcsFile::Open(it->path().string(), table.GetSchema());
      if (!bak_opened.HasValue()) {
        continue;
      }
      std::shared_ptr<TlcsFile> bak_candidate = bak_opened.MoveValue();
      if (!stub_pages_match(*bak_candidate)) {
        continue;
      }
      std::error_code ren_ec;
      std::filesystem::rename(it->path(), p, ren_ec);
      if (ren_ec) {
        LOG(WARN) << "Failed to restore matching backup tlcs "
                  << it->path().string() << " to " << path << ": "
                  << ren_ec.message();
      }
      tlcs = std::move(bak_candidate);
      break;
    }
  }
  if (tlcs == nullptr && open_failed) {
    if (version_mismatch) {
      // Stub pages carry no inline row data, so `.tlcs` is the sole primary
      // copy of this table. Never unlink it on version mismatch (DB-02).
      return StatusError(
          StatusCode::kCorrupt,
          "TLCS file " + path +
              " has incompatible format version and table pages are columnar "
              "stubs (cannot rebuild from row pages); file preserved on disk "
              "— reopen with matching binary version or reload database");
    }
    return open_status;
  }

  std::unique_lock attach_lock(tlcs_attach_mu_);
  const bool live_incarnation =
      table.IncarnationState() == nullptr || table.IncarnationState()->IsLive();
  if (table.GetBackingTlcsStore() == nullptr && tlcs != nullptr &&
      live_incarnation) {
    const bool full_stub_match = !has_cycle && all_pages_are_stubs &&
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
  return CompactTableImpl(ctx, schema_name, write_checkpoint,
                          refresh_statistics, non_blocking_quiescence, {});
}

Status Database::ImportOfflineTable(TransactionContext& ctx,
                                    std::string_view name,
                                    const ImportRowReader& next) {
  if (!next || ctx.txn_.IsReadOnly() || ctx.txn_.HasLogRecord()) {
    return Status::kInvalidArgument;
  }
  return CompactTableImpl(ctx, name, false, true, false, next);
}

Status Database::ImportOfflineTable(TransactionContext& ctx,
                                    std::string_view name,
                                    const TlcsImportSource& source) {
  if (!source.read || source.workers == 0 || ctx.txn_.IsReadOnly() ||
      ctx.txn_.HasLogRecord()) {
    return Status::kInvalidArgument;
  }
  return CompactTableImpl(ctx, name, false, true, false, {}, &source);
}

Status Database::CompactTableImpl(TransactionContext& ctx,
                                  std::string_view schema_name,
                                  bool write_checkpoint,
                                  bool refresh_statistics,
                                  bool non_blocking_quiescence,
                                  const ImportRowReader& next,
                                  const TlcsImportSource* chunks) {
  const uint64_t before_schema_epoch = SchemaEpoch();
  ASSIGN_OR_RETURN(Table, tbl, GetTable(ctx, schema_name));
  if (tbl.FirstPageId() == 0) {
    return Status::kNotExists;
  }
  if (tbl.SearchIndexCount() > 0 || tbl.VectorIndexCount() > 0) {
    // Search postings and in-memory HNSW vector graphs address rows by
    // RowPosition and are not rebuilt by the TLCS rewrite; keep such tables
    // row-paged.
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
  if (!force_recompact && existing_tlcs != nullptr &&
      existing_tlcs->FormatVersion() >= TlcsFile::kFormatVersion) {
    if (existing_tlcs->LayoutGeneration() == tbl.LayoutGeneration() &&
        existing_tlcs->FirstPageId() == tbl.FirstPageId()) {
      if (refresh_statistics && !ctx.txn_.IsReadOnly()) {
        return RefreshStatistics(ctx, schema_name);
      }
      return Status::kSuccess;
    }
    bool all_stub_pages = true;
    size_t chain_count = 0;
    std::unordered_set<page_id_t> seen;
    page_id_t pid = tbl.FirstPageId();
    while (pid != 0) {
      if (!seen.insert(pid).second) {
        return StatusError(StatusCode::kCorrupt,
                           "cycle detected while inspecting table chain");
      }
      ASSIGN_OR_RETURN(PageRef, page,
                       storage_->pm_->GetPage(pid, /*shared=*/true));
      if (page.IsNull() || page->Type() != PageType::kRowPage) {
        return StatusError(StatusCode::kCorrupt,
                           "invalid page type during tlcs compaction check");
      }
      const RowPage& rp = page->body.row_page;
      const page_id_t next_pid = rp.next_page_id_;
      if (!rp.IsColumnarStub()) {
        if (existing_tlcs->TotalRows() != 0 || pid != tbl.FirstPageId() ||
            next_pid != 0 || rp.RowMax() != 0) {
          all_stub_pages = false;
          break;
        }
      }
      ++chain_count;
      pid = next_pid;
    }
    if (all_stub_pages &&
        ((existing_tlcs->TotalRows() == 0 && chain_count == 1) ||
         chain_count == existing_tlcs->BlockCount())) {
      if (refresh_statistics && !ctx.txn_.IsReadOnly()) {
        return RefreshStatistics(ctx, schema_name);
      }
      return Status::kSuccess;
    }
  }

  const uint64_t before_gen = tbl.LayoutGeneration();
  const std::string final_path =
      TlcsPathForTable(storage_->DBName(), tbl.FirstPageId());
  static std::atomic<uint64_t> compaction_temp_seq{0};
  const uint64_t attempt_seq =
      compaction_temp_seq.fetch_add(1, std::memory_order_relaxed);
  const auto attempt_ns = static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::system_clock::now().time_since_epoch())
          .count());
  const std::string attempt_tag = std::to_string(platform::GetPid()) + "." +
                                  std::to_string(attempt_ns) + "." +
                                  std::to_string(attempt_seq);
  const std::string temp_path = final_path + ".tmp." + attempt_tag;
  const std::string backup_path = final_path + ".bak." + attempt_tag;

  if (ctx.txn_.IsReadOnly() && tbl.IndexCount() > 0) {
    return StatusError(StatusCode::kInvalidArgument,
                       "cannot compact table with secondary indexes in a "
                       "read-only transaction");
  }
  if (ctx.txn_.HasOtherCatalogDirtyTransactions()) {
    return Status::kConflicts;
  }
  if (non_blocking_quiescence && ctx.txn_.HasAnyPageVersionChains()) {
    return Status::kConflicts;
  }

  ASSIGN_OR_RETURN(PendingTlcsCommit, pending,
                   WriteTlcsTempFile(ctx.txn_, tbl, existing_tlcs.get(),
                                     temp_path, next, chunks));

  struct ResumeTableGuard {
    std::shared_ptr<TableIncarnation> state;
    bool active{false};
    ResumeTableGuard(std::shared_ptr<TableIncarnation> s, bool a)
        : state(std::move(s)), active(a) {}
    ResumeTableGuard(const ResumeTableGuard&) = delete;
    ResumeTableGuard& operator=(const ResumeTableGuard&) = delete;
    ResumeTableGuard(ResumeTableGuard&&) = delete;
    ResumeTableGuard& operator=(ResumeTableGuard&&) = delete;
    ~ResumeTableGuard() {
      if (active && state != nullptr) {
        state->AbortDrop();
      }
    }
  };
  if (!incarnation->BeginDrop()) {
    return Status::kConflicts;
  }
  ResumeTableGuard resume_guard(incarnation, true);

  if (!incarnation->WaitForQuiescence(ctx.txn_.ID(), non_blocking_quiescence)) {
    return Status::kConflicts;
  }
  if (tbl.LayoutGeneration() != before_gen) {
    return Status::kConflicts;
  }
  RETURN_IF_FAIL(storage_->pm_->WaitForTableTailQuiescence(tbl.FirstPageId(),
                                                           ctx.txn_.ID()));
  if (tbl.LayoutGeneration() != before_gen) {
    return Status::kConflicts;
  }
  {
    // Take catalog_mu_ briefly after quiescence so no concurrent DDL (e.g.
    // CREATE INDEX between releasing its TableLease and marking its txn
    // catalog-dirty) can slip past the check below.
    std::scoped_lock catalog_lock(catalog_mu_);
    if (ctx.txn_.HasOtherCatalogDirtyTransactions()) {
      return Status::kConflicts;
    }
    if (SchemaEpoch() != before_schema_epoch) {
      // A catalog DDL committed after `tbl` was snapshotted (e.g. concurrent
      // CREATE INDEX). Re-read the latest committed metadata so we never
      // install stubs while missing a newly committed index or schema change.
      TransactionContext fresh_ctx = BeginReadOnlyContext();
      StatusOr<Table> latest = GetTable(fresh_ctx, tbl.GetSchema().Name());
      if (!latest.HasValue() ||
          latest.Value().FirstPageId() != tbl.FirstPageId() ||
          latest.Value().GetSchema() != tbl.GetSchema() ||
          latest.Value().IndexCount() != tbl.IndexCount() ||
          latest.Value().SearchIndexCount() != tbl.SearchIndexCount() ||
          latest.Value().VectorIndexCount() != tbl.VectorIndexCount()) {
        return Status::kConflicts;
      }
      for (size_t i = 0; i < tbl.IndexCount(); ++i) {
        if (latest.Value().GetIndex(i).Root() != tbl.GetIndex(i).Root()) {
          return Status::kConflicts;
        }
      }
    }
  }
  // P356/426: a stub serves every row as one current TLCS image.  Demoting a
  // page that still carries registered MVCC version chains -- an open
  // snapshot, or a rewrite by a writer that quiescence did not drain (an
  // idle-between-statements multi-statement transaction holds no lease) --
  // would erase that history and make pinned reads jump to the current
  // image.  Refuse this compaction round instead; the next one runs once the
  // chains retire.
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

  auto rebuild_indexes = [&](Transaction& index_txn,
                             const TlcsFile& tlcs) -> Status {
    const size_t num_indexes = tbl.IndexCount();
    if (num_indexes == 0) {
      return Status::kSuccess;
    }
    if (index_txn.HasForeignIndexReservations()) {
      // T3894: a kConflicts drain timeout used to be discarded with (void).
      // Rebuilding the whole key set while a foreign transaction still holds
      // an index-undo reservation races that txn's commit/abort replay and
      // can drop entries or leave ghosts behind, so fail the compaction
      // (the ResumeTableGuard above unwinds it) instead of rebuilding
      // on a stale canonical set.
      RETURN_IF_FAIL(index_txn.WaitAllIndexReservationsDrain(
          std::chrono::milliseconds(250)));
    }
    std::vector<page_id_t> index_roots;
    index_roots.reserve(num_indexes);
    for (size_t i = 0; i < num_indexes; ++i) {
      index_roots.push_back(tbl.GetIndex(i).Root());
    }
    auto index_guards = index_txn.AcquireIndexWriteGuards(index_roots);
    // Rebuild one index at a time and account its staging map against
    // ProcessMemoryBudget so peak memory scales with a single index rather
    // than N_rows x N_indexes simultaneously.
    for (size_t i = 0; i < num_indexes; ++i) {
      const Index& idx = tbl.GetIndex(i);
      const bool use_composite =
          Table::CompositeNonUniqueIndexWritesEnabled() &&
          !idx.RetainsDeletedEntries();
      constexpr size_t kMaxIndexKeyBytes = 16ULL * 1024ULL * 1024ULL;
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
      struct MapBudgetGuard {
        decltype(release_budget)& fn;
        explicit MapBudgetGuard(decltype(release_budget)& f) : fn(f) {}
        MapBudgetGuard(const MapBudgetGuard&) = delete;
        MapBudgetGuard& operator=(const MapBudgetGuard&) = delete;
        MapBudgetGuard(MapBudgetGuard&&) = delete;
        MapBudgetGuard& operator=(MapBudgetGuard&&) = delete;
        ~MapBudgetGuard() { fn(); }
      } budget_guard(release_budget);

      bool stream_fallback = false;
      Status collect_status = tlcs.ForEachBlockRow(
          tbl.GetSchema(),
          [&](page_id_t pid, slot_t slot, const Row& row) -> Status {
            const RowPosition pos(pid, slot);
            const bool key_has_null = std::ranges::any_of(
                idx.sc_.key_,
                [&row](const slot_t col) { return row[col].IsNull(); });
            std::vector<Value> include_vals;
            include_vals.reserve(idx.sc_.include_.size());
            for (const slot_t col : idx.sc_.include_) {
              include_vals.push_back(row[col]);
            }
            std::string key = idx.GenerateKey(row);
            if (idx.StoresSingleValue() && !key_has_null) {
              IndexValueType entry{.pos = pos,
                                   .include = Row(std::move(include_vals))};
              ASSIGN_OR_RETURN(std::string, encoded, TryEncode(entry));
              const size_t est = key.size() + encoded.size() + 64;
              if (!ProcessMemoryBudget::Global().TryReserve(
                      MemoryPoolKind::kStorage, est)) {
                stream_fallback = true;
                return StatusCode::kMemoryLimitExceeded;
              }
              reserved_bytes += est;
              single_map.emplace(std::move(key), std::move(encoded));
            } else if (use_composite) {
              std::string comp_key = LsmIndex::EncodeSqlCompositeKey(key, pos);
              if (comp_key.size() > kMaxIndexKeyBytes) {
                return StatusError(StatusCode::kTooBigData,
                                   "index key exceeds maximum size");
              }
              std::string encoded_include;
              if (!idx.sc_.include_.empty()) {
                ASSIGN_OR_RETURN(std::string, encoded,
                                 TryEncode(Row(std::move(include_vals))));
                encoded_include = std::move(encoded);
              }
              const size_t est = comp_key.size() + encoded_include.size() + 64;
              if (!ProcessMemoryBudget::Global().TryReserve(
                      MemoryPoolKind::kStorage, est)) {
                stream_fallback = true;
                return StatusCode::kMemoryLimitExceeded;
              }
              reserved_bytes += est;
              single_map.emplace(std::move(comp_key),
                                 std::move(encoded_include));
            } else {
              IndexValueType entry{.pos = pos,
                                   .include = Row(std::move(include_vals))};
              const size_t est = key.size() + sizeof(IndexValueType) +
                                 (idx.sc_.include_.size() * sizeof(Value)) + 64;
              if (!ProcessMemoryBudget::Global().TryReserve(
                      MemoryPoolKind::kStorage, est)) {
                stream_fallback = true;
                return StatusCode::kMemoryLimitExceeded;
              }
              reserved_bytes += est;
              multi_map[std::move(key)].push_back(std::move(entry));
            }
            return Status::kSuccess;
          });
      if (!stream_fallback) {
        RETURN_IF_FAIL(collect_status);
      }

      LsmIndex lsm(idx.Root());
      if (stream_fallback) {
        // X-16: bounded-memory external merge sort via SpillStore replaces the
        // O(K^2) per-row ReadVisible+Decode+Update loop with O(N log N) sorted
        // run grouping (one lsm.Insert per distinct multi-value key).
        single_map.clear();
        multi_map.clear();
        release_budget();
        LsmIndexIterator existing = lsm.Begin(index_txn, "", "");
        while (existing.IsValid()) {
          RETURN_IF_FAIL(lsm.Delete(index_txn, existing.Key()));
          ++existing;
        }
        RETURN_IF_FAIL(existing.GetStatus());

        struct SortItem {
          std::string key;
          std::string encoded_entry;
        };
        constexpr size_t kRunBufferBytes = size_t{512} * 1024;
        std::vector<SortItem> run_buf;
        size_t run_bytes = 0;
        std::unique_ptr<SpillStore> spill_store;
        std::vector<SpillSegmentId> run_segments;

        auto flush_sorted_run = [&]() -> Status {
          if (run_buf.empty()) {
            return Status::kSuccess;
          }
          std::ranges::stable_sort(run_buf,
                                   [](const SortItem& a, const SortItem& b) {
                                     return a.key < b.key;
                                   });
          if (!spill_store) {
            spill_store = std::make_unique<SpillStore>();
          }
          SpillSegmentWriter writer(spill_store.get(), size_t{64} * 1024);
          for (const SortItem& item : run_buf) {
            const auto klen = static_cast<uint32_t>(item.key.size());
            const auto vlen = static_cast<uint32_t>(item.encoded_entry.size());
            RETURN_IF_FAIL(writer.WritePod(klen));
            RETURN_IF_FAIL(writer.WritePod(vlen));
            if (klen > 0) {
              RETURN_IF_FAIL(writer.Write(item.key));
            }
            if (vlen > 0) {
              RETURN_IF_FAIL(writer.Write(item.encoded_entry));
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
              const RowPosition pos(pid, slot);
              const bool key_has_null = std::ranges::any_of(
                  idx.sc_.key_,
                  [&row](const slot_t col) { return row[col].IsNull(); });
              std::vector<Value> include_vals;
              include_vals.reserve(idx.sc_.include_.size());
              for (const slot_t col : idx.sc_.include_) {
                include_vals.push_back(row[col]);
              }
              std::string key = idx.GenerateKey(row);
              if (idx.StoresSingleValue() && !key_has_null) {
                IndexValueType entry{.pos = pos,
                                     .include = Row(std::move(include_vals))};
                ASSIGN_OR_RETURN(std::string, encoded_entry, TryEncode(entry));
                return lsm.Insert(index_txn, key, encoded_entry);
              }
              if (use_composite) {
                const std::string comp_key =
                    LsmIndex::EncodeSqlCompositeKey(key, pos);
                if (comp_key.size() > kMaxIndexKeyBytes) {
                  return StatusError(StatusCode::kTooBigData,
                                     "index key exceeds maximum size");
                }
                std::string encoded_include;
                if (!idx.sc_.include_.empty()) {
                  ASSIGN_OR_RETURN(std::string, encoded,
                                   TryEncode(Row(std::move(include_vals))));
                  encoded_include = std::move(encoded);
                }
                return lsm.Insert(index_txn, comp_key, encoded_include);
              }
              IndexValueType entry{.pos = pos,
                                   .include = Row(std::move(include_vals))};
              ASSIGN_OR_RETURN(std::string, encoded_entry, TryEncode(entry));
              run_bytes += key.size() + encoded_entry.size() + sizeof(SortItem);
              run_buf.push_back(
                  SortItem{.key = std::move(key),
                           .encoded_entry = std::move(encoded_entry)});
              if (run_bytes >= kRunBufferBytes) {
                RETURN_IF_FAIL(flush_sorted_run());
              }
              return Status::kSuccess;
            }));

        if (run_segments.empty()) {
          if (!run_buf.empty()) {
            std::ranges::stable_sort(run_buf,
                                     [](const SortItem& a, const SortItem& b) {
                                       return a.key < b.key;
                                     });
            size_t run_i = 0;
            while (run_i < run_buf.size()) {
              const std::string& cur_key = run_buf[run_i].key;
              std::vector<IndexValueType> vec;
              while (run_i < run_buf.size() && run_buf[run_i].key == cur_key) {
                ASSIGN_OR_RETURN(
                    IndexValueType, decoded,
                    Decode<IndexValueType>(run_buf[run_i].encoded_entry));
                vec.push_back(std::move(decoded));
                ++run_i;
              }
              RETURN_IF_FAIL(lsm.Insert(index_txn, cur_key, Encode(vec)));
            }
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
              uint32_t klen = 0;
              uint32_t vlen = 0;
              RETURN_IF_FAIL(reader->ReadPod(&klen));
              RETURN_IF_FAIL(reader->ReadPod(&vlen));
              key.resize(klen);
              if (klen > 0) {
                RETURN_IF_FAIL(reader->ReadExact(key.data(), klen));
              }
              encoded_entry.resize(vlen);
              if (vlen > 0) {
                RETURN_IF_FAIL(reader->ReadExact(encoded_entry.data(), vlen));
              }
              valid = true;
              return Status::kSuccess;
            }
          };

          std::vector<RunCursor> cursors;
          cursors.reserve(run_segments.size());
          for (const SpillSegmentId seg_id : run_segments) {
            RunCursor c;
            c.reader = std::make_unique<SpillSegmentReader>(
                spill_store.get(), seg_id, size_t{16} * 1024);
            RETURN_IF_FAIL(c.reader->Open());
            RETURN_IF_FAIL(c.Advance());
            if (c.valid) {
              cursors.push_back(std::move(c));
            }
          }

          auto cmp = [&cursors](size_t a, size_t b) {
            if (cursors[a].key != cursors[b].key) {
              return cursors[a].key > cursors[b].key;
            }
            return a > b;
          };
          std::priority_queue<size_t, std::vector<size_t>, decltype(cmp)> pq(
              cmp);
          for (size_t ri = 0; ri < cursors.size(); ++ri) {
            pq.push(ri);
          }

          std::string cur_key;
          std::vector<IndexValueType> cur_vec;
          while (!pq.empty()) {
            const size_t ri = pq.top();
            pq.pop();
            if (!cur_vec.empty() && cursors[ri].key != cur_key) {
              RETURN_IF_FAIL(lsm.Insert(index_txn, cur_key, Encode(cur_vec)));
              cur_vec.clear();
            }
            if (cur_vec.empty()) {
              cur_key = cursors[ri].key;
            }
            ASSIGN_OR_RETURN(IndexValueType, decoded,
                             Decode<IndexValueType>(cursors[ri].encoded_entry));
            cur_vec.push_back(std::move(decoded));
            RETURN_IF_FAIL(cursors[ri].Advance());
            if (cursors[ri].valid) {
              pq.push(ri);
            }
          }
          if (!cur_vec.empty()) {
            RETURN_IF_FAIL(lsm.Insert(index_txn, cur_key, Encode(cur_vec)));
          }
        }
        continue;
      }

      for (auto& [k, vec] : multi_map) {
        single_map.emplace(k, Encode(vec));
      }
      multi_map.clear();

      LsmIndexIterator existing = lsm.Begin(index_txn, "", "");
      auto tit = single_map.begin();
      while (existing.IsValid() && tit != single_map.end()) {
        const std::string cur_key = existing.Key();
        if (cur_key < tit->first) {
          RETURN_IF_FAIL(lsm.Delete(index_txn, cur_key));
          ++existing;
        } else if (tit->first < cur_key) {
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
      while (existing.IsValid()) {
        RETURN_IF_FAIL(lsm.Delete(index_txn, existing.Key()));
        ++existing;
      }
      RETURN_IF_FAIL(existing.GetStatus());
      while (tit != single_map.end()) {
        RETURN_IF_FAIL(lsm.Insert(index_txn, tit->first, tit->second));
        ++tit;
      }
      single_map.clear();
      release_budget();
    }
    return Status::kSuccess;
  };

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

  RETURN_IF_FAIL(
      FinalizeTlcsTempFile(pending, planned_stub_pids, before_gen + 1));

  // Prepare secondary index rebuilds against the staged temp file BEFORE
  // overwriting any live backing `.tlcs` file so an index-build failure never
  // corrupts an existing stub chain's backing storage on disk.
  std::optional<TransactionContext> compact_ctx;
  auto abort_compact_ctx = [&]() -> Status {
    Status st = Status::kSuccess;
    if (compact_ctx.has_value()) {
      if (!compact_ctx->txn_.IsFinished()) {
        st = compact_ctx->Abort();
        if (!st.ok()) {
          LOG(WARN) << "CompactTableImpl: failed to abort index rebuild "
                       "transaction: "
                    << st;
        }
      }
      compact_ctx.reset();
    }
    return st;
  };
  std::shared_ptr<TlcsFile> temp_tlcs;
  if (tbl.IndexCount() > 0) {
    auto temp_tlcs_or = TlcsFile::Open(pending.temp_path, tbl.GetSchema());
    if (!temp_tlcs_or.HasValue()) {
      return temp_tlcs_or.GetStatus();
    }
    temp_tlcs = temp_tlcs_or.MoveValue();
    compact_ctx.emplace(BeginContext());
    if (const Status st = rebuild_indexes(compact_ctx->txn_, *temp_tlcs);
        !st.ok()) {
      (void)abort_compact_ctx();
      return st;
    }
  }

  // Retain a hard link to any pre-existing `.tlcs` file across the rename and
  // until the post-compaction checkpoint succeeds:
  // - If BeginColumnarStubReplacement or PreCommit fails and rolls back,
  //   restore the prior file (or remove any newly published `.tlcs` when none
  //   existed before).
  // - If the process crashes after stub commit and before WriteCheckpoint
  //   completes, recovery can restore this matching `.bak.*` file to pair with
  //   the old checkpoint snapshot instead of attaching the newer `.tlcs`
  //   generation.
  struct ExistingTlcsBackupGuard {
    enum class Action : uint8_t { kRevert, kKeepBackup, kRemoveBackup };
    std::string final_path;
    std::string backup_path;
    bool has_backup{false};
    bool published_new{false};
    Action action{Action::kRevert};
    ExistingTlcsBackupGuard(std::string final_p, std::string backup_p)
        : final_path(std::move(final_p)), backup_path(std::move(backup_p)) {}
    ExistingTlcsBackupGuard(const ExistingTlcsBackupGuard&) = delete;
    ExistingTlcsBackupGuard& operator=(const ExistingTlcsBackupGuard&) = delete;
    ExistingTlcsBackupGuard(ExistingTlcsBackupGuard&&) = delete;
    ExistingTlcsBackupGuard& operator=(ExistingTlcsBackupGuard&&) = delete;
    ~ExistingTlcsBackupGuard() {
      std::error_code ec;
      if (action == Action::kRemoveBackup) {
        if (has_backup) {
          std::filesystem::remove(backup_path, ec);
          if (ec) {
            LOG(WARN) << "ExistingTlcsBackupGuard: failed to remove backup "
                      << backup_path << ": " << ec.message();
          }
        }
        return;
      }
      if (action == Action::kKeepBackup) {
        return;
      }
      if (has_backup) {
        std::filesystem::rename(backup_path, final_path, ec);
        if (ec) {
          LOG(WARN) << "ExistingTlcsBackupGuard: failed to restore backup "
                    << backup_path << " to " << final_path << ": "
                    << ec.message();
        }
      } else if (published_new) {
        std::filesystem::remove(final_path, ec);
        if (ec) {
          LOG(WARN) << "ExistingTlcsBackupGuard: failed to remove unpublished "
                    << final_path << ": " << ec.message();
        }
      }
    }
  } backup_guard(final_path, backup_path);
  {
    std::error_code exists_ec;
    const bool final_exists = std::filesystem::exists(final_path, exists_ec);
    if (exists_ec) {
      (void)abort_compact_ctx();
      return StatusError(StatusCode::kIOError,
                         "failed to stat existing tlcs file " + final_path +
                             ": " + exists_ec.message());
    }
    if (final_exists) {
      std::error_code link_ec;
      std::filesystem::remove(backup_path, link_ec);
      link_ec.clear();
      std::filesystem::create_hard_link(final_path, backup_path, link_ec);
      if (link_ec) {
        (void)abort_compact_ctx();
        return StatusError(StatusCode::kIOError,
                           "failed to create pre-compaction backup link " +
                               backup_path + " for " + final_path + ": " +
                               link_ec.message());
      }
      backup_guard.has_backup = true;
    }
  }

  // Publish the finalized file BEFORE the page chain is replaced with
  // columnar stubs (for both in-place and growing compactions). A failed
  // finalize/rename leaves the existing row-page chain intact and never
  // exposes stubs without a readable backing TLCS file.
  if (Status rename_st = RenameFinalizedTlcsTemp(pending, final_path);
      !rename_st.ok()) {
    (void)abort_compact_ctx();
    if (!backup_guard.has_backup) {
      std::error_code tmp_ec;
      if (!std::filesystem::exists(pending.temp_path, tmp_ec) && !tmp_ec) {
        backup_guard.published_new = true;
      }
    }
    return rename_st;
  }
  backup_guard.published_new = true;

  // Open and validate the published `.tlcs` file BEFORE mutating the in-memory
  // page chain into columnar stubs (DB-02). If opening fails here, the old
  // row-page chain is still intact and `backup_guard` reverts `final_path`
  // cleanly (or removes the newly created file when none existed before).
  temp_tlcs.reset();
  std::shared_ptr<TlcsFile> opened;
  {
    auto opened_or = TlcsFile::Open(final_path, tbl.GetSchema());
    if (!opened_or.HasValue()) {
      (void)abort_compact_ctx();
      return opened_or.GetStatus();
    }
    opened = opened_or.MoveValue();
  }

  auto begin_stub_replacement =
      [&]() -> StatusOr<PageManager::ColumnarStubInstallGuard> {
    compaction_lsn = std::max(compaction_lsn, storage_->logger_->BufferedLSN());
    return storage_->pm_->BeginColumnarStubReplacement(
        tbl.FirstPageId(), pending.old_pids, pending.block_row_counts,
        compaction_lsn, extra_stub_pids);
  };
  auto commit_stubs_without_index_writes = [&]() -> Status {
    (void)abort_compact_ctx();
    ASSIGN_OR_RETURN(PageManager::ColumnarStubInstallGuard, stub_guard,
                     begin_stub_replacement());
    stub_guard.Commit();
    backup_guard.action = ExistingTlcsBackupGuard::Action::kKeepBackup;
    return Status::kSuccess;
  };

  if (!compact_ctx.has_value() || !compact_ctx->txn_.HasLogRecord()) {
    RETURN_IF_FAIL(commit_stubs_without_index_writes());
  } else {
    for (int retry = 0; retry <= 16; ++retry) {
      StatusOr<PageManager::ColumnarStubInstallGuard> stub_guard_or =
          begin_stub_replacement();
      if (!stub_guard_or.HasValue()) {
        (void)abort_compact_ctx();
        return stub_guard_or.GetStatus();
      }
      PageManager::ColumnarStubInstallGuard stub_guard =
          stub_guard_or.MoveValue();

      Status commit_st = Status::kSuccess;
      if (before_compact_index_commit_hook_for_test_) {
        commit_st = before_compact_index_commit_hook_for_test_();
      }
      if (commit_st.ok()) {
        commit_st = compact_ctx->txn_.PreCommit();
      }
      if (commit_st.ok()) {
        stub_guard.Commit();
        backup_guard.action = ExistingTlcsBackupGuard::Action::kKeepBackup;
        compact_ctx.reset();
        break;
      }

      if (const Status rb_st = stub_guard.Rollback(); !rb_st.ok()) {
        (void)abort_compact_ctx();
        return rb_st;
      }

      if (commit_st == Status::kConflicts && retry < 16 && opened != nullptr) {
        std::this_thread::yield();
        if (const Status abort_st = abort_compact_ctx(); !abort_st.ok()) {
          return abort_st;
        }
        compact_ctx.emplace(BeginContext());
        commit_st = rebuild_indexes(compact_ctx->txn_, *opened);
        if (!commit_st.ok()) {
          (void)abort_compact_ctx();
          return commit_st;
        }
        if (!compact_ctx->txn_.HasLogRecord()) {
          RETURN_IF_FAIL(commit_stubs_without_index_writes());
          break;
        }
        continue;
      }

      (void)abort_compact_ctx();
      return commit_st;
    }
  }
  incarnation->BumpLayoutGeneration();

  // Release any old mmap/store reservation now that the new file is validated
  // and stubs + secondary indexes are committed.
  tbl.SetBackingTLCSStore(nullptr);
  existing_tlcs.reset();

  tbl.SetBackingTLCSStore(opened);
  {
    std::unique_lock attach_lock(tlcs_attach_mu_);
    tlcs_probed_pids_.insert(tbl.FirstPageId());
    if (incarnation != nullptr) {
      incarnation->MarkTlcsProbed();
    }
  }

  incarnation->AbortDrop();
  resume_guard.active = false;

  if (write_checkpoint || tbl.IndexCount() > 0 || had_existing_tlcs) {
    RETURN_IF_FAIL(storage_->cm_->WriteCheckpoint().GetStatus());
  }
  backup_guard.action = ExistingTlcsBackupGuard::Action::kRemoveBackup;

  if (refresh_statistics && !ctx.txn_.IsReadOnly()) {
    RETURN_IF_FAIL(RefreshStatistics(ctx, schema_name));
  } else {
    BumpSchemaEpoch();
  }
  return Status::kSuccess;
}

bool Database::TryAutoCompactTable(TransactionContext& ctx,
                                   std::string_view schema_name) {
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
    const bool empty_uncompacted =
        !rp.IsColumnarStub() && rp.next_page_id_ == 0 && rp.RowMax() == 0;
    if (rp.IsColumnarStub() || empty_uncompacted) {
      return false;
    }
  }
  const Status st = CompactTableToTlcs(
      ctx, schema_name, /*write_checkpoint=*/false,
      /*refresh_statistics=*/false, /*non_blocking_quiescence=*/true);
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
  if (analyze_tlcs == nullptr || analyze_tlcs[0] == '\0' ||
      analyze_tlcs[0] == '0') {
    return false;
  }
  if (!AutoTlcsEnabled()) {
    return false;
  }
  return TryAutoCompactTable(ctx, schema_name);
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
    const Status st = CompactTableToTlcs(ctx, name, /*write_checkpoint=*/false,
                                         /*refresh_statistics=*/false,
                                         /*non_blocking_quiescence=*/false);
    if (st == Status::kNotImplemented) {
      // Still close the context cleanly, and propagate a failed pre-commit
      // just like every other branch of this loop does.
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
  all_ok &= remove_path(database_name);
  all_ok &= remove_path(database_name + ".tmp");
  all_ok &= remove_path(database_name + ".ckpt");
  all_ok &= remove_path(database_name + ".ckpt.tmp");
  all_ok &= database_files::RemoveCompanionStorageFiles(database_name);
  const std::string base_name =
      database_name.ends_with(".db")
          ? database_name.substr(0, database_name.size() - 3)
          : database_name;
  if (database_name.ends_with(".db")) {
    all_ok &= database_files::RemoveCompanionStorageFiles(base_name);
  }
  all_ok &= remove_path(log_name);
  all_ok &= remove_path(log_name + ".meta");
  all_ok &= remove_path(log_name + ".meta.tmp");
  all_ok &= database_files::RemoveWalSegmentFiles(log_name);
  // Legacy cleanup only: MasterRecordName() is the retired
  // "<db>.last_checkpoint" file, which current code no longer writes. Keep
  // deleting it so DeleteAll also clears databases created by older versions.
  all_ok &= remove_path(master_record_name);
  all_ok &= remove_path(master_record_name + ".tmp");

  if (all_ok) {
    database_files::UnregisterCreated(base_name);
    return Status::kSuccess;
  }
  // Keep the database registered so process-exit cleanup gets another chance
  // once transient filesystem errors clear.
  database_files::RegisterCreated(base_name);
  return StatusError(
      StatusCode::kIOError,
      "failed to remove one or more database files for " + database_name);
}

void Database::DeleteAll() { std::ignore = TryDeleteAll(); }

}  // namespace tinylamb
