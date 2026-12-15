/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_SERVER_SELECT_RESULT_NAMES_HPP
#define TINYLAMB_SERVER_SELECT_RESULT_NAMES_HPP

#include <memory>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/string_util.hpp"
#include "expression/column_value.hpp"
#include "expression/statement.hpp"

namespace tinylamb {

inline void ExpandSelectListNamesFromAst(
    const SelectStatement& sel,
    const std::unordered_map<std::string, std::shared_ptr<SelectStatement>>&
        outer_ctes,
    std::vector<std::string>* out, int depth = 0) {
  if (depth > 16) {
    return;
  }
  auto ctes = outer_ctes;
  for (const auto& [name, cte_stmt] : sel.WithQueries()) {
    ctes[AsciiToLower(name)] = cte_stmt;
  }
  auto eq_ci = [](std::string_view a, std::string_view b) {
    return AsciiToLower(a) == AsciiToLower(b);
  };
  for (const NamedExpression& item : sel.SelectList()) {
    const bool is_star =
        item.expression && item.expression->Type() == TypeTag::kColumnValue &&
        item.expression->AsColumnValue().GetColumnName().name == "*";
    if (!is_star) {
      if (!item.name.empty()) {
        out->push_back(item.name);
      } else if (item.expression &&
                 item.expression->Type() == TypeTag::kColumnValue) {
        out->push_back(item.expression->AsColumnValue().GetColumnName().name);
      } else {
        out->emplace_back(item.expression ? item.expression->ToString()
                                          : "?column?");
      }
      continue;
    }
    const std::string& qual =
        item.expression->AsColumnValue().GetColumnName().schema;
    for (const SelectSource& src : sel.Sources()) {
      const std::string& rel = src.alias.empty() ? src.table : src.alias;
      if (!qual.empty() && !eq_ci(qual, src.alias) && !eq_ci(qual, src.table)) {
        continue;
      }
      std::vector<std::string> expanded;
      if (src.query) {
        ExpandSelectListNamesFromAst(*src.query, ctes, &expanded, depth + 1);
      } else if (!src.table.empty()) {
        if (const auto it = ctes.find(AsciiToLower(src.table));
            it != ctes.end() && it->second) {
          ExpandSelectListNamesFromAst(*it->second, ctes, &expanded, depth + 1);
        }
      }
      for (std::string& col : expanded) {
        if (item.star_modifiers &&
            std::ranges::any_of(
                item.star_modifiers->except_columns,
                [&](const std::string& ex) {
                  const size_t dot = ex.find('.');
                  return dot != std::string::npos
                             ? (eq_ci(std::string_view(ex).substr(0, dot),
                                      rel) &&
                                eq_ci(std::string_view(ex).substr(dot + 1),
                                      col))
                             : eq_ci(ex, col);
                })) {
          continue;
        }
        out->push_back(std::move(col));
      }
    }
  }
}

}  // namespace tinylamb

#endif  // TINYLAMB_SERVER_SELECT_RESULT_NAMES_HPP
