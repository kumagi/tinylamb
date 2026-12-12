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
#include "query/statement.hpp"

namespace tinylamb {

inline void ExpandSelectListNamesFromAst(
    const SelectStatement& sel,
    const std::unordered_map<std::string, std::shared_ptr<SelectStatement>>&
        outer_ctes,
    std::vector<std::string>* out, int depth = 0) {
  if (depth > 16) {
    return;
  }
  std::unordered_map<std::string, std::shared_ptr<SelectStatement>> ctes =
      outer_ctes;
  for (const auto& [name, cte_stmt] : sel.WithQueries()) {
    ctes[AsciiToLower(name)] = cte_stmt;
  }
  const auto eq_ci = [](std::string_view a, std::string_view b) {
    return AsciiToLower(a) == AsciiToLower(b);
  };
  for (const NamedExpression& item : sel.SelectList()) {
    if (item.expression && item.expression->Type() == TypeTag::kColumnValue &&
        item.expression->AsColumnValue().GetColumnName().name == "*") {
      const std::string& qualifier =
          item.expression->AsColumnValue().GetColumnName().schema;
      for (const SelectSource& src : sel.Sources()) {
        const std::string rel = !src.alias.empty() ? src.alias : src.table;
        if (!qualifier.empty() && !eq_ci(qualifier, src.alias) &&
            !eq_ci(qualifier, src.table)) {
          continue;
        }
        std::vector<std::string> expanded;
        if (src.query != nullptr) {
          ExpandSelectListNamesFromAst(*src.query, ctes, &expanded, depth + 1);
        } else if (!src.table.empty()) {
          const auto cte_it = ctes.find(AsciiToLower(src.table));
          if (cte_it != ctes.end() && cte_it->second != nullptr) {
            ExpandSelectListNamesFromAst(*cte_it->second, ctes, &expanded,
                                         depth + 1);
          }
        }
        for (std::string& col_name : expanded) {
          if (item.star_modifiers) {
            bool excluded = false;
            for (const std::string& ex : item.star_modifiers->except_columns) {
              const size_t dot = ex.find('.');
              if (dot != std::string::npos) {
                if (eq_ci(std::string_view(ex).substr(0, dot), rel) &&
                    eq_ci(std::string_view(ex).substr(dot + 1), col_name)) {
                  excluded = true;
                  break;
                }
              } else if (eq_ci(ex, col_name)) {
                excluded = true;
                break;
              }
            }
            if (excluded) {
              continue;
            }
          }
          out->push_back(std::move(col_name));
        }
      }
    } else if (!item.name.empty()) {
      out->push_back(item.name);
    } else if (item.expression &&
               item.expression->Type() == TypeTag::kColumnValue) {
      out->push_back(item.expression->AsColumnValue().GetColumnName().name);
    } else {
      out->emplace_back(item.expression ? item.expression->ToString()
                                        : "?column?");
    }
  }
}

}  // namespace tinylamb

#endif  // TINYLAMB_SERVER_SELECT_RESULT_NAMES_HPP
