/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <algorithm>
#include <bit>
#include <cctype>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <exception>
#include <functional>
#include <iostream>
#include <iterator>
#include <limits>
#include <memory>
#include <new>
#include <optional>
#include <ostream>
#include <ranges>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/memory_budget.hpp"
#include "common/platform/process.hpp"
#include "common/query_grant.hpp"
#include "common/string_util.hpp"
#include "executor/detail/scan_filter.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/query_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "plan/cascades.hpp"
#include "query/query_data.hpp"
#include "type/collation.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb::cascades {

namespace {

bool MatchPropertyColumnNames(std::string_view a, std::string_view b,
                              bool single_relation) {
  if (a == b) {
    return true;
  }
  if (!single_relation) {
    return false;
  }
  const auto dot_a = a.find('.');
  const auto dot_b = b.find('.');
  if (dot_a == std::string_view::npos && dot_b != std::string_view::npos) {
    return a == b.substr(dot_b + 1);
  }
  if (dot_b == std::string_view::npos && dot_a != std::string_view::npos) {
    return b == a.substr(dot_a + 1);
  }
  return false;
}

}  // namespace

bool LogicalProperties::AreEqual(const std::string& col_a,
                                 const std::string& col_b) const {
  if (col_a == col_b) {
    return true;
  }
  if (MatchPropertyColumnNames(col_a, col_b, single_relation)) {
    return true;
  }
  // Both-qualified spellings of one column (t.x vs u.x in a self-join) do not
  // match by name alone, but they are proved equal below when both exact
  // spellings appear in the same equivalence class; keep that path intact.
  for (const auto& ec : equivalence_classes) {
    bool has_a = false;
    bool has_b = false;
    for (const auto& c : ec) {
      if (MatchPropertyColumnNames(c, col_a, single_relation)) {
        has_a = true;
      }
      if (MatchPropertyColumnNames(c, col_b, single_relation)) {
        has_b = true;
      }
    }
    if (has_a && has_b) {
      return true;
    }
  }
  return false;
}

bool LogicalProperties::IsNotNull(const std::string& column) const {
  for (const auto& nn : not_null_columns) {
    if (MatchPropertyColumnNames(nn, column, single_relation)) {
      return true;
    }
  }
  for (const auto& ec : equivalence_classes) {
    bool has_col = false;
    bool has_nn = false;
    for (const auto& c : ec) {
      if (MatchPropertyColumnNames(c, column, single_relation)) {
        has_col = true;
      }
      for (const auto& nn : not_null_columns) {
        if (MatchPropertyColumnNames(c, nn, single_relation)) {
          has_nn = true;
        }
      }
    }
    if (has_col && has_nn) {
      return true;
    }
  }
  return false;
}

bool LogicalProperties::HasKey(const std::string& column) const {
  return IsUniqueOn({column});
}

bool LogicalProperties::IsUniqueOn(
    const std::unordered_set<std::string>& columns) const {
  if (max_1_row) {
    return true;
  }
  if (columns.empty()) {
    return false;
  }
  for (const auto& cand_key : candidate_keys) {
    if (cand_key.empty()) {
      continue;
    }
    bool key_satisfied = true;
    for (const auto& k : cand_key) {
      bool found = false;
      for (const auto& col : columns) {
        if (AreEqual(k, col)) {
          found = true;
          break;
        }
      }
      if (!found) {
        key_satisfied = false;
        break;
      }
    }
    if (key_satisfied) {
      return true;
    }
  }
  return false;
}

void Memo::RefreshLogicalProperties() {
  for (Group& group : groups_) {
    group.logical_properties_expression_count.reset();
    group.logical_properties_stale = true;
  }
  std::vector<uint8_t> state(groups_.size(), 0);
  // Explicit post-order DFS: CTE inlining can build a memo deeper than the
  // call stack can safely recurse (Pattern::Match has a depth guard; this
  // walk must not be the one that overflows). state 1 is "on the stack", so
  // cycles and already-settled groups are skipped exactly as before.
  for (size_t root = 0; root < groups_.size(); ++root) {
    if (state[root] != 0) {
      continue;
    }
    std::vector<std::pair<GroupId, bool>> stack;
    stack.emplace_back(static_cast<GroupId>(root), false);
    while (!stack.empty()) {
      const GroupId group = stack.back().first;
      const bool children_queued = stack.back().second;
      if (group >= groups_.size() || state[group] == 2) {
        stack.pop_back();
        continue;
      }
      if (children_queued) {
        DeriveLogicalProperties(group);
        state[group] = 2;
        stack.pop_back();
        continue;
      }
      state[group] = 1;
      stack.back().second = true;
      const auto& expressions = groups_[group].expressions;
      for (size_t i = expressions.size(); i > 0; --i) {
        const auto& children = expressions[i - 1].children;
        for (size_t j = children.size(); j > 0; --j) {
          const GroupId child = children[j - 1];
          if (child < groups_.size() && state[child] == 0) {
            stack.emplace_back(child, false);
          }
        }
      }
    }
  }
}

void Memo::InvalidateLogicalPropertyDependents(GroupId group) {
  if (group >= groups_.size()) {
    return;
  }
  std::vector<GroupId> pending;
  for (;;) {
    for (const GroupId dependent : groups_[group].logical_property_dependents) {
      if (dependent >= groups_.size() ||
          groups_[dependent].logical_properties_stale) {
        continue;
      }
      groups_[dependent].logical_properties_stale = true;
      pending.push_back(dependent);
    }
    if (pending.empty()) {
      return;
    }
    group = pending.back();
    pending.pop_back();
  }
}

namespace {

std::string EquivalenceClassKey(const std::unordered_set<std::string>& ec) {
  std::vector<std::string> members(ec.begin(), ec.end());
  std::ranges::sort(members);
  std::string key;
  for (const std::string& member : members) {
    key += std::to_string(member.size());
    key += ':';
    key += member;
    key += '\x1f';
  }
  return key;
}

// Appends `ec` to `props.equivalence_classes` unless a class with the same
// member set was already pushed through `seen_keys`. Join groups derive
// properties once per expression, and every join expression re-reports its
// children's classes plus its own equalities, so the same pairs arrive once
// per alternative; without dedup a large join's root group accumulates the
// pair set once per expression and every class scan pays for the duplicates.
void PushEquivalenceClass(LogicalProperties& props,
                          std::unordered_set<std::string>* seen_keys,
                          std::unordered_set<std::string> ec) {
  if (ec.size() < 2) {
    return;
  }
  if (!seen_keys->insert(EquivalenceClassKey(ec)).second) {
    return;
  }
  props.equivalence_classes.push_back(std::move(ec));
}

void PushCandidateKey(LogicalProperties& props,
                      std::unordered_set<std::string>* seen_ck_keys,
                      std::unordered_set<std::string> ck) {
  if (ck.empty()) {
    return;
  }
  if (!seen_ck_keys->insert(EquivalenceClassKey(ck)).second) {
    return;
  }
  props.candidate_keys.push_back(std::move(ck));
}

}  // namespace

void Memo::DeriveLogicalProperties(GroupId group_id) {
  if (group_id >= groups_.size()) {
    return;
  }
  Group& group = groups_[group_id];
  LogicalProperties& props = group.logical_properties;
  const bool uninitialized =
      !group.logical_properties_expression_count.has_value();
  const bool shrank =
      group.logical_properties_expression_count &&
      *group.logical_properties_expression_count > group.expressions.size();
  const bool rebuild =
      uninitialized || shrank || group.logical_properties_stale;
  if (!rebuild &&
      group.logical_properties_expression_count == group.expressions.size()) {
    return;
  }
  if (rebuild) {
    props = LogicalProperties{};
  }
  props.single_relation = (group.relations.size() == 1);
  std::unordered_set<std::string> seen_ec_keys;
  std::unordered_set<std::string> seen_ck_keys;
  if (!rebuild) {
    for (const auto& ec : props.equivalence_classes) {
      seen_ec_keys.insert(EquivalenceClassKey(ec));
    }
    for (const auto& ck : props.candidate_keys) {
      seen_ck_keys.insert(EquivalenceClassKey(ck));
    }
  }
  const auto push_ec = [&](std::unordered_set<std::string> ec) {
    PushEquivalenceClass(props, &seen_ec_keys, std::move(ec));
  };
  const auto push_ck = [&](std::unordered_set<std::string> ck) {
    PushCandidateKey(props, &seen_ck_keys, std::move(ck));
  };
  // Cross-type numeric equality (INT64 vs DOUBLE around 2^53) and mixed-
  // collation string equality (e.g. case-insensitive vs binary/plain VARCHAR)
  // are not substitutable under inferred filters; merging mismatched catalog
  // types or collations into one equivalence class can make inferred predicates
  // wrong (Lean: `cpp_cross_type_int64_double_nontransitive_bug`). Only
  // proven-same or unknown types/collations may be merged, for both selection
  // and join equalities.
  const auto columns_proven_mismatched_type = [&](const ColumnName& c1,
                                                  const ColumnName& c2) {
    // The catalog is keyed by relation identity, including query aliases.
    // A bare column identifies a type only when exactly one known input
    // exposes it and the schemas of all inputs are available.
    const auto column_for = [&](const ColumnName& c) -> const Column* {
      const ColumnName bare("", c.name);
      if (!c.schema.empty()) {
        const auto found = table_schemas_.find(c.schema);
        if (found == table_schemas_.end()) {
          return nullptr;
        }
        const int offset = found->second.Offset(bare);
        return offset < 0
                   ? nullptr
                   : &found->second.GetColumn(static_cast<size_t>(offset));
      }
      const Column* matched = nullptr;
      for (const auto& relation : group.relations) {
        const auto found = table_schemas_.find(relation);
        if (found == table_schemas_.end()) {
          return nullptr;
        }
        const int offset = found->second.Offset(bare);
        if (offset >= 0) {
          if (matched != nullptr) {
            return nullptr;
          }
          matched = &found->second.GetColumn(static_cast<size_t>(offset));
        }
      }
      return matched;
    };
    const Column* const first = column_for(c1);
    const Column* const second = column_for(c2);
    return first != nullptr && second != nullptr &&
           (first->Type() != second->Type() ||
            first->IsUnsigned() != second->IsUnsigned() ||
            first->IsInterval() != second->IsInterval() ||
            first->GetTextDomain() != second->GetTextDomain() ||
            first->GetCollation() != second->GetCollation());
  };

  const auto apply_filter_predicate = [&](const Expression& pred) {
    if (!pred) {
      return;
    }
    for (const auto& c : SplitConjuncts(pred)) {
      if (!c) {
        continue;
      }
      if (c->Type() == TypeTag::kBinaryExp) {
        const auto& bin = c->AsBinaryExpression();
        if (bin.Op() == BinaryOperation::kEquals && bin.Left() && bin.Right() &&
            bin.Left()->Type() == TypeTag::kColumnValue &&
            bin.Right()->Type() == TypeTag::kColumnValue) {
          const auto& c1 = bin.Left()->AsColumnValue().GetColumnName();
          const auto& c2 = bin.Right()->AsColumnValue().GetColumnName();
          if (!columns_proven_mismatched_type(c1, c2)) {
            push_ec({c1.ToString(), c2.ToString()});
          }
        }
      } else if (c->Type() == TypeTag::kUnaryExp) {
        const auto& unary = c->AsUnaryExpression();
        if (unary.Op() == UnaryOperation::kIsNotNull && unary.Child() &&
            unary.Child()->Type() == TypeTag::kColumnValue) {
          props.not_null_columns.insert(
              unary.Child()->AsColumnValue().GetColumnName().ToString());
        }
      }
    }
  };
  if (rebuild && group.filter) {
    apply_filter_predicate(group.filter);
  }

  if (group.expressions.empty()) {
    group.logical_properties_expression_count = 0;
    group.logical_properties_stale = false;
    InvalidateLogicalPropertyDependents(group_id);
    return;
  }
  const size_t first_expression =
      rebuild ? 0 : *group.logical_properties_expression_count;
  for (size_t expression_index = first_expression;
       expression_index < group.expressions.size(); ++expression_index) {
    const auto& expr = group.expressions[expression_index];
    switch (expr.operation) {
      case LogicalOperator::kScan: {
        // Catalog constraints describe the scan, not every derived group
        // whose relation set happens to contain this table. Projection,
        // aggregation and NULL extension can invalidate those guarantees.
        const auto found = table_schemas_.find(expr.table);
        const Schema* schema = expr.output_schema.ColumnCount() != 0
                                   ? &expr.output_schema
                               : found != table_schemas_.end() ? &found->second
                                                               : nullptr;
        if (schema == nullptr) {
          break;
        }
        std::unordered_set<std::string> primary_key;
        for (size_t i = 0; i < schema->ColumnCount(); ++i) {
          const Column& column = schema->GetColumn(i);
          const std::string name = column.Name().schema.empty()
                                       ? expr.table + "." + column.Name().name
                                       : column.Name().ToString();
          if (column.GetConstraint().ctype == Constraint::kPrimaryKey) {
            primary_key.insert(name);
          }
          if (column.IsNotNull()) {
            props.not_null_columns.insert(name);
          }
        }
        if (!primary_key.empty()) {
          push_ck(std::move(primary_key));
        }
        break;
      }
      case LogicalOperator::kProjection: {
        if (expr.children.size() != 1 || expr.children[0] >= groups_.size()) {
          break;
        }
        const auto& child = groups_[expr.children[0]].logical_properties;
        props.max_1_row = props.max_1_row || child.max_1_row;
        std::vector<std::pair<std::string, std::string>> columns;
        columns.reserve(expr.target_list.size());
        for (size_t i = 0; i < expr.target_list.size(); ++i) {
          const auto& target = expr.target_list[i];
          if (!target.expression ||
              target.expression->Type() != TypeTag::kColumnValue) {
            continue;
          }
          const std::string source =
              target.expression->AsColumnValue().GetColumnName().ToString();
          const std::string output =
              i < expr.output_schema.ColumnCount()
                  ? expr.output_schema.GetColumn(i).Name().ToString()
              : target.name.empty() ? source
                                    : target.name;
          columns.emplace_back(source, output);
          if (child.IsNotNull(source)) {
            props.not_null_columns.insert(output);
          }
        }
        for (const auto& key : child.candidate_keys) {
          std::unordered_set<std::string> mapped;
          mapped.reserve(key.size());
          for (const auto& member : key) {
            const auto found =
                std::ranges::find_if(columns, [&](const auto& column) {
                  return child.AreEqual(member, column.first);
                });
            if (found == columns.end()) {
              mapped.clear();
              break;
            }
            mapped.insert(found->second);
          }
          if (!mapped.empty()) {
            push_ck(std::move(mapped));
          }
        }
        // Translate child equivalence classes (and duplicate projections of the
        // same source column) into output-name space.
        std::vector<bool> grouped(columns.size(), false);
        for (size_t i = 0; i < columns.size(); ++i) {
          if (grouped[i]) {
            continue;
          }
          std::unordered_set<std::string> mapped_ec;
          mapped_ec.insert(columns[i].second);
          grouped[i] = true;
          for (size_t j = i + 1; j < columns.size(); ++j) {
            if (grouped[j]) {
              continue;
            }
            if (child.AreEqual(columns[i].first, columns[j].first)) {
              mapped_ec.insert(columns[j].second);
              grouped[j] = true;
            }
          }
          if (mapped_ec.size() >= 2) {
            push_ec(std::move(mapped_ec));
          }
        }
        break;
      }
      case LogicalOperator::kAggregation: {
        std::unordered_set<std::string> group_keys;
        bool all_columns = true;
        for (const auto& g : expr.grouping_sets) {
          if (g && g->Type() == TypeTag::kColumnValue) {
            group_keys.insert(g->AsColumnValue().GetColumnName().ToString());
          } else {
            all_columns = false;
          }
        }
        // Computed keys still form many groups. Also, the plain-column
        // subset of a mixed key list is not by itself a uniqueness proof.
        if (all_columns && !group_keys.empty()) {
          push_ck(group_keys);
        } else if (expr.grouping_sets.empty()) {
          props.max_1_row = true;
        }
        break;
      }
      case LogicalOperator::kLimit: {
        if (expr.limit_count == 1 && !expr.with_ties) {
          props.max_1_row = true;
        }
        if (!expr.children.empty() && expr.children[0] < groups_.size()) {
          const auto& child_props =
              groups_[expr.children[0]].logical_properties;
          for (const auto& ck : child_props.candidate_keys) {
            push_ck(ck);
          }
          for (const auto& nn : child_props.not_null_columns) {
            props.not_null_columns.insert(nn);
          }
          for (const auto& ec : child_props.equivalence_classes) {
            push_ec(ec);
          }
          if (child_props.max_1_row) {
            props.max_1_row = true;
          }
        }
        break;
      }
      case LogicalOperator::kValues: {
        if (expr.ValuesRows().size() <= 1) {
          props.max_1_row = true;
        }
        break;
      }
      case LogicalOperator::kSelection: {
        if (!expr.children.empty() && expr.children[0] < groups_.size()) {
          const auto& child_props =
              groups_[expr.children[0]].logical_properties;
          for (const auto& ck : child_props.candidate_keys) {
            push_ck(ck);
          }
          for (const auto& nn : child_props.not_null_columns) {
            props.not_null_columns.insert(nn);
          }
          for (const auto& ec : child_props.equivalence_classes) {
            push_ec(ec);
          }
          if (child_props.max_1_row) {
            props.max_1_row = true;
          }
        }
        if (expr.predicate && *expr.predicate) {
          apply_filter_predicate(*expr.predicate);
        }
        break;
      }
      case LogicalOperator::kJoin: {
        if (expr.children.size() == 2 && expr.children[0] < groups_.size() &&
            expr.children[1] < groups_.size()) {
          const auto& left_props = groups_[expr.children[0]].logical_properties;
          const auto& right_props =
              groups_[expr.children[1]].logical_properties;
          for (const auto& ec : left_props.equivalence_classes) {
            push_ec(ec);
          }
          for (const auto& ec : right_props.equivalence_classes) {
            push_ec(ec);
          }
          for (const auto& nn : left_props.not_null_columns) {
            props.not_null_columns.insert(nn);
          }
          for (const auto& nn : right_props.not_null_columns) {
            props.not_null_columns.insert(nn);
          }
          if (left_props.max_1_row && right_props.max_1_row) {
            props.max_1_row = true;
          }

          std::unordered_set<std::string> left_join_cols, right_join_cols;
          if (expr.predicate && *expr.predicate) {
            const auto& left_rels = groups_[expr.children[0]].relations;
            const auto& right_rels = groups_[expr.children[1]].relations;
            for (const auto& c : SplitConjuncts(*expr.predicate)) {
              if (!c || c->Type() != TypeTag::kBinaryExp) {
                continue;
              }
              const auto& bin = c->AsBinaryExpression();
              if (bin.Op() != BinaryOperation::kEquals) {
                continue;
              }
              if (bin.Left()->Type() == TypeTag::kColumnValue &&
                  bin.Right()->Type() == TypeTag::kColumnValue) {
                const auto& c1 = bin.Left()->AsColumnValue().GetColumnName();
                const auto& c2 = bin.Right()->AsColumnValue().GetColumnName();
                // Cross-type numeric equality (INT64 vs DOUBLE around 2^53)
                // is not transitive; do not merge mismatched catalog types
                // into one equivalence class (Lean:
                // `cpp_cross_type_int64_double_nontransitive_bug`).
                if (!columns_proven_mismatched_type(c1, c2)) {
                  push_ec({c1.ToString(), c2.ToString()});
                  if (std::ranges::find(left_rels, c1.schema) !=
                          left_rels.end() &&
                      std::ranges::find(right_rels, c2.schema) !=
                          right_rels.end()) {
                    left_join_cols.insert(c1.ToString());
                    right_join_cols.insert(c2.ToString());
                  } else if (std::ranges::find(right_rels, c1.schema) !=
                                 right_rels.end() &&
                             std::ranges::find(left_rels, c2.schema) !=
                                 left_rels.end()) {
                    right_join_cols.insert(c1.ToString());
                    left_join_cols.insert(c2.ToString());
                  }
                }
              }
            }
          }
          if (!right_join_cols.empty() &&
              right_props.IsUniqueOn(right_join_cols)) {
            for (const auto& ck : left_props.candidate_keys) {
              push_ck(ck);
            }
          }
          if (!left_join_cols.empty() &&
              left_props.IsUniqueOn(left_join_cols)) {
            for (const auto& ck : right_props.candidate_keys) {
              push_ck(ck);
            }
          }
        }
        break;
      }
      case LogicalOperator::kOuterJoin: {
        if (expr.children.size() == 2 && expr.children[0] < groups_.size() &&
            expr.children[1] < groups_.size()) {
          const auto& left_props = groups_[expr.children[0]].logical_properties;
          const auto& right_props =
              groups_[expr.children[1]].logical_properties;
          if (expr.join_type == 0) {  // LeftOuter
            // Lean proof: lean/TinylambOpt/NullRejectionAndGroupRewrites.lean
            //   (cpp_outerJoin_selfEq_candidateKey_bug, repairedPinsRightPk)
            for (const auto& nn : left_props.not_null_columns) {
              props.not_null_columns.insert(nn);
            }
            std::unordered_set<std::string> right_join_cols;
            if (expr.predicate && *expr.predicate) {
              const auto& left_rels = groups_[expr.children[0]].relations;
              const auto& right_rels = groups_[expr.children[1]].relations;
              const auto binds_per_left_row = [&](const ColumnName& right_col,
                                                  const Expression& side) {
                if (!side) {
                  return false;
                }
                if (side->Type() == TypeTag::kConstantValue) {
                  if (ContainsParameterSlot(side)) {
                    return false;
                  }
                  const Value& cv = side->AsConstantValue().GetValue();
                  if (cv.IsNull() || cv.Collation() != 0) {
                    return false;
                  }
                  if (const auto rf = table_schemas_.find(right_col.schema);
                      rf != table_schemas_.end()) {
                    const int roff =
                        rf->second.Offset(ColumnName("", right_col.name));
                    if (roff >= 0) {
                      const Column& rc =
                          rf->second.GetColumn(static_cast<size_t>(roff));
                      if (rc.Type() != cv.type ||
                          rc.IsUnsigned() != cv.IsUnsigned() ||
                          rc.IsInterval() != cv.IsInterval()) {
                        return false;
                      }
                    }
                  }
                  return true;
                }
                if (side->Type() == TypeTag::kColumnValue) {
                  const auto& col = side->AsColumnValue().GetColumnName();
                  return !col.schema.empty() &&
                         std::ranges::find(left_rels, col.schema) !=
                             left_rels.end() &&
                         !columns_proven_mismatched_type(right_col, col);
                }
                return false;
              };
              for (const auto& c : SplitConjuncts(*expr.predicate)) {
                if (!c || c->Type() != TypeTag::kBinaryExp) {
                  continue;
                }
                const auto& bin = c->AsBinaryExpression();
                if (bin.Op() != BinaryOperation::kEquals) {
                  continue;
                }
                if (bin.Left()->Type() == TypeTag::kColumnValue) {
                  const auto& col = bin.Left()->AsColumnValue().GetColumnName();
                  if (!col.schema.empty() &&
                      std::ranges::find(right_rels, col.schema) !=
                          right_rels.end() &&
                      binds_per_left_row(col, bin.Right())) {
                    right_join_cols.insert(col.ToString());
                  }
                }
                if (bin.Right()->Type() == TypeTag::kColumnValue) {
                  const auto& col =
                      bin.Right()->AsColumnValue().GetColumnName();
                  if (!col.schema.empty() &&
                      std::ranges::find(right_rels, col.schema) !=
                          right_rels.end() &&
                      binds_per_left_row(col, bin.Left())) {
                    right_join_cols.insert(col.ToString());
                  }
                }
              }
            }
            if (!right_join_cols.empty() &&
                right_props.IsUniqueOn(right_join_cols)) {
              for (const auto& ck : left_props.candidate_keys) {
                push_ck(ck);
              }
            }
          } else if (expr.join_type == 1) {  // RightOuter
            for (const auto& nn : right_props.not_null_columns) {
              props.not_null_columns.insert(nn);
            }
          }
        }
        break;
      }
      case LogicalOperator::kSemiJoin:
      case LogicalOperator::kAntiJoin: {
        if (!expr.children.empty() && expr.children[0] < groups_.size()) {
          const auto& left_props = groups_[expr.children[0]].logical_properties;
          for (const auto& ck : left_props.candidate_keys) {
            push_ck(ck);
          }
          for (const auto& nn : left_props.not_null_columns) {
            props.not_null_columns.insert(nn);
          }
          for (const auto& ec : left_props.equivalence_classes) {
            push_ec(ec);
          }
          if (left_props.max_1_row) {
            props.max_1_row = true;
          }
        }
        break;
      }
      case LogicalOperator::kDistinct:
      case LogicalOperator::kSort:
      case LogicalOperator::kTopN:
      case LogicalOperator::kWindow:
      case LogicalOperator::kSample: {
        if (expr.operation == LogicalOperator::kTopN && expr.limit_count == 1 &&
            !expr.with_ties) {
          props.max_1_row = true;
        }
        if (!expr.children.empty() && expr.children[0] < groups_.size()) {
          const auto& child_props =
              groups_[expr.children[0]].logical_properties;
          for (const auto& ck : child_props.candidate_keys) {
            push_ck(ck);
          }
          for (const auto& nn : child_props.not_null_columns) {
            props.not_null_columns.insert(nn);
          }
          for (const auto& ec : child_props.equivalence_classes) {
            push_ec(ec);
          }
          if (child_props.max_1_row) {
            props.max_1_row = true;
          }
        }
        break;
      }
      case LogicalOperator::kEmpty: {
        props.max_1_row = true;
        break;
      }
      default:
        break;
    }
  }
  group.logical_properties_expression_count = group.expressions.size();
  group.logical_properties_stale = false;
  InvalidateLogicalPropertyDependents(group_id);
}

Pattern Pattern::Any(std::string capture) {
  Pattern pattern;
  pattern.capture_ = std::move(capture);
  return pattern;
}

Pattern Pattern::Op(LogicalOperator operation, std::vector<Pattern> children,
                    std::string capture) {
  Pattern pattern;
  pattern.operation_ = operation;
  pattern.children_ = std::move(children);
  pattern.capture_ = std::move(capture);
  return pattern;
}

Pattern Pattern::Op(LogicalOperator operation, std::vector<Pattern> children,
                    std::string capture, PayloadConstraint payload) {
  Pattern pattern = Op(operation, std::move(children), std::move(capture));
  pattern.payload_ = payload;
  return pattern;
}

namespace {
// Equivalence rewrites can form cycles between memo groups; cap the
// Pattern/Match recursion instead of trusting a "finite query" comment.
constexpr size_t kMaxPatternMatchDepth = 512;
thread_local size_t tls_pattern_match_depth = 0;
struct
    PatternMatchDepthGuard {  // NOLINT(cppcoreguidelines-special-member-functions)
  bool entered{false};
  PatternMatchDepthGuard() {
    if (tls_pattern_match_depth < kMaxPatternMatchDepth) {
      ++tls_pattern_match_depth;
      entered = true;
    }
  }
  ~PatternMatchDepthGuard() {
    if (entered) {
      --tls_pattern_match_depth;
    }
  }
};
}  // namespace

bool Pattern::Capture(GroupId group, Bindings* bindings,
                      CaptureLog* inserted) const {
  if (capture_.empty()) {
    return true;
  }
  auto [it, added] = bindings->emplace(capture_, group);
  if (added) {
    inserted->push_back(&capture_);
  }
  return it->second == group;
}

bool Pattern::MatchGroup(const Memo& memo, GroupId group, Bindings* bindings,
                         CaptureLog* inserted) const {
  PatternMatchDepthGuard depth_guard;
  if (!depth_guard.entered) {
    return false;
  }
  if (!operation_) {
    return Capture(group, bindings, inserted);
  }
  return std::ranges::any_of(
      memo.Get(group).expressions, [&](const LogicalExpression& expression) {
        return MatchExpression(memo, group, expression, bindings, inserted);
      });
}

bool Pattern::MatchPayload(const Memo& memo,
                           const LogicalExpression& expression,
                           [[maybe_unused]] const Bindings& bindings) const {
  if (payload_.requires_predicate && !expression.predicate) {
    return false;
  }
  if (payload_.outer_join_type.has_value()) {
    if (expression.operation != LogicalOperator::kOuterJoin ||
        expression.join_type != *payload_.outer_join_type) {
      return false;
    }
  }
  if (!payload_.predicate_within_child) {
    return true;
  }
  const size_t child_index = *payload_.predicate_within_child;
  if (!expression.predicate || child_index >= expression.children.size()) {
    return false;
  }
  const Group& child = memo.Get(expression.children[child_index]);
  return std::ranges::all_of((*expression.predicate)->TouchedColumns(),
                             [&child](const ColumnName& column) {
                               // Unqualified names cannot be proven to belong
                               // to the child, so they fail the constraint
                               // (strict interpretation).
                               return !column.schema.empty() &&
                                      std::ranges::find(child.relations,
                                                        column.schema) !=
                                          child.relations.end();
                             });
}

bool Pattern::Match(
    const Memo& memo,
    GroupId group,  // NOLINT(misc-no-recursion) // Pattern matching recurses
                    // through memo groups; MatchGroup guards its depth.
    const LogicalExpression& expression, Bindings* bindings) const {
  CaptureLog inserted;
  return MatchExpression(memo, group, expression, bindings, &inserted);
}

bool Pattern::MatchExpression(const Memo& memo, GroupId group,
                              const LogicalExpression& expression,
                              Bindings* bindings, CaptureLog* inserted) const {
  if (operation_ && expression.operation != *operation_) {
    return false;
  }
  if (!children_.empty() && children_.size() != expression.children.size()) {
    return false;
  }
  const size_t checkpoint = inserted->size();
  if (!Capture(group, bindings, inserted)) {
    return false;
  }
  bool matched = true;
  for (size_t i = 0; matched && i < children_.size(); ++i) {
    matched = children_[i].MatchGroup(memo, expression.children[i], bindings,
                                      inserted);
  }
  if (matched && MatchPayload(memo, expression, *bindings)) {
    return true;
  }
  while (inserted->size() > checkpoint) {
    bindings->erase(*inserted->back());
    inserted->pop_back();
  }
  return false;
}

bool Rule::Apply(Memo& memo, GroupId group,
                 const LogicalExpression& expression) const {
  if (!MayApply(expression.operation)) {
    return false;
  }
  Bindings bindings;
  if (!pattern_.Match(memo, group, expression, &bindings)) {
    return false;
  }
  const size_t before_groups = memo.GroupCount();
  const size_t before_expressions = memo.ExpressionCount(group);
  const size_t before_revision = memo.Revision();
  transform_(bindings, memo, group, expression);
  return memo.GroupCount() != before_groups ||
         memo.ExpressionCount(group) != before_expressions ||
         memo.Revision() != before_revision;
}

RuleSet& RuleSet::Add(Rule rule) {
  const bool removed = Remove(rule.Name());
  rules_.push_back(std::move(rule));
  if (!removed) {
    const size_t idx = rules_.size() - 1;
    all_indices_.push_back(idx);
    for (size_t op = 0; op < kLogicalOperatorCount; ++op) {
      if (rules_[idx].MayApply(static_cast<LogicalOperator>(op))) {
        by_op_[op].push_back(idx);
      }
    }
  } else {
    RebuildIndex();
  }
  return *this;
}

bool RuleSet::Remove(std::string_view name) {
  const size_t old_size = rules_.size();
  std::erase_if(rules_, [&](const Rule& rule) { return rule.Name() == name; });
  if (old_size != rules_.size()) {
    RebuildIndex();
    return true;
  }
  return false;
}

void RuleSet::RebuildIndex() {
  for (auto& bucket : by_op_) {
    bucket.clear();
  }
  all_indices_.clear();
  all_indices_.reserve(rules_.size());
  for (size_t i = 0; i < rules_.size(); ++i) {
    all_indices_.push_back(i);
    for (size_t op = 0; op < kLogicalOperatorCount; ++op) {
      if (rules_[i].MayApply(static_cast<LogicalOperator>(op))) {
        by_op_[op].push_back(i);
      }
    }
  }
}

bool RuleSet::Contains(std::string_view name) const {
  return std::ranges::any_of(
      rules_, [&](const Rule& rule) { return rule.Name() == name; });
}

std::vector<std::string> RuleSet::Names() const {
  std::vector<std::string> names;
  names.reserve(rules_.size());
  for (const Rule& rule : rules_) {
    names.push_back(rule.Name());
  }
  return names;
}

std::string PhysicalProperties::Key() const {
  std::string key = require_row_position ? "rowpos:1" : "rowpos:0";
  // A key holds the rowpos/wait prefix, every ordering field and all the
  // trailing properties, not just one character per ordering column. Reserve
  // enough for the common case so the hot group x property path does not
  // reallocate on each append.
  key.reserve(64 + (ordering.size() * 32) + (partition_by.size() * 32) +
              (bloom_filter_keys.size() * 32) + collation.size());
  // Names are quoted identifiers and may legally contain the delimiters used
  // below. Escape them so ("a|b", "c") cannot share a key with ("a", "b|c").
  const auto append_name = [&](std::string_view name) {
    for (const char c : name) {
      if (c == '\\' || c == '|' || c == ':' || c == ',' || c == '.') {
        key.push_back('\\');
      }
      key.push_back(c);
    }
  };
  const auto append_column = [&](const ColumnName& column) {
    if (!column.schema.empty()) {
      append_name(column.schema);
      key.push_back('.');
    }
    append_name(column.name);
  };
  key.append(wait_for_write_intent ? "|wait:1" : "|wait:0");
  for (size_t i = 0; i < ordering.size(); ++i) {
    key.push_back('|');
    append_column(ordering[i]);
    key.push_back(':');
    key.push_back(i >= sort_ascending.size() || sort_ascending[i] ? 'a' : 'd');
    key.push_back(i < sort_nulls_first.size() ? ':' : '=');
    const std::optional<bool>& nulls_first =
        i < sort_nulls_first.size() ? sort_nulls_first[i] : std::nullopt;
    if (nulls_first.has_value()) {
      key.push_back(*nulls_first ? 'f' : 'l');
    } else {
      key.push_back('?');
    }
  }
  if (!partition_by.empty()) {
    key.append("|p:");
    for (size_t i = 0; i < partition_by.size(); ++i) {
      if (i > 0) {
        key.push_back(',');
      }
      append_column(partition_by[i]);
    }
  }
  if (!collation.empty()) {
    key.append("|col:");
    append_name(collation);
  }
  if (!bloom_filter_keys.empty()) {
    key.append("|bf:");
    for (size_t i = 0; i < bloom_filter_keys.size(); ++i) {
      if (i > 0) {
        key.push_back(',');
      }
      append_column(bloom_filter_keys[i]);
    }
  }
  // NOTE: this key order is NOT the FormatPhysicalProperties (EXPLAIN) order:
  // Key() puts the column list first and emits uniq before mult/lim/am/dist,
  // while EXPLAIN puts limit/access_method/distribution/distinct before
  // unique and collation before join_multiplicity. Keep each format stable on
  // its own; do not assume a key and its EXPLAIN rendering are interchangeable.
  // Keys are process-local memo cache keys (never persisted or used as a
  // cross-process golden value), so the uniq prefix is safe to reorder with
  // the rest of the trailing property block.
  if (is_unique) {
    key.append("|uniq:1");
  }
  if (join_multiplicity != JoinMultiplicity::kUnknown) {
    key.append("|mult:");
    AppendInteger(key, static_cast<int>(join_multiplicity));
  }
  key.append("|lim:");
  AppendInteger(key, limit_hint);
  key.append("|am:");
  AppendInteger(key, static_cast<int>(access_method));
  key.append("|dist:");
  AppendInteger(key, static_cast<int>(distribution));
  key.append("|distinct:");
  key.push_back(distinct ? '1' : '0');
  return key;
}

double EstimateEquijoinSelectivity(
    const std::vector<double>& key_selectivities) {
  if (key_selectivities.empty()) {
    return 1.0;
  }
  std::vector<double> ordered = key_selectivities;
  std::sort(ordered.begin(), ordered.end());
  double selectivity = 1.0;
  double weight = 1.0;
  for (double key_selectivity : ordered) {
    key_selectivity = std::clamp(key_selectivity, 0.0, 1.0);
    selectivity *= std::pow(key_selectivity, weight);
    weight *= 0.5;
  }
  return std::clamp(selectivity, 0.0, 1.0);
}

double EstimateMemorySpillCost(OperatorCostKind kind, double input_rows,
                               const MemoryBudget& budget) {
  constexpr double kConservativeNonFiniteSpillPenalty = 1e18;
  if (!std::isfinite(input_rows)) {
    return kConservativeNonFiniteSpillPenalty;
  }
  if (input_rows <= 0.0) {
    return 0.0;
  }
  if (!std::isfinite(budget.row_size_bytes) ||
      !std::isfinite(budget.io_spill_cost_multiplier)) {
    return kConservativeNonFiniteSpillPenalty;
  }
  if (budget.row_size_bytes <= 0.0 || budget.io_spill_cost_multiplier <= 0.0) {
    return 0.0;
  }
  if (!std::isfinite(budget.max_memory_bytes)) {
    return budget.max_memory_bytes > 0.0 ? 0.0
                                         : kConservativeNonFiniteSpillPenalty;
  }
  if (budget.max_memory_bytes <= 0.0) {
    return kConservativeNonFiniteSpillPenalty;
  }
  const double data_bytes = input_rows * budget.row_size_bytes;
  if (!std::isfinite(data_bytes)) {
    return kConservativeNonFiniteSpillPenalty;
  }
  if (data_bytes <= budget.max_memory_bytes) {
    return 0.0;
  }
  const double excess_ratio = data_bytes / budget.max_memory_bytes;
  // External merge / recursive partitioning I/O scales as O(N * log_F(N / M))
  // over the rows that exceed the in-memory budget, with fan-in/fan-out F in
  // [2, 32] (matching ooca-v2.md). Anchoring spilled_rows at (N - M_rows) and
  // log_F(excess_ratio) at 0 for excess_ratio == 1 keeps the cost continuous
  // across the memory boundary and strictly monotone in input_rows.
  constexpr double kSpillBufferBytes = 65536.0;
  const double fan =
      std::clamp(budget.max_memory_bytes / kSpillBufferBytes, 2.0, 32.0);
  const double capacity_rows = budget.max_memory_bytes / budget.row_size_bytes;
  const double spilled_rows = std::max(0.0, input_rows - capacity_rows);
  const double extra_passes = std::log(excess_ratio) / std::log(fan);
  double multiplier = budget.io_spill_cost_multiplier;
  if (kind == OperatorCostKind::kHashJoin) {
    multiplier *= 1.5;
  }
  const double spill_cost = spilled_rows * (1.0 + extra_passes) * multiplier;
  return std::isfinite(spill_cost) ? spill_cost
                                   : kConservativeNonFiniteSpillPenalty;
}

size_t EstimateSchemaRowBytes(const Schema& schema, size_t floor_bytes) {
  if (schema.ColumnCount() == 0) {
    return floor_bytes;
  }
  size_t total = 16;  // Row container / null-bitmap overhead.
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    const Column& col = schema.GetColumn(i);
    size_t width = 8;
    if (col.IsVector()) {
      width = std::max<size_t>(
          32, static_cast<size_t>(col.VectorDimension()) * sizeof(float) + 16);
    } else {
      switch (col.Type()) {
        case ValueType::kNull:
        case ValueType::kInt64:
        case ValueType::kDouble:
        case ValueType::kDate:
          width = 8;
          break;
        case ValueType::kNumeric:
          width = 24;
          break;
        case ValueType::kVarChar:
        case ValueType::kBytes: {
          const uint64_t declared = col.MaxLength();
          if (declared > 0) {
            width = 24 + static_cast<size_t>(
                             std::clamp<uint64_t>(declared / 2, 16, 4096));
          } else {
            width = 64;
          }
          break;
        }
        case ValueType::kArray:
        case ValueType::kStruct:
          width = 128;
          break;
      }
    }
    if (total > std::numeric_limits<size_t>::max() - width) {
      total = std::numeric_limits<size_t>::max();
      break;
    }
    total += width;
  }
  return std::max(floor_bytes, total);
}

size_t DefaultPlannerOperatorMemoryBudgetBytes() noexcept {
  const auto& pb = ProcessMemoryBudget::Global();
  if (pb.AlwaysSpillEnabled()) {
    constexpr size_t kAlwaysSpillPlannerBudgetBytes = size_t{256} << 10;
    const size_t override_bytes = pb.OpMemoryOverrideBytes();
    return override_bytes > 0
               ? std::min(override_bytes, kAlwaysSpillPlannerBudgetBytes)
               : kAlwaysSpillPlannerBudgetBytes;
  }
  const size_t override_bytes = pb.OpMemoryOverrideBytes();
  if (override_bytes > 0) {
    return override_bytes;
  }
  // Nominal deterministic per-operator budget B_op (ADR-0004 D2): reads only
  // static configured caps, never transient Used(), so planning stays
  // deterministic across concurrent load and safe for PreparedPlanCache.
  const size_t nominal = QueryMemoryGrant().OperatorBudgetBytes(0);
  return nominal > 0 ? nominal : (size_t{64} << 20);
}

const RuleContext& RuleContext::Empty() {
  // Function-local statics are initialized on first use, so this singleton is
  // never read before it is constructed regardless of translation-unit order.
  // Keep it that way: a namespace-scope default RuleContext (or a RuleSet
  // built from one) would reintroduce a static initialization order dependency
  // for SearchEngine::Explore/ImplementationRule::Apply.
  static const RuleContext empty;
  return empty;
}

std::vector<PlanAlternative> ImplementationRule::Apply(
    const Memo& memo, GroupId group, const LogicalExpression& expression,
    const std::vector<BestPlan>& children, const PhysicalProperties& properties,
    const RuleContext& context) const {
  if (!MayApply(expression.operation)) {
    return {};
  }
  Bindings bindings;
  if (!pattern_.Match(memo, group, expression, &bindings)) {
    return {};
  }
  return implement_(group, memo, bindings, expression, children, properties,
                    context);
}

ImplementationRuleSet& ImplementationRuleSet::Add(ImplementationRule rule) {
  const bool removed = Remove(rule.Name());
  rules_.push_back(std::move(rule));
  if (!removed) {
    const size_t idx = rules_.size() - 1;
    all_indices_.push_back(idx);
    for (size_t op = 0; op < kLogicalOperatorCount; ++op) {
      if (rules_[idx].MayApply(static_cast<LogicalOperator>(op))) {
        by_op_[op].push_back(idx);
      }
    }
  } else {
    RebuildIndex();
  }
  return *this;
}

bool ImplementationRuleSet::Remove(std::string_view name) {
  const size_t old_size = rules_.size();
  std::erase_if(rules_, [&](const ImplementationRule& rule) {
    return rule.Name() == name;
  });
  if (old_size != rules_.size()) {
    RebuildIndex();
    return true;
  }
  return false;
}

void ImplementationRuleSet::RebuildIndex() {
  for (auto& bucket : by_op_) {
    bucket.clear();
  }
  all_indices_.clear();
  all_indices_.reserve(rules_.size());
  for (size_t i = 0; i < rules_.size(); ++i) {
    all_indices_.push_back(i);
    for (size_t op = 0; op < kLogicalOperatorCount; ++op) {
      if (rules_[i].MayApply(static_cast<LogicalOperator>(op))) {
        by_op_[op].push_back(i);
      }
    }
  }
}

bool ImplementationRuleSet::Contains(std::string_view name) const {
  return std::ranges::any_of(rules_, [&](const ImplementationRule& rule) {
    return rule.Name() == name;
  });
}

constexpr size_t kMaxExploreRuleSteps = 50000;

namespace {
// Temporary plan-time profiling helper (TINYLAMB_PLAN_PROFILE=1).
double PlanProfileMillisSince(std::chrono::steady_clock::time_point begin) {
  return std::chrono::duration<double, std::milli>(
             std::chrono::steady_clock::now() - begin)
      .count();
}
}  // namespace

namespace {

std::string FormatPhysicalProperties(const PhysicalProperties& properties) {
  std::string out;
  out.reserve(256 + (properties.ordering.size() * 32) +
              (properties.partition_by.size() * 24) +
              (properties.bloom_filter_keys.size() * 24) +
              properties.collation.size());
  out.append("row_position=");
  out.append(properties.require_row_position ? "true" : "false");
  out.append(", wait_for_write_intent=");
  out.append(properties.wait_for_write_intent ? "true" : "false");
  out.append(", ordering=[");
  for (size_t i = 0; i < properties.ordering.size(); ++i) {
    if (i > 0) {
      out.push_back(',');
    }
    out.append(properties.ordering[i].ToString());
    if (i < properties.sort_ascending.size()) {
      out.append(properties.sort_ascending[i] ? " ASC" : " DESC");
    }
    const std::optional<bool>& nulls_first =
        i < properties.sort_nulls_first.size() ? properties.sort_nulls_first[i]
                                               : std::nullopt;
    if (nulls_first.has_value()) {
      out.append(*nulls_first ? " NULLS FIRST" : " NULLS LAST");
    }
  }
  out.append("], limit_hint=");
  if (properties.limit_hint == std::numeric_limits<size_t>::max()) {
    out.append("unlimited");
  } else {
    AppendInteger(out, properties.limit_hint);
  }
  out.append(", access_method=");
  AppendInteger(out, static_cast<int>(properties.access_method));
  out.append(", distribution=");
  AppendInteger(out, static_cast<int>(properties.distribution));
  out.append(", distinct=");
  out.append(properties.distinct ? "true" : "false");
  out.append(", unique=");
  out.append(properties.is_unique ? "true" : "false");
  if (!properties.collation.empty()) {
    out.append(", collation=");
    out.append(properties.collation);
  }
  if (properties.join_multiplicity != JoinMultiplicity::kUnknown) {
    out.append(", join_multiplicity=");
    AppendInteger(out, static_cast<int>(properties.join_multiplicity));
  }
  if (!properties.partition_by.empty()) {
    out.append(", partition_by=[");
    for (size_t i = 0; i < properties.partition_by.size(); ++i) {
      if (i > 0) {
        out.push_back(',');
      }
      out.append(properties.partition_by[i].ToString());
    }
    out.push_back(']');
  }
  if (!properties.bloom_filter_keys.empty()) {
    out.append(", bloom_filter_keys=[");
    for (size_t i = 0; i < properties.bloom_filter_keys.size(); ++i) {
      if (i > 0) {
        out.push_back(',');
      }
      out.append(properties.bloom_filter_keys[i].ToString());
    }
    out.push_back(']');
  }
  return out;
}

}  // namespace

namespace {

std::string PhysicalOperatorName(const Plan& plan) {
  if (plan == nullptr) {
    return "unknown";
  }
  const std::string text = plan->ToString();
  size_t begin = text.find_first_not_of(" \t\r\n");
  if (begin == std::string::npos) {
    return "unknown";
  }
  const size_t end = text.find_first_of(": \t\r\n", begin);
  return text.substr(begin, end == std::string::npos ? end : end - begin);
}

}  // namespace

bool SatisfiesOrderingCollation(const Plan& plan,
                                const PhysicalProperties& required) {
  if (plan == nullptr) {
    return false;
  }
  // The requirement names the collation its consumer compares under; an empty
  // name is the engine default, which is the same byte order an explicit
  // 'binary' asks for. The two orders agree exactly when they agree on whether
  // they fold: byte order against byte order, or case-insensitive against
  // case-insensitive. A case-insensitive order is a *different* order and may
  // not stand in for a byte order (or the other way round), whatever produced
  // it. PhysicalProperties::Key deliberately keeps the collation *string*
  // ("" vs "binary" included) so distinct requirements get distinct cache
  // entries and EXPLAIN shows what was asked; only this satisfaction test
  // folds the two equivalent spellings into one comparison class.
  const bool plan_folds = plan->OrderCollation() == Collation::kCaseInsensitive;
  const bool required_folds =
      CollationFromName(required.collation) == Collation::kCaseInsensitive;
  return plan_folds == required_folds;
}

namespace {

PhysicalProperties InferProvidedProperties(
    const Plan& plan, const PhysicalProperties& required,
    [[maybe_unused]] const RuleContext& context) {
  PhysicalProperties provided;
  provided.require_row_position = required.require_row_position;
  provided.wait_for_write_intent = required.wait_for_write_intent;
  provided.access_method = required.access_method;
  provided.distribution = required.distribution;
  provided.limit_hint = required.limit_hint;
  provided.distinct = plan != nullptr && plan->EnforcesDistinct();
  provided.ordering = required.ordering;
  provided.sort_ascending = required.sort_ascending;
  provided.sort_nulls_first = required.sort_nulls_first;
  // The ordering is only ever provided under the collation it was requested
  // in, and a plan that produced its order under a different collation drops
  // the claim entirely (the property key must not advertise an order the
  // consumer cannot use).
  provided.collation = required.collation;
  if (!provided.ordering.empty()) {
    // Re-check actual delivery with the required ordering itself (not the
    // query's ORDER BY, which need not be the same property for GROUP BY keys
    // or a merge join's probe order). Without this, a plan that cannot deliver
    // the order still advertises it in EXPLAIN; OptimizeGroup prices the same
    // delivery with the identical IsOrderedBy call, so the two now agree.
    std::vector<Expression> requested;
    requested.reserve(required.ordering.size());
    for (const auto& column : required.ordering) {
      requested.push_back(ColumnValueExp(column));
    }
    const std::vector<bool> ascending =
        required.sort_ascending.empty()
            ? std::vector<bool>(requested.size(), true)
            : required.sort_ascending;
    bool delivers =
        plan->IsOrderedBy(requested, ascending, required.sort_nulls_first);
    if (delivers) {
      delivers = SatisfiesOrderingCollation(plan, required);
    }
    if (!delivers) {
      provided.ordering.clear();
      provided.sort_ascending.clear();
      provided.sort_nulls_first.clear();
      provided.collation.clear();
    }
  } else {
    provided.sort_ascending.clear();
    provided.sort_nulls_first.clear();
    provided.collation.clear();
  }
  // `distinct` (and any partition/filter keys) is independent of ordering: a
  // plan that enforces one row per group still does so when its ORDER BY is
  // produced under a different collation. Only the order-specific fields above
  // are retracted on a collation/order mismatch.
  return provided;
}

}  // namespace

void AttachPlanExplainInfo(PlanAlternative& alternative,
                           const PhysicalProperties& required,
                           const RuleContext& context) {
  if (alternative.plan == nullptr) {
    return;
  }
  alternative.required_properties = required;
  alternative.provided_properties =
      InferProvidedProperties(alternative.plan, required, context);
  PlanExplainInfo info;
  info.rule_name =
      alternative.rule_name.empty() ? "implementation" : alternative.rule_name;
  info.physical_operator = PhysicalOperatorName(alternative.plan);
  info.required_properties =
      FormatPhysicalProperties(alternative.required_properties);
  info.provided_properties =
      FormatPhysicalProperties(alternative.provided_properties);
  alternative.plan->SetExplainInfo(std::move(info));
}

void SearchEngine::Explore(GroupId root) {
  best_.clear();
  optimizing_.clear();
  next_expression_.clear();
  dirty_children_.clear();
  applied_rules_.clear();
  steps_ = 0;
  budget_exhausted_ = false;
  explore_limit_reached_ = false;
  rule_failure_count_ = 0;
  std::deque<GroupId> queue;
  std::unordered_set<GroupId> queued;
  const std::function<void(GroupId)> enqueue = [&](GroupId group) {
    if (group == kInvalidGroup) {
      return;
    }
    if (queued.insert(group).second) {
      queue.push_back(group);
    }
  };
  // Explore descendants first, then reconsider parents when descendants gain
  // alternatives. A cursor alone misses patterns enabled after the parent ran.
  std::unordered_set<GroupId> visited;
  // Explicit iterative post-order DFS: CTE inlining can build memos deeper
  // than stack-safe recursion depth (same hazard as RefreshLogicalProperties).
  std::vector<std::pair<GroupId, bool>> seed_stack;
  seed_stack.emplace_back(root, false);
  while (!seed_stack.empty()) {
    const auto [group, expanded] = seed_stack.back();
    seed_stack.pop_back();
    if (expanded) {
      enqueue(group);
      continue;
    }
    if (!visited.insert(group).second) {
      continue;
    }
    seed_stack.emplace_back(group, true);
    const size_t base = seed_stack.size();
    for (const auto& expression : memo_.Get(group).expressions) {
      for (GroupId child : expression.children) {
        if (!visited.contains(child)) {
          seed_stack.emplace_back(child, false);
        }
      }
    }
    std::reverse(seed_stack.begin() + static_cast<std::ptrdiff_t>(base),
                 seed_stack.end());
  }
  (void)memo_.DrainTouchedGroups();
  size_t steps = 0;
  rule_stats_ = ::tinylamb::platform::GetEnv("TINYLAMB_RULE_STATS") != nullptr;
  rule_attempt_counts_.clear();
  rule_attempt_nanos_.clear();
  constexpr size_t kMaxExploreSteps = 20000;
  while (!queue.empty() && steps < kMaxExploreSteps && !budget_exhausted_ &&
         !explore_limit_reached_) {
    ++steps;
    const GroupId group = queue.front();
    queue.pop_front();
    queued.erase(group);
    std::unordered_set<GroupId> dirty;
    if (auto it = dirty_children_.find(group); it != dirty_children_.end()) {
      dirty = std::move(it->second);
      dirty_children_.erase(it);
    }
    ExploreGroup(group, enqueue, dirty.empty() ? nullptr : &dirty);
    for (GroupId touched : memo_.DrainTouchedGroups()) {
      enqueue(touched);
      for (GroupId parent : memo_.Get(touched).logical_property_dependents) {
        if (next_expression_[parent] != 0) {
          dirty_children_[parent].insert(touched);
          enqueue(parent);
        }
      }
    }
  }
  explore_limit_reached_ =
      explore_limit_reached_ || (!budget_exhausted_ && !queue.empty());
  if (::tinylamb::platform::GetEnv("TINYLAMB_DEBUG_DUMP_MEMO") != nullptr) {
    memo_.Dump(std::cerr);
  }
  if (rule_stats_) {
    std::ostringstream stats;
    stats << "rule stats (steps=" << steps_ << ", pops=" << steps << "):\n";
    std::vector<std::pair<std::string, std::pair<size_t, uint64_t>>> entries;
    entries.reserve(rule_attempt_counts_.size());
    for (const auto& [name, count] : rule_attempt_counts_) {
      entries.emplace_back(name,
                           std::make_pair(count, rule_attempt_nanos_[name]));
    }
    std::ranges::sort(entries, [](const auto& a, const auto& b) {
      return a.second.second > b.second.second;
    });
    for (const auto& [name, timing] : entries) {
      stats << "  " << name << ' ' << timing.first << " attempts, "
            << static_cast<double>(timing.second) / 1e6 << "ms\n";
    }
    LOG(INFO) << stats.str();
  }
}

// Worklist exploration: each group keeps a cursor over its
// expressions; rules appending expressions (here or in other groups) extend
// the work instead of rescanning settled state. When a child group gains new
// alternatives, only already-scanned parent expressions that reference that
// dirty child are re-checked, and rule dispatch uses operator-indexed buckets
// (OPT-15). Exploration remains bounded by kMaxExploreSteps and
// kMaxExploreRuleSteps, which set explore_limit_reached_ when hit.
void SearchEngine::ExploreGroup(
    GroupId group, const std::function<void(GroupId)>& enqueue,
    const std::unordered_set<GroupId>* dirty_children) {
  const auto& all_rules = rules_->Rules();
  const auto apply_rules_to = [&](const LogicalExpression& expression) -> bool {
    const bool join_claimed = expression.operation == LogicalOperator::kJoin &&
                              memo_.JoinEnumerationClaimed(group);
    for (const size_t rule_idx : rules_->IndicesFor(expression.operation)) {
      const Rule& rule = all_rules[rule_idx];
      if (join_claimed) {
        const std::string& rname = rule.Name();
        if (rname == "join_enumeration" || rname == "join_commutativity" ||
            rname == "join_associativity_left" ||
            rname == "join_associativity_right") {
          continue;
        }
      }
      if (step_budget_ != 0 && steps_ >= step_budget_) {
        budget_exhausted_ = true;
        return false;
      }
      if (steps_ >= kMaxExploreRuleSteps) {
        explore_limit_reached_ = true;
        return false;
      }
      ++steps_;
      if (rule_stats_) {
        ++rule_attempt_counts_[rule.Name()];
      }
      const auto rule_begin = rule_stats_
                                  ? std::chrono::steady_clock::now()
                                  : std::chrono::steady_clock::time_point{};
      // Contain rule-local failures (.at()/out_of_range, bad StatusOr access)
      // so a single buggy alternative is skipped instead of failing the query.
      // Allocation failure is NOT rule-local: let bad_alloc propagate.
      try {
        if (rule.Apply(memo_, group, expression)) {
          applied_rules_.insert(rule.Name());
        }
      } catch (const std::bad_alloc&) {
        throw;
      } catch (const std::exception& e) {
        ++rule_failure_count_;
        LOG(WARN) << "Cascades rule '" << rule.Name()
                  << "' threw: " << e.what();
        continue;
      } catch (...) {
        ++rule_failure_count_;
        LOG(WARN) << "Cascades rule '" << rule.Name()
                  << "' threw a non-standard exception";
        continue;
      }
      if (rule_stats_) {
        rule_attempt_nanos_[rule.Name()] += static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::steady_clock::now() - rule_begin)
                .count());
      }
    }
    return true;
  };

  size_t& next = next_expression_[group];
  if (dirty_children != nullptr && !dirty_children->empty()) {
    const size_t prior_limit =
        std::min(next, memo_.Get(group).expressions.size());
    for (size_t idx = 0; idx < prior_limit; ++idx) {
      const LogicalExpression expression = memo_.Get(group).expressions[idx];
      const bool touches_dirty = std::ranges::any_of(
          expression.children,
          [&](GroupId child) { return dirty_children->contains(child); });
      if (!touches_dirty) {
        continue;
      }
      if (!apply_rules_to(expression)) {
        return;
      }
    }
  }
  while (next < memo_.Get(group).expressions.size()) {
    const LogicalExpression expression = memo_.Get(group).expressions[next];
    ++next;
    if (!apply_rules_to(expression)) {
      return;
    }
    for (GroupId child : expression.children) {
      enqueue(child);
    }
  }
}

std::optional<BestPlan> SearchEngine::Optimize(
    GroupId root, const PhysicalProperties& properties,
    const Implement& implement, const RuleContext& context) {
  branch_and_bound_active_ = branch_and_bound_override_.value_or(false);
  const bool profile =
      ::tinylamb::platform::GetEnv("TINYLAMB_PLAN_PROFILE") != nullptr;
  const auto explore_begin = std::chrono::steady_clock::now();
  Explore(root);
  // The memo is append-only, so a truncated exploration still yields a valid
  // plan -- but a cheaper alternative may be unexplored. Surface the cutoff
  // instead of silently degrading plan quality (callers can also query
  // ExploreLimitReached() directly).
  if (BudgetExhausted()) {
    LOG(WARN) << "Cascades search step budget exhausted (" << step_budget_
              << " steps); returning best plan from the explored subset";
  }
  if (ExploreLimitReached()) {
    LOG(WARN) << "Cascades exploration limit reached; returning best plan "
                 "from the explored subset";
  }
  if (RuleFailureCount() != 0) {
    LOG(WARN) << "Cascades skipped " << RuleFailureCount()
              << " failing rule applications";
  }
  const auto explore_ms = PlanProfileMillisSince(explore_begin);
  const auto lower_begin = std::chrono::steady_clock::now();
  std::optional<BestPlan> result =
      OptimizeGroup(root, properties, implement, context);
  if (OptimizeLimitReached()) {
    LOG(WARN) << "Cascades optimization step limit reached; returning best "
                 "plan from the explored subset";
  }
  if (profile) {
    LOG(INFO) << "plan-profile: explore=" << explore_ms
              << "ms lower=" << PlanProfileMillisSince(lower_begin)
              << "ms groups=" << memo_.GroupCount()
              << " pruned=" << pruned_branches_;
  }
  return result;
}

std::optional<BestPlan> SearchEngine::Optimize(
    GroupId root, const PhysicalProperties& properties,
    const ImplementationRuleSet& implementation_rules,
    const RuleContext& context) {
  std::optional<RuleContext> bound_context;
  const RuleContext* effective_context = &context;
  if (context.implementation_rules != &implementation_rules) {
    bound_context = context;
    bound_context->implementation_rules = &implementation_rules;
    effective_context = &*bound_context;
  }
  // All standard ImplementationRuleSet rules guarantee non-negative local_cost,
  // making exact upper-bound branch-and-bound pruning sound by default.
  const std::optional<bool> saved_override = branch_and_bound_override_;
  if (!branch_and_bound_override_.has_value()) {
    branch_and_bound_override_ = true;
  }
  struct OverrideRestore {
    std::optional<bool>* slot;
    std::optional<bool> prev;
    ~OverrideRestore() { *slot = prev; }
  } restore{&branch_and_bound_override_, saved_override};
  const auto& impl_rules = implementation_rules.Rules();
  return Optimize(
      root, properties,
      [&](GroupId group, const Memo&, const LogicalExpression& expression,
          const std::vector<BestPlan>& children,
          const PhysicalProperties& required, const RuleContext& ctx) {
        std::vector<PlanAlternative> alternatives;
        alternatives.reserve(4);
        for (const size_t rule_idx :
             implementation_rules.IndicesFor(expression.operation)) {
          const ImplementationRule& rule = impl_rules[rule_idx];
          std::vector<PlanAlternative> generated =
              rule.Apply(memo_, group, expression, children, required, ctx);
          for (PlanAlternative& alternative : generated) {
            alternative.rule_name = rule.Name();
            // Explain info is attached once at the root winner in
            // OptimizeGroupImpl(), avoiding redundant ToString() work per
            // memo subgroup.
          }
          alternatives.insert(alternatives.end(),
                              std::make_move_iterator(generated.begin()),
                              std::make_move_iterator(generated.end()));
        }
        return alternatives;
      },
      *effective_context);
}

std::optional<BestPlan> SearchEngine::Optimize(
    GroupId root, const PhysicalProperties& properties,
    const ImplementationRuleSet& implementation_rules) {
  return Optimize(root, properties, implementation_rules, RuleContext::Empty());
}

std::vector<PhysicalProperties> SearchEngine::RequiredChildProperties(
    const LogicalExpression& expression, const PhysicalProperties& required) {
  switch (expression.operation) {
    case LogicalOperator::kScan:
    case LogicalOperator::kValues:
    case LogicalOperator::kDummyScan:
    case LogicalOperator::kRelational:
      return {};
    case LogicalOperator::kJoin:
    case LogicalOperator::kOuterJoin:
    case LogicalOperator::kCrossJoin:
    case LogicalOperator::kSemiJoin:
    case LogicalOperator::kAntiJoin:
    case LogicalOperator::kApply: {
      if (expression.children.size() == 1) {
        PhysicalProperties child = required;
        child.limit_hint = std::numeric_limits<size_t>::max();
        return {child};
      }
      return {PhysicalProperties{}, PhysicalProperties{}};
    }
    case LogicalOperator::kRecursiveCte: {
      if (expression.children.empty()) {
        return {};
      }
      if (expression.children.size() == 1) {
        PhysicalProperties child = required;
        child.limit_hint = std::numeric_limits<size_t>::max();
        return {child};
      }
      return {PhysicalProperties{}, PhysicalProperties{}};
    }
    case LogicalOperator::kAggregation:
      // Aggregation collapses the input; ordering and row positions die in
      // its OUTPUT, so the default child requirement is unordered. This is
      // not the whole story: OptimizeGroup() also tries an ordered child
      // property (grouping_sets, or partition_by for window-style grouping)
      // so a sort-aggregate can exploit already-ordered input.
      return {PhysicalProperties{}};
    case LogicalOperator::kLimit: {
      // OFFSET without COUNT (limit_count == 0) is unbounded; leave child
      // limit_hint infinite. Otherwise cap child rows at limit_offset + min(
      // limit_count, outer_limit_hint) so an inner FullScan still delivers all
      // skipped offset rows.
      PhysicalProperties child = required;
      if (expression.limit_count == 0) {
        child.limit_hint = std::numeric_limits<size_t>::max();
      } else {
        const size_t effective_count =
            std::min(expression.limit_count, required.limit_hint);
        child.limit_hint =
            expression.limit_offset >
                    std::numeric_limits<size_t>::max() - effective_count
                ? std::numeric_limits<size_t>::max()
                : expression.limit_offset + effective_count;
      }
      return {child};
    }
    case LogicalOperator::kSelection:
    case LogicalOperator::kDistinct:
    case LogicalOperator::kWindow:
    case LogicalOperator::kUnnest: {
      // Filtering, deduplication, window framing, and array expansion preserve
      // input row order, but cannot safely allow child FullScan truncation via
      // limit_hint.
      PhysicalProperties child = required;
      child.limit_hint = std::numeric_limits<size_t>::max();
      return {child};
    }
    case LogicalOperator::kEmpty:
      return {required};
    case LogicalOperator::kSample: {
      // LIMIT applies to the sampled OUTPUT, not the scan input. Every sample
      // method (not just RESERVOIR) therefore clears the downstream prefix
      // demand so a FullScan below it cannot truncate the sampling population.
      PhysicalProperties child = required;
      child.limit_hint = std::numeric_limits<size_t>::max();
      return {child};
    }
    case LogicalOperator::kProjection: {
      // A projection renames columns: the parent's ordering is expressed in
      // output-name space, and pushing it through unchanged asks the child
      // for columns it does not expose (e.g. sorting below a projection by a
      // SELECT-list alias).  Translate each key to the projected input
      // column it derives from; a key that does not project from a simple
      // input column makes the ordering undeliverable below, so drop it and
      // let the parent enforce it above the projection.
      PhysicalProperties child = required;
      if (!child.ordering.empty()) {
        std::vector<ColumnName> translated;
        translated.reserve(child.ordering.size());
        for (const ColumnName& column : child.ordering) {
          // Resolve in two stages: the parent's ordering is expressed in this
          // projection's OUTPUT-name space, so an exact output-name hit wins.
          // A single first-match pass that also accepts a source name can
          // mis-resolve a cross-alias rename (`SELECT x AS b, a AS x ORDER BY
          // x`: key `x` would hit `b`'s source `t.x` before output `x`'s
          // source `t.a`). This mirrors ProjectionPlan::IsOrderedBy, which
          // resolves keys by output name only. A qualified key additionally
          // requires the projected source to carry that qualifier. More than
          // one hit is ambiguous: drop the key so the parent enforces the
          // order above the projection instead of guessing below it.
          const NamedExpression* match = nullptr;
          bool ambiguous = false;
          for (int stage = 0; stage < 2 && !ambiguous && match == nullptr;
               ++stage) {
            for (const NamedExpression& output : expression.target_list) {
              if (!output.expression ||
                  output.expression->Type() != TypeTag::kColumnValue) {
                continue;
              }
              const ColumnName& source =
                  output.expression->AsColumnValue().GetColumnName();
              const bool name_matches =
                  stage == 0 ? IdentifierEquals(output.name, column.name)
                             : IdentifierEquals(source.name, column.name);
              const bool qualified_matches =
                  !column.schema.empty() && source == column;
              if (!column.schema.empty()) {
                if (!qualified_matches || (stage == 0 && !name_matches)) {
                  continue;
                }
              } else if (!name_matches) {
                continue;
              }
              if (match != nullptr) {
                if (match->expression->AsColumnValue().GetColumnName() !=
                    source) {
                  ambiguous = true;
                  break;
                }
                continue;
              }
              match = &output;
            }
          }
          if (ambiguous || match == nullptr) {
            translated.clear();
            child.ordering.clear();
            child.sort_ascending.clear();
            child.sort_nulls_first.clear();
            child.collation.clear();
            break;
          }
          translated.push_back(
              match->expression->AsColumnValue().GetColumnName());
        }
        if (!translated.empty()) {
          child.ordering = std::move(translated);
        }
      }
      return {child};
    }
    case LogicalOperator::kUnion:
    case LogicalOperator::kUnionAll:
    case LogicalOperator::kIntersect:
    case LogicalOperator::kIntersectAll:
    case LogicalOperator::kExcept:
    case LogicalOperator::kExceptAll:
      // Set operations do not preserve child row positions or a global
      // ordering, so no parent physical property can be pushed into them.
      return std::vector<PhysicalProperties>(expression.children.size(),
                                             PhysicalProperties{});
    case LogicalOperator::kSort: {
      // Sorting establishes the parent's ordering itself. The child still
      // has to provide row positions when requested, but an ordering or
      // Top-K hint below the sort is not semantically required.
      PhysicalProperties child = required;
      child.ordering.clear();
      child.sort_ascending.clear();
      child.sort_nulls_first.clear();
      child.collation.clear();
      child.limit_hint = std::numeric_limits<size_t>::max();
      return {child};
    }
    case LogicalOperator::kTopN: {
      // TopN establishes the parent ordering itself, but its own keys are
      // offered to the child as an optional ordering: a scan that delivers
      // them natively wins on cost and the implementation rule then elides
      // the engine-side heap.  When the ordering is delivered the child never
      // needs more than OFFSET + LIMIT rows.
      PhysicalProperties child;
      child.require_row_position = required.require_row_position;
      child.wait_for_write_intent = required.wait_for_write_intent;
      child.access_method = required.access_method;
      if (!expression.target_list.empty() &&
          expression.target_list.size() == expression.sort_ascending.size()) {
        bool keys_are_columns = true;
        Collation resolved = Collation::kNone;
        for (const NamedExpression& key : expression.target_list) {
          const ExpressionBase* unwrapped = key.expression.get();
          const Collation key_collation = CollationOfExpression(key.expression);
          resolved = ResolveCollation(resolved, key_collation);
          if (key.expression &&
              key.expression->Type() == TypeTag::kFunctionCallExp &&
              key_collation != Collation::kNone) {
            const auto& fn = key.expression->AsFunctionCallExpression();
            if (fn.FuncName() == "collate" && fn.Args().size() == 2 &&
                fn.Args()[0]) {
              unwrapped = fn.Args()[0].get();
            }
          }
          if (unwrapped != nullptr &&
              unwrapped->Type() == TypeTag::kColumnValue) {
            child.ordering.push_back(
                unwrapped->AsColumnValue().GetColumnName());
            continue;
          }
          keys_are_columns = false;
          break;
        }
        if (keys_are_columns) {
          child.sort_ascending = expression.sort_ascending;
          child.sort_nulls_first = expression.sort_nulls_first;
          child.collation = std::string(CollationName(resolved));
        } else {
          child.ordering.clear();
          child.sort_ascending.clear();
          child.sort_nulls_first.clear();
          child.collation.clear();
        }
      }
      const size_t effective_count =
          std::min(expression.limit_count, required.limit_hint);
      child.limit_hint =
          expression.limit_offset >
                  std::numeric_limits<size_t>::max() - effective_count
              ? std::numeric_limits<size_t>::max()
              : expression.limit_offset + effective_count;
      return {child};
    }
  }
  return {};
}

namespace {

Collation CollationOfColumnsInMemo(const Memo& memo, GroupId child_group,
                                   const std::vector<ColumnName>& columns) {
  const auto& schemas = memo.GetTableSchemas();
  for (const ColumnName& col : columns) {
    if (!col.schema.empty()) {
      const auto found = schemas.find(col.schema);
      if (found != schemas.end()) {
        const int off = found->second.Offset(ColumnName("", col.name));
        if (off >= 0 &&
            found->second.GetColumn(static_cast<size_t>(off)).GetCollation() ==
                static_cast<uint8_t>(Collation::kCaseInsensitive)) {
          return Collation::kCaseInsensitive;
        }
      }
      continue;
    }
    if (child_group < memo.GroupCount()) {
      for (const std::string& rel : memo.Get(child_group).relations) {
        const auto found = schemas.find(rel);
        if (found == schemas.end()) {
          continue;
        }
        const int off = found->second.Offset(ColumnName("", col.name));
        if (off >= 0 &&
            found->second.GetColumn(static_cast<size_t>(off)).GetCollation() ==
                static_cast<uint8_t>(Collation::kCaseInsensitive)) {
          return Collation::kCaseInsensitive;
        }
      }
    }
  }
  return Collation::kNone;
}

}  // namespace

std::optional<BestPlan> SearchEngine::OptimizeGroup(
    GroupId group, const PhysicalProperties& properties,
    const Implement& implement, const RuleContext& context) {
  optimize_steps_ = 0;
  optimize_limit_reached_ = false;
  pruned_branches_ = 0;
  bool hit_cycle = false;
  bool pruned = false;
  return OptimizeGroupImpl(group, properties, implement, context,
                           std::numeric_limits<double>::infinity(),
                           /*is_root=*/true, &hit_cycle, &pruned);
}

std::optional<BestPlan>
SearchEngine::OptimizeGroupImpl(  // NOLINT(misc-no-recursion) // Cascades
                                  // branch-and-bound search recurses over memo
                                  // groups by design; memo depth is bounded by
                                  // the finite query.
    GroupId group, const PhysicalProperties& properties,
    const Implement& implement, const RuleContext& context, double upper_bound,
    bool is_root, bool* hit_cycle, bool* pruned) {
  constexpr size_t kDefaultMaxOptimizeSteps = 200000;
  constexpr double kInf = std::numeric_limits<double>::infinity();
  const std::string cache_key = IntegerToString(group) + '/' + properties.Key();
  if (const auto found = best_.find(cache_key); found != best_.end()) {
    const MemoizedBest& entry = found->second;
    if (entry.exact) {
      if (branch_and_bound_active_ && entry.best.has_value() &&
          std::isfinite(upper_bound) && entry.best->cost >= upper_bound) {
        ++pruned_branches_;
        if (pruned != nullptr) {
          *pruned = true;
        }
        return std::nullopt;
      }
      return entry.best;
    }
    if (branch_and_bound_active_ && std::isfinite(upper_bound) &&
        upper_bound <= entry.failed_lower_bound) {
      ++pruned_branches_;
      if (pruned != nullptr) {
        *pruned = true;
      }
      return std::nullopt;
    }
  }

  // Equivalence rewrites can form cycles between groups. An alternative
  // needing its own unfinished winner is not a finite executable tree.
  if (!optimizing_.insert(cache_key).second) {
    if (hit_cycle != nullptr) {
      *hit_cycle = true;
    }
    return std::nullopt;
  }
  const size_t step_limit = optimize_step_limit_ != 0
                                ? optimize_step_limit_
                                : kDefaultMaxOptimizeSteps;
  if (optimize_steps_ >= step_limit) {
    optimize_limit_reached_ = true;
    optimizing_.erase(cache_key);
    return std::nullopt;
  }
  ++optimize_steps_;

  const bool needs_ordering = !properties.ordering.empty();
  std::vector<Expression> required_order;
  required_order.reserve(properties.ordering.size());
  for (const auto& column : properties.ordering) {
    required_order.push_back(ColumnValueExp(column));
  }
  const std::vector<bool> required_ascending =
      properties.sort_ascending.empty()
          ? std::vector<bool>(required_order.size(), true)
          : properties.sort_ascending;
  std::optional<BestPlan> best;
  std::optional<PlanAlternative> best_alt;
  bool any_child_cycle = false;
  bool any_branch_pruned = false;
  double best_score = kInf;
  const Group& memo_group = memo_.Get(group);
  for (size_t index = 0; index < memo_group.expressions.size(); ++index) {
    const LogicalExpression& expression = memo_group.expressions[index];
    std::vector<PhysicalProperties> child_properties =
        RequiredChildProperties(expression, properties);
    if (child_properties.size() != expression.children.size()) {
      continue;
    }
    const bool topn_had_explicit_collation =
        expression.operation == LogicalOperator::kTopN &&
        child_properties.size() == 1 && !child_properties[0].collation.empty();
    if (expression.operation == LogicalOperator::kTopN &&
        child_properties.size() == 1 && !child_properties[0].ordering.empty() &&
        !topn_had_explicit_collation) {
      child_properties[0].collation =
          std::string(CollationName(CollationOfColumnsInMemo(
              memo_, expression.children[0], child_properties[0].ordering)));
    }
    std::vector<std::vector<PhysicalProperties>> property_sets{
        child_properties};
    if (expression.operation == LogicalOperator::kTopN &&
        child_properties.size() == 1) {
      // A mixed-direction order may have a useful leading index order even
      // when no child can deliver the entire TopN order. Keep those winners
      // available to the incremental-sort alternative.
      for (size_t prefix = child_properties[0].ordering.size(); prefix > 1;) {
        --prefix;
        auto partial = child_properties;
        partial[0].ordering.resize(prefix);
        if (!partial[0].sort_ascending.empty()) {
          partial[0].sort_ascending.resize(prefix);
        }
        if (!partial[0].sort_nulls_first.empty()) {
          partial[0].sort_nulls_first.resize(prefix);
        }
        if (!topn_had_explicit_collation) {
          partial[0].collation =
              std::string(CollationName(CollationOfColumnsInMemo(
                  memo_, expression.children[0], partial[0].ordering)));
        }
        property_sets.push_back(std::move(partial));
      }
    }
    if (expression.children.size() == 1 &&
        (expression.operation == LogicalOperator::kAggregation ||
         expression.operation == LogicalOperator::kSort)) {
      std::vector<Expression> keys;
      keys.reserve(expression.target_list.size());
      if (expression.operation == LogicalOperator::kAggregation) {
        keys = expression.grouping_sets.empty() ? expression.partition_by
                                                : expression.grouping_sets;
      } else {
        for (const auto& target : expression.target_list) {
          keys.push_back(target.expression);
        }
      }
      auto ordered = child_properties;
      ordered[0].ordering.clear();
      for (const auto& key : keys) {
        if (!key || key->Type() != TypeTag::kColumnValue) {
          ordered[0].ordering.clear();
          break;
        }
        ordered[0].ordering.push_back(key->AsColumnValue().GetColumnName());
      }
      if (!ordered[0].ordering.empty()) {
        ordered[0].sort_ascending =
            expression.operation == LogicalOperator::kSort
                ? expression.sort_ascending
                : std::vector<bool>(keys.size(), true);
        ordered[0].sort_nulls_first =
            expression.operation == LogicalOperator::kSort
                ? expression.sort_nulls_first
                : std::vector<std::optional<bool>>(keys.size(), true);
        ordered[0].collation =
            std::string(CollationName(CollationOfColumnsInMemo(
                memo_, expression.children[0], ordered[0].ordering)));
        if (std::ranges::find(property_sets, ordered) == property_sets.end()) {
          property_sets.push_back(std::move(ordered));
        }
      }
    }
    const bool is_empty_op = expression.operation == LogicalOperator::kEmpty;
    for (const auto& candidate_properties : property_sets) {
      std::vector<BestPlan> children;
      children.reserve(expression.children.size());
      double child_cost = 0;
      bool valid = true;
      for (size_t child = 0; child < expression.children.size(); ++child) {
        const double current_bound = std::min(upper_bound, best_score);
        double child_bound = kInf;
        if (branch_and_bound_active_ && !is_empty_op &&
            std::isfinite(current_bound)) {
          if (child_cost >= current_bound) {
            ++pruned_branches_;
            any_branch_pruned = true;
            valid = false;
            break;
          }
          // Pass a finite upper bound only to unordered children, where
          // score == cost identically; ordered children use +inf so sort
          // enforcer tie-breaking stays exact. Widen by 1 ULP to guard against
          // floating-point subtraction rounding.
          if (candidate_properties[child].ordering.empty()) {
            child_bound = std::nextafter(current_bound - child_cost, kInf);
          }
        }
        bool child_cycle = false;
        bool child_pruned = false;
        std::optional<BestPlan> child_plan = OptimizeGroupImpl(
            expression.children[child], candidate_properties[child], implement,
            context, child_bound, /*is_root=*/false, &child_cycle,
            &child_pruned);
        if (child_cycle) {
          any_child_cycle = true;
        }
        if (child_pruned) {
          any_branch_pruned = true;
        }
        if (!child_plan) {
          valid = false;
          break;
        }
        child_cost += child_plan->cost;
        children.push_back(std::move(*child_plan));
      }
      if (!valid) {
        continue;
      }
      // Empty keeps its child only for schema; execution never reads it.
      if (is_empty_op) {
        child_cost = 0;
      }
      if (!std::isfinite(child_cost)) {
        continue;
      }
      const double pre_impl_bound = std::min(upper_bound, best_score);
      if (branch_and_bound_active_ && !is_empty_op &&
          std::isfinite(pre_impl_bound) && child_cost >= pre_impl_bound) {
        ++pruned_branches_;
        any_branch_pruned = true;
        continue;
      }

      try {
        for (PlanAlternative alternative : implement(
                 group, memo_, expression, children, properties, context)) {
          if (!alternative.plan || !std::isfinite(alternative.local_cost)) {
            continue;
          }
          const double cost = child_cost + alternative.local_cost;
          double score = cost;
          // Property-driven ordering decision (D6): alternatives that cannot
          // deliver the required ordering carry the sort the engine would have
          // to insert; the engine-side SortExecutor remains the safety net.
          if (needs_ordering &&
              (!alternative.plan->IsOrderedBy(required_order,
                                              required_ascending,
                                              properties.sort_nulls_first) ||
               !SatisfiesOrderingCollation(alternative.plan, properties))) {
            // The enforcer sorts this alternative's output (including external
            // merge spill when the output exceeds memory).
            const double rows = std::isfinite(alternative.estimated_rows)
                                    ? std::max(0.0, alternative.estimated_rows)
                                    : 0.0;
            const MemoryBudget sort_budget = EffectiveMemoryBudget(
                context, alternative.plan->GetSchema(), size_t{64} << 20, 64);
            score += (rows * std::log2(std::max(2.0, rows))) +
                     EstimateMemorySpillCost(OperatorCostKind::kSort, rows,
                                             sort_budget);
          }
          if (!std::isfinite(cost) || !std::isfinite(score)) {
            continue;
          }
          if (branch_and_bound_active_ && std::isfinite(upper_bound) &&
              score >= upper_bound) {
            ++pruned_branches_;
            any_branch_pruned = true;
            continue;
          }
          if (!best || score < best_score ||
              (score == best_score && is_empty_op)) {
            best_score = score;
            best = BestPlan{.plan = alternative.plan,
                            .cost = cost,
                            .estimated_rows = alternative.estimated_rows,
                            .group = group,
                            .expression_index = index};
            if (is_root) {
              best_alt = std::move(alternative);
            }
          }
        }
      } catch (const std::bad_alloc&) {
        throw;
      } catch (const std::exception& e) {
        ++rule_failure_count_;
        LOG(WARN) << "Cascades implementation for '"
                  << static_cast<unsigned>(expression.operation)
                  << "' threw: " << e.what();
      } catch (...) {
        ++rule_failure_count_;
        LOG(WARN) << "Cascades implementation for '"
                  << static_cast<unsigned>(expression.operation)
                  << "' threw a non-standard exception";
      }
    }
  }
  if (is_root && best_alt) {
    AttachPlanExplainInfo(*best_alt, properties, context);
  }
  optimizing_.erase(cache_key);
  if (any_child_cycle) {
    if (hit_cycle != nullptr) {
      *hit_cycle = true;
    }
  } else if (!optimize_limit_reached_) {
    if (best.has_value() || !any_branch_pruned) {
      best_[cache_key] =
          MemoizedBest{.exact = true, .failed_lower_bound = 0.0, .best = best};
    } else {
      if (pruned != nullptr) {
        *pruned = true;
      }
      if (std::isfinite(upper_bound)) {
        auto [it, inserted] = best_.emplace(
            cache_key, MemoizedBest{.exact = false,
                                    .failed_lower_bound = upper_bound,
                                    .best = std::nullopt});
        if (!inserted && !it->second.exact &&
            upper_bound > it->second.failed_lower_bound) {
          it->second.failed_lower_bound = upper_bound;
        }
      }
    }
  }
  return best;
}

}  // namespace tinylamb::cascades
