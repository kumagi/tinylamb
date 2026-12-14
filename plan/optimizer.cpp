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

#include "plan/optimizer.hpp"

#include <algorithm>
#include <cctype>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/log_message.hpp"
#include "common/platform/process.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "database/transaction_context.hpp"
#include "expression/binary_expression.hpp"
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
#include "plan/distinct_plan.hpp"
#include "plan/empty_plan.hpp"
#include "plan/implementation_rules.hpp"
#include "plan/limit_plan.hpp"
#include "plan/plan.hpp"
#include "plan/product_plan.hpp"
#include "plan/projection_plan.hpp"
#include "plan/relational_plan.hpp"
#include "plan/sort_plan.hpp"
#include "plan/values_plan.hpp"
#include "query/query_data.hpp"
#include "query/statement.hpp"
#include "table/scan_options.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "type/collation.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/constraint.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {
namespace {

// Keeps safe relational rules active under TABLESAMPLE (e.g. join
// commutativity, projection pushdown, and filter pushdown on unsampled join
// partners) while excluding rules that bypass sample_barrier groups via
// EnsureGroup, duplicate unseeded sample nodes across UNION ALL, or collapse
// self-joins / 1:1 base-table containment across sampled relations.
cascades::RuleSet BuildSampleSafeRuleSet(const cascades::RuleSet& base) {
  cascades::RuleSet safe = base;
  static constexpr std::string_view kExcludedSampleRules[] = {
      "join_enumeration",
      "join_associativity_left",
      "join_associativity_right",
      "or_to_union",
      "full_outer_join_decomposition",
      "self_join_elimination",
      "self_join_agg_to_window",
      "topn_push_through_proven_one_to_one_join",
      "limit_push_through_proven_one_to_one_join",
      "setop_empty_simplification",
      "setop_empty_identity",
      "join_empty_simplification",
      "join_on_false_to_empty",
  };
  for (const std::string_view rule_name : kExcludedSampleRules) {
    safe.Remove(rule_name);
  }
  return safe;
}

void AttachAppliedRuleNames(const Plan& plan,
                            const cascades::SearchEngine& search) {
  if (plan == nullptr) {
    return;
  }
  std::vector<std::string> names(search.AppliedRuleNames().begin(),
                                 search.AppliedRuleNames().end());
  std::ranges::sort(names);
  PlanExplainInfo info = plan->ExplainInfo();
  info.applied_rules.clear();
  for (size_t i = 0; i < names.size(); ++i) {
    if (i > 0) {
      info.applied_rules.push_back(',');
    }
    info.applied_rules += names[i];
  }
  plan->SetExplainInfo(std::move(info));
}

// Expands a literal "*" into every column of every FROM relation (Phase 8):
// columns are qualified with the relation identity (alias when given, else
// the table name) so they resolve against the renamed scan schemas.  A
// qualified star expands only over the matching relation; a star matching no
// relation (unknown qualifier, or `*` with no FROM) is an error rather than a
// silently shrunken select list.
StatusOr<std::vector<NamedExpression>> ExpandSelect(
    const QueryData& query, TransactionContext& context) {
  const bool has_star =
      std::ranges::any_of(query.select_, [](const NamedExpression& selected) {
        return selected.expression &&
               selected.expression->Type() == TypeTag::kColumnValue &&
               selected.expression->AsColumnValue().GetColumnName().name == "*";
      });
  if (!has_star) {
    return query.select_;
  }
  std::vector<NamedExpression> expanded;
  expanded.reserve(query.select_.size());
  for (const NamedExpression& selected : query.select_) {
    const bool is_star =
        selected.expression &&
        selected.expression->Type() == TypeTag::kColumnValue &&
        selected.expression->AsColumnValue().GetColumnName().name == "*";
    if (!is_star) {
      expanded.push_back(selected);
      continue;
    }
    const ColumnName& requested =
        selected.expression->AsColumnValue().GetColumnName();
    bool matched_relation = false;
    for (const std::string& relation : query.from_) {
      const auto aliased = query.aliases_.find(relation);
      const std::string& physical =
          aliased == query.aliases_.end() ? relation : aliased->second;
      if (!requested.schema.empty() && requested.schema != relation &&
          requested.schema != physical) {
        continue;
      }
      const Schema* lifted_schema = nullptr;
      bool is_lifted = false;
      if (const auto cell = query.lifted_ctes_.cells.find(relation);
          cell != query.lifted_ctes_.cells.end()) {
        is_lifted = true;
        if (cell->second != nullptr && cell->second->schema.ColumnCount() > 0) {
          lifted_schema = &cell->second->schema;
        }
      } else if (const auto rec = query.lifted_ctes_.recursive.find(relation);
                 rec != query.lifted_ctes_.recursive.end()) {
        is_lifted = true;
        if (rec->second.output_schema.ColumnCount() > 0) {
          lifted_schema = &rec->second.output_schema;
        }
      }
      if (is_lifted) {
        if (lifted_schema == nullptr) {
          return StatusError(
              StatusCode::kNotImplemented,
              "cannot expand '*' over lifted CTE relation without schema: " +
                  relation);
        }
        matched_relation = true;
        for (size_t i = 0; i < lifted_schema->ColumnCount(); ++i) {
          expanded.emplace_back(
              ColumnName(relation, lifted_schema->GetColumn(i).Name().name));
        }
        const auto sample = query.samples_.find(relation);
        if (sample != query.samples_.end() && sample->second.with_weight) {
          const ColumnName weight_name(relation, sample->second.weight_alias);
          expanded.emplace_back(weight_name.ToString(),
                                ColumnValueExp(weight_name));
        }
        continue;
      }
      const StatusOr<std::shared_ptr<Table>> found = context.GetTable(physical);
      if (UNLIKELY(!found.HasValue())) {
        // A table dropped between parsing and star expansion is a user-level
        // error, not a broken invariant: report it instead of aborting.
        return StatusError(found.GetStatus().GetCode(),
                           found.GetStatus().GetMessage());
      }
      matched_relation = true;
      const std::shared_ptr<Table>& table = found.Value();
      for (size_t i = 0; i < table->GetSchema().ColumnCount(); ++i) {
        expanded.emplace_back(
            ColumnName(relation, table->GetSchema().GetColumn(i).Name().name));
      }
      // The weight pseudo-column belongs to this relation's input schema
      // (BuildInputSchema appends it unconditionally), so a qualified star
      // must expand it exactly like the bare star does.
      const auto sample = query.samples_.find(relation);
      if (sample != query.samples_.end() && sample->second.with_weight) {
        // BuildInputSchema names this column with the relation qualifier;
        // referencing it bare would not resolve against the input schema.
        // The output name must carry the same qualifier as the expression (and
        // as the other star-expanded columns), otherwise downstream name
        // resolution cannot find the emitted weight column.
        const ColumnName weight_name(relation, sample->second.weight_alias);
        expanded.emplace_back(weight_name.ToString(),
                              ColumnValueExp(weight_name));
      }
    }
    if (!matched_relation) {
      return StatusError(
          StatusCode::kInvalidArgument,
          "unknown relation in select list: " +
              (requested.schema.empty() ? std::string("*")
                                        : requested.schema + ".*"));
    }
  }
  return expanded;
}

bool ContainsAggregate(const Expression& expression) {
  if (!expression || expression->Type() == TypeTag::kQueryExp) {
    return false;
  }
  if (expression->Type() == TypeTag::kAggregateExp) {
    return true;
  }
  return std::ranges::any_of(ExpressionChildren(expression), ContainsAggregate);
}

bool IsAggregate(const NamedExpression& expression) {
  return ContainsAggregate(expression.expression);
}

// ---------------------------------------------------------------------------
// Unused inner-join elimination with a data proven proof.
//
// `SELECT c.customer_id FROM customers c JOIN regions r
//  ON c.region_id = r.region_id` can drop the join entirely when:
//   1. no projected / ordered / filtered column references `r`,
//   2. the only predicate touching `r` is `c.region_id = r.region_id`,
//   3. `r.region_id` is UNIQUE / PRIMARY KEY (so the join preserves the
//      left cardinality -- many-to-one), and
//   4. every `c.region_id` value is observed, in the current snapshot, to
//      be non-NULL and present in `r.region_id` (so the join drops no
//      rows).  Without a declared FOREIGN KEY constraint the containment
//      proof is checked against the transaction's own snapshot, which
//      keeps the rewrite exact for the data the query will read.
// The proof is limited to small tables so planning never scans a large
// fact table just to remove a join.
// ---------------------------------------------------------------------------

constexpr size_t kMaxJoinEliminationProofRows = 256;

struct RelationRef {
  std::unordered_set<std::string> relations;
  bool ok = true;
};

// Maps a touched column to its relation identity (alias when given, else
// the table name).  Unqualified columns resolve against every candidate
// relation whose schema owns the column; ambiguity marks them all.
std::unordered_set<std::string> ColumnRelations(
    const ColumnName& column,
    const std::unordered_map<std::string, std::shared_ptr<Table>>& tables) {
  std::unordered_set<std::string> result;
  result.reserve(tables.size());
  if (!column.schema.empty()) {
    // The qualifier is the relation identity (alias when given, else the
    // physical table name).  Accept it only when the column really exists
    // there; offsets below therefore always resolve by bare column name.
    const auto found = tables.find(column.schema);
    if (found != tables.end() &&
        found->second->GetSchema().Offset(ColumnName("", column.name)) >= 0) {
      result.insert(column.schema);
      return result;
    }
    for (const auto& [relation, table] : tables) {
      if (table->GetSchema().Name() == column.schema &&
          table->GetSchema().Offset(ColumnName("", column.name)) >= 0) {
        result.insert(relation);
      }
    }
    return result;
  }
  for (const auto& [relation, table] : tables) {
    if (table->GetSchema().Offset(ColumnName("", column.name)) >= 0) {
      result.insert(relation);
    }
  }
  return result;
}
// NOT NULL COUNT(*) rewrite: replace COUNT(col) (not DISTINCT, argument a
// bare column, never "*") with the argument-free canonical COUNT(*) when the
// referenced column cannot be NULL.  Keeps the pinned output name; the value
// is provably the same because the per-row null test is a no-op.  Only fires
// when the column resolves to exactly one relation in this query's catalog
// slice (ambiguous multi-relation columns stay untouched).
std::vector<NamedExpression> RewriteNotNullCounts(
    const std::vector<NamedExpression>& outputs,
    const std::unordered_map<std::string, std::shared_ptr<Table>>& tables) {
  std::vector<NamedExpression> rewritten;
  rewritten.reserve(outputs.size());
  bool changed = false;
  for (const NamedExpression& output : outputs) {
    Expression expression = output.expression;
    if (expression && expression->Type() == TypeTag::kAggregateExp) {
      const auto& aggregate = expression->AsAggregateExpression();
      if (aggregate.GetType() == AggregationType::kCount &&
          !aggregate.Distinct() && !aggregate.HasInnerGroupBy() &&
          !aggregate.NeedsGroupContext() && aggregate.Child() &&
          aggregate.Child()->Type() == TypeTag::kColumnValue) {
        const ColumnName column =
            aggregate.Child()->AsColumnValue().GetColumnName();
        if (column.name != "*") {
          const std::unordered_set<std::string> relations =
              ColumnRelations(column, tables);
          if (relations.size() == 1 && !column.name.empty()) {
            const Table& table = *tables.find(*relations.begin())->second;
            const int offset =
                table.GetSchema().Offset(ColumnName("", column.name));
            if (offset >= 0) {
              if (table.GetSchema()
                      .GetColumn(static_cast<size_t>(offset))
                      .IsNotNull()) {
                expression = AggregateExpressionExp(AggregationType::kCount,
                                                    nullptr, false);
                // COUNT(col) -> COUNT(*) is only value-preserving when every
                // qualifier travels with it: dropping FILTER / HAVING / inner
                // ORDER BY / LIMIT / secondary/trailing args silently widens
                // the counted rows. plan/cascades_predicate_rules.cpp guards
                // all of these before applying the same rewrite.
                auto& rewritten_agg =
                    dynamic_cast<AggregateExpression&>(*expression);
                rewritten_agg.SetHaving(aggregate.Having(),
                                        aggregate.HavingCondition());
                rewritten_agg.SetInnerOrderBy(aggregate.InnerOrderBy());
                rewritten_agg.SetInnerLimit(aggregate.InnerLimit());
                rewritten_agg.SetSecondaryArg(aggregate.SecondaryArg());
                rewritten_agg.SetTrailingArgs(aggregate.TrailingArgs());
                if (aggregate.HasWhereFilter()) {
                  rewritten_agg.SetWhereFilter(aggregate.WhereFilter());
                }
                changed = true;
              }
            }
          }
        }
      }
    }
    rewritten.emplace_back(output.name, std::move(expression));
  }
  return changed ? rewritten : outputs;
}

struct CrossColumnEquality {
  ColumnName left;
  ColumnName right;
  std::string left_relation;
  std::string right_relation;
};

using CrossColumnEqualityKey = std::pair<ColumnName, ColumnName>;

CrossColumnEqualityKey CrossColumnEqualityKeyFor(
    const CrossColumnEquality& equality) {
  return {equality.left, equality.right};
}

std::optional<CrossColumnEquality> DirectCrossColumnEquality(
    const Expression& expression,
    const std::unordered_map<std::string, std::shared_ptr<Table>>& tables,
    const std::unordered_set<std::string>& blocked_relations) {
  if (!expression || expression->Type() != TypeTag::kBinaryExp) {
    return std::nullopt;
  }
  const auto& binary = expression->AsBinaryExpression();
  if (binary.Op() != BinaryOperation::kEquals || !binary.Left() ||
      !binary.Right() || binary.Left()->Type() != TypeTag::kColumnValue ||
      binary.Right()->Type() != TypeTag::kColumnValue) {
    return std::nullopt;
  }
  CrossColumnEquality equality{
      .left = binary.Left()->AsColumnValue().GetColumnName(),
      .right = binary.Right()->AsColumnValue().GetColumnName(),
      .left_relation = {},
      .right_relation = {}};
  std::unordered_set<std::string> left_relations =
      ColumnRelations(equality.left, tables);
  std::unordered_set<std::string> right_relations =
      ColumnRelations(equality.right, tables);
  if (left_relations.size() != 1 || right_relations.size() != 1) {
    return std::nullopt;
  }
  equality.left_relation = *left_relations.begin();
  equality.right_relation = *right_relations.begin();
  if (equality.left_relation == equality.right_relation ||
      blocked_relations.contains(equality.left_relation) ||
      blocked_relations.contains(equality.right_relation)) {
    return std::nullopt;
  }
  const Table& left_table = *tables.at(equality.left_relation);
  const Table& right_table = *tables.at(equality.right_relation);
  const int left_offset =
      left_table.GetSchema().Offset(ColumnName("", equality.left.name));
  const int right_offset =
      right_table.GetSchema().Offset(ColumnName("", equality.right.name));
  if (left_offset < 0 || right_offset < 0 ||
      left_table.GetSchema()
              .GetColumn(static_cast<size_t>(left_offset))
              .Type() != right_table.GetSchema()
                             .GetColumn(static_cast<size_t>(right_offset))
                             .Type()) {
    return std::nullopt;
  }
  if (equality.right < equality.left) {
    std::swap(equality.left, equality.right);
    std::swap(equality.left_relation, equality.right_relation);
  }
  return equality;
}

std::vector<Expression> SplitOrDisjuncts(const Expression& expression) {
  // A short initial capacity avoids repeated reallocation on long OR chains
  // without needing a separate counting pass over the expression tree.
  std::vector<Expression> pending;
  pending.reserve(8);
  std::vector<Expression> result;
  result.reserve(8);
  if (expression) {
    pending.push_back(expression);
  }
  while (!pending.empty()) {
    Expression current = std::move(pending.back());
    pending.pop_back();
    if (current->Type() == TypeTag::kBinaryExp &&
        current->AsBinaryExpression().Op() == BinaryOperation::kOr) {
      pending.push_back(current->AsBinaryExpression().Right());
      pending.push_back(current->AsBinaryExpression().Left());
    } else {
      result.push_back(std::move(current));
    }
  }
  return result;
}

// The schema-free rewrite proof cannot establish a column comparison's
// domain. Join inference has bound tables, so prove the narrow numeric/date
// case here without relaxing the general expression rewrite guard.
bool BoundPredicateCannotThrow(  // NOLINT(misc-no-recursion)
    const Expression& expression,
    const std::unordered_map<std::string, std::shared_ptr<Table>>& tables) {
  if (ExpressionCannotThrowForPlanner(expression)) {
    return true;
  }
  if (!expression || expression->Type() != TypeTag::kBinaryExp) {
    return false;
  }
  const auto& binary = expression->AsBinaryExpression();
  if (binary.Op() == BinaryOperation::kAnd ||
      binary.Op() == BinaryOperation::kOr) {
    return BoundPredicateCannotThrow(binary.Left(), tables) &&
           BoundPredicateCannotThrow(binary.Right(), tables);
  }
  switch (binary.Op()) {
    case BinaryOperation::kEquals:
    case BinaryOperation::kNotEquals:
    case BinaryOperation::kLessThan:
    case BinaryOperation::kLessThanEquals:
    case BinaryOperation::kGreaterThan:
    case BinaryOperation::kGreaterThanEquals:
      break;
    default:
      return false;
  }
  const auto domain =
      [&](const Expression& operand) -> std::optional<ValueType> {
    if (!operand) {
      return std::nullopt;
    }
    if (operand->Type() == TypeTag::kConstantValue) {
      return operand->AsConstantValue().GetValue().type;
    }
    if (operand->Type() != TypeTag::kColumnValue) {
      return std::nullopt;
    }
    const ColumnName& column = operand->AsColumnValue().GetColumnName();
    const auto relations = ColumnRelations(column, tables);
    if (relations.size() != 1) {
      return std::nullopt;
    }
    const Schema& schema = tables.at(*relations.begin())->GetSchema();
    const int offset = schema.Offset(ColumnName("", column.name));
    if (offset < 0) {
      return std::nullopt;
    }
    return schema.GetColumn(static_cast<size_t>(offset)).Type();
  };
  const auto left = domain(binary.Left());
  const auto right = domain(binary.Right());
  return left && right && left == right &&
         (*left == ValueType::kInt64 || *left == ValueType::kDouble ||
          *left == ValueType::kDate);
}

std::vector<CrossColumnEquality> InferCommonOrJoinEqualities(
    const std::vector<Expression>& conjuncts,
    const std::unordered_map<std::string, std::shared_ptr<Table>>& tables,
    const std::unordered_set<std::string>& blocked_relations) {
  std::set<CrossColumnEqualityKey> known;
  for (const Expression& conjunct : conjuncts) {
    if (const std::optional<CrossColumnEquality> equality =
            DirectCrossColumnEquality(conjunct, tables, blocked_relations)) {
      known.insert(CrossColumnEqualityKeyFor(*equality));
    }
  }

  std::vector<CrossColumnEquality> inferred;
  constexpr size_t kMaxOrBranches = 64;
  for (const Expression& conjunct : conjuncts) {
    if (!conjunct || conjunct->Type() != TypeTag::kBinaryExp ||
        conjunct->AsBinaryExpression().Op() != BinaryOperation::kOr ||
        !SafeToReduceEvaluationCount(conjunct) ||
        !BoundPredicateCannotThrow(conjunct, tables)) {
      continue;
    }
    const std::vector<Expression> branches = SplitOrDisjuncts(conjunct);
    if (branches.size() < 2 || branches.size() > kMaxOrBranches) {
      continue;
    }
    std::map<CrossColumnEqualityKey, CrossColumnEquality> common;
    bool common_initialized = false;
    for (const Expression& branch : branches) {
      std::map<CrossColumnEqualityKey, CrossColumnEquality> branch_keys;
      for (const Expression& term : SplitConjuncts(branch)) {
        if (const std::optional<CrossColumnEquality> equality =
                DirectCrossColumnEquality(term, tables, blocked_relations)) {
          branch_keys.emplace(CrossColumnEqualityKeyFor(*equality), *equality);
        }
      }
      if (!common_initialized) {
        common = std::move(branch_keys);
        common_initialized = true;
        continue;
      }
      std::erase_if(common, [&](const auto& entry) {
        return !branch_keys.contains(entry.first);
      });
    }
    for (const auto& [key, equality] : common) {
      (void)key;
      if (known.contains(CrossColumnEqualityKeyFor(equality))) {
        continue;
      }
      known.insert(CrossColumnEqualityKeyFor(equality));
      inferred.push_back(equality);
    }
  }
  return inferred;
}

RelationRef TouchedRelations(
    const Expression& expression,
    const std::unordered_map<std::string, std::shared_ptr<Table>>& tables) {
  RelationRef ref;
  if (!expression) {
    return ref;
  }
  if (expression->Type() == TypeTag::kQueryExp ||
      expression->Type() == TypeTag::kAggregateExp) {
    ref.ok = false;
    return ref;
  }
  for (const ColumnName& column : expression->TouchedColumns()) {
    if (column.name == "*") {
      ref.ok = false;
      return ref;
    }
    const std::unordered_set<std::string> cols =
        ColumnRelations(column, tables);
    ref.relations.insert(cols.begin(), cols.end());
  }
  for (const Expression& child : ExpressionChildren(expression)) {
    RelationRef child_ref = TouchedRelations(child, tables);
    if (!child_ref.ok) {
      ref.ok = false;
      return ref;
    }
    ref.relations.insert(child_ref.relations.begin(),
                         child_ref.relations.end());
  }
  return ref;
}

// Containment proof uses Value's hash/equality (std::unordered_set<Value>).
// Value::operator== canonicalizes all NaNs as equal (and compares arrays
// elementwise with Value::operator==), whereas SQL `=` is IEEE-unordered
// (NaN = NaN is FALSE) and NULL-propagating. Gate every key through
// ValueMatchesItselfInEquiJoin so NULL, NaN, and arrays containing either can
// never prove containment. For +/-0.0 both paths agree (-0.0 == +0.0); for
// CI-tagged VARCHARs Value::operator== is stricter (exact bytes), so a proof
// may fail conservatively (an unnecessary join survives), never wrongly
// succeed.
using JoinKeySet = std::unordered_set<Value>;

bool ValueMatchesItselfInEquiJoin(const Value& v) {
  switch (v.type) {
    case ValueType::kNull:
      return false;
    case ValueType::kDouble:
      return !std::isnan(v.value.double_value);
    case ValueType::kArray:
      return std::ranges::all_of(v.ArrayElements(),
                                 ValueMatchesItselfInEquiJoin);
    default:
      return true;
  }
}

std::optional<QueryData> TryEliminateUnusedJoins(
    const QueryData& query, const std::vector<NamedExpression>& expanded_select,
    TransactionContext& ctx, bool allow_snapshot_proof_scans,
    bool* used_snapshot_proof) {
  if (used_snapshot_proof != nullptr) {
    *used_snapshot_proof = false;
  }
  if (query.from_.size() < 2 || query.require_row_position_) {
    return std::nullopt;
  }
  // Aggregate results (COUNT(*)) must observe the join's multiplicity.  The
  // grouped bridge feeds a constant-only core projection, so any projection
  // without a column reference keeps every join conservatively.
  const bool projection_uses_columns =
      std::ranges::any_of(expanded_select, [](const NamedExpression& item) {
        return item.expression && !item.expression->TouchedColumns().empty();
      });
  if (!projection_uses_columns) {
    return std::nullopt;
  }

  std::unordered_map<std::string, std::shared_ptr<Table>> tables;
  tables.reserve(query.from_.size());
  for (const std::string& relation : query.from_) {
    const auto aliased = query.aliases_.find(relation);
    const std::string& physical =
        aliased == query.aliases_.end() ? relation : aliased->second;
    StatusOr<std::shared_ptr<Table>> found = ctx.GetTable(physical);
    if (!found.HasValue()) {
      return std::nullopt;
    }
    tables.emplace(relation, found.Value());
  }

  // Relations referenced by the projection or the ordering keys.
  std::unordered_set<std::string> used;
  used.reserve(tables.size());
  for (const NamedExpression& item : expanded_select) {
    const RelationRef ref = TouchedRelations(item.expression, tables);
    if (!ref.ok) {
      return std::nullopt;
    }
    used.insert(ref.relations.begin(), ref.relations.end());
  }
  for (const Expression& order : query.order_expressions_) {
    const RelationRef ref = TouchedRelations(order, tables);
    if (!ref.ok) {
      return std::nullopt;
    }
    used.insert(ref.relations.begin(), ref.relations.end());
  }
  // GROUP BY / QUALIFY are evaluated after the join, so a dimension
  // referenced only there is still required. The outer-join elimination path
  // already pins grouping_keys_; without these checks the inner-join path can
  // drop that relation and leave the grouping key unresolved.
  if (query.qualify_) {
    const RelationRef ref = TouchedRelations(query.qualify_, tables);
    if (!ref.ok) {
      return std::nullopt;
    }
    used.insert(ref.relations.begin(), ref.relations.end());
  }
  for (const Expression& key : query.grouping_keys_) {
    const RelationRef ref = TouchedRelations(key, tables);
    if (!ref.ok) {
      return std::nullopt;
    }
    used.insert(ref.relations.begin(), ref.relations.end());
  }

  // Split the WHERE conjuncts once: pure column equalities are join edge
  // candidates; everything else pins its relations.
  struct JoinEdge {
    Expression conjunct;
    std::string left_relation;
    ColumnName left_column;
    std::string right_relation;
    ColumnName right_column;
  };
  std::vector<JoinEdge> edges;
  edges.reserve(SplitConjuncts(query.where_).size());
  std::unordered_map<std::string, size_t> edge_count;
  std::unordered_set<std::string> pinned;
  pinned.reserve(tables.size());
  std::vector<Expression> conjuncts = SplitConjuncts(query.where_);
  for (const Expression& conjunct : conjuncts) {
    if (!conjunct) {
      continue;
    }
    bool is_edge = false;
    if (conjunct->Type() == TypeTag::kBinaryExp &&
        conjunct->AsBinaryExpression().Op() == BinaryOperation::kEquals &&
        conjunct->AsBinaryExpression().Left() &&
        conjunct->AsBinaryExpression().Right() &&
        conjunct->AsBinaryExpression().Left()->Type() ==
            TypeTag::kColumnValue &&
        conjunct->AsBinaryExpression().Right()->Type() ==
            TypeTag::kColumnValue) {
      const ColumnName& left = conjunct->AsBinaryExpression()
                                   .Left()
                                   ->AsColumnValue()
                                   .GetColumnName();
      const ColumnName& right = conjunct->AsBinaryExpression()
                                    .Right()
                                    ->AsColumnValue()
                                    .GetColumnName();
      std::unordered_set<std::string> left_rels = ColumnRelations(left, tables);
      std::unordered_set<std::string> right_rels =
          ColumnRelations(right, tables);
      if (left_rels.size() == 1 && right_rels.size() == 1 &&
          *left_rels.begin() != *right_rels.begin()) {
        JoinEdge edge;
        edge.conjunct = conjunct;
        edge.left_relation = *left_rels.begin();
        edge.left_column = left;
        edge.right_relation = *right_rels.begin();
        edge.right_column = right;
        ++edge_count[edge.left_relation];
        ++edge_count[edge.right_relation];
        edges.push_back(std::move(edge));
        is_edge = true;
      }
    }
    if (!is_edge) {
      const RelationRef ref = TouchedRelations(conjunct, tables);
      if (!ref.ok) {
        return std::nullopt;
      }
      pinned.insert(ref.relations.begin(), ref.relations.end());
    }
  }

  // A dimension candidate is referenced by exactly one equality edge and
  // nothing else; the edge partner is the kept (fact) side.
  struct EliminationPlan {
    std::string dim;
    std::string kept;
    Expression conjunct;
    ColumnName dim_column;
    ColumnName kept_column;
  };
  std::vector<EliminationPlan> plans;
  plans.reserve(edges.size());
  for (const JoinEdge& edge : edges) {
    const std::string& dim = used.contains(edge.right_relation)
                                 ? edge.left_relation
                                 : edge.right_relation;
    const std::string& kept =
        dim == edge.left_relation ? edge.right_relation : edge.left_relation;
    if (used.contains(dim) || pinned.contains(dim) || edge_count[dim] != 1) {
      continue;
    }
    EliminationPlan plan;
    plan.dim = dim;
    plan.kept = kept;
    plan.conjunct = edge.conjunct;
    if (dim == edge.left_relation) {
      plan.dim_column = edge.left_column;
      plan.kept_column = edge.right_column;
    } else {
      plan.dim_column = edge.right_column;
      plan.kept_column = edge.left_column;
    }
    plans.push_back(std::move(plan));
  }
  if (plans.empty()) {
    return std::nullopt;
  }

  QueryData rewritten = query;
  std::vector<Expression> kept_conjuncts = conjuncts;
  bool changed = false;
  for (const EliminationPlan& plan : plans) {
    if (rewritten.from_.size() <= 1) {
      break;
    }
    if (std::ranges::find(rewritten.from_, plan.dim) == rewritten.from_.end()) {
      continue;  // already eliminated as part of an earlier hop
    }
    const auto dim_table = tables.find(plan.dim);
    const auto kept_table = tables.find(plan.kept);
    if (dim_table == tables.end() || kept_table == tables.end()) {
      continue;
    }
    // (3) the dimension join key must be declared UNIQUE.
    const int dim_offset = dim_table->second->GetSchema().Offset(
        ColumnName("", plan.dim_column.name));
    const int kept_offset = kept_table->second->GetSchema().Offset(
        ColumnName("", plan.kept_column.name));
    if (dim_offset < 0 || kept_offset < 0) {
      continue;
    }
    const Column& dim_column = dim_table->second->GetSchema().GetColumn(
        static_cast<size_t>(dim_offset));
    const Column& kept_column = kept_table->second->GetSchema().GetColumn(
        static_cast<size_t>(kept_offset));
    if (dim_column.GetCollation() != kept_column.GetCollation() ||
        CollationOf(dim_column.GetCollation()) == Collation::kCaseInsensitive ||
        CollationOf(kept_column.GetCollation()) ==
            Collation::kCaseInsensitive) {
      continue;
    }
    const Constraint& dim_constraint = dim_column.GetConstraint();
    if (dim_constraint.ctype != Constraint::kPrimaryKey &&
        !dim_constraint.IsUnique()) {
      continue;
    }
    // (4a) O(1) scan-free proof via declared FOREIGN KEY + NOT NULL on the
    // kept side (OPT-17): requires no snapshot scan and keeps the resulting
    // plan cacheable.
    bool proven_by_fk = false;
    {
      std::string ref_table;
      std::vector<std::string> ref_columns;
      const auto dim_alias = rewritten.aliases_.find(plan.dim);
      const std::string& dim_physical =
          dim_alias == rewritten.aliases_.end() ? plan.dim : dim_alias->second;
      if (ParseForeignKeyReference(kept_column.GetConstraint(), &ref_table,
                                   &ref_columns) &&
          ref_columns.size() == 1 &&
          ref_columns.front() == plan.dim_column.name &&
          (ref_table == plan.dim || ref_table == dim_physical ||
           ref_table == dim_table->second->GetSchema().Name())) {
        bool kept_not_null = kept_column.IsNotNull();
        if (!kept_not_null) {
          for (const Expression& c : kept_conjuncts) {
            if (!c || c->Type() != TypeTag::kUnaryExp ||
                c->AsUnaryExpression().Op() != UnaryOperation::kIsNotNull ||
                !c->AsUnaryExpression().Child() ||
                c->AsUnaryExpression().Child()->Type() !=
                    TypeTag::kColumnValue) {
              continue;
            }
            const ColumnName& tested =
                c->AsUnaryExpression().Child()->AsColumnValue().GetColumnName();
            if (tested.name == plan.kept_column.name &&
                (tested.schema.empty() || tested.schema == plan.kept)) {
              kept_not_null = true;
              break;
            }
          }
        }
        proven_by_fk = kept_not_null;
      }
    }
    if (!proven_by_fk) {
      if (!allow_snapshot_proof_scans) {
        continue;
      }
      // Size gate: the proof scans both sides inside this snapshot.
      const auto rows_of = [&ctx](std::string_view physical) -> size_t {
        const auto stats = ctx.GetStats(physical);
        if (!stats.HasValue()) {
          // Missing statistics are not "zero rows": treating them as such would
          // green-light a full snapshot proof on a possibly huge table and hide
          // the real reason the proof was attempted. Fail the size gate
          // instead.
          LOG(WARN) << "join elimination: GetStats failed for " << physical
                    << ": " << stats.GetStatus().GetMessage();
          return kMaxJoinEliminationProofRows + 1;
        }
        return stats.Value()->Rows();
      };
      const size_t dim_rows = rows_of(dim_table->second->GetSchema().Name());
      const size_t kept_rows = rows_of(kept_table->second->GetSchema().Name());
      if (dim_rows > kMaxJoinEliminationProofRows ||
          kept_rows > kMaxJoinEliminationProofRows - dim_rows) {
        continue;
      }
      // (4b) containment proof in the current transaction snapshot: every
      // kept-side key value must be non-NULL and present on the dim side.
      JoinKeySet dim_values;
      bool proof_failed = false;
      {
        auto iterator = dim_table->second->BeginFullScan(
            ctx.txn_, TableScanOptions{.projection = std::vector<slot_t>{
                                           static_cast<slot_t>(dim_offset)}});
        size_t scanned = 0;
        for (; iterator.IsValid(); ++iterator) {
          if (++scanned > kMaxJoinEliminationProofRows) {
            proof_failed = true;
            break;
          }
          const Value& cell = (*iterator)[0];
          if (ValueMatchesItselfInEquiJoin(cell)) {
            dim_values.insert(cell);
          }
        }
        // A failed page read ends the scan like EOF: an incomplete key set
        // proves nothing.
        if (!iterator.GetStatus().ok()) {
          proof_failed = true;
        }
        if (!proof_failed) {
          auto kept_iterator = kept_table->second->BeginFullScan(
              ctx.txn_,
              TableScanOptions{.projection = std::vector<slot_t>{
                                   static_cast<slot_t>(kept_offset)}});
          size_t kept_scanned = 0;
          for (; kept_iterator.IsValid(); ++kept_iterator) {
            if (++kept_scanned > kMaxJoinEliminationProofRows) {
              proof_failed = true;
              break;
            }
            const Value& cell = (*kept_iterator)[0];
            if (!ValueMatchesItselfInEquiJoin(cell) ||
                !dim_values.contains(cell)) {
              // An unmatched, NULL, or NaN kept key means the join filters
              // rows; removal would change the result.
              proof_failed = true;
              break;
            }
          }
          if (!kept_iterator.GetStatus().ok()) {
            proof_failed = true;
          }
        }
      }
      if (proof_failed) {
        continue;
      }
      if (used_snapshot_proof != nullptr) {
        *used_snapshot_proof = true;
      }
    }
    // Proof holds: drop the dimension and its equality conjunct.
    rewritten.from_.erase(std::ranges::find(rewritten.from_, plan.dim));
    rewritten.aliases_.erase(plan.dim);
    std::erase(kept_conjuncts, plan.conjunct);
    tables.erase(plan.dim);
    changed = true;
  }
  if (!changed) {
    return std::nullopt;
  }
  rewritten.where_ = kept_conjuncts.empty() ? ConstantValueExp(Value(true))
                                            : CombineConjuncts(kept_conjuncts);
  rewritten.select_ = expanded_select;
  return rewritten;
}

// ---------------------------------------------------------------------------
// Snapshot referential-integrity proofs for TopN pushdown.
//
// `topn_push_through_proven_one_to_one_join`
// (plan/cascades_predicate_rules.cpp) pushes a TopN below an inner join only
// with a 1:1 proof the memo cannot derive
// itself: every outer join key must match exactly one inner row. This helper
// records directed (outer, inner) pairs on the memo when either a declared
// FOREIGN KEY says so (no I/O) or the current snapshot proves it:
// the inner key is UNIQUE + NOT NULL (at most one match) and every outer
// key value is non-NULL and present on the inner side (at least one match).
// The proof is limited to the TopN shape (ordered + finite LIMIT) over
// exactly two relations with a single col=col edge, and to small tables so
// planning never scans a large fact table just to push a TopN.
// ---------------------------------------------------------------------------

bool SnapshotContainsKeys(const Table& outer_table, int outer_offset,
                          const Table& inner_table, int inner_offset,
                          Transaction& txn) {
  JoinKeySet inner_values;
  {
    auto iterator = inner_table.BeginFullScan(
        txn, TableScanOptions{.projection = std::vector<slot_t>{
                                  static_cast<slot_t>(inner_offset)}});
    size_t scanned = 0;
    for (; iterator.IsValid(); ++iterator) {
      if (++scanned > kMaxJoinEliminationProofRows) {
        return false;
      }
      const Value& cell = (*iterator)[0];
      if (ValueMatchesItselfInEquiJoin(cell)) {
        inner_values.insert(cell);
      }
    }
    if (!iterator.GetStatus().ok()) {
      return false;  // truncated scan: no proof
    }
  }
  {
    auto iterator = outer_table.BeginFullScan(
        txn, TableScanOptions{.projection = std::vector<slot_t>{
                                  static_cast<slot_t>(outer_offset)}});
    size_t scanned = 0;
    for (; iterator.IsValid(); ++iterator) {
      if (++scanned > kMaxJoinEliminationProofRows) {
        return false;
      }
      const Value& cell = (*iterator)[0];
      if (!ValueMatchesItselfInEquiJoin(cell) || !inner_values.contains(cell)) {
        return false;
      }
    }
    if (!iterator.GetStatus().ok()) {
      return false;
    }
  }
  return true;
}

void MarkProvenOneToOneJoins(const QueryData& query, TransactionContext& ctx,
                             cascades::Memo& memo,
                             bool allow_snapshot_proof_scans) {
  // Mirrors the memo kTopN construction: ordered + finite LIMIT only.
  if (query.order_expressions_.empty() || query.limit_count_ == 0 ||
      query.from_.size() != 2) {
    return;
  }
  std::unordered_map<std::string, std::shared_ptr<Table>> tables;
  std::unordered_map<std::string, std::string> physical_of;
  for (const std::string& relation : query.from_) {
    const auto aliased = query.aliases_.find(relation);
    const std::string& physical =
        aliased == query.aliases_.end() ? relation : aliased->second;
    StatusOr<std::shared_ptr<Table>> found = ctx.GetTable(physical);
    if (!found.HasValue()) {
      return;
    }
    tables.emplace(relation, found.Value());
    physical_of.emplace(relation, physical);
  }
  struct Edge {
    std::string left_relation;
    ColumnName left_column;
    std::string right_relation;
    ColumnName right_column;
  };
  std::vector<Edge> edges;
  // Split once: the count, the edge scan and the IS NOT NULL check below all
  // inspect the same conjuncts.
  const std::vector<Expression> where_conjuncts = SplitConjuncts(query.where_);
  edges.reserve(where_conjuncts.size());
  for (const Expression& conjunct : where_conjuncts) {
    if (!conjunct || conjunct->Type() != TypeTag::kBinaryExp ||
        conjunct->AsBinaryExpression().Op() != BinaryOperation::kEquals ||
        !conjunct->AsBinaryExpression().Left() ||
        !conjunct->AsBinaryExpression().Right() ||
        conjunct->AsBinaryExpression().Left()->Type() !=
            TypeTag::kColumnValue ||
        conjunct->AsBinaryExpression().Right()->Type() !=
            TypeTag::kColumnValue) {
      continue;
    }
    const ColumnName& left =
        conjunct->AsBinaryExpression().Left()->AsColumnValue().GetColumnName();
    const ColumnName& right =
        conjunct->AsBinaryExpression().Right()->AsColumnValue().GetColumnName();
    const std::unordered_set<std::string> left_rels =
        ColumnRelations(left, tables);
    const std::unordered_set<std::string> right_rels =
        ColumnRelations(right, tables);
    if (left_rels.size() != 1 || right_rels.size() != 1 ||
        *left_rels.begin() == *right_rels.begin()) {
      continue;
    }
    edges.push_back(Edge{.left_relation = *left_rels.begin(),
                         .left_column = left,
                         .right_relation = *right_rels.begin(),
                         .right_column = right});
  }
  if (edges.size() != 1) {
    return;
  }
  const Edge& edge = edges.front();
  // The single equality edge is the join key.  Extra conjuncts are tolerated
  // only when they are IS NOT NULL tests on one of the two join key columns:
  // NULL join keys never match under equi-join semantics, whereas IS NOT NULL
  // on a non-key column can drop rows on the inner side and invalidate the
  // unfiltered snapshot containment proof.
  size_t equality_count = 0;
  for (const Expression& conjunct : where_conjuncts) {
    if (!conjunct) {
      return;
    }
    if (conjunct->Type() == TypeTag::kBinaryExp &&
        conjunct->AsBinaryExpression().Op() == BinaryOperation::kEquals) {
      ++equality_count;
      continue;
    }
    if (conjunct->Type() != TypeTag::kUnaryExp ||
        conjunct->AsUnaryExpression().Op() != UnaryOperation::kIsNotNull ||
        !conjunct->AsUnaryExpression().Child() ||
        conjunct->AsUnaryExpression().Child()->Type() !=
            TypeTag::kColumnValue) {
      return;
    }
    const ColumnName& tested =
        conjunct->AsUnaryExpression().Child()->AsColumnValue().GetColumnName();
    const std::unordered_set<std::string> tested_rels =
        ColumnRelations(tested, tables);
    if (tested_rels.size() != 1) {
      return;
    }
    const std::string& tested_rel = *tested_rels.begin();
    const bool matches_left_key = tested_rel == edge.left_relation &&
                                  tested.name == edge.left_column.name;
    const bool matches_right_key = tested_rel == edge.right_relation &&
                                   tested.name == edge.right_column.name;
    if (!matches_left_key && !matches_right_key) {
      return;
    }
  }
  if (equality_count != 1) {
    return;
  }
  for (int direction = 0; direction < 2; ++direction) {
    const std::string& outer_rel =
        direction == 0 ? edge.left_relation : edge.right_relation;
    const ColumnName& outer_col =
        direction == 0 ? edge.left_column : edge.right_column;
    const std::string& inner_rel =
        direction == 0 ? edge.right_relation : edge.left_relation;
    const ColumnName& inner_col =
        direction == 0 ? edge.right_column : edge.left_column;
    const Table& outer_table = *tables[outer_rel];
    const Table& inner_table = *tables[inner_rel];
    const int outer_offset =
        outer_table.GetSchema().Offset(ColumnName("", outer_col.name));
    const int inner_offset =
        inner_table.GetSchema().Offset(ColumnName("", inner_col.name));
    if (outer_offset < 0 || inner_offset < 0) {
      continue;
    }
    const Column& inner_column =
        inner_table.GetSchema().GetColumn(static_cast<size_t>(inner_offset));
    const Constraint& inner_constraint = inner_column.GetConstraint();
    // At most one match: UNIQUE (+NOT NULL; a nullable UNIQUE admits
    // duplicate NULLs, and NULL keys never match under equi semantics).
    const bool inner_unique =
        inner_constraint.ctype == Constraint::kPrimaryKey ||
        inner_constraint.IsUnique();
    const bool inner_not_null = inner_column.IsNotNull();
    if (!inner_unique || !inner_not_null) {
      continue;
    }
    // Declared FOREIGN KEY: scan-free proof. The reference names the
    // physical table; accept the relation identity too.  The certificate
    // covers only non-NULL values -- a NULL outer key matches nothing, and
    // an unmatched row inside the top-(limit+offset) prefix is exactly the
    // counterexample that keeps push_down_limit_through_join disabled -- so
    // the FK alone proves at-least-one-match only when the outer key is
    // also provably NOT NULL (constraint or an IS NOT NULL conjunct).
    // Otherwise fall through to the snapshot scan, which verifies the
    // non-NULL containment on the data.
    const Column& outer_column =
        outer_table.GetSchema().GetColumn(static_cast<size_t>(outer_offset));
    const Constraint& outer_constraint = outer_column.GetConstraint();
    std::string ref_table;
    std::vector<std::string> ref_columns;
    if (ParseForeignKeyReference(outer_constraint, &ref_table, &ref_columns) &&
        ref_columns.size() == 1 && ref_columns.front() == inner_col.name &&
        (ref_table == inner_rel || ref_table == physical_of[inner_rel] ||
         ref_table == inner_table.GetSchema().Name())) {
      bool outer_proves_not_null = outer_column.IsNotNull();
      for (const Expression& conjunct : where_conjuncts) {
        if (!conjunct || conjunct->Type() != TypeTag::kUnaryExp ||
            conjunct->AsUnaryExpression().Op() != UnaryOperation::kIsNotNull) {
          continue;
        }
        const Expression& child = conjunct->AsUnaryExpression().Child();
        if (!child || child->Type() != TypeTag::kColumnValue) {
          continue;
        }
        const ColumnName& tested = child->AsColumnValue().GetColumnName();
        if (tested.name == outer_col.name &&
            (tested.schema.empty() || tested.schema == outer_rel)) {
          outer_proves_not_null = true;
          break;
        }
      }
      if (outer_proves_not_null) {
        memo.MarkProvenOneToOne(outer_rel, inner_rel);
        continue;
      }
    }
    if (!allow_snapshot_proof_scans) {
      continue;
    }
    // Size gate: the proof scans both sides inside this snapshot.
    const auto rows_of = [&ctx](const std::string& physical) -> size_t {
      const auto stats = ctx.GetStats(physical);
      if (!stats.HasValue()) {
        // Unknown row counts must not pass the size gate: a huge table would
        // otherwise trigger an expensive full snapshot scan (and a bogus
        // 1:1 proof if its keys happened to be contained).
        LOG(WARN) << "TopN 1:1 proof: GetStats failed for " << physical << ": "
                  << stats.GetStatus().GetMessage();
        return kMaxJoinEliminationProofRows + 1;
      }
      return stats.Value()->Rows();
    };
    const size_t outer_rows = rows_of(physical_of[outer_rel]);
    const size_t inner_rows = rows_of(physical_of[inner_rel]);
    if (outer_rows > kMaxJoinEliminationProofRows ||
        inner_rows > kMaxJoinEliminationProofRows - outer_rows) {
      continue;
    }
    if (SnapshotContainsKeys(outer_table, outer_offset, inner_table,
                             inner_offset, ctx.txn_)) {
      memo.MarkProvenOneToOne(outer_rel, inner_rel, /*from_snapshot=*/true);
    }
  }
}

// M6: drop the null-supplying side of a LEFT join when nothing above it can
// observe the difference. A LEFT join emits exactly one row per preserved
// row; it multiplies left rows only through repeated matches, so when the
// equi-key is UNIQUE on the right side each left row matches at most once
// and the join is the identity over the preserved side. Unlike the inner
// case no containment proof is needed (an outer join never filters its
// preserved side), but the gate is correspondingly strict elsewhere:
// single LEFT edge, single equi-ON, and no SELECT/ORDER/WHERE reference to
// the dropped side (an orphaned reference has no sound placement).
// Returns the single-table rewrite, or nullopt when the proof fails.
// Lean proof: lean/TinylambOpt/AvgMinMaxHavingDistinct.lean
//   (unused_left_join_elim_idempotent_aggs_sound)
std::optional<QueryData> TryEliminateUnusedOuterJoin(
    const QueryData& query, const std::vector<NamedExpression>& expanded_select,
    TransactionContext& ctx) {
  if (query.outer_joins_.size() != 1 || query.from_.size() != 2 ||
      query.require_row_position_) {
    return std::nullopt;
  }
  const QueryData::OuterJoinEdge& edge = query.outer_joins_.front();
  // M6+1: LEFT drops the right side, RIGHT drops the left side (mirror).
  // FULL preserves both sides, so nothing can be eliminated.
  if (edge.join_kind > 1 || edge.right_index != 1 || !edge.on_condition) {
    return std::nullopt;
  }
  const std::string& left_rel = query.from_[0];
  const std::string& right_rel = query.from_[1];
  // Preserved side survives; the other side drops when its unique equi-key
  // proves at most one match per preserved row (or when the consumer is
  // multiplicity-insensitive: SELECT DISTINCT / idempotent aggregates) while
  // nothing above names it. (LEFT: drop right; RIGHT: drop left, mirrored.)
  const bool is_right_join = edge.join_kind == 1;
  const std::string& preserved_rel = is_right_join ? right_rel : left_rel;
  const std::string& dropped_rel = is_right_join ? left_rel : right_rel;

  std::unordered_map<std::string, std::shared_ptr<Table>> tables;
  for (const std::string& relation : query.from_) {
    const auto aliased = query.aliases_.find(relation);
    const std::string& physical =
        aliased == query.aliases_.end() ? relation : aliased->second;
    StatusOr<std::shared_ptr<Table>> found = ctx.GetTable(physical);
    if (!found.HasValue()) {
      return std::nullopt;
    }
    tables.emplace(relation, found.Value());
  }

  // Both the multiplicity-insensitive arm and the unique-key arm drop
  // `edge.on_condition` (`outer_joins_.clear()`), so ON must be provably
  // non-throwing (matching types and compatible collations) before either arm
  // may eliminate the join.
  const auto resolve_col_meta =
      [&](const Expression& e) -> std::optional<std::pair<ValueType, uint8_t>> {
    if (!e) {
      return std::nullopt;
    }
    if (e->Type() == TypeTag::kConstantValue) {
      const Value& v = e->AsConstantValue().GetValue();
      return std::make_pair(v.type, v.Collation());
    }
    if (e->Type() == TypeTag::kColumnValue) {
      const ColumnName& col = e->AsColumnValue().GetColumnName();
      const auto rels = ColumnRelations(col, tables);
      if (rels.size() != 1) {
        return std::nullopt;
      }
      const auto tbl_it = tables.find(*rels.begin());
      if (tbl_it == tables.end() || !tbl_it->second) {
        return std::nullopt;
      }
      const int off =
          tbl_it->second->GetSchema().Offset(ColumnName("", col.name));
      if (off < 0) {
        return std::nullopt;
      }
      const Column& c =
          tbl_it->second->GetSchema().GetColumn(static_cast<size_t>(off));
      return std::make_pair(c.Type(), c.GetCollation());
    }
    return std::nullopt;
  };
  const std::function<bool(const Expression&)> on_cannot_throw =
      [&](const Expression& e) -> bool {
    if (!e) {
      return false;
    }
    if (ExpressionCannotThrowForPlanner(e)) {
      return true;
    }
    if (e->Type() == TypeTag::kBinaryExp) {
      const auto& bin = e->AsBinaryExpression();
      if (!on_cannot_throw(bin.Left()) || !on_cannot_throw(bin.Right())) {
        return false;
      }
      switch (bin.Op()) {
        case BinaryOperation::kAnd:
        case BinaryOperation::kOr:
        case BinaryOperation::kXor:
          return true;
        case BinaryOperation::kEquals:
        case BinaryOperation::kNotEquals:
        case BinaryOperation::kLessThan:
        case BinaryOperation::kLessThanEquals:
        case BinaryOperation::kGreaterThan:
        case BinaryOperation::kGreaterThanEquals:
        case BinaryOperation::kIsDistinctFrom:
        case BinaryOperation::kIsNotDistinctFrom: {
          const auto lm = resolve_col_meta(bin.Left());
          const auto rm = resolve_col_meta(bin.Right());
          if (!lm || !rm || lm->first == ValueType::kArray ||
              rm->first == ValueType::kArray) {
            return false;
          }
          if (lm->first == ValueType::kNull || rm->first == ValueType::kNull) {
            return true;
          }
          if (lm->first == rm->first) {
            return lm->first != ValueType::kVarChar || lm->second == 0 ||
                   rm->second == 0 || lm->second == rm->second;
          }
          return (lm->first == ValueType::kInt64 ||
                  lm->first == ValueType::kDouble) &&
                 (rm->first == ValueType::kInt64 ||
                  rm->first == ValueType::kDouble);
        }
        default:
          return false;
      }
    }
    if (e->Type() == TypeTag::kUnaryExp) {
      const auto& u = e->AsUnaryExpression();
      switch (u.Op()) {
        case UnaryOperation::kNot:
        case UnaryOperation::kIsNull:
        case UnaryOperation::kIsNotNull:
        case UnaryOperation::kIsTrue:
        case UnaryOperation::kIsFalse:
        case UnaryOperation::kIsNotTrue:
        case UnaryOperation::kIsNotFalse:
          return on_cannot_throw(u.Child());
        default:
          return false;
      }
    }
    return false;
  };
  if (!on_cannot_throw(edge.on_condition)) {
    return std::nullopt;
  }

  // Lean Theorem 3-4 (AvgMinMaxHavingDistinct.lean): Under SELECT DISTINCT (no
  // aggregates/windows) or when every aggregate in the query is multiplicity-
  // insensitive (MIN, MAX, LOGICAL_AND, LOGICAL_OR, BIT_AND, BIT_OR, or
  // COUNT/SUM/AVG(DISTINCT) without NeedsGroupContext), duplicate matches from
  // the outer join cannot alter the result, so UNIQUE/PK on the dropped side
  // is unnecessary as long as ON is valid and cannot throw.
  const bool multiplicity_insensitive = [&]() -> bool {
    if (query.qualify_) {
      return false;
    }
    const RelationRef on_ref = TouchedRelations(edge.on_condition, tables);
    if (!on_ref.ok) {
      return false;
    }
    bool ok = true;
    std::vector<const AggregateExpression*> aggs;
    // One top-level select item can contribute at most one aggregate here;
    // reserving the combined item count avoids repeated growth in wide SELECTs.
    aggs.reserve(expanded_select.size() + query.select_.size());
    const std::function<void(const Expression&)> scan_expr =
        [&](const Expression& e) {
          if (!e || !ok) {
            return;
          }
          if (e->Type() == TypeTag::kWindowFunctionExp ||
              e->Type() == TypeTag::kQueryExp) {
            ok = false;
            return;
          }
          if (e->Type() == TypeTag::kAggregateExp) {
            aggs.push_back(&e->AsAggregateExpression());
            return;
          }
          for (const Expression& child : ExpressionChildren(e)) {
            scan_expr(child);
          }
        };
    for (const NamedExpression& item : expanded_select) {
      scan_expr(item.expression);
    }
    for (const NamedExpression& item : query.select_) {
      scan_expr(item.expression);
    }
    if (!ok) {
      return false;
    }
    if (aggs.empty()) {
      return query.distinct_;
    }
    return std::ranges::all_of(aggs, [](const AggregateExpression* agg) {
      if (agg->NeedsGroupContext() || !agg->InnerGroupBy().empty()) {
        return false;
      }
      switch (agg->GetType()) {
        case AggregationType::kMin:
        case AggregationType::kMax:
        case AggregationType::kLogicalAnd:
        case AggregationType::kLogicalOr:
        case AggregationType::kBitAnd:
        case AggregationType::kBitOr:
          return true;
        case AggregationType::kCount:
        case AggregationType::kSum:
        case AggregationType::kAvg:
          return agg->Distinct() && agg->Child() != nullptr;
        default:
          return false;
      }
    });
  }();

  if (!multiplicity_insensitive) {
    const std::vector<Expression> on_conjuncts =
        SplitConjuncts(edge.on_condition);
    if (on_conjuncts.size() != 1 || !on_conjuncts[0] ||
        on_conjuncts[0]->Type() != TypeTag::kBinaryExp ||
        on_conjuncts[0]->AsBinaryExpression().Op() !=
            BinaryOperation::kEquals ||
        !on_conjuncts[0]->AsBinaryExpression().Left() ||
        !on_conjuncts[0]->AsBinaryExpression().Right() ||
        on_conjuncts[0]->AsBinaryExpression().Left()->Type() !=
            TypeTag::kColumnValue ||
        on_conjuncts[0]->AsBinaryExpression().Right()->Type() !=
            TypeTag::kColumnValue) {
      return std::nullopt;
    }
    const ColumnName& first = on_conjuncts[0]
                                  ->AsBinaryExpression()
                                  .Left()
                                  ->AsColumnValue()
                                  .GetColumnName();
    const ColumnName& second = on_conjuncts[0]
                                   ->AsBinaryExpression()
                                   .Right()
                                   ->AsColumnValue()
                                   .GetColumnName();
    const std::unordered_set<std::string> first_rels =
        ColumnRelations(first, tables);
    const std::unordered_set<std::string> second_rels =
        ColumnRelations(second, tables);
    if (first_rels.size() != 1 || second_rels.size() != 1) {
      return std::nullopt;
    }
    const bool first_is_dropped = *first_rels.begin() == dropped_rel;
    const bool second_is_dropped = *second_rels.begin() == dropped_rel;
    if (first_is_dropped == second_is_dropped ||
        (*first_rels.begin() != preserved_rel && !first_is_dropped) ||
        (*second_rels.begin() != preserved_rel && !second_is_dropped)) {
      return std::nullopt;
    }
    const ColumnName& dropped_col = first_is_dropped ? first : second;
    const ColumnName& preserved_col = first_is_dropped ? second : first;
    const auto dropped_table = tables.find(dropped_rel);
    const auto preserved_table = tables.find(preserved_rel);
    const int dropped_offset = dropped_table->second->GetSchema().Offset(
        ColumnName("", dropped_col.name));
    const int preserved_offset = preserved_table->second->GetSchema().Offset(
        ColumnName("", preserved_col.name));
    if (dropped_offset < 0 || preserved_offset < 0) {
      return std::nullopt;
    }
    const Column& dropped_column = dropped_table->second->GetSchema().GetColumn(
        static_cast<size_t>(dropped_offset));
    const Column& preserved_column =
        preserved_table->second->GetSchema().GetColumn(
            static_cast<size_t>(preserved_offset));
    if (dropped_column.GetCollation() != preserved_column.GetCollation() ||
        CollationOf(dropped_column.GetCollation()) ==
            Collation::kCaseInsensitive ||
        CollationOf(preserved_column.GetCollation()) ==
            Collation::kCaseInsensitive) {
      return std::nullopt;
    }
    const Constraint& dropped_constraint = dropped_column.GetConstraint();
    if (dropped_constraint.ctype != Constraint::kPrimaryKey &&
        !dropped_constraint.IsUnique()) {
      return std::nullopt;
    }
  }

  // Nothing above the join may name the dropped side.
  const std::function<bool(const Expression&)> touches_dropped =
      [&](const Expression& expression) -> bool {
    if (!expression) {
      return false;
    }
    if (expression->Type() == TypeTag::kAggregateExp) {
      const auto& agg = expression->AsAggregateExpression();
      if (agg.HasWhereFilter() || agg.NeedsGroupContext() ||
          agg.HasInnerGroupBy()) {
        return true;
      }
      return touches_dropped(agg.Child());
    }
    const RelationRef ref = TouchedRelations(expression, tables);
    if (!ref.ok) {
      return true;
    }
    return ref.relations.contains(dropped_rel);
  };
  for (const NamedExpression& item : expanded_select) {
    if (touches_dropped(item.expression)) {
      return std::nullopt;
    }
  }
  // M-window extraction replaced window calls in the SELECT list with
  // $winN references; the original expressions still carry the calls with
  // their partition/order keys, which may name the dropped side.
  for (const NamedExpression& item : query.select_) {
    if (touches_dropped(item.expression)) {
      return std::nullopt;
    }
  }
  for (const Expression& order : query.order_expressions_) {
    if (touches_dropped(order)) {
      return std::nullopt;
    }
  }
  for (const Expression& gk : query.grouping_keys_) {
    if (touches_dropped(gk)) {
      return std::nullopt;
    }
  }
  for (const Expression& conjunct : SplitConjuncts(query.where_)) {
    if (touches_dropped(conjunct)) {
      return std::nullopt;
    }
  }
  // QUALIFY survives the rewrite verbatim; a predicate naming the dropped
  // side (legal after M-window routing) would turn the query unresolvable.
  if (touches_dropped(query.qualify_)) {
    return std::nullopt;
  }

  QueryData rewritten = query;
  rewritten.from_ = {preserved_rel};
  rewritten.outer_joins_.clear();
  rewritten.aliases_.erase(dropped_rel);
  rewritten.select_ = expanded_select;
  return rewritten;
}

std::vector<Expression> NormalizeOrderingForOutput(
    const std::vector<Expression>& ordering,
    const std::vector<NamedExpression>& outputs) {
  std::vector<Expression> normalized;
  normalized.reserve(ordering.size());
  for (const Expression& expression : ordering) {
    const auto found =
        expression == nullptr
            ? outputs.end()
            : std::ranges::find_if(outputs, [&](const NamedExpression& output) {
                return output.expression != nullptr &&
                       output.expression->ToString() == expression->ToString();
              });
    if (found != outputs.end() && !found->name.empty()) {
      normalized.push_back(ColumnValueExp(found->name));
    } else {
      normalized.push_back(expression);
    }
  }
  return normalized;
}

bool SameExpression(const Expression& left, const Expression& right) {
  return SamePrintedExpression(left, right);
}

bool SafeDeterministicExpression(  // NOLINT(misc-no-recursion)
    const Expression& expression) {
  if (!expression || expression->Type() == TypeTag::kQueryExp ||
      expression->Type() == TypeTag::kAggregateExp) {
    return false;
  }
  if (expression->Type() == TypeTag::kFunctionCallExp &&
      GetFunctionVolatility(
          expression->AsFunctionCallExpression().FuncName()) !=
          Volatility::kImmutable) {
    return false;
  }
  return std::ranges::all_of(ExpressionChildren(expression),
                             SafeDeterministicExpression);
}

Schema BuildInputSchema(
    const QueryData& query,
    const std::unordered_map<std::string, std::shared_ptr<Table>>& tables) {
  Schema result;
  for (const std::string& relation : query.from_) {
    const auto found = tables.find(relation);
    if (found == tables.end()) {
      continue;
    }
    const Schema& source = found->second->GetSchema();
    std::vector<Column> columns;
    columns.reserve(source.ColumnCount());
    for (size_t i = 0; i < source.ColumnCount(); ++i) {
      Column column = source.GetColumn(i);
      column.Name().schema = relation;
      columns.push_back(std::move(column));
    }
    const auto sample = query.samples_.find(relation);
    if (sample != query.samples_.end() && sample->second.with_weight) {
      columns.emplace_back(ColumnName(relation, sample->second.weight_alias),
                           ValueType::kDouble);
    }
    result = result + Schema(relation, std::move(columns));
  }
  return result;
}

bool CanSimplifySelfComparison(const Expression& expression,
                               const Schema& input_schema) {
  if (!SafeDeterministicExpression(expression) ||
      !ExpressionCannotThrowForPlanner(expression)) {
    return false;
  }
  try {
    const TypeTag type = expression->ResultType(input_schema).GetType();
    // IEEE NaN breaks x = x and x != x identities.
    return type == TypeTag::kBigInt || type == TypeTag::kVarChar ||
           type == TypeTag::kDate;
  } catch (const std::exception& e) {
    // Keep the conservative "do not simplify" result, but leave a trace:
    // otherwise a schema/type mismatch makes this rule silently ineffective.
    LOG(WARN) << "CanSimplifySelfComparison: ResultType failed: " << e.what();
    return false;
  }
}

struct SimpleComparison {
  Expression key;
  BinaryOperation operation;
  Value constant;
};

std::optional<SimpleComparison> ExtractSimpleComparison(
    const Expression& expression);
std::optional<bool> EvaluateConstantPredicate(BinaryOperation operation,
                                              const Value& left,
                                              const Value& right);

bool ColumnIsCaseInsensitiveInSchema(const Expression& expr,
                                     const Schema& schema) {
  if (!expr || expr->Type() != TypeTag::kColumnValue) {
    return false;
  }
  const int off = schema.Offset(expr->AsColumnValue().GetColumnName());
  return off >= 0 &&
         schema.GetColumn(static_cast<size_t>(off)).GetCollation() ==
             static_cast<uint8_t>(Collation::kCaseInsensitive);
}

std::optional<Value> NormalizeConstantForKeyCollation(const Expression& key,
                                                      const Value& constant,
                                                      const Schema& schema) {
  if (CollationOfExpression(key, schema) == Collation::kCaseInsensitive &&
      constant.type == ValueType::kVarChar && !constant.IsInterval()) {
    if (constant.Collation() == static_cast<uint8_t>(Collation::kBinary)) {
      return std::nullopt;
    }
    return constant.WithCollation(
        static_cast<uint8_t>(Collation::kCaseInsensitive));
  }
  return constant;
}

Expression RewritePrefixLike(const Expression& expression,
                             const Schema& input_schema) {
  if (!expression || expression->Type() != TypeTag::kBinaryExp) {
    return expression;
  }
  const auto& binary = expression->AsBinaryExpression();
  if (binary.Op() != BinaryOperation::kLike ||
      binary.Right()->Type() != TypeTag::kConstantValue) {
    return expression;
  }
  const Value pattern = binary.Right()->AsConstantValue().GetValue();
  const bool col_ci =
      ColumnIsCaseInsensitiveInSchema(binary.Left(), input_schema);
  if (pattern.IsNull() || pattern.type != ValueType::kVarChar) {
    return expression;
  }
  if (col_ci) {
    if (pattern.Collation() == static_cast<uint8_t>(Collation::kBinary)) {
      return expression;
    }
  } else if (pattern.IsCaseInsensitive()) {
    // A case-insensitive pattern (COLLATE('abc%', 'und:ci') folded to a
    // CI-tagged constant) makes LIKE compare folded text; the byte range below
    // would drop 'ABCxyz'. Leave such predicates as LIKE.
    return expression;
  }
  const std::string_view text = pattern.value.varchar_value;
  if (text.size() < 2 || text.back() != '%' ||
      text.find_first_of("%_\\", 0) != text.size() - 1) {
    return expression;
  }
  // The storage-side range comparison has no collation contract; matching
  // LikePrefixBounds, only pure-ASCII prefixes can be safely upper-bounded.
  // Also leave a CI-tagged left operand on the LIKE path.
  for (char c : text.substr(0, text.size() - 1)) {
    if (static_cast<unsigned char>(c) >= 0x80) {
      return expression;
    }
  }
  if (binary.Left()->Type() == TypeTag::kConstantValue &&
      binary.Left()->AsConstantValue().GetValue().IsCaseInsensitive()) {
    return expression;
  }
  // The rewrite evaluates the left operand twice (>= lower AND < upper). A
  // volatile, throwing or subquery-bearing operand must stay as a single LIKE
  // evaluation: duplicating it changes results and error behavior.
  if (!SafeToReduceEvaluationCount(binary.Left())) {
    return expression;
  }

  std::string lower =
      col_ci ? FoldCaseForCollation(text.substr(0, text.size() - 1))
             : std::string(text.substr(0, text.size() - 1));
  std::string upper = lower;
  size_t position = upper.size();
  while (position > 0 &&
         static_cast<unsigned char>(upper[position - 1]) == 0xffU) {
    --position;
  }
  if (position == 0) {
    return expression;
  }
  upper.resize(position);
  ++upper.back();
  return BinaryExpressionExp(
      BinaryExpressionExp(binary.Left(), BinaryOperation::kGreaterThanEquals,
                          ConstantValueExp(Value(std::move(lower)))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(binary.Left(), BinaryOperation::kLessThan,
                          ConstantValueExp(Value(std::move(upper)))));
}

struct NullTest {
  Expression child;
  bool is_null;
};

std::optional<NullTest> ExtractNullTest(const Expression& expression) {
  if (!expression || expression->Type() != TypeTag::kUnaryExp) {
    return std::nullopt;
  }
  const auto& unary = expression->AsUnaryExpression();
  if (unary.Op() != UnaryOperation::kIsNull &&
      unary.Op() != UnaryOperation::kIsNotNull) {
    return std::nullopt;
  }
  return NullTest{.child = unary.Child(),
                  .is_null = unary.Op() == UnaryOperation::kIsNull};
}

struct InTest {
  const InExpression* expression;
  bool negated;
};

std::optional<InTest> ExtractInTest(const Expression& expression) {
  if (!expression) {
    return std::nullopt;
  }
  if (expression->Type() == TypeTag::kInExp) {
    return InTest{.expression = &expression->AsInExpression(),
                  .negated = false};
  }
  if (expression->Type() == TypeTag::kUnaryExp &&
      expression->AsUnaryExpression().Op() == UnaryOperation::kNot &&
      expression->AsUnaryExpression().Child() &&
      expression->AsUnaryExpression().Child()->Type() == TypeTag::kInExp) {
    return InTest{
        .expression =
            &expression->AsUnaryExpression().Child()->AsInExpression(),
        .negated = true};
  }
  return std::nullopt;
}

bool SameConstantSet(const InExpression& left, const InExpression& right) {
  if (left.list_.size() != right.list_.size()) {
    return false;
  }
  return std::ranges::all_of(left.list_, [&](const Expression& candidate) {
    return std::ranges::any_of(right.list_, [&](const Expression& other) {
      return candidate->Type() == TypeTag::kConstantValue &&
             other->Type() == TypeTag::kConstantValue &&
             candidate->AsConstantValue().GetValue() ==
                 other->AsConstantValue().GetValue();
    });
  });
}

struct EqualityClass {
  std::vector<Expression> members;
  std::optional<Value> constant;
  // The constant node that produced `constant`. A ParameterSlot must stay on
  // its column: copying GetValue() into a fresh ConstantValue drops the slot,
  // and a later walk then numbers equal literals in plan-tree order.
  Expression constant_expr;
};

size_t FindEqualityClass(std::vector<EqualityClass>* classes,
                         const Expression& member) {
  for (size_t i = 0; i < classes->size(); ++i) {
    if (std::ranges::any_of((*classes)[i].members,
                            [&](const Expression& candidate) {
                              return SameExpression(candidate, member);
                            })) {
      return i;
    }
  }
  classes->push_back(EqualityClass{
      .members = {member}, .constant = std::nullopt, .constant_expr = {}});
  return classes->size() - 1;
}

bool ConstantsDiffer(const Value& left, const Value& right) {
  const std::optional<bool> equal =
      EvaluateConstantPredicate(BinaryOperation::kEquals, left, right);
  return equal.has_value() && !*equal;
}

std::optional<TypeTag> TryResolveExpressionTypeTag(const Expression& expr,
                                                   const Schema& schema) {
  if (!expr || schema.ColumnCount() == 0) {
    return std::nullopt;
  }
  try {
    const TypeTag tag = expr->ResultType(schema).GetType();
    if (tag == TypeTag::kInvalid) {
      return std::nullopt;
    }
    return tag;
  } catch (const std::exception& e) {
    // Distinguish "types differ" from "type resolution failed" in the log;
    // callers still see nullopt so the conservative comparison path is kept.
    LOG(WARN) << "TryResolveExpressionTypeTag: ResultType failed: " << e.what();
    return std::nullopt;
  }
}

bool ExpressionsHaveDifferentTypesInSchema(const Expression& left,
                                           const Expression& right,
                                           const Schema& schema) {
  const std::optional<TypeTag> lt = TryResolveExpressionTypeTag(left, schema);
  const std::optional<TypeTag> rt = TryResolveExpressionTypeTag(right, schema);
  return lt.has_value() && rt.has_value() && *lt != *rt;
}

bool ConstantMatchesExpressionDomain(const Expression& key,
                                     const Value& constant,
                                     const Schema& schema) {
  const std::optional<TypeTag> kt = TryResolveExpressionTypeTag(key, schema);
  if (!kt.has_value()) {
    return true;
  }
  switch (*kt) {
    case TypeTag::kBigInt:
      return constant.type == ValueType::kInt64 && !constant.IsUnsigned();
    case TypeTag::kDouble:
      return constant.type == ValueType::kDouble;
    case TypeTag::kNumeric:
      return constant.type == ValueType::kNumeric;
    case TypeTag::kVarChar:
      return constant.type == ValueType::kVarChar;
    case TypeTag::kDate:
      return constant.type == ValueType::kDate;
    default:
      return true;
  }
}

bool ExpressionContainsCollation(  // NOLINT(misc-no-recursion)
    const Expression& expression) {
  if (!expression) {
    return false;
  }
  if (expression->Type() == TypeTag::kFunctionCallExp &&
      expression->AsFunctionCallExpression().FuncName() == "collate") {
    return true;
  }
  if (expression->Type() == TypeTag::kConstantValue) {
    const Value& val = expression->AsConstantValue().GetValue();
    if (val.type == ValueType::kVarChar && !val.IsInterval() &&
        CollationOf(val) != Collation::kNone) {
      return true;
    }
  }
  return std::ranges::any_of(ExpressionChildren(expression),
                             ExpressionContainsCollation);
}

// Returns the effective comparison collation for `expr` when it can be
// determined statically, or std::nullopt when `expr` is a string expression
// whose runtime collation cannot be proved statically.
std::optional<Collation> EffectiveExpressionCollation(const Expression& expr,
                                                      const Schema& schema) {
  if (!expr) {
    return std::nullopt;
  }
  const std::optional<TypeTag> type_tag =
      TryResolveExpressionTypeTag(expr, schema);
  if (type_tag.has_value() && *type_tag != TypeTag::kVarChar) {
    return Collation::kNone;
  }
  if (expr->Type() == TypeTag::kConstantValue) {
    const Value& val = expr->AsConstantValue().GetValue();
    if (val.type != ValueType::kVarChar || val.IsInterval()) {
      return Collation::kNone;
    }
    return CollationOf(val);
  }
  const Collation explicit_col = CollationOfExpression(expr);
  if (explicit_col != Collation::kNone) {
    return explicit_col;
  }
  if (expr->Type() == TypeTag::kColumnValue) {
    if (schema.ColumnCount() == 0) {
      return Collation::kNone;
    }
    const int off = schema.Offset(expr->AsColumnValue().GetColumnName());
    if (off < 0) {
      return std::nullopt;
    }
    return CollationOf(
        schema.GetColumn(static_cast<size_t>(off)).GetCollation());
  }
  if (schema.ColumnCount() > 0) {
    for (const ColumnName& col : expr->TouchedColumns()) {
      const int off = schema.Offset(col);
      if (off < 0 ||
          CollationOf(
              schema.GetColumn(static_cast<size_t>(off)).GetCollation()) !=
              Collation::kNone) {
        return std::nullopt;
      }
    }
  }
  if (ExpressionContainsCollation(expr)) {
    return std::nullopt;
  }
  return Collation::kNone;
}

bool ExpressionsHaveCompatibleEqualityCollation(const Expression& left,
                                                const Expression& right,
                                                const Schema& schema) {
  const std::optional<Collation> left_col =
      EffectiveExpressionCollation(left, schema);
  const std::optional<Collation> right_col =
      EffectiveExpressionCollation(right, schema);
  if (!left_col.has_value() || !right_col.has_value()) {
    return false;
  }
  return (*left_col == Collation::kCaseInsensitive) ==
         (*right_col == Collation::kCaseInsensitive);
}

// Lean proof: lean/TinylambOpt/ScalarOverflowAndCoreAlgebra.lean
//   (same_domain_infer_join_constants_and_inequalities_sound,
//    cpp_cross_type_int64_double_nontransitive_bug)
bool PropagateEqualityConstants(std::vector<Expression>* conjuncts,
                                const Schema& input_schema) {
  std::vector<EqualityClass> classes;
  for (const Expression& conjunct : *conjuncts) {
    if (!conjunct || conjunct->Type() != TypeTag::kBinaryExp) {
      continue;
    }
    const auto& binary = conjunct->AsBinaryExpression();
    if (binary.Op() != BinaryOperation::kEquals ||
        binary.Left()->Type() == TypeTag::kConstantValue ||
        binary.Right()->Type() == TypeTag::kConstantValue ||
        !SafeDeterministicExpression(binary.Left()) ||
        !SafeDeterministicExpression(binary.Right()) ||
        !ExpressionCannotThrowForPlanner(binary.Left()) ||
        !ExpressionCannotThrowForPlanner(binary.Right()) ||
        ExpressionsHaveDifferentTypesInSchema(binary.Left(), binary.Right(),
                                              input_schema) ||
        !ExpressionsHaveCompatibleEqualityCollation(
            binary.Left(), binary.Right(), input_schema)) {
      continue;
    }
    size_t left = FindEqualityClass(&classes, binary.Left());
    size_t right = FindEqualityClass(&classes, binary.Right());
    if (left == right) {
      continue;
    }
    classes[left].members.insert(classes[left].members.end(),
                                 classes[right].members.begin(),
                                 classes[right].members.end());
    classes.erase(classes.begin() + static_cast<std::ptrdiff_t>(right));
  }

  // Every `expr = constant` conjunct (either orientation, non-NULL constant)
  // is absorbed into its class and re-emitted below.  Only absorbed
  // conjuncts may be dropped: the mirrored form `5 = b` used to be dropped
  // without its constant ever being checked against the class constant, so
  // `5 = b AND b = 6` silently became `b = 6`.
  std::vector<char> absorbed(conjuncts->size(), 0);
  for (size_t i = 0; i < conjuncts->size(); ++i) {
    const Expression& conjunct = (*conjuncts)[i];
    std::optional<SimpleComparison> comparison =
        ExtractSimpleComparison(conjunct);
    Expression constant_node;
    if (comparison) {
      constant_node = conjunct->AsBinaryExpression().Right();
    } else if (conjunct && conjunct->Type() == TypeTag::kBinaryExp &&
               conjunct->AsBinaryExpression().Op() ==
                   BinaryOperation::kEquals) {
      const auto& binary = conjunct->AsBinaryExpression();
      if (binary.Left()->Type() == TypeTag::kConstantValue &&
          binary.Right()->Type() != TypeTag::kConstantValue &&
          !binary.Left()->AsConstantValue().GetValue().IsNull()) {
        comparison = SimpleComparison{
            .key = binary.Right(),
            .operation = BinaryOperation::kEquals,
            .constant = binary.Left()->AsConstantValue().GetValue()};
        constant_node = binary.Left();
      }
    }
    if (!comparison || comparison->operation != BinaryOperation::kEquals ||
        !ConstantMatchesExpressionDomain(comparison->key, comparison->constant,
                                         input_schema)) {
      continue;
    }
    const std::optional<Collation> key_col =
        EffectiveExpressionCollation(comparison->key, input_schema);
    if (!key_col.has_value()) {
      continue;
    }
    const Collation const_col =
        (comparison->constant.type == ValueType::kVarChar &&
         !comparison->constant.IsInterval())
            ? CollationOf(comparison->constant)
            : Collation::kNone;
    const bool key_is_ci = *key_col == Collation::kCaseInsensitive;
    const bool const_is_ci = const_col == Collation::kCaseInsensitive;
    if (!key_is_ci && const_is_ci) {
      // A non-CI key compared against an explicitly CI constant evaluates as
      // CI, whereas other equalities on the key's non-CI class compare as
      // binary. Do not absorb or propagate it across the class.
      continue;
    }
    const std::optional<Value> norm_constant = NormalizeConstantForKeyCollation(
        comparison->key, comparison->constant, input_schema);
    if (!norm_constant) {
      continue;
    }
    const size_t group = FindEqualityClass(&classes, comparison->key);
    EqualityClass& equality_class = classes[group];
    if (ContainsParameterSlot(constant_node) &&
        (equality_class.members.size() > 1 ||
         equality_class.constant.has_value())) {
      continue;
    }
    if (equality_class.constant && equality_class.constant_expr &&
        ContainsParameterSlot(equality_class.constant_expr)) {
      continue;
    }
    if (equality_class.constant &&
        ConstantsDiffer(*equality_class.constant, *norm_constant)) {
      return false;
    }
    equality_class.constant = *norm_constant;
    // Keep the constant node so a one-column equality does not lose its
    // ParameterSlot.
    equality_class.constant_expr = constant_node;
    absorbed[i] = 1;
  }

  std::vector<Expression> rewritten;
  rewritten.reserve(conjuncts->size() + classes.size());
  for (size_t i = 0; i < conjuncts->size(); ++i) {
    const Expression& conjunct = (*conjuncts)[i];
    bool replaced = static_cast<bool>(absorbed[i]);
    if (!replaced && conjunct && conjunct->Type() == TypeTag::kBinaryExp &&
        conjunct->AsBinaryExpression().Op() == BinaryOperation::kEquals) {
      // A column-column equality inside a constant class is implied by the
      // per-member constant equalities re-emitted below.
      const auto& binary = conjunct->AsBinaryExpression();
      if (binary.Left()->Type() != TypeTag::kConstantValue &&
          binary.Right()->Type() != TypeTag::kConstantValue &&
          !ExpressionsHaveDifferentTypesInSchema(binary.Left(), binary.Right(),
                                                 input_schema) &&
          ExpressionsHaveCompatibleEqualityCollation(
              binary.Left(), binary.Right(), input_schema)) {
        const size_t left_group = FindEqualityClass(&classes, binary.Left());
        const size_t right_group = FindEqualityClass(&classes, binary.Right());
        replaced = (left_group == right_group) &&
                   classes[left_group].constant.has_value();
      }
    }
    if (!replaced) {
      rewritten.push_back(conjunct);
    }
  }
  for (const EqualityClass& equality : classes) {
    if (!equality.constant) {
      continue;
    }
    const Value& constant = *equality.constant;
    for (const Expression& member : equality.members) {
      // Reuse the original node for EVERY member: when it carries a
      // ParameterSlot, replacing it with ConstantValueExp(constant) freezes
      // the first execution's bound value into a compiled plan. The class can
      // gain members after the constant was absorbed (a = ? AND a = b), which
      // is why the node must not be limited to the one-member case. A single
      // parameter really does feed all members of the equivalence class.
      const Expression rhs = equality.constant_expr
                                 ? equality.constant_expr
                                 : Expression(ConstantValueExp(constant));
      rewritten.push_back(
          BinaryExpressionExp(member, BinaryOperation::kEquals, rhs));
    }
  }
  *conjuncts = std::move(rewritten);
  return true;
}

std::optional<SimpleComparison> ExtractSimpleComparison(
    const Expression& expression) {
  if (!expression || expression->Type() != TypeTag::kBinaryExp) {
    return std::nullopt;
  }
  const auto& binary = expression->AsBinaryExpression();
  switch (binary.Op()) {
    case BinaryOperation::kEquals:
    case BinaryOperation::kNotEquals:
    case BinaryOperation::kLessThan:
    case BinaryOperation::kLessThanEquals:
    case BinaryOperation::kGreaterThan:
    case BinaryOperation::kGreaterThanEquals:
      break;
    default:
      return std::nullopt;
  }
  if (!binary.Left() || !binary.Right()) {
    return std::nullopt;
  }
  if (binary.Left()->Type() == TypeTag::kConstantValue ||
      binary.Right()->Type() != TypeTag::kConstantValue ||
      !SafeDeterministicExpression(binary.Left()) ||
      !ExpressionCannotThrowForPlanner(binary.Left())) {
    return std::nullopt;
  }
  const Value constant = binary.Right()->AsConstantValue().GetValue();
  if (constant.IsNull()) {
    return std::nullopt;
  }
  return SimpleComparison{
      .key = binary.Left(), .operation = binary.Op(), .constant = constant};
}

std::optional<bool> EvaluateConstantPredicate(BinaryOperation operation,
                                              const Value& left,
                                              const Value& right) {
  StatusOr<Value> result = TryEvaluateBinary(operation, left, right);
  if (!result.HasValue() || result.Value().IsNull()) {
    return std::nullopt;
  }
  return result.Value().Truthy();
}

bool ComparisonPairIsContradictory(const SimpleComparison& left,
                                   const SimpleComparison& right) {
  if (!SameExpression(left.key, right.key)) {
    return false;
  }

  const auto contradicts_equality = [](const SimpleComparison& equality,
                                       const SimpleComparison& constraint) {
    const std::optional<bool> accepted = EvaluateConstantPredicate(
        constraint.operation, equality.constant, constraint.constant);
    return accepted.has_value() && !*accepted;
  };
  if (left.operation == BinaryOperation::kEquals) {
    return contradicts_equality(left, right);
  }
  if (right.operation == BinaryOperation::kEquals) {
    return contradicts_equality(right, left);
  }

  const auto is_lower = [](BinaryOperation operation) {
    return operation == BinaryOperation::kGreaterThan ||
           operation == BinaryOperation::kGreaterThanEquals;
  };
  const auto is_upper = [](BinaryOperation operation) {
    return operation == BinaryOperation::kLessThan ||
           operation == BinaryOperation::kLessThanEquals;
  };
  const SimpleComparison* lower = &left;
  const SimpleComparison* upper = &right;
  if (is_upper(left.operation) && is_lower(right.operation)) {
    lower = &right;
    upper = &left;
  } else if (!is_lower(left.operation) || !is_upper(right.operation)) {
    return false;
  }

  const std::optional<bool> reversed = EvaluateConstantPredicate(
      BinaryOperation::kGreaterThan, lower->constant, upper->constant);
  if (reversed.value_or(false)) {
    return true;
  }
  const std::optional<bool> equal = EvaluateConstantPredicate(
      BinaryOperation::kEquals, lower->constant, upper->constant);
  return equal.value_or(false) &&
         (lower->operation == BinaryOperation::kGreaterThan ||
          upper->operation == BinaryOperation::kLessThan);
}

void RemoveSubsumedBounds(std::vector<Expression>* conjuncts,
                          const Schema& input_schema) {
  std::vector<std::optional<SimpleComparison>> comparisons;
  comparisons.reserve(conjuncts->size());
  for (const Expression& conjunct : *conjuncts) {
    if (ContainsParameterSlot(conjunct)) {
      comparisons.emplace_back(std::nullopt);
      continue;
    }
    std::optional<SimpleComparison> cmp = ExtractSimpleComparison(conjunct);
    if (cmp && !ConstantMatchesExpressionDomain(cmp->key, cmp->constant,
                                                input_schema)) {
      cmp.reset();
    }
    if (cmp) {
      if (auto norm = NormalizeConstantForKeyCollation(cmp->key, cmp->constant,
                                                       input_schema)) {
        cmp->constant = std::move(*norm);
      } else {
        cmp.reset();
      }
    }
    comparisons.push_back(std::move(cmp));
  }
  std::vector<bool> keep(conjuncts->size(), true);
  // A bound that is a SQL parameter cannot be deleted: the next execution
  // may use a different literal, and the equality that subsumed it at fill
  // time will not.
  const auto drop = [&](size_t index) {
    if (!ContainsParameterSlot((*conjuncts)[index])) {
      keep[index] = false;
    }
  };
  const auto is_lower = [](BinaryOperation operation) {
    return operation == BinaryOperation::kGreaterThan ||
           operation == BinaryOperation::kGreaterThanEquals;
  };
  const auto is_upper = [](BinaryOperation operation) {
    return operation == BinaryOperation::kLessThan ||
           operation == BinaryOperation::kLessThanEquals;
  };
  for (size_t i = 0; i < comparisons.size(); ++i) {
    if (!comparisons[i]) {
      continue;
    }
    for (size_t j = i + 1; j < comparisons.size(); ++j) {
      if (!comparisons[j] ||
          !SameExpression(comparisons[i]->key, comparisons[j]->key)) {
        continue;
      }
      const SimpleComparison& left = *comparisons[i];
      const SimpleComparison& right = *comparisons[j];
      if (left.constant.IsCaseInsensitive() !=
          right.constant.IsCaseInsensitive()) {
        continue;
      }
      if (left.operation == BinaryOperation::kEquals ||
          right.operation == BinaryOperation::kEquals) {
        const size_t equality =
            left.operation == BinaryOperation::kEquals ? i : j;
        const size_t other = equality == i ? j : i;
        if (comparisons[other]->operation == BinaryOperation::kEquals) {
          drop(j);
        } else {
          drop(other);
        }
        continue;
      }
      const bool both_lower =
          is_lower(left.operation) && is_lower(right.operation);
      const bool both_upper =
          is_upper(left.operation) && is_upper(right.operation);
      if (!both_lower && !both_upper) {
        continue;
      }

      const std::optional<bool> left_greater = EvaluateConstantPredicate(
          BinaryOperation::kGreaterThan, left.constant, right.constant);
      const std::optional<bool> right_greater = EvaluateConstantPredicate(
          BinaryOperation::kGreaterThan, right.constant, left.constant);
      if (!left_greater || !right_greater) {
        continue;
      }
      if (*left_greater) {
        drop(both_lower ? j : i);
      } else if (*right_greater) {
        drop(both_lower ? i : j);
      } else {
        // Equal endpoints: strict bounds subsume inclusive bounds.
        const bool left_strict =
            left.operation == BinaryOperation::kGreaterThan ||
            left.operation == BinaryOperation::kLessThan;
        const bool right_strict =
            right.operation == BinaryOperation::kGreaterThan ||
            right.operation == BinaryOperation::kLessThan;
        if (left_strict != right_strict) {
          drop(left_strict ? j : i);
        } else {
          drop(j);
        }
      }
    }
  }

  std::vector<Expression> reduced;
  reduced.reserve(conjuncts->size());
  for (size_t i = 0; i < conjuncts->size(); ++i) {
    if (keep[i]) {
      reduced.push_back((*conjuncts)[i]);
    }
  }
  *conjuncts = std::move(reduced);
}

// WHERE rejects both FALSE and UNKNOWN. This permits stronger simplification
// than a general scalar-expression context while preserving SQL three-valued
// semantics in projections and CASE expressions.
Expression SimplifyFilterPredicate(const Expression& predicate,
                                   const Schema& input_schema) {
  const std::vector<Expression> parts = SplitConjuncts(predicate);
  std::vector<Expression> conjuncts;
  conjuncts.reserve(parts.size());
  for (const Expression& conjunct : parts) {
    std::vector<Expression> rewritten =
        SplitConjuncts(RewritePrefixLike(conjunct, input_schema));
    conjuncts.insert(conjuncts.end(), rewritten.begin(), rewritten.end());
  }
  for (Expression& conjunct : conjuncts) {
    if (!conjunct || conjunct->Type() != TypeTag::kBinaryExp) {
      continue;
    }
    const auto& binary = conjunct->AsBinaryExpression();
    if (!SameExpression(binary.Left(), binary.Right()) ||
        !CanSimplifySelfComparison(binary.Left(), input_schema)) {
      continue;
    }
    switch (binary.Op()) {
      case BinaryOperation::kEquals:
      case BinaryOperation::kLessThanEquals:
      case BinaryOperation::kGreaterThanEquals:
        conjunct =
            UnaryExpressionExp(binary.Left(), UnaryOperation::kIsNotNull);
        break;
      case BinaryOperation::kNotEquals:
      case BinaryOperation::kLessThan:
      case BinaryOperation::kGreaterThan:
        return ConstantValueExp(Value(false));
      default:
        break;
    }
  }

  const auto boolean_assertion =
      [](const Expression& expression) -> std::optional<bool> {
    if (!expression || expression->Type() != TypeTag::kUnaryExp) {
      return std::nullopt;
    }
    const auto& unary = expression->AsUnaryExpression();
    if (unary.Op() == UnaryOperation::kIsTrue) {
      return true;
    }
    if (unary.Op() == UnaryOperation::kIsFalse) {
      return false;
    }
    return std::nullopt;
  };
  for (size_t i = 0; i < conjuncts.size(); ++i) {
    const std::optional<bool> left_true = boolean_assertion(conjuncts[i]);
    if (!left_true.has_value()) {
      continue;
    }
    for (size_t j = i + 1; j < conjuncts.size(); ++j) {
      const std::optional<bool> right_true = boolean_assertion(conjuncts[j]);
      if (right_true.has_value() && *left_true != *right_true &&
          SameExpression(conjuncts[i]->AsUnaryExpression().Child(),
                         conjuncts[j]->AsUnaryExpression().Child())) {
        return ConstantValueExp(Value(false));
      }
    }
  }

  for (size_t i = 0; i < conjuncts.size(); ++i) {
    const std::optional<NullTest> left_null = ExtractNullTest(conjuncts[i]);
    const std::optional<InTest> left_in = ExtractInTest(conjuncts[i]);
    for (size_t j = i + 1; j < conjuncts.size(); ++j) {
      if (left_null) {
        const std::optional<NullTest> right_null =
            ExtractNullTest(conjuncts[j]);
        if (right_null && left_null->is_null != right_null->is_null &&
            SameExpression(left_null->child, right_null->child)) {
          return ConstantValueExp(Value(false));
        }
      }
      if (left_in) {
        const std::optional<InTest> right_in = ExtractInTest(conjuncts[j]);
        if (right_in && left_in->negated != right_in->negated &&
            SameExpression(left_in->expression->child_,
                           right_in->expression->child_) &&
            SameConstantSet(*left_in->expression, *right_in->expression)) {
          return ConstantValueExp(Value(false));
        }
      }
    }
  }

  if (!PropagateEqualityConstants(&conjuncts, input_schema)) {
    return ConstantValueExp(Value(false));
  }

  std::vector<SimpleComparison> comparisons;
  comparisons.reserve(conjuncts.size());
  for (const Expression& conjunct : conjuncts) {
    if (ContainsParameterSlot(conjunct)) {
      continue;
    }
    if (std::optional<SimpleComparison> comparison =
            ExtractSimpleComparison(conjunct)) {
      if (ConstantMatchesExpressionDomain(comparison->key, comparison->constant,
                                          input_schema)) {
        if (auto norm = NormalizeConstantForKeyCollation(
                comparison->key, comparison->constant, input_schema)) {
          comparison->constant = std::move(*norm);
          comparisons.push_back(std::move(*comparison));
        }
      }
    }
  }
  for (size_t i = 0; i < comparisons.size(); ++i) {
    for (size_t j = i + 1; j < comparisons.size(); ++j) {
      if (ComparisonPairIsContradictory(comparisons[i], comparisons[j])) {
        return ConstantValueExp(Value(false));
      }
    }
  }
  RemoveSubsumedBounds(&conjuncts, input_schema);

  // A disjunction whose every branch is provably false is itself false. Each
  // branch is simplified recursively (empty range, IS TRUE vs IS FALSE, ...),
  // so `WHERE (x > 100 AND x < 10) OR (enabled IS TRUE AND enabled IS FALSE)`
  // collapses to the constant FALSE and the scan is eliminated.
  for (const Expression& conjunct : conjuncts) {
    if (!conjunct || conjunct->Type() != TypeTag::kBinaryExp ||
        conjunct->AsBinaryExpression().Op() != BinaryOperation::kOr) {
      continue;
    }
    std::vector<Expression> branches;
    // OR chains are usually short; reserve a small run to avoid the first
    // handful of geometric reallocations (long chains still grow normally).
    branches.reserve(8);
    std::vector<const Expression*> stack{&conjunct};
    while (!stack.empty()) {
      const Expression& node = *stack.back();
      stack.pop_back();
      if (node->Type() == TypeTag::kBinaryExp &&
          node->AsBinaryExpression().Op() == BinaryOperation::kOr) {
        stack.push_back(&node->AsBinaryExpression().Right());
        stack.push_back(&node->AsBinaryExpression().Left());
        continue;
      }
      branches.push_back(node);
    }
    bool all_false = !branches.empty();
    for (const Expression& branch : branches) {
      const Expression folded = SimplifyFilterPredicate(branch, input_schema);
      if (!folded || folded->Type() != TypeTag::kConstantValue ||
          folded->AsConstantValue().GetValue().Truthy() ||
          folded->AsConstantValue().GetValue().IsNull()) {
        all_false = false;
        break;
      }
    }
    if (all_false) {
      return ConstantValueExp(Value(false));
    }
  }

  return CombineConjuncts(conjuncts);
}

// Relations a conjunct touches. Qualified names are relation identities
// (alias when given, else table name); unqualified names map to every FROM
// relation whose physical schema owns such a column (ambiguous names
// therefore stay above the join that combines their tables, preserving the
// executor's first-match resolution semantics). Opaque CTE aliases
// (M4 materialized cells and recursive leaves) resolve like relations for
// classification, but callers must never push their conjuncts into scan
// filters: neither implementation reads group filters, so only the residual
// above evaluates them. Returns false when the
// conjunct references something outside the FROM clause; such conjuncts stay
// in the root Selection fallback.
bool ConjunctRelations(
    const Expression& conjunct,
    const std::unordered_map<std::string, std::shared_ptr<Table>>& tables,
    const std::unordered_set<std::string>& materialized,
    std::unordered_set<std::string>* relations) {
  for (const ColumnName& column : conjunct->TouchedColumns()) {
    if (!column.schema.empty()) {
      if (tables.contains(column.schema) ||
          materialized.contains(column.schema)) {
        relations->insert(column.schema);
        continue;
      }
      return false;
    }
    size_t matches = 0;
    for (const auto& [relation, table] : tables) {
      if (table->GetSchema().Offset(column) >= 0) {
        relations->insert(relation);
        ++matches;
      }
    }
    if (matches == 0) {
      return false;
    }
  }
  return true;
}

bool ConjunctRelations(
    const Expression& conjunct,
    const std::unordered_map<std::string, std::shared_ptr<Table>>& tables,
    std::unordered_set<std::string>* relations) {
  const std::unordered_set<std::string> empty;
  return ConjunctRelations(conjunct, tables, empty, relations);
}

// True when the expression tree carries a subquery node at any depth. The
// M6 outer slice keeps every such shape on the relational interpreter, whose
// scope chain evaluates correlated and SELECT-list subqueries; the vectorized
// projection path has no subquery evaluation context.
bool ContainsQueryExpression(const Expression& expression) {
  if (!expression) {
    return false;
  }
  std::vector<Expression> stack{expression};
  while (!stack.empty()) {
    Expression current = std::move(stack.back());
    stack.pop_back();
    if (!current) {
      continue;
    }
    if (current->Type() == TypeTag::kQueryExp) {
      return true;
    }
    for (const Expression& child : ExpressionChildren(current)) {
      if (child) {
        stack.push_back(child);
      }
    }
  }
  return false;
}

// True when the expression tree carries a window-function call at any depth
// (never descending into subquery boundaries, whose windows belong to
// another scope).
bool ContainsWindowExpression(const Expression& expression) {
  if (!expression) {
    return false;
  }
  std::vector<Expression> stack{expression};
  while (!stack.empty()) {
    Expression current = std::move(stack.back());
    stack.pop_back();
    if (!current) {
      continue;
    }
    if (current->Type() == TypeTag::kWindowFunctionExp) {
      return true;
    }
    if (current->Type() == TypeTag::kQueryExp) {
      continue;
    }
    for (const Expression& child : ExpressionChildren(current)) {
      if (child) {
        stack.push_back(child);
      }
    }
  }
  return false;
}

// Left-deep LEFT spine: edges are consecutive LEFT joins covering a suffix
// of FROM. An inner/cross prefix may sit in front (A JOIN B LEFT JOIN C).
// A single two-table LEFT/RIGHT/FULL edge is the original M6 slice and is
// not reported here.
bool LeftDeepLeftJoinSpine(const QueryData& query) {
  if (query.outer_joins_.empty() || query.from_.size() < 2) {
    return false;
  }
  if (query.outer_joins_.size() == 1 && query.from_.size() == 2) {
    return false;
  }
  size_t expect = query.outer_joins_.front().right_index;
  if (expect == 0 || expect >= query.from_.size()) {
    return false;
  }
  for (const QueryData::OuterJoinEdge& edge : query.outer_joins_) {
    if (edge.join_kind != 0 || edge.right_index != expect ||
        !edge.on_condition) {
      return false;
    }
    ++expect;
  }
  return expect == query.from_.size();
}

// M6 minimal slice gate: one LEFT/RIGHT/FULL edge over exactly two base
// relations, or a left-deep LEFT chain (optional inner prefix). No
// aggregation, subqueries, or row-identity requirement. Anything else
// returns false so the caller falls back to the relational executor.
bool SupportsOuterJoinSlice(const QueryData& query, bool has_aggregate,
                            const Expression& predicate,
                            const std::vector<Expression>& outer_ons,
                            const std::vector<NamedExpression>& select) {
  const bool single = query.outer_joins_.size() == 1 && query.from_.size() == 2;
  const bool chain = LeftDeepLeftJoinSpine(query);
  if (!single && !chain) {
    return false;
  }
  if (single) {
    const QueryData::OuterJoinEdge& edge = query.outer_joins_.front();
    // M6+1: single LEFT, RIGHT or FULL edge (2 tables, explicit ON).
    if (edge.join_kind > 2 || edge.right_index != 1) {
      return false;
    }
  }
  if (outer_ons.size() != query.outer_joins_.size() ||
      !std::ranges::all_of(outer_ons, [](const Expression& on) {
        return static_cast<bool>(on);
      })) {
    return false;
  }
  if (has_aggregate || query.require_row_position_) {
    return false;
  }
  if (ContainsQueryExpression(predicate)) {
    return false;
  }
  if (ContainsWindowExpression(predicate)) {
    return false;
  }
  for (const Expression& on : outer_ons) {
    if (ContainsQueryExpression(on) || ContainsWindowExpression(on)) {
      return false;
    }
  }
  for (const NamedExpression& item : select) {
    if (ContainsQueryExpression(item.expression)) {
      return false;
    }
  }
  return std::ranges::all_of(
      query.order_expressions_,
      [](const Expression& order) { return !ContainsQueryExpression(order); });
}

// ---------------------------------------------------------------------------
// Subquery decorrelation (TPC-H subquery decorrelation): the canonical
// correlated shapes `x IN (SELECT c ...)`, `EXISTS (SELECT ... WHERE outer =
// inner)` and their negations become semi/anti hash joins. The tuned relational
// path keeps every other subquery shape via subquery_runtime; only conjuncts
// that reach this optimizer AND match a pattern exactly are rewritten.
// ---------------------------------------------------------------------------

constexpr size_t kMaxDecorrelationDepth = 8;
thread_local size_t tls_decorrelation_depth = 0;

enum class ColumnSide : uint8_t { kOuter, kInner };

struct ScopeMaps {
  // Column resolution mirrors QueryData::Rewrite: qualified names must name a
  // FROM relation; unqualified names map first-match with an ambiguity set.
  std::unordered_set<std::string> relations;
  std::unordered_map<std::string, std::string> by_name;
  std::unordered_set<std::string> ambiguous;
  // relation identity -> physical table name (for catalog lookups).
  std::unordered_map<std::string, std::string> physical_of;

  [[nodiscard]] std::optional<ColumnName> Resolve(
      const ColumnName& column) const {
    if (!column.schema.empty()) {
      if (!relations.contains(column.schema)) {
        return std::nullopt;
      }
      return column;
    }
    if (ambiguous.contains(column.name)) {
      return std::nullopt;
    }
    const auto found = by_name.find(column.name);
    if (found == by_name.end()) {
      return std::nullopt;
    }
    return ColumnName(found->second, column.name);
  }
};

ScopeMaps BuildScopeMaps(
    const std::vector<std::pair<std::string, const Schema*>>& relations) {
  ScopeMaps maps;
  for (const auto& [relation, schema] : relations) {
    maps.relations.insert(relation);
    maps.physical_of.emplace(relation, schema->Name());
    for (size_t i = 0; i < schema->ColumnCount(); ++i) {
      const std::string& name = schema->GetColumn(i).Name().name;
      if (!maps.by_name.contains(name)) {
        maps.by_name.emplace(name, relation);
      } else {
        maps.ambiguous.insert(name);
      }
    }
  }
  return maps;
}

// Resolves one column against the inner scope first (subquery shadowing),
// falling back to the outer scope. Unresolvable names reject the rewrite.
std::optional<std::pair<ColumnSide, ColumnName>> ResolveScoped(
    const ColumnName& column, const ScopeMaps& inner, const ScopeMaps& outer) {
  if (column.name == "*") {
    return std::nullopt;
  }
  if (!column.schema.empty()) {
    if (inner.relations.contains(column.schema)) {
      return std::make_pair(ColumnSide::kInner, column);
    }
    if (outer.relations.contains(column.schema)) {
      return std::make_pair(ColumnSide::kOuter, column);
    }
    return std::nullopt;
  }
  if (const auto resolved = inner.Resolve(column)) {
    return std::make_pair(ColumnSide::kInner, *resolved);
  }
  if (const auto resolved = outer.Resolve(column)) {
    return std::make_pair(ColumnSide::kOuter, *resolved);
  }
  return std::nullopt;
}

// Rewrites every column reference into its scope-resolved qualified form.
std::optional<Expression> QualifyExpression(  // NOLINT(misc-no-recursion)
    const Expression& expression, const ScopeMaps& inner,
    const ScopeMaps& outer) {
  if (!expression) {
    return expression;
  }
  if (expression->Type() == TypeTag::kColumnValue) {
    const auto resolved = ResolveScoped(
        expression->AsColumnValue().GetColumnName(), inner, outer);
    if (!resolved) {
      return std::nullopt;
    }
    return ColumnValueExp(resolved->second);
  }
  const std::vector<Expression> children = ExpressionChildren(expression);
  std::vector<Expression> qualified;
  qualified.reserve(children.size());
  for (const Expression& child : children) {
    auto rewritten = QualifyExpression(child, inner, outer);
    if (!rewritten) {
      return std::nullopt;
    }
    qualified.push_back(std::move(*rewritten));
  }
  return WithExpressionChildren(expression, std::move(qualified));
}

bool ContainsAggregateExp(
    const Expression& expression) {  // NOLINT(misc-no-recursion)
  if (!expression) {
    return false;
  }
  if (expression->Type() == TypeTag::kAggregateExp) {
    return true;
  }
  return std::ranges::any_of(
      ExpressionChildren(expression),
      [](const Expression& child) { return ContainsAggregateExp(child); });
}

struct DecorrelationSpec {
  JoinKind kind{};
  // The vectors form one composite semi/anti-join key.  Keeping all
  // correlated equalities is important: dropping the second equality turns
  // a correlated EXISTS into a wider, semantically incorrect match set.
  std::vector<Expression> outer_keys;
  std::vector<Expression> inner_keys;
  std::vector<std::string> from;
  std::unordered_map<std::string, std::string> aliases;
  std::vector<Expression> inner_conjuncts;
};

bool SameExpressionList(const std::vector<Expression>& left,
                        const std::vector<Expression>& right) {
  if (left.size() != right.size()) {
    return false;
  }
  for (size_t i = 0; i < left.size(); ++i) {
    if (!SameExpression(left[i], right[i])) {
      return false;
    }
  }
  return true;
}

bool SameDecorrelationSpec(const DecorrelationSpec& left,
                           const DecorrelationSpec& right) {
  return left.kind == right.kind && left.from == right.from &&
         left.aliases == right.aliases &&
         SameExpressionList(left.outer_keys, right.outer_keys) &&
         SameExpressionList(left.inner_keys, right.inner_keys) &&
         SameExpressionList(left.inner_conjuncts, right.inner_conjuncts);
}

using TablesMap = std::unordered_map<std::string, std::shared_ptr<Table>>;

// True when the underlying table column cannot hold NULL. When this is false,
// NOT IN uses the null-aware anti implementation instead of the regular anti
// join.
bool ColumnIsNonNull(const ScopeMaps& scope, const ColumnName& column,
                     TransactionContext& ctx) {
  const auto found_relation = scope.physical_of.find(column.schema);
  if (found_relation == scope.physical_of.end()) {
    return false;
  }
  const StatusOr<std::shared_ptr<Table>> table =
      ctx.GetTable(found_relation->second);
  if (!table.HasValue()) {
    return false;
  }
  const int offset =
      table.Value()->GetSchema().Offset(ColumnName("", column.name));
  if (offset < 0) {
    return false;
  }
  return table.Value()
      ->GetSchema()
      .GetColumn(static_cast<size_t>(offset))
      .IsNotNull();
}

enum class ConjunctClass : uint8_t { kInnerOnly, kCrossEquality, kReject };

// Sorts one subquery conjunct: an equality whose operands live on opposite
// sides is the correlation key candidate; anything referencing only the inner
// scope rides along as build-side filter; everything else rejects.
ConjunctClass ClassifySubqueryConjunct(const Expression& conjunct,
                                       const ScopeMaps& inner,
                                       const ScopeMaps& outer,
                                       Expression* outer_key,
                                       Expression* inner_key) {
  ColumnSide left_side{ColumnSide::kInner};
  ColumnSide right_side{ColumnSide::kInner};
  Expression left_exp;
  Expression right_exp;
  const auto resolve_operand = [&](const Expression& operand, ColumnSide* side,
                                   Expression* qualified) {
    if (!operand || operand->Type() != TypeTag::kColumnValue) {
      return false;
    }
    if (operand->TouchedColumns().size() != 1) {
      return false;
    }
    const auto resolved =
        ResolveScoped(operand->AsColumnValue().GetColumnName(), inner, outer);
    if (!resolved) {
      return false;
    }
    *side = resolved->first;
    *qualified = ColumnValueExp(resolved->second);
    return true;
  };
  if (conjunct->Type() == TypeTag::kBinaryExp &&
      conjunct->AsBinaryExpression().Op() == BinaryOperation::kEquals) {
    const auto& binary = conjunct->AsBinaryExpression();
    if (resolve_operand(binary.Left(), &left_side, &left_exp) &&
        resolve_operand(binary.Right(), &right_side, &right_exp)) {
      if (left_side == right_side) {
        // Equality within one scope is an ordinary predicate of that scope.
        return left_side == ColumnSide::kInner ? ConjunctClass::kInnerOnly
                                               : ConjunctClass::kReject;
      }
      if (left_side == ColumnSide::kOuter) {
        *outer_key = std::move(left_exp);
        *inner_key = std::move(right_exp);
      } else {
        *outer_key = std::move(right_exp);
        *inner_key = std::move(left_exp);
      }
      return ConjunctClass::kCrossEquality;
    }
  }
  // Non-equality conjuncts survive only when purely inner-local.
  for (const ColumnName& column : conjunct->TouchedColumns()) {
    const auto resolved = ResolveScoped(column, inner, outer);
    if (!resolved || resolved->first != ColumnSide::kInner) {
      return ConjunctClass::kReject;
    }
  }
  return ConjunctClass::kInnerOnly;
}

// Attempts to turn one WHERE conjunct into a semi/anti join spec. Anything
// that does not match a canonical pattern exactly stays untouched so the
// existing evaluation paths keep handling it.
// Lean proof: lean/TinylambOpt/WindowTopNDecorrelate.lean
//   (decorrelate_exists_in_not_in_sound, not_in_regular_antijoin_null_bug)
std::optional<DecorrelationSpec> TryDecorrelate(const Expression& conjunct,
                                                const ScopeMaps& outer_scope,
                                                TransactionContext& ctx) {
  Expression current = conjunct;
  bool negated = false;
  while (current && current->Type() == TypeTag::kUnaryExp &&
         current->AsUnaryExpression().Op() == UnaryOperation::kNot) {
    negated = !negated;
    current = current->AsUnaryExpression().Child();
  }
  if (!current || current->Type() != TypeTag::kQueryExp) {
    return std::nullopt;
  }
  const QueryExpression& query_expression = current->AsQueryExpression();
  const bool exists_form = query_expression.Exists();
  negated = negated != query_expression.Negated();

  const SelectStatement& sub = *query_expression.Query();
  // Shapes the planner cannot preserve semantically stay on their existing
  // paths: aggregation/LIMIT/DISTINCT change the membership set; CTEs and
  // FROM-subqueries need their own runtime.
  if (!sub.WithQueries().empty() || !sub.GroupBy().empty() || sub.Having() ||
      sub.HasLimit() || sub.Offset() != 0 || sub.Distinct() ||
      sub.Sources().empty()) {
    return std::nullopt;
  }

  DecorrelationSpec spec;
  spec.kind = negated ? AntiJoinKind() : SemiJoinKind();

  // IN-form projects exactly one plain column; EXISTS ignores the list but
  // still rejects aggregates (EXISTS(SELECT COUNT(*)) is constant true).
  Expression test_column;
  if (!exists_form) {
    if (sub.SelectList().size() != 1) {
      return std::nullopt;
    }
    test_column = sub.SelectList().front().expression;
    if (!test_column || test_column->Type() != TypeTag::kColumnValue) {
      return std::nullopt;
    }
  }
  for (const NamedExpression& item : sub.SelectList()) {
    if (ContainsAggregateExp(item.expression)) {
      return std::nullopt;
    }
  }
  if (exists_form && query_expression.Test()) {
    return std::nullopt;
  }

  std::vector<std::pair<std::string, const Schema*>> schemas;
  std::vector<Expression> join_conditions;
  join_conditions.reserve(sub.Sources().size());
  for (const SelectSource& source : sub.Sources()) {
    // A TABLESAMPLE spec has no place in DecorrelationSpec, and the
    // re-optimized inner_query would scan the full table instead of the
    // sample; keep such subqueries on the scope-aware relational evaluator.
    if (source.query != nullptr || source.sample.has_value() ||
        source.join_type == JoinType::kLeft ||
        source.join_type == JoinType::kRight ||
        source.join_type == JoinType::kFull) {
      return std::nullopt;
    }
    const std::string relation =
        source.alias.empty() ? source.table : source.alias;
    spec.from.push_back(relation);
    if (!source.alias.empty() && source.alias != source.table) {
      spec.aliases.emplace(source.alias, source.table);
    }
    if (source.join_condition) {
      join_conditions.push_back(source.join_condition);
    }
  }
  for (const std::string& relation : spec.from) {
    const auto aliased = spec.aliases.find(relation);
    const std::string& physical =
        aliased == spec.aliases.end() ? relation : aliased->second;
    const StatusOr<std::shared_ptr<Table>> table = ctx.GetTable(physical);
    if (!table.HasValue()) {
      return std::nullopt;
    }
    schemas.emplace_back(relation, &table.Value()->GetSchema());
  }
  const ScopeMaps inner_scope = BuildScopeMaps(schemas);

  bool have_key = false;
  for (const Expression& extra : join_conditions) {
    Expression outer_key;
    Expression inner_key;
    switch (ClassifySubqueryConjunct(extra, inner_scope, outer_scope,
                                     &outer_key, &inner_key)) {
      case ConjunctClass::kInnerOnly: {
        auto qualified = QualifyExpression(extra, inner_scope, outer_scope);
        if (!qualified) {
          return std::nullopt;
        }
        spec.inner_conjuncts.push_back(std::move(*qualified));
        break;
      }
      case ConjunctClass::kCrossEquality:
        // NOT IN with extra correlated predicates has tuple-valued UNKNOWN
        // semantics which the null-aware anti join does not model.  Keep that
        // shape on the canonical evaluator; positive IN and EXISTS can use a
        // composite semi/anti key safely.
        if (!exists_form && negated) {
          return std::nullopt;
        }
        spec.outer_keys.push_back(std::move(outer_key));
        spec.inner_keys.push_back(std::move(inner_key));
        have_key = true;
        break;
      case ConjunctClass::kReject:
        return std::nullopt;
    }
  }
  for (const Expression& predicate : SplitConjuncts(sub.WhereClause())) {
    Expression outer_key;
    Expression inner_key;
    switch (ClassifySubqueryConjunct(predicate, inner_scope, outer_scope,
                                     &outer_key, &inner_key)) {
      case ConjunctClass::kInnerOnly: {
        auto qualified = QualifyExpression(predicate, inner_scope, outer_scope);
        if (!qualified) {
          return std::nullopt;
        }
        spec.inner_conjuncts.push_back(std::move(*qualified));
        break;
      }
      case ConjunctClass::kCrossEquality:
        if (!exists_form && negated) {
          return std::nullopt;
        }
        spec.outer_keys.push_back(std::move(outer_key));
        spec.inner_keys.push_back(std::move(inner_key));
        have_key = true;
        break;
      case ConjunctClass::kReject:
        return std::nullopt;
    }
  }

  if (exists_form) {
    // Uncorrelated EXISTS has no join keys; leave it to the runtime path.
    if (!have_key) {
      return std::nullopt;
    }
  } else {
    // The IN probe belongs to the outer scope, the projected column to the
    // subquery.  A semi/anti join models membership (equality) only:
    // `x op ANY/ALL (sub)` with op != = or mode = ALL has different
    // semantics (`> ANY` is not membership, `= ALL` over >1 row is not a
    // single match) and must stay on the row-level quantified evaluator.
    if (!query_expression.Test() ||
        query_expression.Test()->Type() != TypeTag::kColumnValue ||
        query_expression.Test()->TouchedColumns().size() != 1) {
      return std::nullopt;
    }
    // The semi/anti join models membership (equality) only. `= ANY` is IN
    // and may decorrelate; `<> ALL` is three-valued-equal to NOT IN over
    // the SAME candidate set, but only while the inner stays uncorrelated
    // per outer row — a correlated `<> ALL (WHERE s.k = t.j)` restricts the
    // candidate set per row (empty for most rows -> UNKNOWN->TRUE under
    // ALL), which the keyed anti join cannot express. Keep every other
    // quantifier on the row-level evaluator (or the DML prepare-time fold).
    if ((query_expression.Mode() != QuantifierMode::kIn &&
         query_expression.Mode() != QuantifierMode::kAny) ||
        (query_expression.Mode() == QuantifierMode::kAny &&
         query_expression.Op() != BinaryOperation::kEquals)) {
      return std::nullopt;
    }
    const auto probe =
        ResolveScoped(query_expression.Test()->AsColumnValue().GetColumnName(),
                      inner_scope, outer_scope);
    if (!probe || probe->first != ColumnSide::kOuter) {
      return std::nullopt;
    }
    spec.outer_keys.insert(spec.outer_keys.begin(),
                           ColumnValueExp(probe->second));
    // A quantified subquery must project exactly one column expression; an
    // empty select list (or a scalar such as SELECT 1) cannot provide the
    // inner semi-join key and must stay on the row-level evaluator.
    if (sub.SelectList().size() != 1 || !sub.SelectList().front().expression ||
        sub.SelectList().front().expression->Type() != TypeTag::kColumnValue) {
      return std::nullopt;
    }
    const auto member = ResolveScoped(
        sub.SelectList().front().expression->AsColumnValue().GetColumnName(),
        inner_scope, outer_scope);
    if (!member || member->first != ColumnSide::kInner) {
      return std::nullopt;
    }
    spec.inner_keys.insert(spec.inner_keys.begin(),
                           ColumnValueExp(member->second));
    // NOT IN uses the cheaper regular anti join when both keys are known
    // non-null. Otherwise retain SQL's three-valued behavior in the
    // null-aware anti executor; NOT EXISTS has no such hazard.
    if (spec.kind == AntiJoinKind()) {
      // Composite correlated NOT IN is rejected above.  This branch is the
      // ordinary one-key NOT IN case.
      const ColumnName& outer_column =
          spec.outer_keys.front()->AsColumnValue().GetColumnName();
      if (!ColumnIsNonNull(outer_scope, outer_column, ctx) ||
          !ColumnIsNonNull(
              inner_scope,
              spec.inner_keys.front()->AsColumnValue().GetColumnName(), ctx)) {
        spec.kind = NullAwareAntiJoinKind();
      }
    }
  }
  return spec;
}

}  // namespace

StatusOr<Plan> Optimizer::Optimize(const QueryData& query,
                                   TransactionContext& ctx) {
  return Optimize(query, ctx, OptimizerOptions::Default());
}

bool Optimizer::SupportsGrouping(const std::vector<Expression>& keys,
                                 const std::vector<NamedExpression>& outputs) {
  if (keys.empty() || outputs.empty() ||
      !std::ranges::all_of(keys, [](const Expression& key) {
        return key && key->Type() == TypeTag::kColumnValue;
      })) {
    return false;
  }
  return std::ranges::all_of(outputs, [](const NamedExpression& output) {
    if (!output.expression) {
      return false;
    }
    if (output.expression->Type() == TypeTag::kColumnValue) {
      return true;
    }
    if (output.expression->Type() != TypeTag::kAggregateExp) {
      return false;
    }
    const auto& aggregate = output.expression->AsAggregateExpression();
    if (aggregate.Distinct() || aggregate.NeedsGroupContext() ||
        aggregate.WhereFilter() || !aggregate.InnerGroupBy().empty()) {
      return false;
    }
    switch (aggregate.GetType()) {
      case AggregationType::kCount:
      case AggregationType::kSum:
      case AggregationType::kMin:
      case AggregationType::kMax:
      case AggregationType::kAvg:
        return true;
      default:
        return false;
    }
  });
}

StatusOr<Plan> Optimizer::OptimizeGrouping(
    const QueryData& core, const Plan& input,
    const std::vector<Expression>& keys,
    const std::vector<NamedExpression>& outputs, TransactionContext& ctx,
    const OptimizerOptions& options) {
  if (!SupportsGrouping(keys, outputs) ||
      ContainsQueryExpression(core.where_)) {
    return Status::kNotImplemented;
  }
  std::vector<Expression> resolved_keys;
  resolved_keys.reserve(keys.size());
  std::unordered_map<int, std::string> key_names;
  std::unordered_set<std::string> names;
  for (const auto& key : keys) {
    if (!key || key->Type() != TypeTag::kColumnValue) {
      return Status::kNotImplemented;
    }
    const int offset =
        input->GetSchema().Offset(key->AsColumnValue().GetColumnName());
    if (offset < 0) {
      return Status::kNotImplemented;
    }
    if (key_names.contains(offset)) {
      continue;
    }
    const auto& column =
        input->GetSchema().GetColumn(static_cast<size_t>(offset));
    if (!names.insert(column.Name().name).second) {
      return Status::kNotImplemented;
    }
    key_names.emplace(offset, column.Name().name);
    resolved_keys.push_back(ColumnValueExp(column.Name()));
  }
  std::vector<NamedExpression> aggregates, projection;
  for (const auto& output : outputs) {
    if (!output.expression) {
      return Status::kNotImplemented;
    }
    if (output.expression->Type() == TypeTag::kColumnValue) {
      const int offset = input->GetSchema().Offset(
          output.expression->AsColumnValue().GetColumnName());
      if (!key_names.contains(offset)) {
        return Status::kNotImplemented;
      }
      projection.emplace_back(output.name,
                              ColumnValueExp(key_names.at(offset)));
    } else if (output.expression->Type() == TypeTag::kAggregateExp) {
      const auto& aggregate = output.expression->AsAggregateExpression();
      for (const auto& column : output.expression->TouchedColumns()) {
        if (aggregate.GetType() == AggregationType::kCount &&
            column.name == "*") {
          continue;
        }
        if (input->GetSchema().Offset(column) < 0) {
          return Status::kNotImplemented;
        }
      }
      std::string name =
          "$group_aggregate_" + std::to_string(aggregates.size());
      while (names.contains(name)) {
        name += "_";
      }
      names.insert(name);
      aggregates.emplace_back(name, output.expression);
      projection.emplace_back(output.name, ColumnValueExp(name));
    } else {
      return Status::kNotImplemented;
    }
  }
  // With no aggregate, keep all keys through DISTINCT, then project the
  // requested subset: dropping a grouping key before deduplication is unsound.
  if (aggregates.empty()) {
    std::vector<NamedExpression> key_outputs;
    key_outputs.reserve(resolved_keys.size());
    for (const auto& key : resolved_keys) {
      key_outputs.emplace_back(key->AsColumnValue().GetColumnName().name, key);
    }
    Plan distinct = std::make_shared<DistinctPlan>(
        std::make_shared<ProjectionPlan>(input, key_outputs));
    return Plan(std::make_shared<ProjectionPlan>(distinct, projection));
  }
  QueryData grouped = core;
  grouped.select_ = std::move(aggregates);
  grouped.grouping_keys_ = std::move(resolved_keys);
  ASSIGN_OR_RETURN(Plan, aggregate, Optimize(grouped, ctx, options));
  Plan result = std::make_shared<ProjectionPlan>(aggregate, projection);
  result->SetExplainInfo(aggregate->ExplainInfo());
  return result;
}

StatusOr<Plan> Optimizer::OptimizeRelational(
    std::shared_ptr<const SelectStatement> statement, Schema output_schema,
    TransactionContext& ctx) {
  (void)ctx;
  if (!statement) {
    return Status::kNotImplemented;
  }
  Plan plan = std::make_shared<RelationalPlan>(std::move(statement),
                                               std::move(output_schema));
  PlanExplainInfo info = plan->ExplainInfo();
  info.rule_name = "relational_ir";
  info.physical_operator = "Relational";
  info.required_properties = "none";
  info.provided_properties = "none";
  info.applied_rules = "relational_ir";
  plan->SetExplainInfo(std::move(info));
  return plan;
}

namespace {

// Plan-time profiling helper (TINYLAMB_PLAN_PROFILE; presence enables,
// including =0; see docs/environment_variables.md).
double PlanProfileMillisSince(std::chrono::steady_clock::time_point begin) {
  return std::chrono::duration<double, std::milli>(
             std::chrono::steady_clock::now() - begin)
      .count();
}

const ExpressionRuleSet& DefaultValueContextRules() {
  static const ExpressionRuleSet rules = [] {
    ExpressionRuleSet built = ExpressionRuleSet::Default();
    built.Remove("inner_join_not_null_inference");
    return built;
  }();
  return rules;
}

bool MatchesDefaultExpressionRules(const ExpressionRuleSet& rules) {
  const auto& default_rules = ExpressionRuleSet::Default().Rules();
  const auto& actual_rules = rules.Rules();
  if (actual_rules.size() != default_rules.size()) {
    return false;
  }
  for (size_t i = 0; i < actual_rules.size(); ++i) {
    if (actual_rules[i].Name() != default_rules[i].Name()) {
      return false;
    }
  }
  return true;
}

}  // namespace

StatusOr<Plan> Optimizer::Optimize(const QueryData& input_query,
                                   TransactionContext& ctx,
                                   const OptimizerOptions& options) {
  cascades::RuleContext rule_context;
  rule_context.transaction = &ctx;
  rule_context.query = &input_query;
  rule_context.operator_memory_budget_bytes =
      options.operator_memory_budget_bytes > 0
          ? options.operator_memory_budget_bytes
          : cascades::DefaultPlannerOperatorMemoryBudgetBytes();
  // Catalog objects are keyed by relation identity (alias when given, else
  // table name); scans rename their output schemas to this identity so
  // self-joins of one physical table stay distinguishable end-to-end.
  // Lifted CTEs (M4 cells and opaque recursive leaves) have no catalog
  // objects: cells scan shared rows and recursive leaves run the worktable
  // driver, both wired below, so they skip this population.
  std::set<std::string> relation_identities;
  for (const std::string& relation : input_query.from_) {
    if (!relation_identities.insert(relation).second) {
      return StatusError(StatusCode::kAmbiguousQuery,
                         "duplicate relation identity: " + relation);
    }
    if (input_query.lifted_ctes_.cells.contains(relation) ||
        input_query.lifted_ctes_.recursive.contains(relation)) {
      continue;
    }
    const auto aliased = input_query.aliases_.find(relation);
    const std::string& physical =
        aliased == input_query.aliases_.end() ? relation : aliased->second;
    ASSIGN_OR_RETURN(std::shared_ptr<Table>, table, ctx.GetTable(physical));
    ASSIGN_OR_RETURN(std::shared_ptr<TableStatistics>, table_statistics,
                     ctx.GetStats(physical));
    rule_context.tables.emplace(relation, std::move(table));
    rule_context.statistics.emplace(relation, std::move(table_statistics));
  }

  Schema input_schema = BuildInputSchema(input_query, rule_context.tables);
  // Lifted CTE schemas resolve references to non-catalog relations: cells
  // carry inferred types, opaque recursive leaves are Null-typed (typed
  // rewrites treat them conservatively). Without these entries the typed
  // rewrites below would throw on unknown columns.
  for (const std::string& relation : input_query.from_) {
    const auto cell = input_query.lifted_ctes_.cells.find(relation);
    if (cell != input_query.lifted_ctes_.cells.end() &&
        cell->second != nullptr) {
      Schema cell_schema = cell->second->schema;
      const auto sample = input_query.samples_.find(relation);
      if (sample != input_query.samples_.end() && sample->second.with_weight) {
        std::vector<Column> columns;
        columns.reserve(static_cast<size_t>(cell_schema.ColumnCount()) + 1U);
        for (size_t i = 0; i < cell_schema.ColumnCount(); ++i) {
          columns.push_back(cell_schema.GetColumn(i));
        }
        // The weight belongs to the sampled relation (`relation` is the key in
        // query.samples_ and the qualifier ExpandSelect/BuildInputSchema use),
        // not to whichever underlying relation happens to qualify the first
        // cell column -- a lifted CTE can mix several relations' columns.
        columns.emplace_back(ColumnName(relation, sample->second.weight_alias),
                             ValueType::kDouble);
        cell_schema = Schema("", std::move(columns));
      }
      input_schema = input_schema + cell_schema;
      continue;
    }
    const auto rec = input_query.lifted_ctes_.recursive.find(relation);
    if (rec != input_query.lifted_ctes_.recursive.end()) {
      Schema recursive_schema = rec->second.output_schema;
      const auto sample = input_query.samples_.find(relation);
      if (sample != input_query.samples_.end() && sample->second.with_weight) {
        std::vector<Column> columns;
        columns.reserve(static_cast<size_t>(recursive_schema.ColumnCount()) +
                        1U);
        for (size_t i = 0; i < recursive_schema.ColumnCount(); ++i) {
          columns.push_back(recursive_schema.GetColumn(i));
        }
        // Same as the lifted-CTE case: the weight is qualified by the sampled
        // relation so it resolves against the input schema built for it.
        columns.emplace_back(ColumnName(relation, sample->second.weight_alias),
                             ValueType::kDouble);
        recursive_schema = Schema("", std::move(columns));
      }
      input_schema = input_schema + recursive_schema;
    }
  }

  // Value contexts (select items, ORDER BY keys) must not gain inferred
  // predicates: `x IS NOT NULL AND ...` changes a NULL projection/sort key
  // into FALSE. The inference rule is only sound in a filter context, so
  // it is stripped for these rewrites (WHERE keeps the full rule set).
  // Reuse a static pre-built rule set for the default rules (OPT-17).
  std::optional<ExpressionRuleSet> custom_value_rules;
  const ExpressionRuleSet* value_rules_ptr = nullptr;
  if (MatchesDefaultExpressionRules(options.expression_rules)) {
    value_rules_ptr = &DefaultValueContextRules();
  } else if (!options.expression_rules.Contains(
                 "inner_join_not_null_inference")) {
    value_rules_ptr = &options.expression_rules;
  } else {
    custom_value_rules = options.expression_rules;
    custom_value_rules->Remove("inner_join_not_null_inference");
    value_rules_ptr = &*custom_value_rules;
  }
  ExpressionRewriter value_rewriter(*value_rules_ptr);
  value_rewriter.set_schema(&input_schema);
  // Normalize ORDER BY (scalar rewrite + constant-key stripping) in-place in
  // one pass instead of recursing back through Optimize() (OPT-17).
  std::optional<QueryData> normalized_order_query;
  for (size_t i = 0; i < input_query.order_expressions_.size(); ++i) {
    if (!input_query.order_expressions_[i] ||
        ContainsWindowExpression(input_query.order_expressions_[i])) {
      continue;
    }
    ASSIGN_OR_RETURN(
        Expression, rewritten,
        (value_rewriter.TryRewrite(input_query.order_expressions_[i])));
    if (!rewritten) {
      return StatusError(StatusCode::kRuntimeError,
                         "ORDER BY rewrite returned an empty expression");
    }
    if (rewritten->ToString() !=
        input_query.order_expressions_[i]->ToString()) {
      if (!normalized_order_query) {
        normalized_order_query = input_query;
      }
      normalized_order_query->order_expressions_[i] = std::move(rewritten);
    }
  }
  const auto& order_source =
      normalized_order_query ? *normalized_order_query : input_query;
  if (std::ranges::any_of(
          order_source.order_expressions_, [](const Expression& key) {
            return key && key->Type() == TypeTag::kConstantValue;
          })) {
    QueryData stripped = order_source;
    stripped.order_expressions_.clear();
    stripped.order_ascending_.clear();
    stripped.order_nulls_first_.clear();
    for (size_t i = 0; i < order_source.order_expressions_.size(); ++i) {
      const Expression& key = order_source.order_expressions_[i];
      if (key && key->Type() == TypeTag::kConstantValue) {
        continue;
      }
      stripped.order_expressions_.push_back(key);
      if (i < order_source.order_ascending_.size()) {
        stripped.order_ascending_.push_back(order_source.order_ascending_[i]);
      }
      if (i < order_source.order_nulls_first_.size()) {
        stripped.order_nulls_first_.push_back(
            order_source.order_nulls_first_[i]);
      }
    }
    normalized_order_query = std::move(stripped);
  }
  const QueryData& query =
      normalized_order_query ? *normalized_order_query : input_query;
  rule_context.query = &query;
  ASSIGN_OR_RETURN(std::vector<NamedExpression>, expanded_select,
                   (ExpandSelect(query, ctx)));
  for (NamedExpression& selected : expanded_select) {
    // Window calls bypass scalar rewriting: the rewriter rebuilds nodes
    // positionally and has no window case (its WithExpressionChildren would
    // abort), while extraction below needs pristine call text for
    // cross-clause dedup. Unrewritten calls evaluate identically in both
    // engines (the relational path never folds them either).
    if (selected.expression && !ContainsWindowExpression(selected.expression)) {
      ASSIGN_OR_RETURN(Expression, rewritten,
                       (value_rewriter.TryRewrite(selected.expression)));
      selected.expression = std::move(rewritten);
    }
  }

  // Window extraction (M-window): hoist window calls out of the SELECT
  // list, ORDER BY, and QUALIFY into shared `$winN` references; the kWindow
  // nodes are built after the join core below. Pure syntax (no catalog):
  // validation waits for rule_context. A nullopt means nested window calls
  // (invalid SQL); the whole query keeps the existing relational path via
  // kNotImplemented. SELECT, ORDER BY, and QUALIFY share one namespace, so
  // identical calls reuse outputs across clauses.
  std::vector<ExtractedWindow> window_specs;
  // Upper bound on the sources that can contribute window calls; each call
  // adds at most one extracted spec, so this avoids repeated reallocation.
  window_specs.reserve(expanded_select.size() +
                       query.order_expressions_.size() +
                       (query.qualify_ ? 1U : 0U));
  std::unordered_map<std::string, size_t> window_dedup;
  size_t window_counter = 0;
  Expression window_qualify;
  std::vector<Expression> effective_order = query.order_expressions_;
  {
    std::vector<NamedExpression> rewritten_select;
    rewritten_select.reserve(expanded_select.size());
    bool extraction_failed = false;
    const auto extract_into =
        [&](const Expression& source,
            std::optional<Expression>* rewritten_out) -> bool {
      if (!source) {
        if (rewritten_out != nullptr) {
          *rewritten_out = source;
        }
        return true;
      }
      std::optional<std::pair<Expression, std::vector<ExtractedWindow>>>
          extracted =
              ExtractWindowCalls(source, &window_counter, &window_dedup);
      if (!extracted.has_value()) {
        return false;
      }
      if (rewritten_out != nullptr) {
        *rewritten_out = std::move(extracted->first);
      }
      window_specs.insert(window_specs.end(),
                          std::make_move_iterator(extracted->second.begin()),
                          std::make_move_iterator(extracted->second.end()));
      return true;
    };
    for (NamedExpression& selected : expanded_select) {
      if (!selected.expression) {
        rewritten_select.push_back(selected);
        continue;
      }
      std::optional<Expression> rewritten;
      if (!extract_into(selected.expression, &rewritten)) {
        extraction_failed = true;
        break;
      }
      rewritten_select.emplace_back(selected.name, std::move(*rewritten));
    }
    for (Expression& order : effective_order) {
      if (!order) {
        continue;
      }
      std::optional<Expression> rewritten;
      if (!extract_into(order, &rewritten)) {
        extraction_failed = true;
        break;
      }
      order = std::move(*rewritten);
    }
    if (!extraction_failed && query.qualify_) {
      std::optional<Expression> rewritten;
      if (!extract_into(query.qualify_, &rewritten)) {
        extraction_failed = true;
      } else {
        window_qualify = std::move(*rewritten);
      }
    }
    if (extraction_failed) {
      return Status::kNotImplemented;
    }
    expanded_select = std::move(rewritten_select);
  }
  const bool has_window = !window_specs.empty();

  // Provable unused inner-join elimination: drop a dimension table whose
  // unique-keyed equality join provably neither filters nor multiplies the
  // kept rows (verified against the current snapshot for small tables).
  // Inner-only: outer joins carry padding semantics the proof does not model
  // (dedicated outer-elimination rules live in the memo instead).
  // Window extraction above moved every call into `window_specs` and left
  // `$winN` references. The elimination proofs below re-run Optimize on a
  // QueryData whose select list already carries those references, so the
  // recursive extraction would see no calls and build no kWindow node; the
  // surviving `$winN` columns would then be unresolvable. Skip elimination
  // while windows are live (a window call's partition/order keys can also
  // name a side the proof would drop).
  if (query.samples_.empty() && !has_window && query.from_.size() > 1 &&
      query.outer_joins_.empty()) {
    bool used_snapshot_proof = false;
    if (std::optional<QueryData> eliminated = TryEliminateUnusedJoins(
            query, expanded_select, ctx, options.allow_snapshot_proof_scans,
            &used_snapshot_proof)) {
      ASSIGN_OR_RETURN(Plan, plan, Optimize(*eliminated, ctx, options));
      if (plan != nullptr && used_snapshot_proof) {
        plan->MarkDependsOnSnapshotProof();
      }
      return plan;
    }
  }
  // M6: drop the null-supplying side of a LEFT join whose unique equi-key
  // proves at most one match per preserved row while nothing above names
  // it. An outer join never filters its preserved side, so no containment
  // proof is needed.
  if (query.samples_.empty() && !has_window && !query.outer_joins_.empty()) {
    if (std::optional<QueryData> eliminated =
            TryEliminateUnusedOuterJoin(query, expanded_select, ctx)) {
      return Optimize(*eliminated, ctx, options);
    }
  }

  // Detect aggregates nested inside expressions too (COUNT(*)+1, ABS(SUM(x))):
  // the top-level IsAggregate check alone would miss them and the aggregate
  // would surface as a runtime "cannot be evaluated directly" error instead
  // of the kNotImplemented the mixed-shape guard below is meant to give.
  const bool has_aggregate =
      std::ranges::any_of(expanded_select, [](const NamedExpression& item) {
        return ContainsAggregateExp(item.expression);
      });
  if (has_aggregate && !std::ranges::all_of(expanded_select, IsAggregate)) {
    return Status::kNotImplemented;
  }

  if (query.from_.empty()) {
    if (has_aggregate || expanded_select.empty() || has_window) {
      return Status::kNotImplemented;
    }
    Plan source = std::make_shared<DummyScanPlan>();
    Expression predicate =
        query.where_ ? Expression{} : ConstantValueExp(Value(true));
    if (query.where_) {
      // No schema is plumbed here: the projection schema is computed
      // downstream, and not_comparison falls back to its previous
      // (constant-literal-only) NaN guard without one.
      ASSIGN_OR_RETURN(Expression, rewritten,
                       (ExpressionRewriter(options.expression_rules)
                            .TryRewrite(query.where_)));
      predicate = std::move(rewritten);
    }
    if (predicate && predicate->Type() == TypeTag::kConstantValue) {
      const Value value = predicate->AsConstantValue().GetValue();
      if (value.IsNull() || !value.Truthy()) {
        source = std::make_shared<EmptyPlan>(std::move(source));
      }
    } else if (predicate) {
      return Status::kNotImplemented;
    }
    Plan plan =
        std::make_shared<ProjectionPlan>(std::move(source), expanded_select);
    if (query.distinct_) {
      plan = std::make_shared<DistinctPlan>(std::move(plan));
    }
    if (query.limit_count_ != 0 || query.limit_offset_ != 0) {
      plan = std::make_shared<LimitPlan>(std::move(plan), query.limit_count_,
                                         query.limit_offset_);
    }
    cascades::PlanAlternative trace{.plan = std::move(plan),
                                    .rule_name = "no_from_projection"};
    cascades::AttachPlanExplainInfo(trace, cascades::PhysicalProperties{},
                                    cascades::RuleContext{});
    return std::move(trace.plan);
  }

  const Expression source_predicate =
      query.where_ ? query.where_ : ConstantValueExp(Value(true));
  const ScopedActiveRewriteSchema active_schema_guard(&input_schema);
  // Window calls bypass scalar rewriting (same rationale as the SELECT-list
  // skip above); a window-bearing predicate keeps the relational path
  // downstream, where it fails loudly like today instead of tripping the
  // rewriter's positional rewrite.
  // The rule choice mirrors BytecodeCompiler::Compile: NOT() over an ordered
  // double comparison is NaN-unsound, so the predicate keeps the
  // comparison-free rule set instead of Default().
  Expression predicate;
  if (ContainsWindowExpression(source_predicate)) {
    predicate = source_predicate;
  } else {
    const ExpressionRuleSet& predicate_rules =
        ContainsNotOfOrderedDoubleComparison(source_predicate, input_schema)
            ? NotComparisonFreeRules()
            : options.expression_rules;
    ExpressionRewriter predicate_rewriter(predicate_rules);
    predicate_rewriter.set_schema(&input_schema);
    ASSIGN_OR_RETURN(Expression, rewritten,
                     (predicate_rewriter.TryRewrite(source_predicate)));
    predicate = std::move(rewritten);
  }
  for (NamedExpression& selected : expanded_select) {
    selected.expression =
        RewriteTypedArithmetic(selected.expression, input_schema);
  }
  if (ContainsWindowExpression(predicate)) {
    // Window-bearing predicates keep the relational path downstream; leave
    // the predicate pristine (see the SELECT-list skip above).
  } else {
    predicate = SimplifyFilterPredicate(
        RewriteTypedArithmetic(predicate, input_schema), input_schema);
  }

  // M6 outer slice: rewrite the ON condition through the same scalar pipeline
  // as WHERE, then gate the whole query. A rejection returns kNotImplemented
  // so every caller falls back to the relational executor.
  const bool is_outer = !query.outer_joins_.empty();
  const bool left_join_chain = LeftDeepLeftJoinSpine(query);
  std::vector<Expression> outer_ons;
  if (is_outer) {
    outer_ons.reserve(query.outer_joins_.size());
    for (const QueryData::OuterJoinEdge& edge : query.outer_joins_) {
      Expression rewritten_on;
      if (edge.on_condition) {
        if (ContainsWindowExpression(edge.on_condition)) {
          rewritten_on = edge.on_condition;
        } else {
          // Same NaN-unsoundness gate as the WHERE rewrite above: an ON
          // clause decides match/no-match, so NOT() over an ordered double
          // comparison must not flip to its (NaN-divergent) negation.
          const ExpressionRuleSet& on_rules =
              ContainsNotOfOrderedDoubleComparison(edge.on_condition,
                                                   input_schema)
                  ? NotComparisonFreeRules()
                  : options.expression_rules;
          ExpressionRewriter on_rewriter(on_rules);
          on_rewriter.set_schema(&input_schema);
          ASSIGN_OR_RETURN(Expression, rewritten,
                           (on_rewriter.TryRewrite(edge.on_condition)));
          rewritten_on = SimplifyFilterPredicate(
              RewriteTypedArithmetic(rewritten, input_schema), input_schema);
        }
      }
      outer_ons.push_back(std::move(rewritten_on));
    }
    if (!SupportsOuterJoinSlice(query, has_aggregate, predicate, outer_ons,
                                expanded_select)) {
      return Status::kNotImplemented;
    }
  }

  // M-window slice gates (catalog scope available from here on). SELECT,
  // ORDER BY, and QUALIFY were already extracted into one `$winN` namespace
  // above; this validates scope. A rejection returns kNotImplemented so
  // every caller falls back to the relational executor, which keeps the
  // window behavior callers already observe.
  if (has_window) {
    if (has_aggregate || query.require_row_position_) {
      return Status::kNotImplemented;
    }
    if (ContainsQueryExpression(predicate)) {
      // Decorrelated semi/anti wraps above a windowed core are a follow-up;
      // keep those shapes on the runtime that scopes subqueries today.
      return Status::kNotImplemented;
    }
    // Every call must resolve against the input relations (bare names were
    // attributed by Rewrite; anything outside stays relational).
    for (const ExtractedWindow& spec : window_specs) {
      std::unordered_set<std::string> relations;
      if (!ConjunctRelations(spec.call, rule_context.tables, &relations)) {
        return Status::kNotImplemented;
      }
    }
  }

  // Subquery decorrelation (TPC-H subquery decorrelation): canonical IN /
  // EXISTS / NOT EXISTS conjuncts become semi/anti hash joins wrapped around
  // the optimized core. Skipped when a LIMIT/OFFSET folds into the plan: the
  // semi join must sit below any truncation to preserve SQL evaluation
  // order, and the memo has no operator between the two.
  std::vector<DecorrelationSpec> decorrelations;
  std::vector<NamedExpression> projection_items = expanded_select;
  // NOT NULL COUNT(*) rewrite: COUNT over a NOT NULL (or primary-key)
  // column equals COUNT(*) -- the per-row null test can never reject a
  // row -- so the aggregate argument is dropped and the scan no longer
  // decodes a column it does not need (the touched-column merge below and
  // the scan_projections computed from it both see the rewritten list).
  // Runs before the scan-projection computation so the decoding win is
  // realized, and COUNT(DISTINCT col) keeps its argument: the dedup set is
  // part of the result definition, not a null filter.
  projection_items =
      RewriteNotNullCounts(projection_items, rule_context.tables);
  // True when a hidden `$semiN` correlation key was appended to
  // projection_items: DISTINCT must then run above the final trim (over the
  // caller-visible columns only), not over the hidden-key superset.
  bool hidden_semi_keys_added = false;
  // True when a hidden `$opt_orderN` carrier was appended to projection_items
  // for a direct Optimizer::Optimize call whose ORDER BY references a column
  // outside the SELECT list; trimmed positionally after the sort/topn.
  bool hidden_order_keys_added = false;
  if (!has_aggregate && !query.distinct_ && !effective_order.empty() &&
      effective_order.size() == query.order_ascending_.size()) {
    const auto is_covered_by_projection = [&](const Expression& order) -> bool {
      if (!order) {
        return true;
      }
      const auto touched_cols = order->TouchedColumns();
      if (touched_cols.empty()) {
        return true;
      }
      for (const NamedExpression& item : projection_items) {
        if (!item.name.empty() && item.expression &&
            item.expression->ToString() == order->ToString()) {
          return true;
        }
      }
      return std::ranges::all_of(touched_cols, [&](const ColumnName& col) {
        return std::ranges::any_of(
            projection_items, [&](const NamedExpression& item) {
              if (!item.name.empty()) {
                const ColumnName out_name(item.name);
                if (col.schema.empty() &&
                    IdentifierEquals(out_name.name, col.name)) {
                  return true;
                }
                if (out_name == col) {
                  return true;
                }
              }
              if (item.name.empty() && item.expression &&
                  item.expression->Type() == TypeTag::kColumnValue) {
                const ColumnName& src =
                    item.expression->AsColumnValue().GetColumnName();
                return IdentifierEquals(src.name, col.name) &&
                       (col.schema.empty() || src.schema.empty() ||
                        IdentifierEquals(src.schema, col.schema));
              }
              return false;
            });
      });
    };
    size_t hidden_order_index = 0;
    for (const Expression& order : effective_order) {
      if (!is_covered_by_projection(order)) {
        projection_items.emplace_back(
            "$opt_order" + std::to_string(hidden_order_index++), order);
        hidden_order_keys_added = true;
      }
    }
  }
  const Expression effective_predicate = [&] {
    std::vector<Expression> kept;
    // No decorrelation above an outer join in this slice: semi/anti wraps
    // would need the same scope proof as the join itself. Subquery conjuncts
    // were already rejected by SupportsOuterJoinSlice, so every conjunct is
    // kept and classified below.
    if (!is_outer && query.limit_count_ == 0 && query.limit_offset_ == 0 &&
        tls_decorrelation_depth < kMaxDecorrelationDepth &&
        predicate->Type() != TypeTag::kConstantValue) {
      std::vector<std::pair<std::string, const Schema*>> outer_schemas;
      outer_schemas.reserve(rule_context.tables.size());
      for (const auto& [relation, table] : rule_context.tables) {
        outer_schemas.emplace_back(relation, &table->GetSchema());
      }
      const ScopeMaps outer_scope = BuildScopeMaps(outer_schemas);
      const std::vector<Expression> split_predicate = SplitConjuncts(predicate);
      std::vector<std::pair<DecorrelationSpec, Expression>> candidates;
      candidates.reserve(split_predicate.size());
      for (const Expression& conjunct : split_predicate) {
        if (std::optional<DecorrelationSpec> spec =
                TryDecorrelate(conjunct, outer_scope, ctx)) {
          // Semi/anti-joins are idempotent: `E AND E` (the same
          // correlated conjunct twice — fuzz-found) must wrap ONE join.
          // Chaining a duplicate instead probes a key the first wrapper
          // already reshaped and silently drops every row.
          const auto duplicate =
              std::ranges::find_if(candidates, [&](const auto& entry) {
                return SameDecorrelationSpec(entry.first, *spec) ||
                       SameExpression(entry.second, conjunct);
              });
          if (duplicate == candidates.end()) {
            candidates.emplace_back(std::move(*spec), conjunct);
          }
        } else {
          kept.push_back(conjunct);
        }
      }
      // The semi/anti join wraps ABOVE the root projection, so every probe
      // key must survive into the projection output; hidden `$semiN` items
      // keep unselected keys visible and the engine trims them afterwards.
      for (auto& candidate : candidates) {
        bool covered = true;
        for (const Expression& outer_key : candidate.first.outer_keys) {
          const ColumnName& key = outer_key->AsColumnValue().GetColumnName();
          // Coverage is about the projection's OUTPUT schema, not just the
          // expression: ProductPlan resolves `key` by qualified name against
          // the left child's emitted columns.  A renamed passthrough
          // ("u" output for ColumnValue(t.u)) drops the qualifier, so the
          // key is only covered when the item emits it under the same name.
          const bool key_covered = std::ranges::any_of(
              projection_items, [&](const NamedExpression& item) {
                if (!item.expression ||
                    item.expression->Type() != TypeTag::kColumnValue ||
                    item.expression->AsColumnValue().GetColumnName() != key) {
                  return false;
                }
                return item.name.empty() || ColumnName(item.name) == key;
              });
          if (!key_covered && !has_aggregate) {
            // ProductPlan resolves its key against the left output schema.
            // Preserve the qualified source name here; an alias such as
            // `$semi0` would hide the key from the join contract.
            projection_items.emplace_back("", outer_key);
            hidden_semi_keys_added = true;
          }
          covered = covered && (key_covered || !has_aggregate);
        }
        if (covered) {
          decorrelations.push_back(std::move(candidate.first));
        } else {
          kept.push_back(candidate.second);  // keep the old route
        }
      }
    }
    if (!decorrelations.empty()) {
      return kept.empty() ? Expression(ConstantValueExp(Value(true)))
                          : CombineConjuncts(kept);
    }
    return Expression(predicate);
  }();

  std::unordered_set<ColumnName> touched =
      effective_predicate->TouchedColumns();
  for (const Expression& key : query.grouping_keys_) {
    touched.merge(key->TouchedColumns());
  }
  for (const NamedExpression& selected : projection_items) {
    if (!selected.expression) {
      continue;
    }
    touched.merge(selected.expression->TouchedColumns());
  }
  for (const auto& [relation, sample] : query.samples_) {
    (void)relation;
    for (const Expression& partition : sample.partition_by) {
      touched.merge(partition->TouchedColumns());
    }
  }
  // ON key columns must survive scan projection even when neither WHERE nor
  // the SELECT list names them (e.g. SELECT a.v ... ON a.k = b.k).
  for (const Expression& on : outer_ons) {
    if (on) {
      touched.merge(on->TouchedColumns());
    }
  }
  // Window input columns (arguments, partition/order keys, filters) must
  // likewise survive: the rewritten projection only names the `$winN`
  // outputs, so the underlying columns would otherwise be pruned away.
  if (has_window) {
    for (const ExtractedWindow& spec : window_specs) {
      touched.merge(spec.call->TouchedColumns());
    }
  }
  // ORDER BY and QUALIFY columns must survive scan projection even when the
  // query has no window specifications (e.g. direct Optimizer::Optimize calls
  // without concealed `$orderN` select items, or window-free QUALIFY).
  for (const Expression& order : effective_order) {
    if (order) {
      touched.merge(order->TouchedColumns());
    }
  }
  if (window_qualify) {
    touched.merge(window_qualify->TouchedColumns());
  }

  // Required-column computation: every touched column is needed on
  // each root-to-leaf path of a conjunctive query, so the per-relation
  // projection lists follow directly from the global touched set.
  for (const auto& [relation, table] : rule_context.tables) {
    const std::string physical_name{table->GetSchema().Name()};
    std::vector<NamedExpression> projection;
    projection.reserve(table->GetSchema().ColumnCount());
    for (size_t i = 0; i < table->GetSchema().ColumnCount(); ++i) {
      const ColumnName& table_column = table->GetSchema().GetColumn(i).Name();
      if (std::ranges::any_of(touched, [&](const ColumnName& column) {
            return IdentifierEquals(table_column.name, column.name) &&
                   (column.schema.empty() ||
                    IdentifierEquals(column.schema, relation) ||
                    IdentifierEquals(column.schema, physical_name));
          })) {
        projection.emplace_back(table_column);
      }
    }
    rule_context.scan_projections.emplace(relation, std::move(projection));
  }

  // WHERE decomposition: conjuncts enter the memo; single-relation
  // conjuncts become scan-group filters, spanning conjuncts become join
  // conditions at their deepest covering join.
  std::vector<cascades::ConjunctInfo> conjuncts;
  bool needs_root_selection = false;
  // Opaque relations (M4): materialized cells and recursive leaves both
  // ignore group scan filters (neither implementation reads them), so
  // conjuncts touching them stay above as residuals.
  std::unordered_set<std::string> opaque_relations;
  std::unordered_set<std::string> sampled_relations;
  for (const auto& [relation, spec] : query.samples_) {
    (void)spec;
    sampled_relations.insert(relation);
  }
  const auto touches_sampled =
      [&](const std::unordered_set<std::string>& relations) {
        return std::ranges::any_of(relations, [&](const std::string& relation) {
          return sampled_relations.contains(relation);
        });
      };
  for (const auto& [alias, cell] : query.lifted_ctes_.cells) {
    if (cell != nullptr) {
      opaque_relations.insert(alias);
    }
  }
  for (const auto& [alias, ref] : query.lifted_ctes_.recursive) {
    (void)ref;
    opaque_relations.insert(alias);
  }
  const auto touches_opaque =
      [&](const std::unordered_set<std::string>& relations) {
        return std::ranges::any_of(relations, [&](const std::string& relation) {
          return opaque_relations.contains(relation);
        });
      };
  const auto is_neutral_true = [](const Expression& conjunct) {
    return conjunct && conjunct->Type() == TypeTag::kConstantValue &&
           conjunct->AsConstantValue().GetValue().Truthy();
  };
  const std::vector<Expression> predicate_conjuncts =
      SplitConjuncts(effective_predicate);
  if (!is_outer) {
    for (const Expression& conjunct : predicate_conjuncts) {
      // The neutral predicate is already represented by the scan group. It has
      // no relation identity and must not force the general memo route; doing
      // so would make a simple single-table query lose the direct access-path
      // costing (notably COUNT(*)'s covering IndexOnlyScan).
      if (is_neutral_true(conjunct)) {
        continue;
      }
      std::unordered_set<std::string> relations;
      if (!ConjunctRelations(conjunct, rule_context.tables, opaque_relations,
                             &relations) ||
          relations.empty()) {
        needs_root_selection = true;
        continue;
      }
      if (touches_opaque(relations)) {
        needs_root_selection = true;
        continue;
      }
      if (relations.size() == 1 && touches_sampled(relations)) {
        needs_root_selection = true;
        continue;
      }
      if (relations.size() == 1) {
        needs_root_selection = true;
      }
      conjuncts.push_back({conjunct, {relations.begin(), relations.end()}});
    }
    std::unordered_set<std::string> blocked_relations = opaque_relations;
    blocked_relations.insert(sampled_relations.begin(),
                             sampled_relations.end());
    for (const CrossColumnEquality& equality : InferCommonOrJoinEqualities(
             predicate_conjuncts, rule_context.tables, blocked_relations)) {
      conjuncts.push_back({BinaryExpressionExp(ColumnValueExp(equality.left),
                                               BinaryOperation::kEquals,
                                               ColumnValueExp(equality.right)),
                           {equality.left_relation, equality.right_relation}});
    }
  } else if (left_join_chain) {
    // Left-deep LEFT chain. WHERE is rechecked above the outermost join so
    // a predicate on a null-supplying side still sees padded NULLs. A
    // conjunct that touches only the preserved prefix (the inner spine, or
    // the leftmost table) may also become a scan filter: that side is never
    // padded. Each ON stays entirely on its own NewOuterJoin.
    const size_t preserved_count = query.outer_joins_.front().right_index;
    const std::unordered_set<std::string> preserved(
        query.from_.begin(),
        query.from_.begin() + static_cast<std::ptrdiff_t>(preserved_count));
    for (const Expression& conjunct : SplitConjuncts(effective_predicate)) {
      if (is_neutral_true(conjunct)) {
        continue;
      }
      needs_root_selection = true;
      std::unordered_set<std::string> relations;
      if (!ConjunctRelations(conjunct, rule_context.tables, opaque_relations,
                             &relations) ||
          relations.empty() || touches_opaque(relations) ||
          touches_sampled(relations)) {
        continue;
      }
      const bool only_preserved =
          std::ranges::all_of(relations, [&](const std::string& relation) {
            return preserved.contains(relation);
          });
      if (only_preserved && SafeToReduceEvaluationCount(conjunct)) {
        conjuncts.push_back({conjunct, {relations.begin(), relations.end()}});
      }
    }
  } else {
    // M6+1 ON-vs-WHERE contract (slice: from_ = {L, R}, single edge).
    // Preserved vs null-supplying sides by kind: LEFT preserves L, RIGHT
    // preserves R, FULL preserves neither (both sides pad).
    // - WHERE over a preserved side may filter before the join (scan
    //   filter, kept as a root residual like the inner path).
    // - WHERE touching a null-supplying side, or spanning both sides,
    //   filters AFTER null padding and stays above the join only. Pushing
    //   it into that side's scan would drop padded rows it must observe.
    //   (FULL therefore keeps every WHERE above the join.)
    // - ON over the single null-supplying side may filter before the join
    //   (non-matching probe rows simply NULL-pad; the full ON rides as the
    //   join predicate residual).
    // - ON over a preserved side, or spanning, decides the match itself
    //   and lives only in the join predicate: pushing a preserved-side ON
    //   into its scan would drop rows that must survive as padded rows.
    //   (FULL keeps every ON in the join predicate only.)
    const std::string& left_rel = query.from_[0];
    const std::string& right_rel = query.from_[1];
    const uint8_t outer_kind = query.outer_joins_.front().join_kind;
    const bool is_full_outer = outer_kind == 2;
    // Preserved side whose single-relation WHERE may become a scan filter;
    // empty for FULL (no side is preserved).
    const std::string& preserved_rel = outer_kind == 1 ? right_rel : left_rel;
    // Null-supplying side whose single-relation ON may become a scan
    // filter; only meaningful when exactly one side pads (LEFT/RIGHT).
    const std::string& null_supplying_rel =
        outer_kind == 1 ? left_rel : right_rel;
    for (const Expression& conjunct : SplitConjuncts(effective_predicate)) {
      if (is_neutral_true(conjunct)) {
        continue;
      }
      std::unordered_set<std::string> relations;
      if (!ConjunctRelations(conjunct, rule_context.tables, opaque_relations,
                             &relations) ||
          relations.empty()) {
        needs_root_selection = true;
        continue;
      }
      needs_root_selection = true;
      if (touches_opaque(relations) || touches_sampled(relations)) {
        continue;
      }
      if (!is_full_outer && relations.size() == 1 &&
          *relations.begin() == preserved_rel &&
          SafeToReduceEvaluationCount(conjunct)) {
        conjuncts.push_back({conjunct, {relations.begin(), relations.end()}});
      }
    }
    for (const Expression& conjunct : SplitConjuncts(outer_ons.front())) {
      if (is_neutral_true(conjunct)) {
        continue;
      }
      std::unordered_set<std::string> relations;
      if (!ConjunctRelations(conjunct, rule_context.tables, opaque_relations,
                             &relations) ||
          relations.empty()) {
        // Every ON conjunct must be attributable to the join graph; an
        // unattributable ON has no sound placement in this slice.
        return Status::kNotImplemented;
      }
      if (touches_opaque(relations) || touches_sampled(relations)) {
        continue;
      }
      if (!is_full_outer && relations.size() == 1 &&
          *relations.begin() == null_supplying_rel &&
          SafeToReduceEvaluationCount(conjunct)) {
        conjuncts.push_back({conjunct, {relations.begin(), relations.end()}});
      }
    }
  }
  // Custom relational rules may add join expressions without condition
  // payloads; the root Selection keeps the old guarantee that no residual
  // clause is silently dropped for them.
  if (options.relational_rules.Names() !=
      cascades::RuleSet::Default().Names()) {
    needs_root_selection = true;
  }

  cascades::Memo memo;
  std::unordered_map<std::string, double> relation_rows;
  relation_rows.reserve(rule_context.statistics.size());
  const bool plan_profile =
      ::tinylamb::platform::GetEnv("TINYLAMB_PLAN_PROFILE") != nullptr;
  const auto memo_phase_begin = std::chrono::steady_clock::now();
  for (const auto& [relation, statistics] : rule_context.statistics) {
    const Schema& source = rule_context.tables.at(relation)->GetSchema();
    std::vector<Column> columns;
    columns.reserve(source.ColumnCount());
    for (size_t i = 0; i < source.ColumnCount(); ++i) {
      Column column = source.GetColumn(i);
      column.Name().schema = relation;
      columns.push_back(std::move(column));
    }
    const Schema schema(relation, std::move(columns));
    std::vector<Expression> local;
    local.reserve(conjuncts.size());
    for (const auto& conjunct : conjuncts) {
      if (conjunct.relations == std::vector<std::string>{relation}) {
        local.push_back(conjunct.conjunct);
      }
    }
    relation_rows.emplace(relation, static_cast<double>(statistics->Rows()) *
                                        statistics->EstimateSelectivity(
                                            schema, CombineConjuncts(local)));
  }
  // Lifted CTE cells hold their materialized rows already: register the
  // exact size instead of leaving the RelationRows default (1.0), which
  // mis-ranks them as the smallest relation when GreedyConnectedSplit
  // picks its peel pivot (cost-only input). Recursive leaves keep the
  // default -- the fixpoint size is unknown until execution.
  for (const auto& [alias, cell] : query.lifted_ctes_.cells) {
    if (cell != nullptr) {
      relation_rows.emplace(alias, static_cast<double>(cell->Rows().size()));
    }
  }
  memo.SetRelationRows(std::move(relation_rows));

  cascades::GroupId search_root = cascades::kInvalidGroup;
  if (plan_profile) {
    LOG(INFO) << "plan-profile: stats+schema+rewrites (pre memo.Build)="
              << PlanProfileMillisSince(memo_phase_begin) << "ms";
  }
  const auto build_begin = std::chrono::steady_clock::now();
  if (!is_outer) {
    search_root = memo.Build(query.from_, conjuncts);
  } else if (left_join_chain) {
    // Scan filters come from TryBuild. The search root is a left-deep chain
    // of kOuterJoin nodes; each ON is that edge's predicate and is not folded
    // into WHERE. Derived tags keep the outer tree out of the inner group
    // that TryBuild builds for the same relation set (D1).
    ASSIGN_OR_RETURN(cascades::GroupId, unused_inner,
                     memo.TryBuild(query.from_, conjuncts));
    (void)unused_inner;
    const size_t preserved_count = query.outer_joins_.front().right_index;
    std::vector<std::string> covered(
        query.from_.begin(),
        query.from_.begin() + static_cast<std::ptrdiff_t>(preserved_count));
    cascades::GroupId acc = memo.EnsureGroup(covered);
    for (size_t edge_index = 0; edge_index < query.outer_joins_.size();
         ++edge_index) {
      const QueryData::OuterJoinEdge& edge = query.outer_joins_[edge_index];
      covered.push_back(query.from_[edge.right_index]);
      const cascades::GroupId right =
          memo.EnsureGroup({query.from_[edge.right_index]});
      const cascades::GroupId outer =
          memo.EnsureDerivedGroup(covered, "outer_join");
      memo.AddExpression(
          outer, cascades::Memo::NewOuterJoin(acc, right, outer_ons[edge_index],
                                              /*join_type=*/0));
      acc = outer;
    }
    search_root = acc;
  } else {
    // The plain two-relation group built here carries an inner join that is
    // unreachable from the outer root below; singleton scan filters (from
    // `conjuncts`) are the only part reused. The outer join itself lives in
    // a tag-distinguished derived group so inner and outer alternatives can
    // never share a group (D1: one group, one meaning).
    ASSIGN_OR_RETURN(cascades::GroupId, unused_inner,
                     memo.TryBuild(query.from_, conjuncts));
    (void)unused_inner;
    const cascades::GroupId left = memo.EnsureGroup({query.from_[0]});
    const cascades::GroupId right = memo.EnsureGroup({query.from_[1]});
    const cascades::GroupId outer =
        memo.EnsureDerivedGroup(query.from_, "outer_join");
    memo.AddExpression(outer, cascades::Memo::NewOuterJoin(
                                  left, right, outer_ons.front(),
                                  query.outer_joins_.front().join_kind));
    search_root = outer;
  }
  // Materialized CTE leaves (M4): one kValues alternative per materialized
  // singleton, sharing the cell rows across every reference site through the
  // memo group (no per-site copies). The stray kScan that EnsureGroup adds
  // yields no implementation (no catalog objects), so it never wins costing.
  // EnsureGroup CHECK-aborts on an alias outside the join graph, so probe
  // first: the lifting contract only admits top-level FROM sites today, and
  // if that ever drifts the memo must degrade (skip the leaf), not kill the
  // process.
  for (const auto& [alias, cell] : query.lifted_ctes_.cells) {
    if (cell == nullptr || !memo.ContainsRelation({alias})) {
      continue;
    }
    const cascades::GroupId singleton = memo.EnsureGroup({alias});
    memo.AddExpression(singleton,
                       cascades::LogicalExpression{
                           .operation = cascades::LogicalOperator::kValues,
                           .shared_values = cell->rows,
                           .output_schema = cell->schema});
  }
  // Opaque recursive leaves (M4): one childless kRecursiveCte alternative
  // per lifted recursive singleton. The fixpoint executes through the proven
  // worktable driver inside the executor; the memo only costs and composes
  // the leaf (same stray-kScan story as above).
  for (const auto& [alias, ref] : query.lifted_ctes_.recursive) {
    if (ref.body == nullptr || !memo.ContainsRelation({alias})) {
      continue;
    }
    const cascades::GroupId singleton = memo.EnsureGroup({alias});
    memo.AddExpression(
        singleton, cascades::LogicalExpression{
                       .operation = cascades::LogicalOperator::kRecursiveCte,
                       .relational_statement = ref.body,
                       .output_schema = ref.output_schema,
                       .cte_name = alias,
                       .depth_spec = ref.depth_spec});
  }
  // Publish table schemas (including unique constraints) so join-elimination
  // rules can prove key uniqueness instead of trusting column names.
  {
    // Reuse the tables resolved into rule_context.tables instead of a second
    // catalog lookup per relation (which could also observe a different
    // schema than the rules saw if DDL raced with this optimization).
    std::unordered_map<std::string, Schema> table_schemas;
    for (const auto& [relation, table] : rule_context.tables) {
      table_schemas.emplace(relation, table->GetSchema());
    }
    memo.SetTableSchemas(table_schemas);
  }
  if (!query.samples_.empty()) {
    std::unordered_map<std::string, cascades::GroupId> leaf_groups;
    for (const std::string& relation : query.from_) {
      const cascades::GroupId base = memo.EnsureGroup({relation});
      leaf_groups.emplace(relation, base);
      const auto sample = query.samples_.find(relation);
      if (sample == query.samples_.end()) {
        continue;
      }
      memo.Get(base).sample_barrier = true;
      const cascades::GroupId scan_source =
          memo.EnsureDerivedGroup({relation}, "sample_scan|" + relation);
      for (const cascades::LogicalExpression& base_expression :
           memo.Get(base).expressions) {
        memo.AddExpression(scan_source, base_expression);
      }
      const cascades::GroupId sampled =
          memo.EnsureDerivedGroup({relation}, "sample|" + relation);
      cascades::LogicalExpression expression;
      expression.operation = cascades::LogicalOperator::kSample;
      expression.children = {scan_source};
      expression.sample_method = sample->second.method;
      expression.sample_unit = sample->second.unit;
      expression.sample_size = sample->second.size;
      expression.sample_seed = sample->second.repeatable_seed;
      expression.partition_by = sample->second.partition_by;
      expression.sample_with_weight = sample->second.with_weight;
      expression.sample_weight_alias = sample->second.weight_alias;
      memo.AddExpression(sampled, std::move(expression));
      leaf_groups[relation] = sampled;
    }
    if (!is_outer) {
      if (query.from_.size() == 1) {
        search_root = leaf_groups.at(query.from_.front());
      } else {
        cascades::GroupId accumulated = leaf_groups.at(query.from_.front());
        std::vector<std::string> covered{query.from_.front()};
        for (size_t i = 1; i < query.from_.size(); ++i) {
          covered.push_back(query.from_[i]);
          const cascades::GroupId right = leaf_groups.at(query.from_[i]);
          cascades::LogicalExpression join = memo.NewJoin(accumulated, right);
          if (!join.predicate || !*join.predicate) {
            join.operation = cascades::LogicalOperator::kCrossJoin;
          }
          const std::string pred_text = join.predicate && *join.predicate
                                            ? (*join.predicate)->ToString()
                                            : std::string("<null>");
          // Key by the child group ids and predicate identity, never reusing
          // search_root directly so the unsampled memo.Build join group cannot
          // compete with sampled joins.
          const cascades::GroupId target = memo.EnsureDerivedGroup(
              covered, "sample_join|" + std::to_string(accumulated) + "|" +
                           std::to_string(right) + "|" +
                           std::to_string(pred_text.size()) + "/" + pred_text);
          memo.AddExpression(target, std::move(join));
          accumulated = target;
        }
        search_root = accumulated;
      }
    } else if (left_join_chain) {
      const size_t preserved_count = query.outer_joins_.front().right_index;
      std::vector<std::string> covered(
          query.from_.begin(),
          query.from_.begin() + static_cast<std::ptrdiff_t>(preserved_count));
      cascades::GroupId accumulated = leaf_groups.at(covered.front());
      for (size_t edge_index = 0; edge_index < query.outer_joins_.size();
           ++edge_index) {
        const QueryData::OuterJoinEdge& edge = query.outer_joins_[edge_index];
        covered.push_back(query.from_[edge.right_index]);
        const cascades::GroupId right =
            leaf_groups.at(query.from_[edge.right_index]);
        // Different ON predicates / join kinds over the same relation set are
        // different alternatives and must not share one derived group.
        const Expression& on = outer_ons[edge_index];
        const std::string on_text = on ? on->ToString() : std::string("<null>");
        const std::string outer_tag =
            "sample_outer_join|" + std::to_string(accumulated) + "|" +
            std::to_string(right) + "|" +
            std::to_string(static_cast<int>(edge.join_kind)) + "|" +
            std::to_string(on_text.size()) + "/" + on_text;
        const cascades::GroupId outer =
            memo.EnsureDerivedGroup(covered, outer_tag);
        memo.AddExpression(outer, cascades::Memo::NewOuterJoin(
                                      accumulated, right, outer_ons[edge_index],
                                      static_cast<uint8_t>(edge.join_kind)));
        accumulated = outer;
      }
      search_root = accumulated;
    } else {
      const cascades::GroupId left = leaf_groups.at(query.from_[0]);
      const cascades::GroupId right = leaf_groups.at(query.from_[1]);
      const Expression& on = outer_ons.front();
      const std::string on_text = on ? on->ToString() : std::string("<null>");
      const std::string outer_tag =
          "sample_outer_join|" + std::to_string(left) + "|" +
          std::to_string(right) + "|" +
          std::to_string(
              static_cast<int>(query.outer_joins_.front().join_kind)) +
          "|" + std::to_string(on_text.size()) + "/" + on_text;
      const cascades::GroupId outer =
          memo.EnsureDerivedGroup(query.from_, outer_tag);
      memo.AddExpression(
          outer,
          cascades::Memo::NewOuterJoin(
              left, right, outer_ons.front(),
              static_cast<uint8_t>(query.outer_joins_.front().join_kind)));
      search_root = outer;
    }
  }
  // Snapshot 1:1 proofs for TopN pushdown. Inner joins
  // only: outer-join memos carry kOuterJoin (never matched by the TopN push
  // rule), so marking there would be dead data.
  if (!is_outer && query.samples_.empty()) {
    MarkProvenOneToOneJoins(query, ctx, memo,
                            options.allow_snapshot_proof_scans);
  }
  if (needs_root_selection) {
    const cascades::GroupId selection =
        memo.EnsureDerivedGroup(query.from_, "selection");
    memo.AddExpression(selection,
                       cascades::LogicalExpression{
                           .operation = cascades::LogicalOperator::kSelection,
                           .children = {search_root},
                           .predicate = effective_predicate});
    search_root = selection;
  }
  // Window layers (M-window): one kWindow node per distinct partition
  // signature, chained bottom-up above the filtered core (SQL evaluates
  // WHERE before window functions). QUALIFY filters the windowed rows above
  // the chain, still below the final projection.
  if (has_window) {
    std::vector<std::string> partition_order;
    std::unordered_map<std::string, std::vector<NamedExpression>>
        grouped_targets;
    std::unordered_map<std::string, std::vector<Expression>> grouped_keys;
    for (const ExtractedWindow& spec : window_specs) {
      if (spec.call->Type() != TypeTag::kWindowFunctionExp) {
        return Status::kNotImplemented;
      }
      const auto& call = spec.call->AsWindowFunctionCallExpression();
      std::string signature;
      // Length-prefixed elements: raw '|' concatenation collides when a key
      // text itself contains the separator ("a|b" as one key vs "a","b").
      AppendInteger(signature, call.partition_by.size());
      signature.push_back(':');
      for (const Expression& key : call.partition_by) {
        const std::string text = key ? key->ToString() : std::string("<null>");
        AppendInteger(signature, text.size());
        signature.push_back('/');
        signature += text;
      }
      if (!grouped_targets.contains(signature)) {
        partition_order.push_back(signature);
        grouped_keys.emplace(signature, call.partition_by);
      }
      grouped_targets[signature].emplace_back(spec.output.name, spec.call);
    }
    for (const std::string& signature : partition_order) {
      // Tag by partition signature (like split_window): distinct specs live
      // in distinct groups so alternatives never mix meanings (D1).
      const cascades::GroupId window =
          memo.EnsureDerivedGroup(query.from_, "window|" + signature);
      memo.AddExpression(
          window, cascades::LogicalExpression{
                      .operation = cascades::LogicalOperator::kWindow,
                      .children = {search_root},
                      .target_list = std::move(grouped_targets[signature]),
                      .partition_by = std::move(grouped_keys[signature])});
      search_root = window;
    }
    if (window_qualify) {
      const cascades::GroupId qualify =
          memo.EnsureDerivedGroup(query.from_, "qualify");
      memo.AddExpression(qualify,
                         cascades::LogicalExpression{
                             .operation = cascades::LogicalOperator::kSelection,
                             .children = {search_root},
                             .predicate = window_qualify});
      search_root = qualify;
    }
  }
  if (has_aggregate) {
    // NOT NULL COUNT(*) rewrite (SUM zero identity / aggregate split family):
    const cascades::GroupId aggregation =
        memo.EnsureDerivedGroup(query.from_, "aggregation");
    memo.AddExpression(aggregation,
                       cascades::LogicalExpression{
                           .operation = cascades::LogicalOperator::kAggregation,
                           .children = {search_root},
                           .table = "",
                           .predicate = std::nullopt,
                           .target_list = projection_items,
                           .grouping_sets = query.grouping_keys_});
    search_root = aggregation;
  } else {
    const cascades::GroupId projection =
        memo.EnsureDerivedGroup(query.from_, "projection");
    memo.AddExpression(projection,
                       cascades::LogicalExpression{
                           .operation = cascades::LogicalOperator::kProjection,
                           .children = {search_root},
                           .table = "",
                           .predicate = std::nullopt,
                           .target_list = projection_items});
    search_root = projection;
  }
  if (query.distinct_ && !hidden_semi_keys_added) {
    const cascades::GroupId distinct =
        memo.EnsureDerivedGroup(query.from_, "distinct");
    memo.AddExpression(distinct,
                       cascades::LogicalExpression{
                           .operation = cascades::LogicalOperator::kDistinct,
                           .children = {search_root}});
    search_root = distinct;
  }
  if (!query.order_expressions_.empty() &&
      query.order_expressions_.size() == query.order_ascending_.size() &&
      query.limit_count_ != 0) {
    const std::vector<Expression> sort_expressions =
        NormalizeOrderingForOutput(effective_order, projection_items);
    const cascades::GroupId topn = memo.EnsureDerivedGroup(query.from_, "topn");
    std::vector<NamedExpression> topn_keys;
    topn_keys.reserve(sort_expressions.size());
    for (const Expression& expression : sort_expressions) {
      topn_keys.emplace_back("", expression);
    }
    memo.AddExpression(topn, cascades::LogicalExpression{
                                 .operation = cascades::LogicalOperator::kTopN,
                                 .children = {search_root},
                                 .target_list = std::move(topn_keys),
                                 .sort_ascending = query.order_ascending_,
                                 .sort_nulls_first = query.order_nulls_first_,
                                 .limit_count = query.limit_count_,
                                 .limit_offset = query.limit_offset_});
    search_root = topn;
  } else if (decorrelations.empty() && !query.order_expressions_.empty() &&
             query.order_expressions_.size() == query.order_ascending_.size()) {
    const std::vector<Expression> sort_expressions =
        NormalizeOrderingForOutput(effective_order, projection_items);
    const cascades::GroupId sort = memo.EnsureDerivedGroup(query.from_, "sort");
    std::vector<NamedExpression> sort_keys;
    sort_keys.reserve(sort_expressions.size());
    for (const Expression& expression : sort_expressions) {
      sort_keys.emplace_back("", expression);
    }
    memo.AddExpression(sort, cascades::LogicalExpression{
                                 .operation = cascades::LogicalOperator::kSort,
                                 .children = {search_root},
                                 .target_list = std::move(sort_keys),
                                 .sort_ascending = query.order_ascending_,
                                 .sort_nulls_first = query.order_nulls_first_});
    search_root = sort;
  }
  if ((query.limit_count_ != 0 || query.limit_offset_ != 0) &&
      (query.limit_count_ == 0 || query.order_expressions_.empty() ||
       query.order_expressions_.size() != query.order_ascending_.size())) {
    const cascades::GroupId limit =
        memo.EnsureDerivedGroup(query.from_, "limit");
    memo.AddExpression(limit,
                       cascades::LogicalExpression{
                           .operation = cascades::LogicalOperator::kLimit,
                           .children = {search_root},
                           .table = "",
                           .predicate = std::nullopt,
                           .target_list = {},
                           .limit_count = query.limit_count_,
                           .limit_offset = query.limit_offset_});
    search_root = limit;
  }

  cascades::PhysicalProperties properties;
  properties.require_row_position = query.require_row_position_;
  properties.wait_for_write_intent = query.wait_for_write_intent_;
  properties.access_method = options.access_method;
  if (decorrelations.empty() &&
      query.order_expressions_.size() == query.order_ascending_.size() &&
      !query.order_expressions_.empty()) {
    std::vector<ColumnName> ordering;
    ordering.reserve(query.order_expressions_.size());
    bool all_columns = true;
    for (const Expression& order : query.order_expressions_) {
      const ExpressionBase* key = order.get();
      if (order && order->Type() == TypeTag::kFunctionCallExp) {
        const auto& fn = order->AsFunctionCallExpression();
        if (fn.FuncName() == "collate" && fn.Args().size() == 2 &&
            fn.Args()[0] && CollationOfExpression(order) != Collation::kNone) {
          key = fn.Args()[0].get();
        }
      }
      if (key == nullptr || key->Type() != TypeTag::kColumnValue) {
        all_columns = false;
        break;
      }
      ordering.push_back(key->AsColumnValue().GetColumnName());
    }
    if (all_columns) {
      properties.ordering = std::move(ordering);
      properties.sort_ascending = query.order_ascending_;
      properties.sort_nulls_first = query.order_nulls_first_;
      properties.collation = std::string(CollationName(
          CollationOfOrdering(query.order_expressions_, input_schema)));
    }
  }
  if (query.limit_count_ != 0) {
    properties.limit_hint =
        query.limit_offset_ >
                std::numeric_limits<size_t>::max() - query.limit_count_
            ? std::numeric_limits<size_t>::max()
            : query.limit_offset_ + query.limit_count_;
  }

  // MIN/MAX can read one index endpoint without a child scan. Every other
  // single-relation shape uses the memo, including custom rules with default
  // names.
  if (has_aggregate && query.grouping_keys_.empty() && !query.distinct_ &&
      query.limit_count_ == 0 && query.limit_offset_ == 0 &&
      query.samples_.empty() && decorrelations.empty() &&
      options.disabled_implementation_rules.empty() &&
      options.extra_implementation_rules.empty()) {
    auto minmax = OptimizeMinMaxIndex(query, effective_predicate,
                                      projection_items, rule_context);
    if (minmax.HasValue()) {
      return minmax;
    }
  }

  const cascades::ImplementationRuleSet* implementation_rules =
      &DefaultImplementationRules();
  if (plan_profile) {
    LOG(INFO) << "plan-profile: memo.Build="
              << PlanProfileMillisSince(build_begin) << "ms";
  }
  const auto search_begin = std::chrono::steady_clock::now();
  cascades::ImplementationRuleSet customized;
  if (!options.disabled_implementation_rules.empty() ||
      !options.extra_implementation_rules.empty()) {
    customized = DefaultImplementationRules();
    for (const std::string& disabled : options.disabled_implementation_rules) {
      customized.Remove(disabled);
    }
    for (const cascades::ImplementationRule& extra :
         options.extra_implementation_rules) {
      customized.Add(extra);
    }
    implementation_rules = &customized;
  }

  cascades::RuleSet sample_rules;
  if (!query.samples_.empty()) {
    sample_rules = BuildSampleSafeRuleSet(options.relational_rules);
  }
  const cascades::RuleSet& active_logical_rules =
      query.samples_.empty() ? options.relational_rules : sample_rules;
  cascades::SearchEngine search(std::move(memo), active_logical_rules);
  search.SetStepBudget(options.search_step_budget);
  rule_context.implementation_rules = implementation_rules;
  std::optional<cascades::BestPlan> best = search.Optimize(
      search_root, properties, *implementation_rules, rule_context);
  if (plan_profile) {
    LOG(INFO) << "plan-profile: search.Optimize="
              << PlanProfileMillisSince(search_begin) << "ms";
  }
  if (!best) {
    return Status::kNotImplemented;
  }
  AttachAppliedRuleNames(best->plan, search);
  if (search.GetMemo().HasSnapshotProof() && best->plan != nullptr) {
    best->plan->MarkDependsOnSnapshotProof();
  }
  const auto preserve_explain = [](Plan& target, const Plan& source) {
    if (target != nullptr && source != nullptr) {
      target->SetExplainInfo(source->ExplainInfo());
      if (source->DependsOnSnapshotProof()) {
        target->MarkDependsOnSnapshotProof();
      }
    }
  };

  // A projection group can be subsumed by a commuted join alternative when
  // the required output properties are otherwise satisfied.  Keep the
  // selected output contract explicit at the boundary: join reordering must
  // never leak the optimizer's internal column order to callers.
  if (!has_aggregate) {
    const Schema& actual_schema = best->plan->GetSchema();
    bool same_layout = projection_items.size() == actual_schema.ColumnCount();
    for (size_t i = 0; same_layout && i < projection_items.size(); ++i) {
      const NamedExpression& item = projection_items[i];
      const ColumnName& actual_name = actual_schema.GetColumn(i).Name();
      if (!item.name.empty()) {
        same_layout =
            actual_name.schema.empty() && actual_name.name == item.name;
      } else if (item.expression &&
                 item.expression->Type() == TypeTag::kColumnValue) {
        const int source_offset = actual_schema.Offset(
            item.expression->AsColumnValue().GetColumnName());
        same_layout =
            source_offset >= 0 &&
            actual_schema.GetColumn(static_cast<size_t>(source_offset))
                    .Name() == actual_name;
      } else {
        same_layout = false;
      }
    }
    if (!same_layout) {
      Plan projection =
          std::make_shared<ProjectionPlan>(best->plan, projection_items);
      const Schema& projected_schema = projection->GetSchema();
      bool exact_match =
          projected_schema.ColumnCount() == actual_schema.ColumnCount();
      for (size_t i = 0; exact_match && i < projected_schema.ColumnCount();
           ++i) {
        exact_match = projected_schema.GetColumn(i).Name() ==
                      actual_schema.GetColumn(i).Name();
      }
      if (!exact_match) {
        preserve_explain(projection, best->plan);
        best->plan = std::move(projection);
      }
    }
  }

  // Emit the decorrelated semi/anti joins around the optimized core: the
  // inner side is planned recursively (nested subqueries recurse further),
  // then the wrap keeps the outer schema, rows, and row positions.
  struct DecorrelationDepthGuard {
    bool active{false};
    explicit DecorrelationDepthGuard(bool enable) : active(enable) {
      if (active) {
        ++tls_decorrelation_depth;
      }
    }
    DecorrelationDepthGuard(const DecorrelationDepthGuard&) = delete;
    DecorrelationDepthGuard& operator=(const DecorrelationDepthGuard&) = delete;
    DecorrelationDepthGuard(DecorrelationDepthGuard&&) = delete;
    DecorrelationDepthGuard& operator=(DecorrelationDepthGuard&&) = delete;
    ~DecorrelationDepthGuard() {
      if (active) {
        --tls_decorrelation_depth;
      }
    }
  } decorrelation_depth_guard(!decorrelations.empty());
  struct PreparedDecorrelation {
    DecorrelationSpec spec;
    Plan inner_plan;
  };
  std::vector<PreparedDecorrelation> prepared_decorrelations;
  prepared_decorrelations.reserve(decorrelations.size());
  for (DecorrelationSpec& spec : decorrelations) {
    QueryData inner_query;
    inner_query.from_ = spec.from;
    inner_query.aliases_ = spec.aliases;
    inner_query.where_ = CombineConjuncts(spec.inner_conjuncts);
    if (!inner_query.where_) {
      inner_query.where_ = ConstantValueExp(Value(true));
    }
    std::vector<ColumnName> projected_inner_cols;
    projected_inner_cols.reserve(spec.inner_keys.size());
    for (const Expression& inner_key : spec.inner_keys) {
      const ColumnName& col = inner_key->AsColumnValue().GetColumnName();
      if (std::ranges::find(projected_inner_cols, col) ==
          projected_inner_cols.end()) {
        projected_inner_cols.push_back(col);
        inner_query.select_.emplace_back(col);
      }
    }
    ASSIGN_OR_RETURN(Plan, inner_plan, Optimize(inner_query, ctx, options));
    prepared_decorrelations.push_back(PreparedDecorrelation{
        .spec = std::move(spec), .inner_plan = std::move(inner_plan)});
  }
  // Order smaller build sides first so selective/small semi/anti joins reduce
  // the outer stream before larger hash builds run.
  std::ranges::stable_sort(
      prepared_decorrelations,
      [](const PreparedDecorrelation& a, const PreparedDecorrelation& b) {
        return a.inner_plan->EmitRowCount() < b.inner_plan->EmitRowCount();
      });
  for (PreparedDecorrelation& item : prepared_decorrelations) {
    std::vector<ColumnName> outer_keys;
    std::vector<ColumnName> inner_keys;
    outer_keys.reserve(item.spec.outer_keys.size());
    inner_keys.reserve(item.spec.inner_keys.size());
    for (const Expression& outer_key : item.spec.outer_keys) {
      outer_keys.push_back(outer_key->AsColumnValue().GetColumnName());
    }
    for (const Expression& inner_key : item.spec.inner_keys) {
      inner_keys.push_back(inner_key->AsColumnValue().GetColumnName());
    }
    Plan joined = std::make_shared<ProductPlan>(
        best->plan, std::move(outer_keys), item.inner_plan,
        std::move(inner_keys), item.spec.kind);
    // Hash semi reduction. The decorrelated
    // IN / EXISTS / NOT IN shape builds this ProductPlan directly instead of
    // going through the memo, so the marker is decided here -- against the very
    // same profitability helper the Cascades hash-join rule uses, so the two
    // paths can never disagree about whether a semi join is worth reducing.
    if (auto* product = dynamic_cast<ProductPlan*>(joined.get());
        product != nullptr &&
        SemiReductionProfitable(product->Left(), product->LeftKeys(),
                                product->Right(), product->RightKeys())) {
      product->PreferSemiReduction();
    }
    preserve_explain(joined, best->plan);
    if (item.inner_plan != nullptr &&
        item.inner_plan->DependsOnSnapshotProof()) {
      joined->MarkDependsOnSnapshotProof();
    }
    best->plan = std::move(joined);
  }

  // Decorrelated hash joins drop probe ordering when spilling/repartitioning,
  // so ORDER BY was deferred out of the search memo and is enforced here.
  const bool apply_deferred_sort =
      !decorrelations.empty() && !query.order_expressions_.empty() &&
      query.order_expressions_.size() == query.order_ascending_.size();
  const auto wrap_post_sort =
      [&](const std::vector<NamedExpression>& output_items) {
        const std::vector<Expression> post_sort_expressions =
            NormalizeOrderingForOutput(effective_order, output_items);
        const Schema& sort_schema = best->plan->GetSchema();
        std::vector<SortKey> sort_keys;
        sort_keys.reserve(post_sort_expressions.size());
        for (size_t i = 0; i < post_sort_expressions.size(); ++i) {
          const std::optional<bool> nulls_first =
              i < query.order_nulls_first_.size() ? query.order_nulls_first_[i]
                                                  : std::nullopt;
          sort_keys.push_back(
              SortKey{.expression = post_sort_expressions[i],
                      .ascending = query.order_ascending_[i],
                      .nulls_first = nulls_first,
                      .collation = CollationOfExpression(
                          post_sort_expressions[i], sort_schema)});
        }
        SortMemoryPolicy sort_memory;
        if (options.operator_memory_budget_bytes > 0) {
          sort_memory.memory_budget_bytes =
              options.operator_memory_budget_bytes;
        }
        sort_memory.estimated_row_bytes = cascades::EffectiveEstimatedRowBytes(
            rule_context, sort_schema, kSortEstimatedRowBytes);
        Plan sorted = MakeSortPlan(
            best->plan, std::move(sort_keys),
            static_cast<double>(best->plan->EmitRowCount()), sort_memory);
        preserve_explain(sorted, best->plan);
        best->plan = std::move(sorted);
      };
  if (apply_deferred_sort && (has_aggregate || hidden_order_keys_added)) {
    wrap_post_sort(projection_items);
  }

  // Correlation keys added only for the semi/anti join and hidden ORDER BY
  // carriers are implementation columns. Restore the caller-visible projection
  // after all joins/sorts so they never leak into the result.
  if (!has_aggregate && (!decorrelations.empty() || hidden_order_keys_added)) {
    // Trim POSITIONALLY, not by re-evaluating expanded_select: the core's top
    // projection already evaluated each select item, and hidden key columns
    // are appended after them.  Re-evaluating expressions here would apply
    // UPDATE SET expressions a second time (a+1 -> a+2) and fail to resolve
    // keys the core projection renamed ("u AS x" drops t.u).
    const Schema& core_schema = best->plan->GetSchema();
    std::vector<NamedExpression> trim;
    trim.reserve(expanded_select.size());
    for (size_t i = 0;
         i < expanded_select.size() && i < core_schema.ColumnCount(); ++i) {
      trim.emplace_back(expanded_select[i].name,
                        ColumnValueExp(core_schema.GetColumn(i).Name()));
    }
    Plan trimmed = std::make_shared<ProjectionPlan>(best->plan, trim);
    preserve_explain(trimmed, best->plan);
    best->plan = std::move(trimmed);
    // With hidden semi-join keys in the core output, an in-search DISTINCT
    // would dedupe over the implementation columns and leak duplicates that
    // differ only in a key; dedupe above the trim instead.
    if (query.distinct_ && hidden_semi_keys_added) {
      Plan distinct = std::make_shared<DistinctPlan>(best->plan);
      preserve_explain(distinct, best->plan);
      best->plan = std::move(distinct);
    }
    if (apply_deferred_sort && !hidden_order_keys_added) {
      wrap_post_sort(expanded_select);
    }
  }

  if (options.dump_memo) {
    std::ostringstream dump;
    search.GetMemo().Dump(dump);
    std::vector<std::string> applied(search.AppliedRuleNames().begin(),
                                     search.AppliedRuleNames().end());
    std::ranges::sort(applied);
    dump << "applied rules:";
    for (const std::string& name : applied) {
      dump << ' ' << name;
    }
    if (search.BudgetExhausted()) {
      dump << "\n[exploration budget exhausted: best-so-far plan]";
    }
    if (search.ExploreLimitReached()) {
      dump << "\n[exploration worklist limit reached: best-so-far plan]";
    }
    dump << "\nchosen plan:\n" << *best->plan;
    LOG(INFO) << "cascades memo:\n" << dump.str();
  }
  return best->plan;
}

}  // namespace tinylamb
