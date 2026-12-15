/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/subquery_runtime.hpp"

#include <algorithm>
#include <atomic>
#include <cctype>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <functional>
#include <iterator>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <ratio>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/container_util.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/query_parallelism.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "database/transaction_context.hpp"
#include "executor/aggregation.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/flat_int_key_map.hpp"
#include "executor/detail/planning_heuristics.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/window_eval.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/array_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/query_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/sql_udf.hpp"
#include "expression/unary_expression.hpp"
#include "query/statement.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb::relational_detail {

namespace {

// Alphabetic text with spaces cannot be an interval, timestamp or structured
// value; its equality is byte equality just like the plain-string fast path.
bool BinaryStringText(std::string_view text) {
  return PlainStringComparable(text) ||
         std::ranges::all_of(text, [](unsigned char c) {
           return c == ' ' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z');
         });
}

bool BinaryStringKey(const Value& value) {
  if (value.type != ValueType::kVarChar || value.IsCaseInsensitive()) {
    return false;
  }
  return BinaryStringText(value.AsStringView());
}

// EXISTS observes only whether rows remain after the query's relational
// operators. Ordering those rows cannot change that boolean, including when
// OFFSET is present; the offset depends on cardinality, not row identity.
// Preserve LIMIT 0, and cap an unbounded/LIMIT>1 query at one row.
std::shared_ptr<SelectStatement> PrepareExistsExecution(
    const SelectStatement& statement, bool* capped) {
  const bool needs_cap = !statement.HasLimit() || statement.Limit() > 1;
  if (!needs_cap && statement.OrderBy().empty()) {
    *capped = false;
    return nullptr;
  }
  auto prepared = std::make_shared<SelectStatement>(statement);
  prepared->SetOrderBy({});
  if (needs_cap) {
    prepared->SetLimit(1);
  }
  *capped = needs_cap;
  return prepared;
}

bool AliasEquals(std::string_view left, std::string_view right) {
  return left.size() == right.size() &&
         std::equal(left.begin(), left.end(), right.begin(),
                    [](char lhs, char rhs) {
                      return std::tolower(static_cast<unsigned char>(lhs)) ==
                             std::tolower(static_cast<unsigned char>(rhs));
                    });
}

const Expression* FindSelectAlias(
    const std::vector<NamedExpression>& select_list, std::string_view name) {
  for (const NamedExpression& item : select_list) {
    if (!item.name.empty() && AliasEquals(item.name, name)) {
      return &item.expression;
    }
  }
  return nullptr;
}

// Rebuilds `expression` replacing bare column references that resolve to a
// select-list alias (and not to an input column).  Aggregate subtrees are
// kept intact: their children always refer to base columns.
Expression ResolveAliasInTree(  // NOLINT(misc-no-recursion)
    const Expression& expression, const Schema& schema,
    const std::vector<NamedExpression>& select_list) {
  if (!expression) {
    return expression;
  }
  switch (expression->Type()) {
    case TypeTag::kColumnValue: {
      const ColumnName& name = expression->AsColumnValue().GetColumnName();
      if (!name.schema.empty() || name.name == "*") {
        return expression;
      }
      if (LocalColumnOffset(schema, name)) {
        return expression;
      }
      if (const Expression* aliased = FindSelectAlias(select_list, name.name)) {
        return *aliased;
      }
      return expression;
    }
    case TypeTag::kBinaryExp:
      return BinaryExpressionExp(
          ResolveAliasInTree(expression->AsBinaryExpression().Left(), schema,
                             select_list),
          expression->AsBinaryExpression().Op(),
          ResolveAliasInTree(expression->AsBinaryExpression().Right(), schema,
                             select_list));
    case TypeTag::kUnaryExp:
      return UnaryExpressionExp(
          ResolveAliasInTree(expression->AsUnaryExpression().Child(), schema,
                             select_list),
          expression->AsUnaryExpression().Op());
    case TypeTag::kCaseExp: {
      const auto& value = expression->AsCaseExpression();
      std::vector<std::pair<Expression, Expression>> clauses;
      clauses.reserve(value.when_clauses_.size());
      for (const auto& [condition, result] : value.when_clauses_) {
        clauses.emplace_back(ResolveAliasInTree(condition, schema, select_list),
                             ResolveAliasInTree(result, schema, select_list));
      }
      return CaseExpressionExp(
          std::move(clauses),
          ResolveAliasInTree(value.else_clause_, schema, select_list));
    }
    case TypeTag::kInExp: {
      const auto& value = expression->AsInExpression();
      std::vector<Expression> items;
      items.reserve(value.list_.size());
      for (const Expression& item : value.list_) {
        items.push_back(ResolveAliasInTree(item, schema, select_list));
      }
      return InExpressionExp(
          ResolveAliasInTree(value.child_, schema, select_list),
          std::move(items));
    }
    case TypeTag::kFunctionCallExp:
      return FunctionCallExp(
          expression->AsFunctionCallExpression().FuncName(), [&] {
            std::vector<Expression> args;
            args.reserve(expression->AsFunctionCallExpression().Args().size());
            for (const Expression& argument :
                 expression->AsFunctionCallExpression().Args()) {
              args.push_back(ResolveAliasInTree(argument, schema, select_list));
            }
            return args;
          }());
    case TypeTag::kArrayExp: {
      const auto& array = expression->AsArrayExpression();
      std::vector<Expression> elements;
      elements.reserve(array.Elements().size());
      for (const Expression& element : array.Elements()) {
        elements.push_back(ResolveAliasInTree(element, schema, select_list));
      }
      return ArrayExpressionExp(std::move(elements), array.ElementSqlType());
    }
    case TypeTag::kCastExp: {
      // Resolve aliases inside the cast's child (e.g. GROUP BY CAST(alias AS
      // INT64)); the CAST wrapper itself is preserved with its target type.
      const auto& cast = expression->AsCastExpression();
      return CastExpressionExp(
          ResolveAliasInTree(cast.Child(), schema, select_list),
          cast.TargetTypeName(), cast.ReturnNullOnError());
    }
    default:
      // Aggregates, subqueries and constants stay as-is.
      return expression;
  }
}

}  // namespace

std::shared_ptr<SelectStatement> ResolveGroupingAliases(
    const SelectStatement& statement, const Schema& input_schema) {
  const std::vector<NamedExpression>& select_list = statement.SelectList();
  if (select_list.empty()) {
    return nullptr;
  }
  bool changed = false;
  std::vector<Expression> group_by;
  group_by.reserve(statement.GroupBy().size());
  for (const Expression& key : statement.GroupBy()) {
    Expression resolved = key;
    if (key && key->Type() == TypeTag::kColumnValue) {
      const ColumnName& name = key->AsColumnValue().GetColumnName();
      // GoogleSQL grouping items may be a select-list alias or an ordinal
      // position; base columns take precedence over both.
      const bool unqualified = name.schema.empty() && name.name != "*";
      if (unqualified && !LocalColumnOffset(input_schema, name)) {
        if (const Expression* aliased =
                FindSelectAlias(select_list, name.name)) {
          resolved = *aliased;
          changed = true;
        } else if (name.name.find_first_not_of("0123456789") ==
                   std::string::npos) {
          try {
            const size_t ordinal = std::stoul(name.name);
            if (ordinal >= 1 && ordinal <= select_list.size()) {
              resolved = select_list[ordinal - 1].expression;
              changed = true;
            }
          } catch (const std::exception&) {
            // An out-of-range ordinal must keep its key: dropping it would
            // silently regroup the whole relation into one group.
            group_by.push_back(std::move(resolved));
            continue;
          }
        }
      }
    } else if (key) {
      resolved = ResolveAliasInTree(key, input_schema, select_list);
      if (!(resolved == key)) {
        changed = true;
      }
    }
    group_by.push_back(std::move(resolved));
  }
  Expression having =
      statement.Having()
          ? ResolveAliasInTree(statement.Having(), input_schema, select_list)
          : statement.Having();
  if (statement.Having() && !(having == statement.Having())) {
    changed = true;
  }
  if (!changed) {
    return nullptr;
  }
  auto adjusted = std::make_shared<SelectStatement>(statement);
  adjusted->SetGroupBy(std::move(group_by));
  if (statement.Having()) {
    adjusted->SetHaving(std::move(having));
  }
  return adjusted;
}

Value ProjectSubqueryRow(const Row& row, bool as_struct, const Schema* schema) {
  if (row.values_.empty()) {
    return {};
  }
  if (!as_struct) {
    return row[0];
  }
  if (row.values_.size() == 1) {
    const Value& only = row.values_[0];
    // A fully-NULL single-field struct is a scalar NULL.
    if (only.IsNull()) {
      return {};
    }
  }
  auto field_key = [&](size_t index) -> std::string {
    if (schema != nullptr && index < schema->ColumnCount()) {
      const std::string& name = schema->GetColumn(index).Name().name;
      if (!name.empty() && !name.starts_with("$expr")) {
        return name;
      }
    }
    return "f" + std::to_string(index + 1);
  };
  std::vector<std::pair<std::string, Value>> fields;
  fields.reserve(row.Count());
  for (size_t i = 0; i < row.Count(); ++i) {
    fields.emplace_back(field_key(i), row[i]);
  }
  return Value::Struct(std::move(fields));
}

double ElapsedMs(std::chrono::steady_clock::time_point begin) {
  return std::chrono::duration<double, std::milli>(
             std::chrono::steady_clock::now() - begin)
      .count();
}

namespace {

// Runtime-selected backing store for int64-keyed group maps: the flat
// open-addressing table by default, the node-based unordered_map under the
// TINYLAMB_DISABLE_FLAT_GROUP_MAP hatch.  One shape serves every use site.
template <typename Group>
class IntGroupMapAdapter {
 public:
  IntGroupMapAdapter() : use_flat_(true) {}
  explicit IntGroupMapAdapter(bool use_flat) : use_flat_(use_flat) {}

  std::pair<Group*, bool> TryEmplace(int64_t key) {
    if (use_flat_) {
      bool inserted = false;
      return {flat_.TryEmplace(key, &inserted), inserted};
    }
    auto [iter, inserted] = node_.try_emplace(key);
    return {&iter->second, inserted};
  }

  template <typename Fn>
  void ForEach(Fn&& fn) {
    if (use_flat_) {
      flat_.ForEach(std::forward<Fn>(fn));
      return;
    }
    for (auto& [key, group] : node_) {
      fn(key, group);
    }
  }

  void set_use_flat(bool value) { use_flat_ = value; }

 private:
  bool use_flat_;
  FlatIntKeyMap<Group> flat_;
  std::unordered_map<int64_t, Group> node_;
};
void CountStatementTablesImpl(  // NOLINT(misc-no-recursion)
    const SelectStatement& statement,
    std::unordered_map<std::string, size_t>* counts,
    const std::unordered_set<std::string>& inherited_ctes);

void CountExpressionTables(  // NOLINT(misc-no-recursion)
    const Expression& expression,
    std::unordered_map<std::string, size_t>* counts,
    const std::unordered_set<std::string>& visible_ctes) {
  if (!expression) {
    return;
  }
  if (expression->Type() == TypeTag::kQueryExp) {
    const QueryExpression& query = expression->AsQueryExpression();
    CountStatementTablesImpl(*query.Query(), counts, visible_ctes);
    CountExpressionTables(query.Test(), counts, visible_ctes);
    return;
  }
  for (const Expression& child : ExpressionChildren(expression)) {
    CountExpressionTables(child, counts, visible_ctes);
  }
}

void CountStatementTablesImpl(  // NOLINT(misc-no-recursion)
    const SelectStatement& statement,
    std::unordered_map<std::string, size_t>* counts,
    const std::unordered_set<std::string>& inherited_ctes) {
  std::unordered_set<std::string> visible_ctes = inherited_ctes;
  visible_ctes.reserve(inherited_ctes.size() + statement.WithQueries().size());
  for (const auto& [name, query] : statement.WithQueries()) {
    (void)query;
    visible_ctes.insert(name);
  }
  for (const auto& [name, query] : statement.WithQueries()) {
    (void)name;
    CountStatementTablesImpl(*query, counts, visible_ctes);
  }
  for (const SelectSource& source : statement.Sources()) {
    if (source.query) {
      CountStatementTablesImpl(*source.query, counts, visible_ctes);
    } else if (source.unnest) {
      // unnest has no base table
    } else if (!source.table.empty() && !visible_ctes.contains(source.table)) {
      ++(*counts)[source.table];
    }

    CountExpressionTables(source.join_condition, counts, visible_ctes);
    CountExpressionTables(source.unnest, counts, visible_ctes);
    if (source.sample.has_value()) {
      CountExpressionTables(source.sample->size, counts, visible_ctes);
      if (source.sample->repeatable_seed.has_value()) {
        CountExpressionTables(*source.sample->repeatable_seed, counts,
                              visible_ctes);
      }
      for (const Expression& part : source.sample->partition_by) {
        CountExpressionTables(part, counts, visible_ctes);
      }
    }
    if (const auto& search = source.vector_search; search.has_value()) {
      if (source.table.empty() && !search->table.empty() &&
          !visible_ctes.contains(search->table)) {
        ++(*counts)[search->table];
      }
      CountExpressionTables(search->query, counts, visible_ctes);
      CountExpressionTables(search->top_k, counts, visible_ctes);
      CountExpressionTables(search->ef_search, counts, visible_ctes);
    }
  }
  CountExpressionTables(statement.WhereClause(), counts, visible_ctes);
  for (const NamedExpression& item : statement.SelectList()) {
    CountExpressionTables(item.expression, counts, visible_ctes);
  }
  for (const Expression& expression : statement.GroupBy()) {
    CountExpressionTables(expression, counts, visible_ctes);
  }
  for (const Expression& expression : statement.DistinctOn()) {
    CountExpressionTables(expression, counts, visible_ctes);
  }
  CountExpressionTables(statement.Having(), counts, visible_ctes);
  CountExpressionTables(statement.Qualify(), counts, visible_ctes);
  for (const SelectStatement::OrderByTerm& term : statement.OrderBy()) {
    CountExpressionTables(term.expression, counts, visible_ctes);
  }
  for (const auto& branch : statement.UnionAll()) {
    if (branch != nullptr) {
      CountStatementTablesImpl(*branch, counts, visible_ctes);
    }
  }
  if (const auto& tree = statement.GetSetOperationTree(); tree != nullptr) {
    if (tree->first != nullptr) {
      CountStatementTablesImpl(*tree->first, counts, visible_ctes);
    }
    for (const auto& branch : tree->branches) {
      if (branch != nullptr) {
        CountStatementTablesImpl(*branch, counts, visible_ctes);
      }
    }
  }
}
}  // namespace

void CountStatementTables(  // NOLINT(misc-no-recursion)
    const SelectStatement& statement,
    std::unordered_map<std::string, size_t>* counts) {
  CountStatementTablesImpl(statement, counts, {});
}
bool ContainsOnlyUncorrelatedQueries(  // NOLINT(misc-no-recursion)
    TransactionContext& context, const Expression& expression,
    const CteMap& ctes) {
  if (!expression) {
    return true;
  }
  if (expression->Type() == TypeTag::kQueryExp) {
    const QueryExpression& query = expression->AsQueryExpression();
    return StatementUsesOnlyScopes(context, *query.Query(), {}, ctes) &&
           ContainsOnlyUncorrelatedQueries(context, query.Test(), ctes);
  }
  return std::ranges::all_of(
      ExpressionChildren(expression),
      [&](const Expression& child) {  // NOLINT(misc-no-recursion)
        return ContainsOnlyUncorrelatedQueries(context, child, ctes);
      });
}
namespace {
bool TableHasDirectSelectStarImpl(  // NOLINT(misc-no-recursion)
    const SelectStatement& statement, std::string_view table) {
  for (const NamedExpression& projection : statement.SelectList()) {
    if (projection.expression &&
        projection.expression->Type() == TypeTag::kColumnValue &&
        projection.expression->AsColumnValue().GetColumnName().name == "*") {
      const ColumnName& cn =
          projection.expression->AsColumnValue().GetColumnName();
      for (const SelectSource& source : statement.Sources()) {
        if (source.query != nullptr || source.unnest != nullptr ||
            !IdentifierEquals(source.table, table)) {
          continue;
        }
        const std::string& qual =
            source.alias.empty() ? source.table : source.alias;
        if (cn.schema.empty() || IdentifierEquals(cn.schema, qual) ||
            IdentifierEquals(cn.schema, source.table)) {
          return true;
        }
      }
    }
  }
  for (const SelectSource& source : statement.Sources()) {
    if (source.query && TableHasDirectSelectStarImpl(*source.query, table)) {
      return true;
    }
  }
  for (const auto& [name, query] : statement.WithQueries()) {
    (void)name;
    if (query && TableHasDirectSelectStarImpl(*query, table)) {
      return true;
    }
  }
  for (const auto& branch : statement.UnionAll()) {
    if (branch && TableHasDirectSelectStarImpl(*branch, table)) {
      return true;
    }
  }
  if (const auto& tree = statement.GetSetOperationTree(); tree != nullptr) {
    if (tree->first && TableHasDirectSelectStarImpl(*tree->first, table)) {
      return true;
    }
    for (const auto& branch : tree->branches) {
      if (branch && TableHasDirectSelectStarImpl(*branch, table)) {
        return true;
      }
    }
  }
  return false;
}
}  // namespace

void EnsureReusableProjections(TransactionContext& context,
                               ExecutionRuntime* runtime) {
  if (runtime == nullptr || runtime->root_statement == nullptr ||
      runtime->reusable_base_relations.empty() ||
      !runtime->reusable_projections.empty()) {
    return;
  }
  for (const std::string& table : runtime->reusable_base_relations) {
    StatusOr<std::shared_ptr<Table>> loaded = context.GetTable(table);
    if (!loaded.HasValue()) {
      continue;
    }
    const Schema& schema = loaded.Value()->GetSchema();
    if (TableHasDirectSelectStarImpl(*runtime->root_statement, table)) {
      std::vector<slot_t> all;
      all.reserve(schema.ColumnCount());
      for (slot_t i = 0; i < schema.ColumnCount(); ++i) {
        all.push_back(i);
      }
      runtime->reusable_projections[table] = std::move(all);
    } else {
      // A star over derived sources expands their outputs. The direct-star
      // check above handles stars that actually expand this base table.
      runtime->reusable_projections[table] = RequiredColumns(
          *runtime->root_statement, schema, /*ignore_star=*/true);
    }
  }
}

const std::vector<slot_t>* ReusableProjection(TransactionContext& context,
                                              std::string_view table) {
  if (context.execution_runtime() == nullptr) {
    return nullptr;
  }
  const auto found = context.execution_runtime()->reusable_projections.find(
      std::string(table));
  if (found == context.execution_runtime()->reusable_projections.end() ||
      found->second.empty()) {
    return nullptr;
  }
  return &found->second;
}

// A grouped CTE referenced by multiple inner joins only needs group keys in
// the union of their dimension domains. Read bounded, filtered dimensions on
// this snapshot; retain the joins and use an enclosure, not a replacement.
std::shared_ptr<SelectStatement> PushGroupedCteJoinDomains(
    TransactionContext& context, const SelectStatement& consumer,
    const std::string& name, const CteMap& ctes) {
  const auto& body = *consumer.WithQueries().at(name);
  if (consumer.IsRecursiveWith(name) || body.GroupBy().empty() ||
      body.IsGroupAll() || body.Distinct() || body.HasDistinctOn() ||
      body.HasLimit() || body.Offset() != 0 || ContainsQuery(body.Having()) ||
      body.Qualify() || !body.UnionAll().empty() ||
      body.GetSetOperationTree() || !body.WithQueries().empty() ||
      HasWindowFunctions(body) || StatementContainsVolatileFunction(body) ||
      ContainsQuery(body.WhereClause()) ||
      StatementContainsVolatileFunction(consumer)) {
    return nullptr;
  }
  for (const auto& [other, unused] : consumer.WithQueries()) {
    std::unordered_set<std::string> refs;
    CollectCteBodyOuterRefs(consumer, other, &refs);
    if (refs.contains(name)) {
      return nullptr;
    }
  }
  std::vector<Schema> body_schemas;
  body_schemas.reserve(body.Sources().size());
  for (const auto& source : body.Sources()) {
    if (source.unnest || source.sample || source.is_lateral) {
      return nullptr;
    }
    const auto& alias = source.alias.empty() ? source.table : source.alias;
    if (source.query) {
      std::vector<Column> columns;
      columns.reserve(source.query->SelectList().size());
      for (size_t i = 0; i < source.query->SelectList().size(); ++i) {
        const auto& item = source.query->SelectList()[i];
        if (!item.expression ||
            (item.expression->Type() == TypeTag::kColumnValue &&
             item.expression->AsColumnValue().GetColumnName().name == "*")) {
          return nullptr;
        }
        columns.emplace_back(ProjectionName(item, i), ValueType::kNull);
      }
      body_schemas.push_back(
          QualifySchema(Schema("", std::move(columns)), alias));
    } else if (auto cte = ctes.find(source.table); cte != ctes.end()) {
      body_schemas.push_back(QualifySchema(cte->second->schema, alias));
    } else {
      auto table = context.GetTable(source.table);
      if (!table.HasValue()) {
        return nullptr;
      }
      body_schemas.push_back(QualifySchema(table.Value()->GetSchema(), alias));
    }
  }
  for (const auto& schema : body_schemas) {
    for (size_t i = 0; i < schema.ColumnCount(); ++i) {
      for (size_t j = 0; j < i; ++j) {
        if (AliasEquals(schema.GetColumn(i).Name().name,
                        schema.GetColumn(j).Name().name)) {
          return nullptr;
        }
      }
    }
  }
  const auto binding = [&](const ColumnName& column)
      -> std::optional<std::pair<size_t, size_t>> {
    std::optional<std::pair<size_t, size_t>> result;
    for (size_t i = 0; i < body_schemas.size(); ++i) {
      if (auto slot = LocalColumnOffset(body_schemas[i], column)) {
        if (result) {
          return std::nullopt;
        }
        result = std::pair(i, *slot);
      }
    }
    return result;
  };
  for (size_t key_index = 0; key_index < body.SelectList().size();
       ++key_index) {
    const auto& key = body.SelectList()[key_index].expression;
    if (!key || key->Type() != TypeTag::kColumnValue) {
      continue;
    }
    const auto owner = binding(key->AsColumnValue().GetColumnName());
    if (!owner || std::ranges::none_of(body.GroupBy(), [&](const auto& group) {
          return group && group->Type() == TypeTag::kColumnValue &&
                 binding(group->AsColumnValue().GetColumnName()) == owner;
        })) {
      continue;
    }
    const auto& key_meta = body_schemas[owner->first].GetColumn(owner->second);
    if (key_meta.Type() != ValueType::kInt64 || key_meta.IsUnsigned()) {
      continue;
    }
    const std::string output =
        ProjectionName(body.SelectList()[key_index], key_index);
    size_t names = 0;
    for (size_t i = 0; i < body.SelectList().size(); ++i) {
      names += static_cast<size_t>(
          AliasEquals(ProjectionName(body.SelectList()[i], i), output));
    }
    if (names != 1) {
      continue;
    }
    size_t uses = 0;
    std::optional<int64_t> lower, upper;
    const std::function<bool(const SelectStatement&, bool)> collect =
        [&](const SelectStatement& part, bool root) {
          if ((!root && !part.WithQueries().empty()) ||
              !part.UnionAll().empty() || part.GetSetOperationTree() ||
              ContainsQuery(part.WhereClause()) ||
              ContainsQuery(part.Having()) || ContainsQuery(part.Qualify()) ||
              std::ranges::any_of(part.SelectList(),
                                  [](const auto& item) {
                                    return ContainsQuery(item.expression);
                                  }) ||
              std::ranges::any_of(part.OrderBy(),
                                  [](const auto& term) {
                                    return ContainsQuery(term.expression);
                                  }) ||
              std::ranges::any_of(part.GroupBy(), ContainsQuery)) {
            return false;
          }
          for (const auto& source : part.Sources()) {
            if (source.unnest || source.is_lateral || source.sample ||
                source.from_nested_join || !source.using_columns.empty() ||
                ContainsQuery(source.join_condition) ||
                (source.join_type != JoinType::kInner &&
                 source.join_type != JoinType::kCross)) {
              return false;
            }
            if (source.query && !collect(*source.query, false)) {
              return false;
            }
          }
          for (size_t site = 0; site < part.Sources().size(); ++site) {
            const auto& source = part.Sources()[site];
            if (source.query || source.table != name) {
              continue;
            }
            ++uses;
            std::vector<Relation> schemas(part.Sources().size());
            std::vector<std::shared_ptr<Table>> tables(part.Sources().size());
            for (size_t i = 0; i < part.Sources().size(); ++i) {
              const auto& input = part.Sources()[i];
              if (input.query) {
                return false;
              }
              const auto& alias =
                  input.alias.empty() ? input.table : input.alias;
              if (auto cte = ctes.find(input.table); cte != ctes.end()) {
                schemas[i].schema = QualifySchema(cte->second->schema, alias);
              } else if (input.table == name) {
                std::vector<Column> columns;
                columns.reserve(body.SelectList().size());
                for (size_t c = 0; c < body.SelectList().size(); ++c) {
                  columns.emplace_back(ProjectionName(body.SelectList()[c], c),
                                       ValueType::kNull);
                }
                schemas[i].schema =
                    QualifySchema(Schema("", std::move(columns)), alias);
              } else {
                if (consumer.WithQueries().contains(input.table)) {
                  return false;
                }
                auto table = context.GetTable(input.table);
                if (!table.HasValue()) {
                  return false;
                }
                tables[i] = table.MoveValue();
                schemas[i].schema =
                    QualifySchema(tables[i]->GetSchema(), alias);
              }
            }
            auto terms = SplitConjuncts(part.WhereClause());
            for (const auto& input : part.Sources()) {
              auto on = SplitConjuncts(input.join_condition);
              terms.insert(terms.end(), on.begin(), on.end());
            }
            const auto predicates =
                AnalyzePredicates(CombineConjuncts(terms), schemas);
            bool bounded = false;
            for (const auto& predicate : predicates) {
              if (!predicate.resolved || predicate.contains_query ||
                  predicate.sources.size() != 2 ||
                  !predicate.sources.contains(site) ||
                  !IsColumnEqualityPredicate(predicate.expression) ||
                  predicate.expression->AsBinaryExpression().Op() !=
                      BinaryOperation::kEquals) {
                continue;
              }
              const auto& equality = predicate.expression->AsBinaryExpression();
              const ColumnName* lhs =
                  &equality.Left()->AsColumnValue().GetColumnName();
              const ColumnName* rhs =
                  &equality.Right()->AsColumnValue().GetColumnName();
              if (!LocalColumnOffset(schemas[site].schema, *lhs)) {
                std::swap(lhs, rhs);
              }
              if (!AliasEquals(lhs->name, output)) {
                continue;
              }
              size_t dimension = *predicate.sources.begin();
              if (dimension == site) {
                dimension = *std::next(predicate.sources.begin());
              }
              if (!tables[dimension]) {
                continue;
              }
              auto stats = context.GetStats(part.Sources()[dimension].table);
              if (!stats.HasValue() || stats.Value()->Rows() > 100000) {
                continue;
              }
              const auto offset =
                  LocalColumnOffset(schemas[dimension].schema, *rhs);
              if (!offset) {
                continue;
              }
              const auto& column = schemas[dimension].schema.GetColumn(*offset);
              if (column.Type() != ValueType::kInt64 || column.IsUnsigned()) {
                continue;
              }
              std::vector<Expression> local;
              local.reserve(predicates.size());
              std::vector<slot_t> projection{static_cast<slot_t>(*offset)};
              for (const auto& filter : predicates) {
                if (filter.resolved && !filter.contains_query &&
                    filter.sources.size() == 1 &&
                    filter.sources.contains(dimension) &&
                    SafeToReduceEvaluationCountWithSchema(
                        filter.expression, schemas[dimension].schema)) {
                  local.push_back(filter.expression);
                  for (const auto& ref : filter.expression->TouchedColumns()) {
                    if (auto pos =
                            LocalColumnOffset(schemas[dimension].schema, ref)) {
                      projection.push_back(static_cast<slot_t>(*pos));
                    }
                  }
                }
              }
              if (local.empty()) {
                continue;
              }
              std::ranges::sort(projection);
              projection.erase(
                  std::unique(projection.begin(), projection.end()),
                  projection.end());
              const auto projected = static_cast<size_t>(std::distance(
                  projection.begin(),
                  std::ranges::find(projection, static_cast<slot_t>(*offset))));
              auto loaded = LoadSource(context, part.Sources()[dimension],
                                       nullptr, {}, &projection, &local);
              if (!loaded.HasValue() || loaded.Value().HasSpill() ||
                  loaded.Value().HasColumnarOnly() ||
                  loaded.Value().InMemoryRows().size() > 100000) {
                return false;
              }
              for (const auto& row : loaded.Value().InMemoryRows()) {
                const auto& value = row[projected];
                if (value.IsNull()) {
                  continue;
                }
                if (value.type != ValueType::kInt64 || value.IsUnsigned()) {
                  return false;
                }
                const int64_t raw = value.value.int_value;
                lower = lower ? std::min(*lower, raw) : raw;
                upper = upper ? std::max(*upper, raw) : raw;
              }
              bounded = true;
              break;
            }
            if (!bounded) {
              return false;
            }
          }
          return true;
        };
    if (!collect(consumer, true) || uses < 2) {
      continue;
    }
    Expression restriction = ConstantValueExp(Value(0));
    if (lower && upper) {
      restriction = BinaryExpressionExp(
          BinaryExpressionExp(key, BinaryOperation::kGreaterThanEquals,
                              ConstantValueExp(Value(*lower))),
          BinaryOperation::kAnd,
          BinaryExpressionExp(key, BinaryOperation::kLessThanEquals,
                              ConstantValueExp(Value(*upper))));
    }
    auto rewritten = std::make_shared<SelectStatement>(body);
    auto terms = SplitConjuncts(body.WhereClause());
    terms.push_back(restriction);
    rewritten->SetWhereClause(CombineConjuncts(terms));
    return rewritten;
  }
  return nullptr;
}

// A shared grouped CTE can discard groups outside the union of the keys
// requested by all its consumers. Restrict only direct, signed integer group
// keys and keep every consumer's original predicate above the CTE.
std::shared_ptr<SelectStatement> PushSharedGroupedCtePredicates(
    TransactionContext& context, const SelectStatement& consumer,
    const std::string& name) {
  if (consumer.Sources().size() < 2 || !consumer.WhereClause() ||
      ContainsQuery(consumer.WhereClause()) ||
      ContainsQuery(consumer.Having()) || ContainsQuery(consumer.Qualify()) ||
      !consumer.UnionAll().empty() || consumer.GetSetOperationTree() ||
      consumer.IsRecursiveWith(name) ||
      std::ranges::any_of(
          consumer.SelectList(),
          [](const auto& item) { return ContainsQuery(item.expression); }) ||
      std::ranges::any_of(consumer.GroupBy(), ContainsQuery) ||
      std::ranges::any_of(consumer.OrderBy(), [](const auto& term) {
        return ContainsQuery(term.expression);
      })) {
    return nullptr;
  }
  for (const auto& source : consumer.Sources()) {
    if (!consumer.WithQueries().contains(source.table) || source.query ||
        source.unnest || source.sample || source.is_lateral ||
        source.from_nested_join || !source.using_columns.empty() ||
        (source.join_type != JoinType::kCross &&
         source.join_type != JoinType::kInner) ||
        ContainsQuery(source.join_condition)) {
      return nullptr;
    }
  }
  if (std::ranges::count_if(consumer.Sources(), [&](const auto& source) {
        return source.table == name;
      }) < 2) {
    return nullptr;
  }
  for (const auto& [other, unused] : consumer.WithQueries()) {
    std::unordered_set<std::string> referenced;
    CollectCteBodyOuterRefs(consumer, other, &referenced);
    if (referenced.contains(name)) {
      return nullptr;
    }
  }
  const auto& body = *consumer.WithQueries().at(name);
  std::vector<const SelectStatement*> parts{&body};
  parts.reserve(1 + body.UnionAll().size());
  for (size_t i = 0; i < body.UnionAll().size(); ++i) {
    const auto match = body.MatchFor(i);
    if (match.by_name || match.corresponding || !match.columns.empty() ||
        (i < body.SetOperationKinds().size() &&
         body.SetOperationKinds()[i] != SetOperationKind::kUnionAll)) {
      return nullptr;
    }
    parts.push_back(body.UnionAll()[i].get());
  }
  for (const auto* part : parts) {
    if (part == nullptr || part->HasLimit() || part->Offset() != 0 ||
        part->HasDistinctOn() ||
        (part->Having() &&
         (part->GroupBy().empty() || ContainsQuery(part->Having()))) ||
        part->Qualify() || part->IsGroupAll() ||
        (part->GroupBy().empty() &&
         std::ranges::any_of(part->SelectList(),
                             [](const auto& item) {
                               return ContainsAggregate(item.expression);
                             })) ||
        (part != &body && !part->UnionAll().empty()) ||
        (part->GetSetOperationTree() && part->GetSetOperationTree()->grouped) ||
        !part->WithQueries().empty() || HasWindowFunctions(*part) ||
        StatementContainsVolatileFunction(*part) ||
        ContainsQuery(part->WhereClause()) ||
        part->SelectList().size() != body.SelectList().size() ||
        std::ranges::any_of(
            part->SelectList(),
            [](const auto& item) { return ContainsQuery(item.expression); }) ||
        std::ranges::any_of(part->Sources(), [&](const auto& source) {
          return (source.query && part->Sources().size() != 1) ||
                 source.unnest || source.sample || source.is_lateral ||
                 consumer.WithQueries().contains(source.table) ||
                 ContainsQuery(source.join_condition);
        })) {
      return nullptr;
    }
  }
  std::vector<std::shared_ptr<SelectStatement>> rewritten;
  rewritten.reserve(parts.size());
  for (const auto* part : parts) {
    rewritten.push_back(std::make_shared<SelectStatement>(*part));
  }
  bool changed = false;
  for (size_t slot = 0; slot < body.SelectList().size(); ++slot) {
    const auto output = ProjectionName(body.SelectList()[slot], slot);
    size_t name_matches = 0;
    for (size_t item_idx = 0; item_idx < body.SelectList().size(); ++item_idx) {
      if (AliasEquals(ProjectionName(body.SelectList()[item_idx], item_idx),
                      output)) {
        ++name_matches;
      }
    }
    if (name_matches != 1) {
      continue;
    }
    bool valid = true;
    for (const auto* part : parts) {
      const auto& key = part->SelectList()[slot].expression;
      // Frontend binding can qualify the projection before GROUP BY. Compare
      // resolved owners rather than the spelling of their column references.
      const auto owner_of =
          [&](const ColumnName& column) -> std::optional<size_t> {
        std::optional<size_t> owner;
        for (size_t i = 0; i < part->Sources().size(); ++i) {
          const auto& source = part->Sources()[i];
          const auto& alias =
              source.alias.empty() ? source.table : source.alias;
          if (!column.schema.empty() && !AliasEquals(column.schema, alias)) {
            continue;
          }
          size_t matches = 0;
          if (source.query) {
            for (size_t j = 0; j < source.query->SelectList().size(); ++j) {
              matches +=
                  AliasEquals(ProjectionName(source.query->SelectList()[j], j),
                              column.name)
                      ? 1
                      : 0;
            }
          } else {
            auto table = context.GetTable(source.table);
            if (!table.HasValue()) {
              return std::nullopt;
            }
            const auto& schema = table.Value()->GetSchema();
            for (size_t j = 0; j < schema.ColumnCount(); ++j) {
              matches +=
                  AliasEquals(schema.GetColumn(j).Name().name, column.name) ? 1
                                                                            : 0;
            }
          }
          if (matches > 1 || (matches == 1 && owner)) {
            return std::nullopt;
          }
          if (matches == 1) {
            owner = i;
          }
        }
        return owner;
      };
      if (!key || key->Type() != TypeTag::kColumnValue ||
          (!part->GroupBy().empty() &&
           std::ranges::none_of(part->GroupBy(), [&](const auto& group) {
             if (!group || group->Type() != TypeTag::kColumnValue) {
               return false;
             }
             const auto& lhs = key->AsColumnValue().GetColumnName();
             const auto& rhs = group->AsColumnValue().GetColumnName();
             if (!AliasEquals(lhs.name, rhs.name)) {
               return false;
             }
             const auto owner = owner_of(lhs);
             return owner && owner == owner_of(rhs);
           }))) {
        valid = false;
        break;
      }
      size_t matches = 0;
      bool integer = false;
      for (const auto& source : part->Sources()) {
        if (source.query) {
          // Infer a direct derived key from every positional UNION branch.
          // Restricting the grouping input is safe even when a deeper LIMIT
          // prevents the existing derived-boundary rewrite from pushing it on.
          const auto& column = key->AsColumnValue().GetColumnName();
          if (!column.schema.empty() &&
              !AliasEquals(column.schema, source.alias)) {
            continue;
          }
          const auto& derived = *source.query;
          std::optional<size_t> derived_slot;
          for (size_t j = 0; j < derived.SelectList().size(); ++j) {
            if (AliasEquals(ProjectionName(derived.SelectList()[j], j),
                            column.name)) {
              ++matches;
              derived_slot = j;
            }
          }
          if (!derived_slot || matches != 1) {
            valid = false;
            break;
          }
          std::vector<const SelectStatement*> branches{&derived};
          branches.reserve(1 + derived.UnionAll().size());
          for (size_t j = 0; j < derived.UnionAll().size(); ++j) {
            const auto match = derived.MatchFor(j);
            if (match.by_name || match.corresponding ||
                !match.columns.empty()) {
              valid = false;
            }
            branches.push_back(derived.UnionAll()[j].get());
          }
          integer = true;
          for (const auto* branch : branches) {
            if (branch == nullptr || !branch->WithQueries().empty() ||
                (branch->GetSetOperationTree() &&
                 branch->GetSetOperationTree()->grouped) ||
                (branch != &derived && !branch->UnionAll().empty()) ||
                branch->SelectList().size() != derived.SelectList().size()) {
              integer = false;
              break;
            }
            const auto& expression =
                branch->SelectList()[*derived_slot].expression;
            if (!expression || expression->Type() != TypeTag::kColumnValue) {
              integer = false;
              break;
            }
            size_t base_matches = 0;
            bool base_integer = false;
            for (const auto& base : branch->Sources()) {
              if (base.query || base.unnest ||
                  consumer.WithQueries().contains(base.table)) {
                integer = false;
                break;
              }
              auto base_table = context.GetTable(base.table);
              if (!base_table.HasValue()) {
                integer = false;
                break;
              }
              const auto base_schema =
                  QualifySchema(base_table.Value()->GetSchema(),
                                base.alias.empty() ? base.table : base.alias);
              if (const auto offset = LocalColumnOffset(
                      base_schema,
                      expression->AsColumnValue().GetColumnName())) {
                ++base_matches;
                const auto& meta = base_schema.GetColumn(*offset);
                base_integer =
                    meta.Type() == ValueType::kInt64 && !meta.IsUnsigned();
              }
            }
            integer &= base_matches == 1 && base_integer;
          }
          continue;
        }
        auto table = context.GetTable(source.table);
        if (!table.HasValue()) {
          valid = false;
          break;
        }
        auto schema =
            QualifySchema(table.Value()->GetSchema(),
                          source.alias.empty() ? source.table : source.alias);
        if (const auto offset = LocalColumnOffset(
                schema, key->AsColumnValue().GetColumnName())) {
          ++matches;
          const auto& column = schema.GetColumn(*offset);
          integer = column.Type() == ValueType::kInt64 && !column.IsUnsigned();
        }
      }
      valid &= matches == 1 && integer;
    }
    if (!valid) {
      continue;
    }
    std::vector<int64_t> values;
    values.reserve(consumer.Sources().size());
    for (const auto& source : consumer.Sources()) {
      if (source.table != name) {
        continue;
      }
      std::optional<int64_t> value;
      const auto& alias = source.alias.empty() ? source.table : source.alias;
      for (const auto& term : SplitConjuncts(consumer.WhereClause())) {
        if (!term || term->Type() != TypeTag::kBinaryExp ||
            term->AsBinaryExpression().Op() != BinaryOperation::kEquals) {
          continue;
        }
        const auto& binary = term->AsBinaryExpression();
        Expression column = binary.Left(), literal = binary.Right();
        if (column->Type() != TypeTag::kColumnValue) {
          std::swap(column, literal);
        }
        if (column->Type() != TypeTag::kColumnValue) {
          continue;
        }
        const auto& target = column->AsColumnValue().GetColumnName();
        if (!AliasEquals(target.schema, alias) ||
            !AliasEquals(target.name, output) ||
            !literal->TouchedColumns().empty() || ContainsQuery(literal) ||
            ContainsAggregate(literal) || ContainsVolatileCall(literal)) {
          continue;
        }
        auto evaluated = literal->TryEvaluate(Row(), Schema());
        if (evaluated.HasValue() && !evaluated.Value().IsNull() &&
            evaluated.Value().type == ValueType::kInt64 &&
            !evaluated.Value().IsUnsigned()) {
          value = evaluated.Value().value.int_value;
          break;
        }
      }
      if (!value) {
        valid = false;
        break;
      }
      values.push_back(*value);
    }
    if (!valid) {
      continue;
    }
    std::ranges::sort(values);
    values.erase(std::unique(values.begin(), values.end()), values.end());
    for (auto& part : rewritten) {
      Expression restriction;
      for (const auto value : values) {
        auto equality = BinaryExpressionExp(part->SelectList()[slot].expression,
                                            BinaryOperation::kEquals,
                                            ConstantValueExp(Value(value)));
        restriction = restriction
                          ? BinaryExpressionExp(restriction,
                                                BinaryOperation::kOr, equality)
                          : equality;
      }
      auto terms = SplitConjuncts(part->WhereClause());
      terms.push_back(restriction);
      part->SetWhereClause(CombineConjuncts(terms));
      if (part->Sources().size() == 1 && part->Sources()[0].query != nullptr &&
          !values.empty()) {
        const auto& src = part->Sources()[0];
        const auto& derived = *src.query;
        const auto& col_name = part->SelectList()[slot]
                                   .expression->AsColumnValue()
                                   .GetColumnName();
        std::optional<size_t> d_slot;
        if (col_name.schema.empty() ||
            AliasEquals(col_name.schema, src.alias)) {
          for (size_t j = 0; j < derived.SelectList().size(); ++j) {
            if (AliasEquals(ProjectionName(derived.SelectList()[j], j),
                            col_name.name)) {
              d_slot = j;
              break;
            }
          }
        }
        bool can_push_sub = d_slot.has_value() && !part->Having() &&
                            !part->Distinct() && !part->HasDistinctOn() &&
                            !derived.HasDistinctOn() && !derived.HasLimit() &&
                            derived.Offset() == 0 && !derived.Qualify() &&
                            !derived.IsGroupAll() &&
                            !HasWindowFunctions(derived);
        const bool derived_is_union = !derived.UnionAll().empty();
        if (can_push_sub && derived_is_union) {
          can_push_sub =
              (derived.GetSetOperationTree() == nullptr ||
               !derived.GetSetOperationTree()->grouped) &&
              !derived.Having() && derived.WithQueries().empty() &&
              !derived.UnionByName() &&
              std::ranges::all_of(derived.SetOperationKinds(),
                                  [](SetOperationKind kind) {
                                    return kind == SetOperationKind::kUnion ||
                                           kind == SetOperationKind::kUnionAll;
                                  });
          for (size_t j = 0; can_push_sub && j < derived.UnionAll().size();
               ++j) {
            const auto match = derived.MatchFor(j);
            const auto& branch = derived.UnionAll()[j];
            if (match.by_name || match.corresponding ||
                !match.columns.empty() || !branch ||
                !branch->WithQueries().empty() || !branch->UnionAll().empty() ||
                branch->GetSetOperationTree() || branch->Having() ||
                branch->HasDistinctOn() || branch->Qualify() ||
                branch->HasLimit() || branch->Offset() != 0 ||
                branch->IsGroupAll() || HasWindowFunctions(*branch) ||
                branch->SelectList().size() != derived.SelectList().size()) {
              can_push_sub = false;
            }
          }
        } else if (can_push_sub && derived.GetSetOperationTree()) {
          can_push_sub = false;
        }
        auto can_push_branch = [&](const SelectStatement& branch) -> bool {
          if (branch.HasDistinctOn() || *d_slot >= branch.SelectList().size()) {
            return false;
          }
          const Expression& b_expr = branch.SelectList()[*d_slot].expression;
          if (!b_expr || b_expr->Type() != TypeTag::kColumnValue) {
            return false;
          }
          if (branch.GroupBy().empty()) {
            return !branch.Having() &&
                   std::ranges::none_of(
                       branch.SelectList(), [](const auto& it) {
                         return ContainsAggregate(it.expression);
                       });
          }
          const auto& e_col = b_expr->AsColumnValue().GetColumnName();
          return std::ranges::any_of(
              branch.GroupBy(), [&](const Expression& gb) {
                if (!gb || gb->Type() != TypeTag::kColumnValue) {
                  return false;
                }
                const auto& gb_col = gb->AsColumnValue().GetColumnName();
                return AliasEquals(gb_col.name, e_col.name) &&
                       (e_col.schema.empty() || gb_col.schema.empty() ||
                        AliasEquals(gb_col.schema, e_col.schema));
              });
        };
        if (can_push_sub) {
          can_push_sub = can_push_branch(derived);
          if (can_push_sub && derived_is_union) {
            for (const auto& branch : derived.UnionAll()) {
              if (!can_push_branch(*branch)) {
                can_push_sub = false;
                break;
              }
            }
          }
        }
        if (can_push_sub) {
          auto add_domain_filter = [&](SelectStatement& target) {
            const Expression& b_expr = target.SelectList()[*d_slot].expression;
            Expression sub_rest;
            for (const auto value : values) {
              auto eq = BinaryExpressionExp(b_expr, BinaryOperation::kEquals,
                                            ConstantValueExp(Value(value)));
              sub_rest = sub_rest ? BinaryExpressionExp(
                                        sub_rest, BinaryOperation::kOr, eq)
                                  : eq;
            }
            auto sub_terms = SplitConjuncts(target.WhereClause());
            sub_terms.push_back(sub_rest);
            target.SetWhereClause(CombineConjuncts(sub_terms));
          };
          auto copied_derived = std::make_shared<SelectStatement>(derived);
          add_domain_filter(*copied_derived);
          if (derived_is_union) {
            const std::vector<SetOperationKind> kinds =
                derived.SetOperationKinds();
            const std::vector<SetOperationMatch> matches = derived.Matches();
            std::vector<std::shared_ptr<SelectStatement>> updated_branches;
            updated_branches.reserve(derived.UnionAll().size());
            for (const auto& branch : derived.UnionAll()) {
              auto copied_branch = std::make_shared<SelectStatement>(*branch);
              add_domain_filter(*copied_branch);
              updated_branches.push_back(std::move(copied_branch));
            }
            copied_derived->ClearUnionAll();
            copied_derived->SetSetOperationTree(nullptr);
            for (size_t j = 0; j < updated_branches.size(); ++j) {
              copied_derived->AddSetOperation(
                  j < kinds.size() ? kinds[j] : SetOperationKind::kUnionAll,
                  std::move(updated_branches[j]),
                  j < matches.size() ? matches[j] : SetOperationMatch{});
            }
          }
          SelectSource updated_src = src;
          updated_src.query = std::move(copied_derived);
          part->SetSources({std::move(updated_src)});
        }
      }
    }
    changed = true;
  }
  if (!changed) {
    return nullptr;
  }
  auto result = rewritten.front();
  result->ClearUnionAll();
  result->SetSetOperationTree(nullptr);
  for (size_t i = 1; i < rewritten.size(); ++i) {
    result->AddSetOperation(SetOperationKind::kUnionAll, rewritten[i]);
  }
  return result;
}

namespace {

void CollapseDistinctInequalitySelfJoin(
    TransactionContext* context, const SelectStatement& consumer,
    const std::shared_ptr<SelectStatement>& grouped) {
  if (context == nullptr || grouped == nullptr ||
      grouped->Sources().size() != 2 || grouped->GroupBy().size() != 1 ||
      grouped->SelectList().size() != 1 || grouped->Having() ||
      grouped->Qualify()) {
    return;
  }
  const SelectSource& s0 = grouped->Sources()[0];
  const SelectSource& s1 = grouped->Sources()[1];
  auto plain_inner_source = [](const SelectSource& src) {
    return !src.table.empty() && !src.query && !src.unnest && !src.is_lateral &&
           !src.from_nested_join && src.using_columns.empty() && !src.sample &&
           (src.join_type == JoinType::kCross ||
            src.join_type == JoinType::kInner);
  };
  if (!plain_inner_source(s0) || !plain_inner_source(s1) ||
      !IdentifierEquals(s0.table, s1.table)) {
    return;
  }
  for (const auto& entry : consumer.WithQueries()) {
    if (IdentifierEquals(entry.first, s0.table)) {
      return;
    }
  }
  const std::string a0 = s0.alias.empty() ? s0.table : s0.alias;
  const std::string a1 = s1.alias.empty() ? s1.table : s1.alias;
  if (IdentifierEquals(a0, a1)) {
    return;
  }
  auto table_or = context->GetTable(s0.table);
  if (!table_or.HasValue() || table_or.Value() == nullptr) {
    return;
  }
  const Schema& base_schema = table_or.Value()->GetSchema();
  const Schema schema0 = QualifySchema(base_schema, a0);
  const Schema schema1 = QualifySchema(base_schema, a1);

  std::vector<Expression> conjuncts = SplitConjuncts(grouped->WhereClause());
  if (s0.join_condition) {
    auto c0 = SplitConjuncts(s0.join_condition);
    conjuncts.insert(conjuncts.end(), c0.begin(), c0.end());
  }
  if (s1.join_condition) {
    auto c1 = SplitConjuncts(s1.join_condition);
    conjuncts.insert(conjuncts.end(), c1.begin(), c1.end());
  }
  if (conjuncts.size() != 2) {
    return;
  }

  auto resolve_unique_side = [&](const Expression& expr, bool* is_left_side,
                                 slot_t* base_slot) -> bool {
    if (!expr || expr->Type() != TypeTag::kColumnValue) {
      return false;
    }
    const ColumnName& col = expr->AsColumnValue().GetColumnName();
    const auto m0 = LocalColumnOffset(schema0, col);
    const auto m1 = LocalColumnOffset(schema1, col);
    if (m0.has_value() == m1.has_value()) {
      return false;
    }
    *is_left_side = m0.has_value();
    *base_slot = static_cast<slot_t>(m0.has_value() ? *m0 : *m1);
    return true;
  };

  std::optional<slot_t> eq_slot;
  std::optional<slot_t> neq_slot;
  for (const Expression& term : conjuncts) {
    if (!term || term->Type() != TypeTag::kBinaryExp) {
      return;
    }
    const auto& bin = term->AsBinaryExpression();
    bool lhs_side0 = false;
    bool rhs_side0 = false;
    slot_t lhs_col = 0;
    slot_t rhs_col = 0;
    if (!resolve_unique_side(bin.Left(), &lhs_side0, &lhs_col) ||
        !resolve_unique_side(bin.Right(), &rhs_side0, &rhs_col) ||
        lhs_side0 == rhs_side0 || lhs_col != rhs_col) {
      return;
    }
    if (bin.Op() == BinaryOperation::kEquals && !eq_slot.has_value()) {
      eq_slot = lhs_col;
    } else if (bin.Op() == BinaryOperation::kNotEquals &&
               !neq_slot.has_value()) {
      neq_slot = lhs_col;
    } else {
      return;
    }
  }
  if (!eq_slot.has_value() || !neq_slot.has_value() ||
      *neq_slot >= base_schema.ColumnCount() ||
      *eq_slot >= base_schema.ColumnCount()) {
    return;
  }
  const ValueType neq_type = base_schema.GetColumn(*neq_slot).Type();
  if (neq_type != ValueType::kInt64 && neq_type != ValueType::kDate) {
    return;
  }

  bool dummy_side0 = false;
  slot_t sel_slot = 0;
  slot_t grp_slot = 0;
  if (!resolve_unique_side(grouped->SelectList()[0].expression, &dummy_side0,
                           &sel_slot) ||
      !resolve_unique_side(grouped->GroupBy()[0], &dummy_side0, &grp_slot) ||
      sel_slot != *eq_slot || grp_slot != *eq_slot) {
    return;
  }

  std::string out_name = ProjectionName(grouped->SelectList()[0], 0);
  Expression key_expr = ColumnValueExp(
      ColumnName(a0, base_schema.GetColumn(*eq_slot).Name().name));
  Expression val_expr = ColumnValueExp(
      ColumnName(a0, base_schema.GetColumn(*neq_slot).Name().name));

  SelectSource single = s0;
  single.join_type = JoinType::kCross;
  single.join_condition.reset();
  grouped->SetSources({std::move(single)});
  grouped->SetSelectList({NamedExpression(out_name, key_expr)});
  grouped->SetGroupBy({key_expr});
  grouped->SetWhereClause(BinaryExpressionExp(
      UnaryExpressionExp(key_expr, UnaryOperation::kIsNotNull),
      BinaryOperation::kAnd,
      UnaryExpressionExp(val_expr, UnaryOperation::kIsNotNull)));
  grouped->SetHaving(BinaryExpressionExp(
      AggregateExpressionExp(AggregationType::kMin, val_expr),
      BinaryOperation::kNotEquals,
      AggregateExpressionExp(AggregationType::kMax, val_expr)));
}

}  // namespace

std::shared_ptr<SelectStatement> GroupPresenceOnlyCte(
    const SelectStatement& consumer, const std::string& name,
    TransactionContext* context) {
  const auto found = consumer.WithQueries().find(name);
  if (found == consumer.WithQueries().end() || !found->second ||
      consumer.IsRecursiveWith(name)) {
    return nullptr;
  }
  const auto& body = *found->second;
  if (body.Sources().size() < 2 || !body.GroupBy().empty() ||
      body.IsGroupAll() || body.Having() || body.Qualify() || body.Distinct() ||
      body.HasLimit() || body.Offset() != 0 || !body.OrderBy().empty() ||
      !body.WithQueries().empty() || !body.UnionAll().empty() ||
      body.GetSetOperationTree() || HasWindowFunctions(body) ||
      ContainsQuery(body.WhereClause()) ||
      std::ranges::any_of(body.Sources(),
                          [](const auto& source) {
                            return source.query || source.unnest ||
                                   source.sample || source.is_lateral ||
                                   source.from_nested_join ||
                                   ContainsQuery(source.join_condition);
                          }) ||
      StatementContainsVolatileFunction(body)) {
    return nullptr;
  }
  std::vector<Column> columns;
  columns.reserve(body.SelectList().size());
  std::unordered_set<std::string> output_names;
  output_names.reserve(body.SelectList().size());
  for (size_t i = 0; i < body.SelectList().size(); ++i) {
    const auto& item = body.SelectList()[i];
    if (!item.expression || item.expression->Type() != TypeTag::kColumnValue ||
        item.expression->AsColumnValue().GetColumnName().name == "*") {
      return nullptr;
    }
    const auto output = ProjectionName(item, i);
    if (!output_names.insert(AsciiToLower(output)).second) {
      return nullptr;
    }
    columns.emplace_back(output, ValueType::kNull);
  }
  if (columns.empty()) {
    return nullptr;
  }
  bool safe = true;
  size_t sites = 0;
  std::vector<bool> needed(columns.size(), false);
  std::function<void(const SelectStatement&, bool, size_t)> visit;
  std::function<void(const Expression&, size_t)> visit_expression;
  visit_expression = [&](const Expression& expression, size_t depth) {
    if (!expression || !safe) {
      return;
    }
    if (depth > 64) {
      safe = false;
      return;
    }
    if (expression->Type() == TypeTag::kQueryExp) {
      const auto& query = expression->AsQueryExpression();
      if (query.Query()) {
        visit(*query.Query(),
              !query.ArrayResult() &&
                  (query.Exists() ||
                   (query.Test() && query.Mode() == QuantifierMode::kIn)),
              depth + 1);
      }
      visit_expression(query.Test(), depth + 1);
      return;
    }
    for (const auto& child : ExpressionChildren(expression)) {
      visit_expression(child, depth + 1);
    }
  };
  visit = [&](const SelectStatement& query, bool presence, size_t depth) {
    if (!safe) {
      return;
    }
    if (depth > 64 || (&query != &consumer && !query.WithQueries().empty())) {
      safe = false;
      return;
    }
    // Grouping, windows and row-count boundaries observe multiplicity. An IN
    // subquery nested inside one is still visited with its own presence proof.
    presence =
        presence && query.GroupBy().empty() && !query.IsGroupAll() &&
        !query.Having() && !query.HasDistinctOn() && !query.ForUpdate() &&
        std::ranges::none_of(query.SelectList(),
                             [](const auto& item) {
                               return ContainsAggregate(item.expression);
                             }) &&
        std::ranges::none_of(query.OrderBy(),
                             [](const auto& term) {
                               return ContainsAggregate(term.expression);
                             }) &&
        std::ranges::none_of(
            query.Sources(),
            [](const auto& source) { return !source.using_columns.empty(); }) &&
        !query.Qualify() && !HasWindowFunctions(query) && !query.HasLimit() &&
        query.Offset() == 0 && query.UnionAll().empty() &&
        !query.GetSetOperationTree() &&
        !StatementContainsVolatileFunction(query);
    for (const auto& source : query.Sources()) {
      if (IdentifierEquals(source.table, name)) {
        if (!presence || source.sample || source.unnest || source.is_lateral ||
            source.from_nested_join || !source.using_columns.empty()) {
          safe = false;
          return;
        }
        ++sites;
        const Schema output(name, columns);
        const Schema qualified =
            QualifySchema(output, source.alias.empty() ? name : source.alias);
        for (const slot_t column : RequiredColumns(query, qualified)) {
          needed[column] = true;
        }
        for (const slot_t column :
             RequiredColumns(query, QualifySchema(output, name))) {
          needed[column] = true;
        }
      }
      if (source.query) {
        visit(*source.query, presence, depth + 1);
      }
      visit_expression(source.join_condition, depth + 1);
      visit_expression(source.unnest, depth + 1);
    }
    visit_expression(query.WhereClause(), depth + 1);
    visit_expression(query.Having(), depth + 1);
    visit_expression(query.Qualify(), depth + 1);
    for (const auto& item : query.SelectList()) {
      visit_expression(item.expression, depth + 1);
    }
    for (const auto& key : query.GroupBy()) {
      visit_expression(key, depth + 1);
    }
    for (const auto& term : query.OrderBy()) {
      visit_expression(term.expression, depth + 1);
    }
    for (const auto& branch : query.UnionAll()) {
      if (branch) {
        visit(*branch, false, depth + 1);
      }
    }
    if (query.GetSetOperationTree()) {
      safe = false;
    }
    for (const auto& [entry, definition] : query.WithQueries()) {
      if (entry != name && definition) {
        visit(*definition, false, depth + 1);
      }
    }
  };
  visit(consumer, false, 0);
  if (!safe || sites == 0) {
    return nullptr;
  }
  std::vector<NamedExpression> projection;
  projection.reserve(needed.size());
  std::vector<Expression> keys;
  keys.reserve(needed.size());
  for (size_t i = 0; i < needed.size(); ++i) {
    if (needed[i]) {
      projection.push_back(body.SelectList()[i]);
      keys.push_back(body.SelectList()[i].expression);
    }
  }
  if (keys.empty()) {
    return nullptr;
  }
  auto grouped = std::make_shared<SelectStatement>(body);
  grouped->SetSelectList(std::move(projection));
  grouped->SetGroupBy(std::move(keys));
  CollapseDistinctInequalitySelfJoin(context, consumer, grouped);
  return grouped;
}

std::shared_ptr<SelectStatement> PushSingleUseCtePredicates(
    TransactionContext& context, const SelectStatement& consumer,
    const std::string& name) {
  if (!consumer.WhereClause() || consumer.HasDistinctOn() ||
      ContainsQuery(consumer.WhereClause()) ||
      ContainsQuery(consumer.Having()) || ContainsQuery(consumer.Qualify()) ||
      !consumer.UnionAll().empty() || consumer.GetSetOperationTree() ||
      consumer.IsRecursiveWith(name) ||
      std::ranges::any_of(
          consumer.SelectList(),
          [](const auto& item) { return ContainsQuery(item.expression); }) ||
      std::ranges::any_of(consumer.GroupBy(), ContainsQuery) ||
      std::ranges::any_of(consumer.OrderBy(), [](const auto& term) {
        return ContainsQuery(term.expression);
      })) {
    return nullptr;
  }
  size_t uses = 0;
  for (const auto& source : consumer.Sources()) {
    if (source.query || source.unnest || source.sample || source.is_lateral ||
        source.from_nested_join || !source.using_columns.empty() ||
        source.join_type == JoinType::kFull ||
        source.join_type == JoinType::kRight ||
        ContainsQuery(source.join_condition) ||
        !consumer.WithQueries().contains(source.table)) {
      return nullptr;
    }
    uses += source.table == name ? 1 : 0;
  }
  if (uses != 1) {
    return nullptr;
  }
  for (const auto& [other, body] : consumer.WithQueries()) {
    if (std::ranges::any_of(body->SelectList(), [](const auto& item) {
          return item.expression &&
                 item.expression->Type() == TypeTag::kColumnValue &&
                 item.expression->AsColumnValue().GetColumnName().name == "*";
        })) {
      return nullptr;
    }
    std::unordered_set<std::string> referenced;
    CollectCteBodyOuterRefs(consumer, other, &referenced);
    if (referenced.contains(name)) {
      return nullptr;
    }
  }
  const auto& body = *consumer.WithQueries().at(name);
  if (body.HasLimit() || body.Offset() != 0 || body.HasDistinctOn() ||
      body.Having() || body.Qualify() || body.IsGroupAll() ||
      !body.UnionAll().empty() || body.GetSetOperationTree() ||
      !body.WithQueries().empty() || HasWindowFunctions(body) ||
      StatementContainsVolatileFunction(body) ||
      ContainsQuery(body.WhereClause())) {
    return nullptr;
  }
  struct Output {
    size_t source;
    ColumnName name;
    Expression input;
    bool integer;
  };
  std::vector<Output> outputs;
  for (size_t s = 0; s < consumer.Sources().size(); ++s) {
    const auto& source = consumer.Sources()[s];
    const auto& query = *consumer.WithQueries().at(source.table);
    const auto& qualifier = source.alias.empty() ? source.table : source.alias;
    for (size_t i = 0; i < query.SelectList().size(); ++i) {
      const auto& item = query.SelectList()[i];
      bool integer = false;
      if (item.expression && item.expression->Type() == TypeTag::kColumnValue) {
        size_t matches = 0;
        const auto& column = item.expression->AsColumnValue().GetColumnName();
        for (const auto& input : query.Sources()) {
          if (input.query || input.unnest ||
              query.WithQueries().contains(input.table) ||
              consumer.WithQueries().contains(input.table)) {
            continue;
          }
          auto table = context.GetTable(input.table);
          if (!table.HasValue()) {
            continue;
          }
          const auto schema =
              QualifySchema(table.Value()->GetSchema(),
                            input.alias.empty() ? input.table : input.alias);
          if (const auto slot = LocalColumnOffset(schema, column)) {
            ++matches;
            const auto& physical = schema.GetColumn(*slot);
            integer =
                physical.Type() == ValueType::kInt64 && !physical.IsUnsigned();
          }
        }
        integer &= matches == 1;
      }
      outputs.push_back({s, ColumnName(qualifier, ProjectionName(item, i)),
                         item.expression, integer});
    }
  }
  const auto resolve =
      [&](const Expression& expression) -> std::optional<size_t> {
    if (!expression || expression->Type() != TypeTag::kColumnValue) {
      return std::nullopt;
    }
    const auto& column = expression->AsColumnValue().GetColumnName();
    std::optional<size_t> found;
    for (size_t i = 0; i < outputs.size(); ++i) {
      const auto& candidate = outputs[i].name;
      if (AliasEquals(candidate.name, column.name) &&
          (column.schema.empty() ||
           AliasEquals(candidate.schema, column.schema))) {
        if (found) {
          return std::nullopt;
        }
        found = i;
      }
    }
    return found && outputs[*found].integer ? found : std::nullopt;
  };
  std::vector<std::optional<Value>> constants(outputs.size());
  std::vector<std::pair<size_t, size_t>> edges;
  const auto gather = [&](const Expression& predicate,
                          std::optional<size_t> join) {
    for (const auto& conjunct : SplitConjuncts(predicate)) {
      if (!conjunct || conjunct->Type() != TypeTag::kBinaryExp) {
        continue;
      }
      const auto& binary = conjunct->AsBinaryExpression();
      if (binary.Op() != BinaryOperation::kEquals) {
        continue;
      }
      auto left = resolve(binary.Left());
      auto right = resolve(binary.Right());
      if (left && right) {
        if (!join) {
          edges.emplace_back(*left, *right);
          edges.emplace_back(*right, *left);
        } else {
          if (outputs[*left].source == *join) {
            std::swap(left, right);
          }
          if (outputs[*left].source < *join &&
              outputs[*right].source == *join) {
            edges.emplace_back(*left, *right);
            if (consumer.Sources()[*join].join_type == JoinType::kInner) {
              edges.emplace_back(*right, *left);
            }
          }
        }
      } else if (!join) {
        const auto& literal = left ? binary.Right() : binary.Left();
        const auto slot = left ? left : right;
        if (slot && literal->Type() == TypeTag::kConstantValue) {
          const auto& value = literal->AsConstantValue().GetValue();
          if (!value.IsNull() && value.type == ValueType::kInt64 &&
              !value.IsUnsigned()) {
            constants[*slot] = value;
          }
        }
      }
    }
  };
  gather(consumer.WhereClause(), std::nullopt);
  for (size_t i = 1; i < consumer.Sources().size(); ++i) {
    gather(consumer.Sources()[i].join_condition, i);
  }
  for (size_t pass = 0; pass < outputs.size(); ++pass) {
    bool changed = false;
    for (const auto& [from, to] : edges) {
      if (constants[from] && !constants[to]) {
        constants[to] = constants[from];
        changed = true;
      }
    }
    if (!changed) {
      break;
    }
  }
  const auto body_column = [&](const ColumnName& col_name)
      -> std::optional<std::pair<size_t, size_t>> {
    std::optional<std::pair<size_t, size_t>> found;
    for (size_t i = 0; i < body.Sources().size(); ++i) {
      const auto& source = body.Sources()[i];
      if (source.query || source.unnest ||
          consumer.WithQueries().contains(source.table)) {
        return std::nullopt;
      }
      auto table = context.GetTable(source.table);
      if (!table.HasValue()) {
        return std::nullopt;
      }
      const auto schema =
          QualifySchema(table.Value()->GetSchema(),
                        source.alias.empty() ? source.table : source.alias);
      if (const auto column = LocalColumnOffset(schema, col_name)) {
        if (found || !AliasEquals(schema.GetColumn(*column).Name().name,
                                  col_name.name)) {
          return std::nullopt;
        }
        found = std::pair{i, static_cast<size_t>(*column)};
      }
    }
    return found;
  };
  std::vector<Expression> predicates = SplitConjuncts(body.WhereClause());
  ::tinylamb::ReserveGeometric(predicates, outputs.size());
  const size_t original = predicates.size();
  for (size_t i = 0; i < outputs.size(); ++i) {
    const auto& output = outputs[i];
    if (!constants[i] || consumer.Sources()[output.source].table != name) {
      continue;
    }
    // Only an ordinary grouping key can commute below grouping. A global
    // aggregate (including an empty grouping set) must retain its one row.
    const bool grouped = !body.GroupBy().empty();
    if ((grouped && std::ranges::none_of(
                        body.GroupBy(),
                        [&](const auto& key) {
                          if (key->Type() != TypeTag::kColumnValue) {
                            return false;
                          }
                          const auto& lhs =
                              key->AsColumnValue().GetColumnName();
                          const auto& rhs =
                              output.input->AsColumnValue().GetColumnName();
                          if (lhs == rhs) {
                            return true;
                          }
                          const auto owner = body_column(lhs);
                          return owner && owner == body_column(rhs);
                        })) ||
        (!grouped &&
         std::ranges::any_of(body.SelectList(), [](const auto& item) {
           return ContainsAggregate(item.expression);
         }))) {
      continue;
    }
    predicates.push_back(BinaryExpressionExp(output.input,
                                             BinaryOperation::kEquals,
                                             ConstantValueExp(*constants[i])));
  }
  if (predicates.size() == original) {
    return nullptr;
  }
  auto result = std::make_shared<SelectStatement>(body);
  result->SetWhereClause(CombineConjuncts(predicates));
  return result;
}

ScopedCorrelatedOuter::ScopedCorrelatedOuter(TransactionContext& context,
                                             const Relation& relation)
    : context_(&context),
      saved_relation_(
          context.execution_runtime() != nullptr
              ? context.execution_runtime()->correlated_outer_relation
              : nullptr),
      saved_serial_(context.execution_runtime() != nullptr
                        ? context.execution_runtime()->correlated_outer_serial
                        : 0) {
  ExecutionRuntime* runtime = context.execution_runtime();
  if (runtime == nullptr) {
    return;
  }
  runtime->correlated_outer_serials += 1;
  runtime->correlated_outer_relation = &relation;
  runtime->correlated_outer_serial = runtime->correlated_outer_serials;
}

ScopedCorrelatedOuter::~ScopedCorrelatedOuter() {
  ExecutionRuntime* runtime = context_->execution_runtime();
  if (runtime == nullptr) {
    return;
  }
  runtime->correlated_outer_relation = saved_relation_;
  runtime->correlated_outer_serial = saved_serial_;
}

std::optional<ScanRuntimeFilter> CorrelationDomainFilter(
    const Schema& source_schema, slot_t local_column,
    const ColumnName& outer_column, const std::vector<slot_t>& projection,
    const ExecutionRuntime& runtime) {
  const bool disabled = ::tinylamb::platform::EnvTruthy(
      "TINYLAMB_DISABLE_CORRELATED_DOMAIN_FILTER");
  if (disabled || runtime.correlated_outer_relation == nullptr ||
      local_column >= source_schema.ColumnCount()) {
    return std::nullopt;
  }
  const ValueType type = source_schema.GetColumn(local_column).Type();
  if (type != ValueType::kInt64 && type != ValueType::kDate) {
    return std::nullopt;
  }
  const Relation& outer = *runtime.correlated_outer_relation;
  const std::optional<size_t> outer_offset =
      LocalColumnOffset(outer.schema, outer_column);
  if (!outer_offset || *outer_offset >= outer.schema.ColumnCount()) {
    return std::nullopt;
  }
  // The extraction walks every outer row once per build; skip shapes whose
  // outer pipeline is large enough to make that walk its own regression.
  // Spilled outer relations are also skipped outright: iteration then reads
  // through the spill layer, and a misread value here would silently shrink
  // the build into a wrong empty result (the spill-memory-budget regime is
  // one where the unfiltered build was affordable anyway).
  if (outer.HasSpill() || outer.TotalRows() == 0 ||
      outer.TotalRows() > 2000000) {
    return std::nullopt;
  }
  RuntimeFilterBuilder builder;
  const auto observe = [&](const Value& value) {
    // NULL never satisfies an equality, so it is correctly outside the
    // domain; a value of any other type is foreign to the comparison domain.
    if (!value.IsNull() && value.type == type) {
      builder.Observe(value.value.int_value);
    }
  };
  Status iteration = Status::kSuccess;
  if (outer.HasColumnarOnly()) {
    // The domain needs only the correlation key. Materializing whole joined
    // rows here decodes unrelated payloads and repeatedly follows their
    // gathered-column chains before the WHERE filter even starts.
    Value scratch;
    for (const ColumnarChunk& chunk : outer.columnar->chunks) {
      const ColumnarColumn& col = chunk.columns[*outer_offset];
      for (size_t r = 0; r < chunk.rows; ++r) {
        col.WriteValueInto(r, &scratch);
        observe(scratch);
      }
    }
    iteration = outer.GetStatus();
  } else {
    iteration =
        outer.ForEachRow([&](const Row& row) { observe(row[*outer_offset]); });
  }
  if (iteration != Status::kSuccess || builder.overflowed() ||
      builder.empty() || builder.DistinctKeys() > 1000000) {
    return std::nullopt;
  }
  auto group = builder.Build(false);
  if (group == nullptr) {
    return std::nullopt;
  }
  for (size_t i = 0; i < projection.size(); ++i) {
    if (projection[i] == local_column) {
      ScanRuntimeFilter filter;
      filter.group = std::move(group);
      filter.column = static_cast<slot_t>(i);
      filter.type = type;
      return filter;
    }
  }
  return std::nullopt;
}

// True when the cache entry keyed by `statement`'s address was created for
// this very statement (address recycling guard). Records `fresh` when absent.
// The fingerprint string is memoized per statement pointer for the execution:
// subquery statements are retained (retained_statements) and immutable within
// one runtime, so rebuilding the AST walk per probe (Q22: ~61K) is waste.
bool CacheEntryIsCurrent(const SelectStatement& statement,
                         ExecutionRuntime& runtime) {
  const uint64_t id = statement.RuntimeId();
  auto memo = runtime.fingerprint_memo.find(&statement);
  if (memo != runtime.fingerprint_memo.end() && memo->second.first != id) {
    memo->second = {id, statement.Fingerprint()};
  } else if (memo == runtime.fingerprint_memo.end()) {
    memo = runtime.fingerprint_memo
               .emplace(&statement, std::make_pair(id, statement.Fingerprint()))
               .first;
  }
  const std::string& fresh = memo->second.second;
  const auto [it, inserted] =
      runtime.cache_fingerprints.try_emplace(&statement, fresh);
  if (!inserted && it->second != fresh) {
    it->second = fresh;
    return false;
  }
  return true;
}

void DropCacheEntry(ExecutionRuntime& runtime, const SelectStatement* key) {
  runtime.cache_fingerprints.erase(key);
  runtime.fingerprint_memo.erase(key);
  runtime.uncorrelated_key_memo.erase(key);
  runtime.volatile_memo.erase(key);
  runtime.noncacheable_queries.erase(key);
  runtime.unindexable_queries.erase(key);
}

namespace {

// Count of the statement's base-table sources whose (alias-qualified) schema
// resolves `name`, with the resolving source's ordinal when exactly one
// does.  CTE sources have no base table to peek and never resolve here.
std::optional<size_t> ResolvingSource(TransactionContext& context,
                                      const SelectStatement& statement,
                                      const CteMap& ctes,
                                      const ColumnName& name) {
  std::optional<size_t> found;
  for (size_t i = 0; i < statement.Sources().size(); ++i) {
    const SelectSource& source = statement.Sources()[i];
    if (source.query != nullptr || source.unnest != nullptr ||
        source.sample.has_value() || source.table.empty()) {
      continue;
    }
    if (ctes.contains(source.table) ||
        statement.WithQueries().contains(source.table)) {
      continue;
    }
    StatusOr<std::shared_ptr<Table>> table = context.GetTable(source.table);
    if (!table.HasValue()) {
      continue;
    }
    Schema schema = table.Value()->GetSchema();
    const std::string qualifier =
        source.alias.empty() ? source.table : source.alias;
    if (!qualifier.empty()) {
      schema = QualifySchema(schema, qualifier);
    }
    if (LocalColumnOffset(schema, name).has_value()) {
      if (found.has_value()) {
        return std::nullopt;  // Ambiguous: two sources resolve the name.
      }
      found = i;
    }
  }
  return found;
}

// The `local = outer` column pair of the statement's first correlation
// equality, with the local side resolving in exactly one base-table source.
// Drives the multi-source build's domain stash.
std::optional<std::pair<ColumnName, ColumnName>> CorrelationEqualityOf(
    TransactionContext& context, const SelectStatement& statement,
    const CteMap& ctes) {
  for (const Expression& predicate : SplitConjuncts(statement.WhereClause())) {
    if (predicate == nullptr || predicate->Type() != TypeTag::kBinaryExp) {
      continue;
    }
    const BinaryExpression& binary = predicate->AsBinaryExpression();
    if (binary.Op() != BinaryOperation::kEquals ||
        binary.Left()->Type() != TypeTag::kColumnValue ||
        binary.Right()->Type() != TypeTag::kColumnValue) {
      continue;
    }
    const ColumnName& left = binary.Left()->AsColumnValue().GetColumnName();
    const ColumnName& right = binary.Right()->AsColumnValue().GetColumnName();
    const std::optional<size_t> left_source =
        ResolvingSource(context, statement, ctes, left);
    const std::optional<size_t> right_source =
        ResolvingSource(context, statement, ctes, right);
    if (left_source.has_value() != right_source.has_value()) {
      if (left_source.has_value()) {
        return std::make_pair(left, right);
      }
      return std::make_pair(right, left);
    }
  }
  return std::nullopt;
}

// Stashes the correlation-domain key filter for the source table the
// statement's correlation equality resolves against, so BuildInput's own
// scan of that table prunes foreign keys pre-decode.  Owner-scoped to this
// statement; the caller erased any previous entries.
void StashBuildDomainFilter(
    TransactionContext& context, const SelectStatement& statement,
    const CteMap& ctes, const std::pair<ColumnName, ColumnName>& correlation) {
  ExecutionRuntime& runtime = *context.execution_runtime();
  const std::optional<size_t> index =
      ResolvingSource(context, statement, ctes, correlation.first);
  if (!index.has_value()) {
    return;
  }
  const SelectSource& source = statement.Sources()[*index];
  StatusOr<std::shared_ptr<Table>> table = context.GetTable(source.table);
  if (!table.HasValue()) {
    return;
  }
  Schema schema = table.Value()->GetSchema();
  const std::string qualifier =
      source.alias.empty() ? source.table : source.alias;
  if (!qualifier.empty()) {
    schema = QualifySchema(schema, qualifier);
  }
  const std::optional<size_t> local_offset =
      LocalColumnOffset(schema, correlation.first);
  if (!local_offset) {
    return;
  }
  // Identity projection: the filter binds the full-schema slot; the
  // consuming scan remaps it into its own projection.
  std::vector<slot_t> identity(schema.ColumnCount());
  for (size_t i = 0; i < identity.size(); ++i) {
    identity[i] = static_cast<slot_t>(i);
  }
  std::optional<ScanRuntimeFilter> filter =
      CorrelationDomainFilter(schema, static_cast<slot_t>(*local_offset),
                              correlation.second, identity, runtime);
  if (!filter.has_value()) {
    return;
  }
  // A self-join over the same table would apply one column's domain to both
  // sides; only stash unambiguous (single-source) tables.
  size_t same_table = 0;
  for (const SelectSource& other : statement.Sources()) {
    if (other.table == source.table) {
      ++same_table;
    }
  }
  if (same_table != 1) {
    return;
  }
  TableKeyFilter& stored = runtime.table_key_filters[TableKeyFilterKey(source)];
  stored.filter = filter->group;
  stored.type = filter->type;
  stored.key_count = filter->group->DistinctKeys();
  stored.column = static_cast<slot_t>(*local_offset);
  stored.exact_in = false;
  stored.source_expr = nullptr;
  stored.SetOwner(statement);
}

bool SubqueryEnvDisabled(const char* name) {
  return ::tinylamb::platform::EnvTruthy(name);
}

// Lean proof: lean/TinylambOpt/ResearchProofs/IntervalCountSweep.lean (sound)
std::unique_ptr<CorrelatedIndex> TryBuildIntervalCountSweep(
    TransactionContext& context, const SelectStatement& statement,
    const Scope& outer, const CteMap& ctes, const RelationPtr& source_cte,
    const Schema& peek_schema) {
  if (statement.Sources().size() != 1 || peek_schema.ColumnCount() == 0 ||
      !statement.WhereClause() || !statement.GroupBy().empty() ||
      statement.Having() != nullptr || statement.Distinct() ||
      statement.HasLimit() || statement.Offset() != 0 ||
      !statement.OrderBy().empty() || statement.SelectList().size() != 1) {
    return nullptr;
  }
  const SelectSource& from = statement.Sources()[0];
  if (from.query != nullptr || from.unnest != nullptr || from.sample ||
      from.join_condition != nullptr || from.table.empty()) {
    return nullptr;
  }
  const Expression& sel_expr = statement.SelectList()[0].expression;
  if (!sel_expr || sel_expr->Type() != TypeTag::kAggregateExp) {
    return nullptr;
  }
  const AggregateExpression& agg = sel_expr->AsAggregateExpression();
  if (agg.GetType() != AggregationType::kCount || agg.Distinct() ||
      agg.HasWhereFilter() || agg.NeedsGroupContext() ||
      agg.HasInnerGroupBy() || agg.Having() != AggregateHavingModifier::kNone) {
    return nullptr;
  }
  if (agg.Child() != nullptr) {
    if (agg.Child()->Type() == TypeTag::kColumnValue) {
      if (agg.Child()->AsColumnValue().GetColumnName().name != "*") {
        return nullptr;
      }
    } else if (agg.Child()->Type() == TypeTag::kConstantValue) {
      if (agg.Child()->AsConstantValue().GetValue().IsNull()) {
        return nullptr;
      }
    } else {
      return nullptr;
    }
  }

  struct Bound {
    ColumnName local_col;
    ColumnName outer_col;
    bool strict{false};
  };
  std::optional<Bound> lo_bound;
  std::optional<Bound> hi_bound;
  std::vector<Expression> local_preds;

  for (const Expression& pred : SplitConjuncts(statement.WhereClause())) {
    if (!pred) {
      return nullptr;
    }
    bool classified_as_bound = false;
    if (pred->Type() == TypeTag::kBinaryExp) {
      const BinaryExpression& bin = pred->AsBinaryExpression();
      const BinaryOperation op = bin.Op();
      if ((op == BinaryOperation::kLessThan ||
           op == BinaryOperation::kLessThanEquals ||
           op == BinaryOperation::kGreaterThan ||
           op == BinaryOperation::kGreaterThanEquals) &&
          bin.Left() && bin.Right() &&
          bin.Left()->Type() == TypeTag::kColumnValue &&
          bin.Right()->Type() == TypeTag::kColumnValue) {
        const ColumnName& lhs = bin.Left()->AsColumnValue().GetColumnName();
        const ColumnName& rhs = bin.Right()->AsColumnValue().GetColumnName();
        const auto lhs_local = LocalColumnOffset(peek_schema, lhs);
        const auto rhs_local = LocalColumnOffset(peek_schema, rhs);
        if (lhs_local.has_value() != rhs_local.has_value()) {
          const bool local_is_lhs = lhs_local.has_value();
          const ColumnName& lcol = local_is_lhs ? lhs : rhs;
          const ColumnName& ocol = local_is_lhs ? rhs : lhs;
          bool is_lower = false;
          bool strict = false;
          if (local_is_lhs) {
            if (op == BinaryOperation::kLessThan ||
                op == BinaryOperation::kLessThanEquals) {
              is_lower = true;
              strict = (op == BinaryOperation::kLessThan);
            } else {
              is_lower = false;
              strict = (op == BinaryOperation::kGreaterThan);
            }
          } else {
            if (op == BinaryOperation::kGreaterThan ||
                op == BinaryOperation::kGreaterThanEquals) {
              is_lower = true;
              strict = (op == BinaryOperation::kGreaterThan);
            } else {
              is_lower = false;
              strict = (op == BinaryOperation::kLessThan);
            }
          }
          if (is_lower) {
            if (lo_bound.has_value()) {
              return nullptr;
            }
            lo_bound =
                Bound{.local_col = lcol, .outer_col = ocol, .strict = strict};
          } else {
            if (hi_bound.has_value()) {
              return nullptr;
            }
            // Note: for upper bound `x < hi` vs `x <= hi`, strict=true here
            // means strict inequality (x < hi, i.e., NOT inclusive).
            hi_bound =
                Bound{.local_col = lcol, .outer_col = ocol, .strict = strict};
          }
          classified_as_bound = true;
        }
      }
    }
    if (!classified_as_bound) {
      if (ContainsQuery(pred) || ContainsAggregate(pred)) {
        return nullptr;
      }
      for (const ColumnName& col : pred->TouchedColumns()) {
        if (col.name != "*" &&
            !LocalColumnOffset(peek_schema, col).has_value()) {
          return nullptr;
        }
      }
      local_preds.push_back(pred);
    }
  }
  if (!lo_bound.has_value() || !hi_bound.has_value() ||
      !(lo_bound->outer_col == hi_bound->outer_col)) {
    return nullptr;
  }
  const auto lo_peek_off = LocalColumnOffset(peek_schema, lo_bound->local_col);
  const auto hi_peek_off = LocalColumnOffset(peek_schema, hi_bound->local_col);
  if (!lo_peek_off.has_value() || !hi_peek_off.has_value()) {
    return nullptr;
  }
  const Column& lo_col_meta = peek_schema.GetColumn(*lo_peek_off);
  const Column& hi_col_meta = peek_schema.GetColumn(*hi_peek_off);
  if (lo_col_meta.Type() != hi_col_meta.Type() ||
      (lo_col_meta.Type() != ValueType::kInt64 &&
       lo_col_meta.Type() != ValueType::kDate) ||
      lo_col_meta.IsUnsigned() || hi_col_meta.IsUnsigned()) {
    return nullptr;
  }
  const ValueType point_type = lo_col_meta.Type();

  Relation source;
  if (source_cte) {
    auto loaded = LoadSource(context, from, &outer, ctes);
    if (!loaded.HasValue()) {
      return nullptr;
    }
    source = loaded.MoveValue();
  } else {
    std::vector<slot_t> projection =
        RequiredColumns(statement, peek_schema, true);
    StatusOr<Relation> loaded = LoadSource(
        context, from, &outer, ctes, projection.empty() ? nullptr : &projection,
        nullptr, nullptr);
    if (!loaded.HasValue()) {
      return nullptr;
    }
    source = loaded.MoveValue();
  }
  const auto lo_src_off = LocalColumnOffset(source.schema, lo_bound->local_col);
  const auto hi_src_off = LocalColumnOffset(source.schema, hi_bound->local_col);
  if (!lo_src_off.has_value() || !hi_src_off.has_value()) {
    return nullptr;
  }
  const auto lo_slot = static_cast<slot_t>(*lo_src_off);
  const auto hi_slot = static_cast<slot_t>(*hi_src_off);

  struct SweepEvent {
    int64_t coord{0};
    int64_t delta{0};
  };
  std::vector<SweepEvent> events;
  QueryMemoryCharge sweep_charge;
  if (source.TotalRows() >
          std::numeric_limits<size_t>::max() / (2 * sizeof(SweepEvent)) ||
      !sweep_charge.TryAdd(source.TotalRows() * 2 * sizeof(SweepEvent))) {
    return nullptr;
  }
  events.reserve(source.TotalRows() * 2);
  const CompiledScanFilter local_filter =
      CompileScanFilter(local_preds, source.schema);
  Status filter_error = Status::kSuccess;
  const Status iter_st = source.ForEachRow([&](const Row& row) {
    if (filter_error != Status::kSuccess) {
      return;
    }
    if (!MatchScanFilter(row, source.schema, local_filter, nullptr, context,
                         ctes, &filter_error)) {
      return;
    }
    const Value& lv = row[lo_slot];
    const Value& hv = row[hi_slot];
    if (lv.IsNull() || hv.IsNull()) {
      return;
    }
    if (lv.type != point_type || hv.type != point_type ||
        (point_type == ValueType::kInt64 &&
         (lv.IsUnsigned() || hv.IsUnsigned()))) {
      filter_error = StatusError(StatusCode::kInvalidArgument,
                                 "Interval sweep column type mismatch");
      return;
    }
    const int64_t lo = lv.value.int_value;
    const int64_t hi = hv.value.int_value;
    if (lo_bound->strict && lo == std::numeric_limits<int64_t>::max()) {
      return;
    }
    const int64_t eff_lo = lo_bound->strict ? lo + 1 : lo;
    const bool hi_strict = hi_bound->strict;
    if (hi_strict) {
      if (eff_lo >= hi) {
        return;
      }
      events.push_back({eff_lo, 1});
      events.push_back({hi, -1});
    } else {
      if (eff_lo > hi) {
        return;
      }
      events.push_back({eff_lo, 1});
      if (hi < std::numeric_limits<int64_t>::max()) {
        events.push_back({hi + 1, -1});
      }
    }
  });
  source.rows.clear();
  source.rows.shrink_to_fit();
  source.columnar.reset();
  source.ReleaseCharge();
  source.spill.reset();
  source.extra_spills.clear();
  source.spill_tail_.reset();
  if (iter_st != Status::kSuccess || filter_error != Status::kSuccess) {
    return nullptr;
  }

  std::sort(events.begin(), events.end(),
            [](const SweepEvent& a, const SweepEvent& b) {
              return a.coord < b.coord;
            });
  auto created = std::make_unique<CorrelatedIndex>();
  created->source_cte = source_cte;
  created->has_interval_count_sweep = true;
  created->interval_point_type = point_type;
  created->interval_outer_col = lo_bound->outer_col;
  created->interval_checkpoints.reserve(events.size());
  int64_t running = 0;
  for (size_t i = 0; i < events.size();) {
    const int64_t c = events[i].coord;
    while (i < events.size() && events[i].coord == c) {
      running += events[i].delta;
      ++i;
    }
    if (created->interval_checkpoints.empty()) {
      if (running != 0) {
        created->interval_checkpoints.push_back({c, running});
      }
    } else if (created->interval_checkpoints.back().count != running) {
      created->interval_checkpoints.push_back({c, running});
    }
  }
  return created;
}

}  // namespace

std::optional<Relation> ExecuteCorrelatedSingleSource(
    TransactionContext& context, const SelectStatement& statement,
    const Scope& outer, const CteMap& ctes, bool exists_only,
    std::optional<bool>* exists_answer, std::optional<Value>* scalar_answer,
    Status* scalar_error, const QuantifiedProbeSpec* quantified_probe,
    std::optional<Value>* quantified_answer) {
  if (context.execution_runtime() == nullptr) {
    return std::nullopt;
  }
  if (const Status ts = Transaction::CheckThreadStatementTimeout();
      ts != Status::kSuccess) {
    if (scalar_error != nullptr) {
      *scalar_error = ts;
    }
    return std::nullopt;
  }

  RelationPtr source_cte;
  if (statement.Sources().size() == 1 && statement.WithQueries().empty()) {
    const auto found = ctes.find(statement.Sources()[0].table);
    if (found != ctes.end()) {
      source_cte = found->second;
    }
  }
  CorrelatedIndex* index = nullptr;
  const auto cached =
      context.execution_runtime()->correlated_indexes.find(&statement);
  if (cached != context.execution_runtime()->correlated_indexes.end()) {
    if (CacheEntryIsCurrent(statement, *context.execution_runtime())) {
      CorrelatedIndex* candidate = cached->second.get();
      // A build made under a correlation-domain filter only carries keys of
      // the outer context it was built for; reusing it under any other
      // context (including no context) would silently miss rows.  Unfiltered
      // builds (serial 0) stay universally valid.
      const bool kind_compatible =
          (!candidate->has_quantified_int_summaries ||
           (quantified_probe != nullptr && quantified_answer != nullptr)) &&
          (!candidate->has_demand_int_scalars ||
           (scalar_answer != nullptr && scalar_error != nullptr)) &&
          (!candidate->has_interval_count_sweep || scalar_answer != nullptr);
      if (kind_compatible && candidate->source_cte == source_cte &&
          (candidate->outer_filter_serial == 0 ||
           (candidate->outer_filter_relation ==
                context.execution_runtime()->correlated_outer_relation &&
            candidate->outer_filter_serial ==
                context.execution_runtime()->correlated_outer_serial))) {
        index = candidate;
      } else {
        DropCacheEntry(*context.execution_runtime(), &statement);
        context.execution_runtime()->correlated_indexes.erase(cached);
        context.execution_runtime()->unindexable_queries.erase(&statement);
      }
    } else {
      // Address recycled: the entry belongs to a dead statement.
      DropCacheEntry(*context.execution_runtime(), &statement);
      context.execution_runtime()->correlated_indexes.erase(cached);
      context.execution_runtime()->unindexable_queries.erase(&statement);
    }
  }
  if (index == nullptr) {
    const bool allow_derived_unnest =
        !SubqueryEnvDisabled("TINYLAMB_DISABLE_GENERALIZED_UNNEST") &&
        statement.Sources().size() == 1 &&
        statement.Sources()[0].query != nullptr &&
        !statement.Sources()[0].is_lateral &&
        StatementUsesOnlyScopes(context, *statement.Sources()[0].query, {},
                                ctes);
    if (statement.Sources().empty() ||
        std::ranges::any_of(
            statement.Sources(),
            [allow_derived_unnest](const SelectSource& source) {
              return (!allow_derived_unnest && source.query != nullptr) ||
                     source.unnest != nullptr || source.is_lateral ||
                     source.sample.has_value() ||
                     source.vector_search.has_value();
            }) ||
        !statement.UnionAll().empty() ||
        statement.GetSetOperationTree() != nullptr || statement.Qualify() ||
        HasWindowFunctions(statement) ||
        StatementContainsVolatileFunctionCached(context.execution_runtime(),
                                                statement) ||
        context.execution_runtime()->unindexable_queries.contains(&statement)) {
      return std::nullopt;
    }
    const SelectSource& from = statement.Sources()[0];
    if (!from.table.empty() && ((ctes.contains(from.table) && !source_cte) ||
                                statement.WithQueries().contains(from.table))) {
      return std::nullopt;
    }
  }
  if (index == nullptr &&
      !context.execution_runtime()->unindexable_queries.contains(&statement)) {
    const SelectSource& from = statement.Sources()[0];
    Schema peek_schema;
    if (source_cte) {
      peek_schema = QualifySchema(source_cte->schema,
                                  from.alias.empty() ? from.table : from.alias);
    } else if (statement.Sources().size() == 1 && !from.query &&
               !from.table.empty()) {
      StatusOr<std::shared_ptr<Table>> table = context.GetTable(from.table);
      if (table.HasValue()) {
        peek_schema = table.Value()->GetSchema();
        // Alias-qualified view so qualified references resolve; order is
        // identical to the raw table schema.
        const std::string peek_qualifier =
            from.alias.empty() ? from.table : from.alias;
        if (!peek_qualifier.empty()) {
          peek_schema = QualifySchema(peek_schema, peek_qualifier);
        }
      }
    }
    // The same correlation equality may occur in every OR branch rather
    // than at the top level. Use it as an index key, retaining the complete
    // branch conditions below to recheck candidates (including NULL semantics).
    auto key_predicates = SplitConjuncts(statement.WhereClause());
    const auto original_predicates = key_predicates;
    for (const auto& predicate : original_predicates) {
      for (const auto& [lhs, rhs] : NecessaryDisjunctEqualities(predicate)) {
        key_predicates.push_back(BinaryExpressionExp(ColumnValueExp(lhs),
                                                     BinaryOperation::kEquals,
                                                     ColumnValueExp(rhs)));
      }
    }
    auto has_correlated_equality = [&](const Schema& schema) {
      if (schema.ColumnCount() == 0) {
        return false;
      }
      return std::ranges::any_of(
          key_predicates, [&](const Expression& predicate) {
            if (predicate->Type() != TypeTag::kBinaryExp) {
              return false;
            }
            const BinaryExpression& binary = predicate->AsBinaryExpression();
            if (binary.Op() != BinaryOperation::kEquals ||
                binary.Left()->Type() != TypeTag::kColumnValue ||
                binary.Right()->Type() != TypeTag::kColumnValue) {
              return false;
            }
            const ColumnName& left =
                binary.Left()->AsColumnValue().GetColumnName();
            const ColumnName& right =
                binary.Right()->AsColumnValue().GetColumnName();
            const auto left_local = LocalColumnOffset(schema, left);
            const auto right_local = LocalColumnOffset(schema, right);
            return (left_local && !right_local) || (right_local && !left_local);
          });
    };
    if (statement.Sources().size() == 1 && peek_schema.ColumnCount() > 0 &&
        !has_correlated_equality(peek_schema)) {
      if (scalar_answer != nullptr && !exists_only &&
          quantified_probe == nullptr &&
          !SubqueryEnvDisabled("TINYLAMB_DISABLE_INTERVAL_COUNT_SWEEP")) {
        std::unique_ptr<CorrelatedIndex> sweep_index =
            TryBuildIntervalCountSweep(context, statement, outer, ctes,
                                       source_cte, peek_schema);
        if (sweep_index != nullptr) {
          index = sweep_index.get();
          CacheEntryIsCurrent(statement, *context.execution_runtime());
          context.execution_runtime()->correlated_indexes.emplace(
              &statement, std::move(sweep_index));
          ++context.execution_runtime()->correlated_index_builds;
          goto probe_cached_index;
        }
      }
      context.execution_runtime()->unindexable_queries.insert(&statement);
      return std::nullopt;
    }
    Relation source;
    // Set when the build scan gets pruned by the correlation-key domain of
    // the currently registered outer relation; recorded on the cache entry
    // so a later probe from a different context rebuilds.
    const void* domain_relation = nullptr;
    uint64_t domain_serial = 0;
    std::vector<Expression> applied_scan_predicates;
    if (source_cte ||
        (statement.Sources().size() == 1 && from.query != nullptr)) {
      // Index the materialized rows once (CTE or uncorrelated derived table),
      // then probe per outer key. No scan predicates were applied.
      auto loaded = LoadSource(context, from, &outer, ctes);
      if (!loaded.HasValue()) {
        return std::nullopt;
      }
      source = loaded.MoveValue();
    } else if (statement.Sources().size() == 1) {
      std::vector<slot_t> projection;
      if (peek_schema.ColumnCount() > 0) {
        // The reusable projection was derived in the root scope. A correlated
        // alias may reference additional columns (including residual keys)
        // that did not resolve in that scope. Keep every local dependency.
        projection = RequiredColumns(statement, peek_schema, true);
        if (const std::vector<slot_t>* shared =
                ReusableProjection(context, from.table)) {
          projection.insert(projection.end(), shared->begin(), shared->end());
          std::ranges::sort(projection);
          projection.erase(std::unique(projection.begin(), projection.end()),
                           projection.end());
        }
        if (projection.empty()) {
          projection.push_back(0);
        }
      }
      // Correlation-domain pruning: the registered outer relation (the
      // WHERE-filter pipeline evaluating this subquery) carries every outer
      // value the probes will ever present, so rows whose correlation key
      // falls outside that domain can be rejected before decode — the same
      // sound shape a hash join uses to prune its probe side.  The stash
      // note above stays true for TableKeyFilter: this filter is derived
      // from THIS statement's own correlation equality and recorded on the
      // cache entry, so an unrelated or later outer context can never
      // narrow another scan.
      std::vector<std::pair<slot_t, ColumnName>> correlation_equalities;
      correlation_equalities.reserve(key_predicates.size());
      for (const Expression& predicate : key_predicates) {
        if (predicate->Type() != TypeTag::kBinaryExp) {
          continue;
        }
        const BinaryExpression& binary = predicate->AsBinaryExpression();
        if (binary.Op() != BinaryOperation::kEquals ||
            binary.Left()->Type() != TypeTag::kColumnValue ||
            binary.Right()->Type() != TypeTag::kColumnValue) {
          continue;
        }
        const ColumnName& left = binary.Left()->AsColumnValue().GetColumnName();
        const ColumnName& right =
            binary.Right()->AsColumnValue().GetColumnName();
        const auto left_local = LocalColumnOffset(peek_schema, left);
        const auto right_local = LocalColumnOffset(peek_schema, right);
        if (left_local && !right_local) {
          correlation_equalities.emplace_back(static_cast<slot_t>(*left_local),
                                              right);
        } else if (right_local && !left_local) {
          correlation_equalities.emplace_back(static_cast<slot_t>(*right_local),
                                              left);
        }
      }
      ScanRuntimeFilter domain_filter;
      const ScanRuntimeFilter* domain_filter_ptr = nullptr;
      if (!correlation_equalities.empty() &&
          context.execution_runtime()->correlated_outer_relation != nullptr) {
        for (const auto& [local_slot, outer_col] : correlation_equalities) {
          std::optional<ScanRuntimeFilter> filter =
              CorrelationDomainFilter(peek_schema, local_slot, outer_col,
                                      projection, *context.execution_runtime());
          if (!filter.has_value()) {
            continue;
          }
          if (domain_filter_ptr == nullptr) {
            domain_filter = std::move(*filter);
            domain_filter_ptr = &domain_filter;
            domain_relation =
                context.execution_runtime()->correlated_outer_relation;
            domain_serial =
                context.execution_runtime()->correlated_outer_serial;
          } else {
            domain_filter.extra.push_back(std::move(*filter));
          }
          ++context.execution_runtime()->correlated_domain_filter_builds;
        }
      }
      // NOTE: table_key_filters are intentionally NOT applied here. The stash
      // is owned by the statement that derived it; applying it to correlated
      // subqueries silently narrowed unrelated scans.
      std::vector<Expression> scan_predicates;
      scan_predicates.reserve(key_predicates.size());
      for (const Expression& predicate : key_predicates) {
        if (IsNonThrowingScanComparison(predicate, peek_schema)) {
          scan_predicates.push_back(predicate);
        }
      }
      const bool want_columnar_corr = (domain_filter_ptr != nullptr);
      StatusOr<Relation> loaded = LoadSource(
          context, from, &outer, ctes,
          projection.empty() ? nullptr : &projection,
          scan_predicates.empty() ? nullptr : &scan_predicates,
          domain_filter_ptr, /*tuple_filter=*/nullptr, want_columnar_corr);
      if (!loaded.HasValue()) {
        return std::nullopt;
      }
      if (peek_schema.ColumnCount() > 0) {
        applied_scan_predicates = std::move(scan_predicates);
      }
      source = loaded.MoveValue();
      if (source.HasColumnarOnly() && !source.EnsureRowsMaterialized().ok()) {
        return std::nullopt;
      }
    } else {
      // Multi-source build: prune the correlation table's scan to the outer
      // key domain.  The registered outer relation (the WHERE-filter
      // pipeline probing this subquery) carries every correlation value a
      // probe can present, so rows with foreign keys are rejected before
      // decode — the same sound shape the single-source path derives above.
      // Routed through the BuildInput stash (owner = this statement) so the
      // join's own scan of the correlation table consumes it and no other
      // statement ever sees it.  A build made without a registration, or
      // under a different registration, must never inherit a previous
      // domain: stale entries are erased first and the cache entry records
      // the serial it was built under.
      {
        ExecutionRuntime& runtime = *context.execution_runtime();
        for (auto iter = runtime.table_key_filters.begin();
             iter != runtime.table_key_filters.end();) {
          if (iter->second.OwnedBy(statement)) {
            iter = runtime.table_key_filters.erase(iter);
          } else {
            ++iter;
          }
        }
        std::optional<std::pair<ColumnName, ColumnName>> correlation =
            CorrelationEqualityOf(context, statement, ctes);
        if (correlation.has_value() &&
            runtime.correlated_outer_relation != nullptr) {
          domain_relation = runtime.correlated_outer_relation;
          domain_serial = runtime.correlated_outer_serial;
          StashBuildDomainFilter(context, statement, ctes, *correlation);
        }
      }
      // A plain EXISTS observes row existence, never its wildcard payload.
      // Keep every WHERE/ON/correlation dependency but avoid decoding all
      // fact-table columns just because the SQL spells SELECT *.
      const bool exists_star =
          exists_only && statement.GroupBy().empty() && !statement.Having() &&
          !statement.Distinct() && !statement.HasLimit() &&
          statement.Offset() == 0 && statement.OrderBy().empty() &&
          statement.SelectList().size() == 1 &&
          statement.SelectList()[0].expression &&
          statement.SelectList()[0].expression->Type() ==
              TypeTag::kColumnValue &&
          statement.SelectList()[0]
                  .expression->AsColumnValue()
                  .GetColumnName() == ColumnName("*");
      bool predicates_applied = false;
      StatusOr<Relation> built = BuildInput(context, statement, &outer, ctes,
                                            &predicates_applied, exists_star);
      if (!built.HasValue()) {
        return std::nullopt;
      }
      source = built.MoveValue();
      if (source.HasSpill()) {
        return std::nullopt;
      }
    }
    auto created = std::make_unique<CorrelatedIndex>();
    created->schema = source.schema;
    created->source_cte = source_cte;
    created->outer_filter_relation = domain_relation;
    created->outer_filter_serial = domain_serial;
    std::vector<Expression> indexed_equalities;
    for (const Expression& predicate : key_predicates) {
      if (predicate->Type() != TypeTag::kBinaryExp) {
        continue;
      }
      const BinaryExpression& binary = predicate->AsBinaryExpression();
      if (binary.Op() != BinaryOperation::kEquals ||
          binary.Left()->Type() != TypeTag::kColumnValue ||
          binary.Right()->Type() != TypeTag::kColumnValue) {
        continue;
      }
      const ColumnName& left = binary.Left()->AsColumnValue().GetColumnName();
      const ColumnName& right = binary.Right()->AsColumnValue().GetColumnName();
      const auto left_local = LocalColumnOffset(source.schema, left);
      const auto right_local = LocalColumnOffset(source.schema, right);
      if (left_local && !right_local) {
        created->local_columns.push_back(static_cast<slot_t>(*left_local));
        created->outer_columns.push_back(right);
        indexed_equalities.push_back(predicate);
      } else if (right_local && !left_local) {
        created->local_columns.push_back(static_cast<slot_t>(*right_local));
        created->outer_columns.push_back(left);
        indexed_equalities.push_back(predicate);
      }
    }
    if (created->local_columns.empty()) {
      context.execution_runtime()->unindexable_queries.insert(&statement);
      return std::nullopt;
    }
    bool single_binary_string_key = false;
    if (created->local_columns.size() == 1 &&
        source.schema.GetColumn(created->local_columns[0]).Type() ==
            ValueType::kVarChar) {
      bool plain = true;
      const Status checked = source.ForEachRow([&](const Row& row) {
        const Value& key = row[created->local_columns[0]];
        if (!key.IsNull() && !BinaryStringKey(key)) {
          plain = false;
        }
      });
      if (!plain || checked != Status::kSuccess) {
        return std::nullopt;
      }
      single_binary_string_key = true;
      const auto& runtime = *context.execution_runtime();
      const Relation* domain = runtime.correlated_outer_relation;
      const bool domain_disabled =
          SubqueryEnvDisabled("TINYLAMB_DISABLE_CORRELATED_DOMAIN_FILTER");
      if (!domain_disabled && (domain != nullptr) && !domain->HasSpill() &&
          !source.HasSpill() && domain->TotalRows() <= 2000000) {
        const auto offset =
            LocalColumnOffset(domain->schema, created->outer_columns[0]);
        if (offset) {
          // T4594: transparent hashing lets erase_if probe with the raw
          // string_view; the old std::string bucket forced a heap copy per
          // examined inner row (up to the 2M-row domain cap) just to look
          // up a byte-comparable key.
          std::unordered_set<std::string, TransparentStringHash,
                             std::equal_to<>>
              keys;
          QueryMemoryCharge domain_charge;
          size_t domain_pending_bytes = 0;
          bool compatible = true;
          auto observe_str_key = [&](std::string_view sv) -> bool {
            if (keys.emplace(sv).second) {
              domain_pending_bytes += sv.size() + 48;
              if (domain_pending_bytes >= 16384) {
                if (!domain_charge.TryAdd(domain_pending_bytes)) {
                  compatible = false;
                  return false;
                }
                domain_pending_bytes = 0;
              }
            }
            return true;
          };
          auto observe_key = [&](const Value& key) {
            if (key.IsNull()) {
              return true;
            }
            if (!BinaryStringKey(key)) {
              compatible = false;
              return false;
            }
            return observe_str_key(key.AsStringView());
          };
          if (domain->HasColumnarOnly()) {
            for (const ColumnarChunk& chunk : domain->columnar->chunks) {
              if (!compatible) {
                break;
              }
              if (chunk.rows == 0 || *offset >= chunk.columns.size()) {
                continue;
              }
              const ColumnarColumn& col = chunk.columns[*offset];
              if (!col.is_uniform) {
                Value tmp_val;
                for (size_t r = 0; r < chunk.rows; ++r) {
                  col.WriteValueInto(r, &tmp_val);
                  if (!observe_key(tmp_val)) {
                    break;
                  }
                }
              } else if (col.type == ValueType::kNull ||
                         !col.AnyNonNull(chunk.rows)) {
                continue;
              } else if (col.type != ValueType::kVarChar || col.is_interval) {
                compatible = false;
                break;
              } else if (col.has_null) {
                for (size_t r = 0; r < chunk.rows; ++r) {
                  if (col.IsNull(r)) {
                    continue;
                  }
                  const std::string_view sv = col.StringAt(r);
                  if (!BinaryStringText(sv)) {
                    compatible = false;
                    break;
                  }
                  if (!observe_str_key(sv)) {
                    break;
                  }
                }
              } else {
                for (size_t r = 0; r < chunk.rows; ++r) {
                  const std::string_view sv = col.StringAt(r);
                  if (!BinaryStringText(sv)) {
                    compatible = false;
                    break;
                  }
                  if (!observe_str_key(sv)) {
                    break;
                  }
                }
              }
            }
          } else {
            for (const auto& row : domain->InMemoryRows()) {
              if (!observe_key(row[*offset])) {
                break;
              }
            }
          }
          if (compatible && domain_pending_bytes > 0 &&
              !domain_charge.TryAdd(domain_pending_bytes)) {
            compatible = false;
          }
          if (compatible) {
            // T4539: nullopt here means "take the generic path", which
            // materializes with proper Status propagation.
            if (!source.EnsureRowsMaterialized().ok() || source.HasSpill()) {
              return std::nullopt;
            }
            std::erase_if(source.rows, [&](const Row& row) {
              const auto& key = row[created->local_columns[0]];
              return key.IsNull() || !keys.contains(key.AsStringView());
            });
            created->outer_filter_relation = domain;
            created->outer_filter_serial = runtime.correlated_outer_serial;
            ++context.execution_runtime()->correlated_domain_filter_builds;
          }
        }
      }
    }
    std::vector<Expression> correlated_expressions =
        SplitConjuncts(statement.WhereClause());
    for (const SelectSource& src : statement.Sources()) {
      if (src.join_condition) {
        // BuildInput already evaluated join_condition against the first outer
        // row's scope; if it references an outer column, this materialized
        // source cannot be reused across different outer rows.
        for (const ColumnName& column : src.join_condition->TouchedColumns()) {
          if (column.name != "*" && !LocalColumnOffset(source.schema, column)) {
            return std::nullopt;
          }
        }
        correlated_expressions.push_back(src.join_condition);
      }
      if (src.unnest) {
        correlated_expressions.push_back(src.unnest);
      }
    }
    for (const NamedExpression& item : statement.SelectList()) {
      correlated_expressions.push_back(item.expression);
    }
    correlated_expressions.insert(correlated_expressions.end(),
                                  statement.GroupBy().begin(),
                                  statement.GroupBy().end());
    if (statement.Having()) {
      correlated_expressions.push_back(statement.Having());
    }
    for (const SelectStatement::OrderByTerm& term : statement.OrderBy()) {
      correlated_expressions.push_back(term.expression);
    }
    for (const Expression& expression : correlated_expressions) {
      if (!expression) {
        continue;
      }
      for (const ColumnName& column : expression->TouchedColumns()) {
        if (column.name == "*") {
          continue;
        }
        if (LocalColumnOffset(source.schema, column)) {
          continue;
        }
        if (std::ranges::find(created->cache_outer_columns, column) ==
            created->cache_outer_columns.end()) {
          created->cache_outer_columns.push_back(column);
        }
      }
    }

    // A keyless aggregate yields exactly one row, so LIMIT 0 / OFFSET > 0
    // would demand an empty result the cached single row cannot express.
    // Keep the same no-LIMIT/no-OFFSET gate the scalar variant below uses.
    const bool aggregate_only =
        statement.GroupBy().empty() && !statement.SelectList().empty() &&
        !statement.HasLimit() && statement.Offset() == 0 &&
        std::all_of(statement.SelectList().begin(),
                    statement.SelectList().end(),
                    [](const NamedExpression& item) {
                      return ContainsAggregate(item.expression);
                    });
    std::vector<Expression> local_predicates;
    for (const Expression& predicate :
         SplitConjuncts(statement.WhereClause())) {
      const bool indexed = std::ranges::find(indexed_equalities, predicate) !=
                           indexed_equalities.end();
      if (indexed) {
        continue;
      }
      if (std::ranges::find(applied_scan_predicates, predicate) !=
          applied_scan_predicates.end()) {
        continue;
      }
      Expression residual = predicate;
      if (!NecessaryDisjunctEqualities(predicate).empty()) {
        // Each indexed strict equality is TRUE inside its matching bucket.
        // Substitute only those equality conjuncts, leaving every other OR
        // branch condition intact. This permits build-time aggregation without
        // incorrectly treating the remaining expression as outer-dependent.
        std::vector<Expression> branches;
        for (const auto& branch : SplitDisjuncts(predicate)) {
          std::vector<Expression> remaining;
          for (const auto& term : SplitConjuncts(branch)) {
            bool enforced = false;
            if (term->Type() == TypeTag::kBinaryExp) {
              const auto& binary = term->AsBinaryExpression();
              if (binary.Op() == BinaryOperation::kEquals &&
                  binary.Left()->Type() == TypeTag::kColumnValue &&
                  binary.Right()->Type() == TypeTag::kColumnValue) {
                const auto pair = EqualityPairKey(
                    binary.Left()->AsColumnValue().GetColumnName(),
                    binary.Right()->AsColumnValue().GetColumnName());
                enforced = std::ranges::any_of(
                    indexed_equalities, [&](const auto& equality) {
                      const auto& eq_bin = equality->AsBinaryExpression();
                      return pair ==
                             EqualityPairKey(
                                 eq_bin.Left()->AsColumnValue().GetColumnName(),
                                 eq_bin.Right()
                                     ->AsColumnValue()
                                     .GetColumnName());
                    });
              }
            }
            if (!enforced) {
              remaining.push_back(term);
            }
          }
          branches.push_back(remaining.empty() ? ConstantValueExp(Value(1))
                                               : CombineConjuncts(remaining));
        }
        residual = CombineDisjuncts(branches);
      }
      local_predicates.push_back(std::move(residual));
    }

    const bool integer_key =
        SingleIntegerJoinKey(source.schema, created->local_columns);
    const bool packed_two_int_key =
        !integer_key && created->local_columns.size() == 2 &&
        std::ranges::all_of(created->local_columns, [&](slot_t col_idx) {
          if (col_idx >= source.schema.ColumnCount()) {
            return false;
          }
          const ValueType t = source.schema.GetColumn(col_idx).Type();
          return t == ValueType::kInt64 || t == ValueType::kDate;
        });
    const auto try_pack_two_int_key = [&](const Row& row,
                                          int64_t* out_key) -> bool {
      const int64_t k0 = IntegerJoinKey(row, created->local_columns[0]);
      const int64_t k1 = IntegerJoinKey(row, created->local_columns[1]);
      if (k0 < std::numeric_limits<int32_t>::min() ||
          k0 > std::numeric_limits<int32_t>::max() ||
          k1 < std::numeric_limits<int32_t>::min() ||
          k1 > std::numeric_limits<int32_t>::max()) {
        return false;
      }
      const uint64_t u = (static_cast<uint64_t>(
                              static_cast<uint32_t>(static_cast<int32_t>(k0)))
                          << 32) |
                         static_cast<uint64_t>(
                             static_cast<uint32_t>(static_cast<int32_t>(k1)));
      *out_key = static_cast<int64_t>(u);
      return true;
    };
    const auto integer_key_value = [&](int64_t key) {
      const Column& column =
          source.schema.GetColumn(created->local_columns.front());
      Value value = column.Type() == ValueType::kDate ? Value::DateFromDays(key)
                                                      : Value(key);
      if (column.IsUnsigned()) {
        value = value.WithUnsigned();
      }
      return value;
    };
    const auto packed_two_int_key_encoded = [&](int64_t key) {
      const auto u = static_cast<uint64_t>(key);
      const int64_t k0 = static_cast<int32_t>(static_cast<uint32_t>(u >> 32));
      const int64_t k1 =
          static_cast<int32_t>(static_cast<uint32_t>(u & 0xFFFFFFFFULL));
      const Column& c0 = source.schema.GetColumn(created->local_columns[0]);
      const Column& c1 = source.schema.GetColumn(created->local_columns[1]);
      Value v0 =
          c0.Type() == ValueType::kDate ? Value::DateFromDays(k0) : Value(k0);
      if (c0.IsUnsigned()) {
        v0 = v0.WithUnsigned();
      }
      Value v1 =
          c1.Type() == ValueType::kDate ? Value::DateFromDays(k1) : Value(k1);
      if (c1.IsUnsigned()) {
        v1 = v1.WithUnsigned();
      }
      return Row({std::move(v0), std::move(v1)}).EncodeMemcomparableFormat();
    };

    std::vector<Expression> build_predicates;
    std::vector<Expression> probe_predicates;
    bool references_outer = false;
    auto check = [&](const Expression& expression) {
      if (!expression) {
        return;
      }
      for (const ColumnName& column : expression->TouchedColumns()) {
        if (column.name == "*") {
          continue;
        }
        if (!LocalColumnOffset(source.schema, column)) {
          references_outer = true;
        }
      }
    };
    for (const Expression& predicate : local_predicates) {
      bool predicate_references_outer = false;
      if (predicate) {
        for (const ColumnName& column : predicate->TouchedColumns()) {
          if (column.name != "*" && !LocalColumnOffset(source.schema, column)) {
            predicate_references_outer = true;
            break;
          }
        }
      }
      references_outer |= predicate_references_outer;
      if (predicate_references_outer) {
        probe_predicates.push_back(predicate);
      } else {
        build_predicates.push_back(predicate);
      }
    }
    if (aggregate_only) {
      for (const NamedExpression& item : statement.SelectList()) {
        check(item.expression);
      }
      check(statement.Having());
      for (const auto& term : statement.OrderBy()) {
        check(term.expression);
      }
    }
    const bool simple_exists_projection =
        exists_only && statement.GroupBy().empty() &&
        statement.Having() == nullptr && statement.OrderBy().empty() &&
        !statement.Distinct() && !statement.HasLimit() &&
        statement.Offset() == 0 && !statement.Sources()[0].sample &&
        !statement.Sources()[0].join_condition &&
        std::ranges::all_of(
            statement.SelectList(),
            [&](const NamedExpression& item) {
              if (!item.expression) {
                return false;
              }
              if (item.expression->Type() == TypeTag::kConstantValue) {
                return true;
              }
              if (item.expression->Type() != TypeTag::kColumnValue) {
                return false;
              }
              const ColumnName& name =
                  item.expression->AsColumnValue().GetColumnName();
              return name.name == "*" ||
                     LocalColumnOffset(source.schema, name).has_value();
            }) &&
        std::ranges::all_of(local_predicates, [](const Expression& predicate) {
          return predicate && !ContainsQuery(predicate) &&
                 !ContainsAggregate(predicate);
        });
    const bool residual_exists_fast_path =
        simple_exists_projection && !aggregate_only && integer_key &&
        created->local_columns.size() == 1 && !probe_predicates.empty();
    // BTW 2025 ("Improving Unnesting of Complex Queries", Neumann):
    // When a correlated subquery has both a correlation equality key and
    // residual outer-dependent predicates/expressions (e.g. inner.k = outer.k
    // AND inner.val > outer.thresh with COUNT/SUM/scalar), bucket the inner
    // relation by the correlation key once (applying only inner-local
    // build_predicates) and evaluate the residual + FinishQuery over only the
    // matching bucket instead of falling back to O(|Outer| * |Inner|) Apply.
    const bool generalized_residual_unnest =
        references_outer && !residual_exists_fast_path &&
        !SubqueryEnvDisabled("TINYLAMB_DISABLE_GENERALIZED_UNNEST");
    if (references_outer && !residual_exists_fast_path &&
        !generalized_residual_unnest) {
      context.execution_runtime()->unindexable_queries.insert(&statement);
      return std::nullopt;
    }
    if (residual_exists_fast_path) {
      created->exists_residual_fast_path = true;
      created->exists_residual_predicates = probe_predicates;
    }

    if (source.FinishSpill() != Status::kSuccess) {
      return std::nullopt;
    }
    Status group_error{Status::kSuccess};
    if (aggregate_only && !generalized_residual_unnest) {
      // One-pass hash aggregate into finished scalar results. Storing only
      // aggregates (not every lineitem row) keeps Q17-style subqueries small.
      created->preaggregated = true;
      std::vector<const AggregateExpression*> aggregate_expressions;
      std::unordered_set<const AggregateExpression*> seen_aggregates;
      for (const NamedExpression& item : statement.SelectList()) {
        CollectAggregates(item.expression, &aggregate_expressions,
                          &seen_aggregates);
      }
      // HAVING may reference aggregates that the select list does not emit
      // (e.g. `SELECT COUNT(*) ... HAVING SUM(x) > 0`); each one needs its
      // own accumulator so the group filter below can evaluate it.
      CollectAggregates(statement.Having(), &aggregate_expressions,
                        &seen_aggregates);
      // Shape analysis depends on the expression and schema, not the group.
      // Correlated MIN/MAX builds often have thousands of tiny groups.
      std::vector<AggregateAccumulator::Shape> aggregate_shapes;
      aggregate_shapes.reserve(aggregate_expressions.size());
      for (const auto* aggregate : aggregate_expressions) {
        aggregate_shapes.push_back(
            AggregateAccumulator::AnalyzeShape(aggregate, &source.schema));
      }
      struct GroupAggs {
        std::vector<AggregateAccumulator> accumulators;
      };
      // A/B hatch: TINYLAMB_DISABLE_FLAT_GROUP_MAP=1 restores the node-based
      // unordered_map for int group keys; the adapter keeps every use site
      // identical across the two backends.
      const bool flat_map_disabled =
          SubqueryEnvDisabled("TINYLAMB_DISABLE_FLAT_GROUP_MAP");
      using IntGroupMap = IntGroupMapAdapter<GroupAggs>;
      IntGroupMap int_groups{!flat_map_disabled};
      std::unordered_map<std::string, GroupAggs> str_groups;
      std::unordered_map<std::string, GroupAggs, TransparentStringHash,
                         TransparentStringEqual>
          raw_str_groups;
      const bool preagg_scalar_shape =
          scalar_answer != nullptr && !exists_only &&
          statement.SelectList().size() == 1 && !statement.AsStruct() &&
          !statement.HasLimit() && statement.Offset() == 0 &&
          created->cache_outer_columns.size() == created->outer_columns.size();
      const bool can_use_preagg_str_scalars =
          preagg_scalar_shape && single_binary_string_key;
      // Column-vs-column conjuncts over same-type INT64/DATE columns (Q21's
      // l_receiptdate > l_commitdate) evaluate positionally: peeling them out
      // of the bytecode residual keeps the per-row filter allocation-free.
      // Both conjunct styles must pass, and a positional compare can never
      // raise, so the tolerant-combination semantics are unchanged.
      struct ColumnCompare {
        slot_t a;
        slot_t b;
        BinaryOperation op;
      };
      // A/B hatch: TINYLAMB_DISABLE_AGG_COLUMN_PEEK=1 keeps column-vs-column
      // conjuncts in the bytecode residual (the pre-change behavior).
      const bool column_peek_disabled =
          SubqueryEnvDisabled("TINYLAMB_DISABLE_AGG_COLUMN_PEEK");
      std::vector<ColumnCompare> column_compares;
      std::vector<Expression> residual_predicates;
      residual_predicates.reserve(local_predicates.size());
      for (const Expression& predicate : local_predicates) {
        bool peeled = false;
        if (!column_peek_disabled && predicate &&
            predicate->Type() == TypeTag::kBinaryExp) {
          const BinaryExpression& binary = predicate->AsBinaryExpression();
          const BinaryOperation op = binary.Op();
          if (op == BinaryOperation::kEquals ||
              op == BinaryOperation::kNotEquals ||
              op == BinaryOperation::kGreaterThan ||
              op == BinaryOperation::kGreaterThanEquals ||
              op == BinaryOperation::kLessThan ||
              op == BinaryOperation::kLessThanEquals) {
            if (binary.Left()->Type() == TypeTag::kColumnValue &&
                binary.Right()->Type() == TypeTag::kColumnValue) {
              const std::optional<slot_t> a = LocalColumnOffset(
                  source.schema,
                  binary.Left()->AsColumnValue().GetColumnName());
              const std::optional<slot_t> b = LocalColumnOffset(
                  source.schema,
                  binary.Right()->AsColumnValue().GetColumnName());
              if (a && b) {
                const ValueType ta = source.schema.GetColumn(*a).Type();
                const ValueType tb = source.schema.GetColumn(*b).Type();
                // The peek below compares raw int64 cells. UNSIGNED columns
                // use the uint64 domain in the AST/bytecode evaluator, so a
                // peeled comparison would silently change a 2^64-1 vs 1
                // result. Keep those predicates in the residual instead.
                if (ta == tb &&
                    (ta == ValueType::kInt64 || ta == ValueType::kDate) &&
                    !source.schema.GetColumn(*a).IsUnsigned() &&
                    !source.schema.GetColumn(*b).IsUnsigned()) {
                  column_compares.push_back({*a, *b, op});
                  peeled = true;
                }
              }
            }
          }
        }
        if (!peeled) {
          residual_predicates.push_back(predicate);
        }
      }
      const CompiledScanFilter local_filter =
          CompileScanFilter(residual_predicates, source.schema);
      auto column_compares_pass = [&](const Row& row) -> bool {
        for (const ColumnCompare& compare : column_compares) {
          const Value& left = row[compare.a];
          const Value& right = row[compare.b];
          if (left.IsNull() || right.IsNull()) {
            return false;
          }
          const int64_t lv = left.value.int_value;
          const int64_t rv = right.value.int_value;
          bool keep = false;
          switch (compare.op) {
            case BinaryOperation::kEquals:
              keep = lv == rv;
              break;
            case BinaryOperation::kNotEquals:
              keep = lv != rv;
              break;
            case BinaryOperation::kGreaterThan:
              keep = lv > rv;
              break;
            case BinaryOperation::kGreaterThanEquals:
              keep = lv >= rv;
              break;
            case BinaryOperation::kLessThan:
              keep = lv < rv;
              break;
            case BinaryOperation::kLessThanEquals:
              keep = lv <= rv;
              break;
            default:
              return false;
          }
          if (!keep) {
            return false;
          }
        }
        return true;
      };
      // Child column fast path: an aggregate whose input is a plain column
      // (the Q17 avg(l_quantity) shape) skips per-row AST evaluation, which
      // would otherwise resolve the column by name for every build row.
      std::vector<std::optional<slot_t>> aggregate_child_columns(
          aggregate_expressions.size(), std::nullopt);
      for (size_t i = 0; i < aggregate_expressions.size(); ++i) {
        const AggregateExpression& aggregate = *aggregate_expressions[i];
        if (!IsCountStar(aggregate) && aggregate.Child() &&
            aggregate.Child()->Type() == TypeTag::kColumnValue) {
          aggregate_child_columns[i] = LocalColumnOffset(
              source.schema,
              aggregate.Child()->AsColumnValue().GetColumnName());
        }
      }
      // Small scalar extrema builds need one Value per key, not a vector of
      // general accumulator states followed by a second map of final values.
      bool direct_extrema = preagg_scalar_shape && integer_key &&
                            source.TotalRows() < 16384 && !statement.Having() &&
                            aggregate_expressions.size() == 1 &&
                            statement.SelectList()[0].expression.get() ==
                                aggregate_expressions[0] &&
                            aggregate_child_columns[0].has_value();
      bool direct_min = false;
      if (direct_extrema) {
        const auto& aggregate = *aggregate_expressions[0];
        direct_min = aggregate.GetType() == AggregationType::kMin;
        direct_extrema =
            (direct_min || aggregate.GetType() == AggregationType::kMax) &&
            !aggregate_shapes[0].needs_buffer && !aggregate.Distinct() &&
            !aggregate.WhereFilter() && !aggregate.SecondaryArg() &&
            aggregate.TrailingArgs().empty();
      }
      // Worker-safe aggregation check: plain-column inputs (or count(*))
      // for streaming SUM/AVG/COUNT/MIN/MAX let the build run as a parallel
      // row-slice reduction; anything else (per-row filters, buffered
      // aggregates) falls back to the serial pass.  COUNT(DISTINCT
      // plain-column) also qualifies: its partials merge as a set union
      // (AggregateAccumulator::Merge), which keeps Q21-style whole-table
      // COUNT(DISTINCT l_suppkey) builds parallel.  DISTINCT on SUM/AVG has
      // no exact set-union merge, so it stays serial.
      bool build_parallel = (integer_key || packed_two_int_key) &&
                            !source.HasSpill() && source.TotalRows() >= 16384;
      std::vector<bool> worker_safe(aggregate_expressions.size(), false);
      for (size_t i = 0; build_parallel && i < aggregate_expressions.size();
           ++i) {
        const AggregateExpression& aggregate = *aggregate_expressions[i];
        const bool distinct_count_disabled =
            SubqueryEnvDisabled("TINYLAMB_DISABLE_PARALLEL_COUNT_DISTINCT");
        const bool distinct_count =
            !distinct_count_disabled && aggregate.Distinct() &&
            aggregate.GetType() == AggregationType::kCount;
        // Only accumulator kinds whose parallel partials merge exactly
        // (AggregateAccumulator::Merge) may aggregate inside a worker.
        // Buffered aggregates (ARRAY_AGG/STRING_AGG/group-context kinds)
        // keep their inputs in `buffer_`, which Merge never combines, and
        // kinds like LOGICAL_*/BIT_*/ANY_VALUE neither merge nor set the
        // `count` marker the merge below uses to detect empty partials.
        const bool mergeable_type =
            aggregate.GetType() == AggregationType::kCount ||
            aggregate.GetType() == AggregationType::kSum ||
            aggregate.GetType() == AggregationType::kAvg ||
            aggregate.GetType() == AggregationType::kMin ||
            aggregate.GetType() == AggregationType::kMax;
        const bool safe =
            mergeable_type &&
            (IsCountStar(aggregate) ||
             (aggregate_child_columns[i].has_value() &&
              !aggregate.WhereFilter() &&
              aggregate.Having() == AggregateHavingModifier::kNone &&
              aggregate.InnerOrderBy().empty() && !aggregate.SecondaryArg() &&
              (!aggregate.Distinct() || distinct_count) &&
              aggregate.TrailingArgs().empty())) &&
            (IsCountStar(aggregate) ||
             LocalColumnOffset(
                 source.schema,
                 aggregate.Child()->AsColumnValue().GetColumnName())
                 .has_value());
        worker_safe[i] = safe;
        build_parallel = build_parallel && safe;
      }
      struct BuildWorker {
        IntGroupMap int_groups;
        std::vector<Row> deferred;
      };
      // Hatch plumbing: worker maps share the outer map's backend choice.
      const bool use_flat_groups = !flat_map_disabled;
      auto accumulate_one = [&](const Row& row) -> void {
        if (HasNullKey(row, created->local_columns)) {
          return;
        }
        if (!column_compares_pass(row)) {
          return;
        }
        if (!MatchScanFilter(row, source.schema, local_filter, nullptr, context,
                             ctes, &group_error)) {
          return;
        }
        if (direct_extrema) {
          Value* extreme = created->preagg_int_scalars.TryEmplaceCharged(
              IntegerJoinKey(row, created->local_columns[0]),
              created->build_charge);
          if (extreme == nullptr) {
            group_error = Status::kMemoryLimitExceeded;
            return;
          }
          const Value& value = row[*aggregate_child_columns[0]];
          if (value.IsNull()) {
            return;
          }
          if (value.type == ValueType::kDouble &&
              std::isnan(value.value.double_value)) {
            *extreme = Value(std::numeric_limits<double>::quiet_NaN());
          } else if (extreme->type != ValueType::kDouble ||
                     !std::isnan(extreme->value.double_value)) {
            if (extreme->IsNull() ||
                (direct_min ? value < *extreme : *extreme < value)) {
              *extreme = value;
            }
          }
          return;
        }
        GroupAggs* group = nullptr;
        std::string str_key;
        int64_t int_key = 0;
        if (integer_key) {
          int_key = IntegerJoinKey(row, created->local_columns[0]);
          group = int_groups.TryEmplace(int_key).first;
        } else if (packed_two_int_key && try_pack_two_int_key(row, &int_key)) {
          group = int_groups.TryEmplace(int_key).first;
        } else if (can_use_preagg_str_scalars) {
          const std::string_view key_sv =
              row[created->local_columns[0]].AsStringView();
          auto it = raw_str_groups.find(key_sv);
          if (it == raw_str_groups.end()) {
            it = raw_str_groups.emplace(std::string(key_sv), GroupAggs{}).first;
          }
          group = &it->second;
        } else {
          str_key = EncodeJoinKey(row, created->local_columns);
          group = &str_groups[str_key];
        }
        if (group->accumulators.empty()) {
          group->accumulators.reserve(aggregate_expressions.size());
          for (size_t i = 0; i < aggregate_expressions.size(); ++i) {
            group->accumulators.emplace_back(aggregate_expressions[i],
                                             aggregate_shapes[i]);
          }
        }
        Scope scope{.row = &row, .schema = &source.schema, .outer = nullptr};
        auto eval_group_value =
            [&](const Expression& expr) -> std::optional<Value> {
          if (group_error != Status::kSuccess) {
            return std::nullopt;
          }
          StatusOr<Value> v = TryEvaluate(expr, scope, nullptr, context, ctes);
          if (!v.HasValue()) {
            group_error = v.GetStatus();
            return std::nullopt;
          }
          return v.MoveValue();
        };
        for (size_t i = 0; i < aggregate_expressions.size(); ++i) {
          const AggregateExpression& aggregate = *aggregate_expressions[i];
          if (aggregate.WhereFilter()) {
            std::optional<Value> keep =
                eval_group_value(aggregate.WhereFilter());
            if (!keep.has_value()) {
              return;
            }
            if (!Truthy(*keep)) {
              continue;
            }
          }
          if (IsCountStar(aggregate)) {
            if (Status st = group->accumulators[i].Add(Value(1));
                st != Status::kSuccess) {
              group_error = st;
              return;
            }
            continue;
          }
          AggregateInput input;
          std::optional<Value> value;
          if (aggregate_child_columns[i].has_value()) {
            value = row[*aggregate_child_columns[i]];
          } else {
            value = eval_group_value(aggregate.Child());
          }
          if (!value.has_value()) {
            return;
          }
          input.value = std::move(*value);
          if (aggregate.Having() != AggregateHavingModifier::kNone &&
              aggregate.HavingCondition()) {
            std::optional<Value> cond =
                eval_group_value(aggregate.HavingCondition());
            if (!cond.has_value()) {
              return;
            }
            input.condition = std::move(*cond);
          }
          for (const auto& term : aggregate.InnerOrderBy()) {
            std::optional<Value> key = eval_group_value(term.expression);
            if (!key.has_value()) {
              return;
            }
            input.order_keys.push_back(std::move(*key));
          }
          if (aggregate.GetType() == AggregationType::kStringAgg &&
              aggregate.SecondaryArg()) {
            std::optional<Value> aux =
                eval_group_value(aggregate.SecondaryArg());
            if (!aux.has_value()) {
              return;
            }
            input.auxiliary = std::move(*aux);
          }
          for (const Expression& extra : aggregate.TrailingArgs()) {
            if (extra) {
              std::optional<Value> trail = eval_group_value(extra);
              if (!trail.has_value()) {
                return;
              }
              input.trailing_values.push_back(std::move(*trail));
            }
          }
          if (Status st = group->accumulators[i].Add(std::move(input));
              st != Status::kSuccess) {
            group_error = st;
            return;
          }
        }
      };
      if (build_parallel) {
        // Parallel reduction: workers slice the materialized rows, keep
        // per-key accumulator maps, and the main thread merges the scalar
        // streaming states (AggregateAccumulator::Merge).  Worker filters
        // use the worker-safe subset (simple compares + compiled residual
        // bytecode); rows they cannot decide are deferred to the serial
        // pass below.
        const auto build_rows = source.TotalRows();
        const auto workers =
            ParallelWorkerCount(std::max<size_t>(1, build_rows / 4096));
        const WorkerScanFilterPrograms worker_programs =
            workers > 1 ? CompileWorkerFilter(local_filter, source.schema)
                        : WorkerScanFilterPrograms{};
        if (workers > 1 && worker_programs.complete) {
          // T4539: nullopt = take the generic path (builder contract).
          if (source.HasColumnarOnly() &&
              !source.EnsureRowsMaterialized().ok()) {
            return std::nullopt;
          }
          // EnsureRowsMaterialized() may stream directly into a SpillFile and
          // leave InMemoryRows() empty while returning kSuccess. Never index
          // build_vector[ri] across spilled or under-sized buffers.
          if (source.HasSpill() || source.InMemoryRows().size() < build_rows) {
            return std::nullopt;
          }
          std::vector<BuildWorker> build_workers(workers);
          for (BuildWorker& local : build_workers) {
            local.int_groups.set_use_flat(use_flat_groups);
          }
          std::vector<Status> build_errors(workers, Status::kSuccess);
          std::atomic<size_t> next_chunk{0};
          const size_t chunk_rows = 8192;
          const size_t chunk_count = (build_rows + chunk_rows - 1) / chunk_rows;
          const std::span<const Row> build_vector = source.InMemoryRows();
          const CompiledScanFilter& shared_filter = local_filter;
          const int64_t deadline_ns = Transaction::ThreadStatementDeadlineNs();
          std::atomic<bool> build_timed_out{false};
          const Status par_status = RunParallelTasks(workers, [&](size_t w) {
            Transaction::ScopedThreadStatementDeadline deadline_guard(
                deadline_ns);
            BuildWorker& local = build_workers[w];
            while (!build_timed_out.load(std::memory_order_relaxed)) {
              if (const Status ts = Transaction::CheckThreadStatementTimeout();
                  ts != Status::kSuccess) {
                build_errors[w] = ts;
                build_timed_out.store(true, std::memory_order_relaxed);
                break;
              }
              const size_t ci = next_chunk.fetch_add(1);
              if (ci >= chunk_count) {
                break;
              }
              const size_t begin = ci * chunk_rows;
              const size_t end = std::min(
                  {build_rows, build_vector.size(), begin + chunk_rows});
              for (size_t ri = begin; ri < end; ++ri) {
                const Row& row = build_vector[ri];
                if (HasNullKey(row, created->local_columns)) {
                  continue;
                }
                if (!column_compares_pass(row)) {
                  continue;
                }
                const int verdict = MatchScanFilterWorker(
                    row, source.schema, shared_filter, worker_programs);
                if (verdict == 2) {
                  local.deferred.push_back(row);
                } else if (verdict == 1) {
                  int64_t key = 0;
                  if (integer_key) {
                    key = IntegerJoinKey(row, created->local_columns[0]);
                  } else if (!try_pack_two_int_key(row, &key)) {
                    local.deferred.push_back(row);
                    continue;
                  }
                  auto [group, inserted] = local.int_groups.TryEmplace(key);
                  if (inserted) {
                    group->accumulators.reserve(aggregate_expressions.size());
                    for (size_t i = 0; i < aggregate_expressions.size(); ++i) {
                      group->accumulators.emplace_back(aggregate_expressions[i],
                                                       aggregate_shapes[i]);
                    }
                  }
                  for (size_t i = 0; i < aggregate_expressions.size(); ++i) {
                    if (!worker_safe[i]) {
                      continue;
                    }
                    if (IsCountStar(*aggregate_expressions[i])) {
                      if (Status st = group->accumulators[i].Add(Value(1));
                          st != Status::kSuccess) {
                        build_errors[w] = st;
                        return;
                      }
                      continue;
                    }
                    if (Status st = group->accumulators[i].Add(
                            row[*aggregate_child_columns[i]]);
                        st != Status::kSuccess) {
                      build_errors[w] = st;
                      return;
                    }
                  }
                }
              }
            }
          });
          // A worker exception (e.g. std::bad_alloc while growing a group
          // map) must not cross the StatusOr boundary of TryEvaluate; this
          // builder's contract is "nullopt = take the generic path".
          if (!par_status.ok()) {
            return std::nullopt;
          }
          for (const Status& st : build_errors) {
            if (st != Status::kSuccess) {
              if (st.GetCode() == StatusCode::kQueryCanceled &&
                  scalar_error != nullptr) {
                *scalar_error = st;
              }
              return std::nullopt;
            }
          }
          for (BuildWorker& local : build_workers) {
            local.int_groups.ForEach([&](int64_t key, GroupAggs& group) {
              auto [dst, inserted] = int_groups.TryEmplace(key);
              if (inserted) {
                dst->accumulators = std::move(group.accumulators);
                return;
              }
              for (size_t i = 0; i < dst->accumulators.size(); ++i) {
                if (group.accumulators[i].count == 0) {
                  continue;
                }
                if (Status st =
                        dst->accumulators[i].Merge(group.accumulators[i]);
                    st != Status::kSuccess) {
                  group_error = st;
                }
              }
            });
            if (group_error != Status::kSuccess) {
              return std::nullopt;
            }
          }
          for (BuildWorker& local : build_workers) {
            for (const Row& row : local.deferred) {
              accumulate_one(row);
              if (group_error != Status::kSuccess) {
                break;
              }
            }
          }
          if (group_error != Status::kSuccess) {
            return std::nullopt;
          }
          build_parallel = true;
        } else {
          build_parallel = false;
        }
      }
      if (!build_parallel) {
        if (source.HasColumnarOnly()) {
          const auto required = RequiredColumns(statement, source.schema, true);
          Row scratch;
          scratch.values_.resize(source.schema.ColumnCount());
          for (const auto& chunk : source.columnar->chunks) {
            for (size_t r = 0; r < chunk.rows; ++r) {
              for (const slot_t c : required) {
                chunk.columns[c].WriteValueInto(r, &scratch.values_[c]);
              }
              accumulate_one(scratch);
              if (!group_error.ok()) {
                return std::nullopt;
              }
            }
          }
        } else if (source.ForEachRow(accumulate_one) != Status::kSuccess) {
          return std::nullopt;
        }
      }
      if (group_error != Status::kSuccess) {
        return std::nullopt;  // Fall back to the generic (diagnostic) path.
      }
      // Projection names are group-invariant; building them per group showed
      // up as a multi-million-string cost on Q18/Q21-sized builds.
      std::vector<std::string> emit_names(statement.SelectList().size());
      for (size_t i = 0; i < statement.SelectList().size(); ++i) {
        emit_names[i] = ProjectionName(statement.SelectList()[i], i);
      }
      const bool can_use_preagg_int_scalars =
          preagg_scalar_shape &&
          (integer_key || (packed_two_int_key && str_groups.empty()));
      const Expression& select0_expr =
          !statement.SelectList().empty() ? statement.SelectList()[0].expression
                                          : Expression{};
      const bool fast_bare_agg = statement.Having() == nullptr &&
                                 aggregate_expressions.size() == 1 &&
                                 select0_expr != nullptr &&
                                 select0_expr.get() == aggregate_expressions[0];
      bool fast_const_op_agg = false;
      bool fast_const_on_left = false;
      BinaryOperation fast_agg_bin_op = BinaryOperation::kMultiply;
      double fast_agg_const = 0.0;
      if (!fast_bare_agg && statement.Having() == nullptr &&
          aggregate_expressions.size() == 1 && select0_expr != nullptr &&
          select0_expr->Type() == TypeTag::kBinaryExp) {
        const BinaryExpression& bin = select0_expr->AsBinaryExpression();
        if (bin.Op() == BinaryOperation::kMultiply ||
            bin.Op() == BinaryOperation::kAdd ||
            bin.Op() == BinaryOperation::kSubtract) {
          const Expression& lhs = bin.Left();
          const Expression& rhs = bin.Right();
          const Value* cval = nullptr;
          if (lhs && rhs && lhs->Type() == TypeTag::kConstantValue &&
              rhs.get() == aggregate_expressions[0]) {
            cval = &lhs->AsConstantValue().GetValue();
            fast_const_on_left = true;
          } else if (lhs && rhs && rhs->Type() == TypeTag::kConstantValue &&
                     lhs.get() == aggregate_expressions[0]) {
            cval = &rhs->AsConstantValue().GetValue();
            fast_const_on_left = false;
          }
          if (cval != nullptr && !cval->IsNull() && !cval->IsUnsigned() &&
              (cval->type == ValueType::kDouble ||
               cval->type == ValueType::kInt64)) {
            fast_agg_const = cval->type == ValueType::kDouble
                                 ? cval->value.double_value
                                 : static_cast<double>(cval->value.int_value);
            if (std::isfinite(fast_agg_const)) {
              fast_const_op_agg = true;
              fast_agg_bin_op = bin.Op();
            }
          }
        }
      }
      auto eval_group_scalar = [&](GroupAggs& group, bool* kept,
                                   Value* out_val) {
        *kept = false;
        if (fast_bare_agg && group.accumulators.size() == 1) {
          StatusOr<Value> finished = group.accumulators[0].TryFinish();
          if (!finished.HasValue()) {
            group_error = finished.GetStatus();
            return;
          }
          *out_val = finished.MoveValue();
          *kept = true;
          return;
        }
        if (fast_const_op_agg && group.accumulators.size() == 1) {
          StatusOr<Value> finished = group.accumulators[0].TryFinish();
          if (!finished.HasValue()) {
            group_error = finished.GetStatus();
            return;
          }
          const Value& fv = finished.Value();
          if (fv.IsNull()) {
            *out_val = Value();
            *kept = true;
            return;
          }
          if (fv.type == ValueType::kDouble &&
              std::isfinite(fv.value.double_value)) {
            const double a =
                fast_const_on_left ? fast_agg_const : fv.value.double_value;
            const double b =
                fast_const_on_left ? fv.value.double_value : fast_agg_const;
            double res = 0.0;
            if (fast_agg_bin_op == BinaryOperation::kMultiply) {
              res = a * b;
            } else if (fast_agg_bin_op == BinaryOperation::kAdd) {
              res = a + b;
            } else {
              res = a - b;
            }
            if (std::isfinite(res)) {
              *out_val = Value(res);
              *kept = true;
              return;
            }
          }
        }
        AggregateResultMap aggregate_results;
        aggregate_results.reserve(group.accumulators.size());
        for (AggregateAccumulator& accumulator : group.accumulators) {
          StatusOr<Value> finished = accumulator.TryFinish();
          if (!finished.HasValue()) {
            group_error = finished.GetStatus();
            return;
          }
          aggregate_results.emplace(accumulator.expression,
                                    finished.MoveValue());
        }
        Row representative;
        Scope scope{
            .row = &representative, .schema = &source.schema, .outer = nullptr};
        if (statement.Having()) {
          if (group_error != Status::kSuccess) {
            return;
          }
          StatusOr<Value> keep = TryEvaluate(statement.Having(), scope,
                                             &aggregate_results, context, ctes);
          if (!keep.HasValue()) {
            group_error = keep.GetStatus();
            return;
          }
          if (!Truthy(keep.Value())) {
            return;
          }
        }
        if (group_error != Status::kSuccess) {
          return;
        }
        StatusOr<Value> v =
            TryEvaluate(statement.SelectList()[0].expression, scope,
                        &aggregate_results, context, ctes);
        if (!v.HasValue()) {
          group_error = v.GetStatus();
          return;
        }
        *out_val = v.MoveValue();
        *kept = true;
      };
      RelationPtr rejected_group;
      auto emit_group = [&](const std::string& key, GroupAggs& group) {
        AggregateResultMap aggregate_results;
        aggregate_results.reserve(group.accumulators.size());
        for (AggregateAccumulator& accumulator : group.accumulators) {
          StatusOr<Value> finished = accumulator.TryFinish();
          if (!finished.HasValue()) {
            group_error = finished.GetStatus();
            return;
          }
          aggregate_results.emplace(accumulator.expression,
                                    finished.MoveValue());
        }
        Row representative;
        Scope scope{
            .row = &representative, .schema = &source.schema, .outer = nullptr};
        // Cache an empty result for a rejected group. Only a missing key
        // should be evaluated as an aggregate over empty input.
        if (statement.Having()) {
          if (group_error != Status::kSuccess) {
            return;
          }
          StatusOr<Value> keep = TryEvaluate(statement.Having(), scope,
                                             &aggregate_results, context, ctes);
          if (!keep.HasValue()) {
            group_error = keep.GetStatus();
            return;
          }
          if (!Truthy(keep.Value())) {
            if (exists_only) {
              if (!created->build_charge.TryAdd(key.size() + 16)) {
                group_error = Status::kMemoryLimitExceeded;
                return;
              }
              created->cached_exists_results.emplace(key, false);
              return;
            }
            if (!rejected_group) {
              std::vector<Column> columns;
              columns.reserve(emit_names.size());
              for (const auto& name : emit_names) {
                columns.emplace_back(name, ValueType::kNull);
              }
              auto empty = std::make_shared<Relation>();
              empty->schema = Schema("", std::move(columns));
              rejected_group = std::move(empty);
            }
            if (!created->build_charge.TryAdd(key.size() + 64)) {
              group_error = Status::kMemoryLimitExceeded;
              return;
            }
            created->cached_results.emplace(key, rejected_group);
            return;
          }
        }
        std::vector<Value> values;
        values.reserve(statement.SelectList().size());
        for (const NamedExpression& item : statement.SelectList()) {
          if (group_error != Status::kSuccess) {
            return;
          }
          StatusOr<Value> v = TryEvaluate(item.expression, scope,
                                          &aggregate_results, context, ctes);
          if (!v.HasValue()) {
            group_error = v.GetStatus();
            return;
          }
          values.push_back(v.MoveValue());
        }
        if (exists_only) {
          if (!created->build_charge.TryAdd(key.size() + 16)) {
            group_error = Status::kMemoryLimitExceeded;
            return;
          }
          created->cached_exists_results.emplace(key, true);
          return;
        }
        // Build the schema from the local values directly: AddRow may spill
        // and empty `finished.rows`, so rows[0] is not safe to read back.
        std::vector<Column> columns;
        columns.reserve(values.size());
        for (size_t i = 0; i < values.size(); ++i) {
          columns.emplace_back(emit_names[i], ValueTypeOf(values[i]));
          columns.back().SetUnsigned(values[i].IsUnsigned());
        }
        Relation finished;
        finished.schema = Schema("", std::move(columns));
        finished.AddRow(Row(std::move(values)));
        finished.FreezeSharedRows();
        // `finished` already tracks its row bytes via Relation's own charge;
        // charge only map-entry overhead to `build_charge` (no double-count).
        const size_t entry_bytes = key.size() + 64;
        if (!created->build_charge.TryAdd(entry_bytes)) {
          group_error = Status::kMemoryLimitExceeded;
          return;
        }
        created->cached_results.emplace(
            key, std::make_shared<Relation>(std::move(finished)));
      };
      // `source` rows have been fully folded into `int_groups` / `str_groups`
      // (only `source.schema` is referenced during group emission); release
      // `source`'s buffered rows and memory charge before materializing the
      // compact preaggregated results under tight QueryMemoryBudget limits.
      source.ResetContents();
      if (direct_extrema) {
        created->has_preagg_int_scalars = true;
        created->preagg_empty_has_row = true;
        created->preagg_empty_scalar = Value();
      } else if (can_use_preagg_int_scalars || can_use_preagg_str_scalars) {
        GroupAggs empty_group;
        empty_group.accumulators.reserve(aggregate_expressions.size());
        for (const AggregateExpression* aggregate : aggregate_expressions) {
          empty_group.accumulators.emplace_back(aggregate, &source.schema);
        }
        bool empty_kept = false;
        Value empty_val;
        eval_group_scalar(empty_group, &empty_kept, &empty_val);
        if (group_error == Status::kSuccess) {
          created->preagg_empty_has_row = empty_kept;
          created->preagg_empty_scalar =
              empty_kept ? std::move(empty_val) : Value();
          if (can_use_preagg_int_scalars) {
            created->has_preagg_int_scalars = true;
            created->preagg_two_int_key = packed_two_int_key;
            int_groups.ForEach([&](int64_t key, GroupAggs& group) {
              if (group_error != Status::kSuccess) {
                return;
              }
              bool kept = false;
              Value val;
              eval_group_scalar(group, &kept, &val);
              if (group_error == Status::kSuccess) {
                Value stored = kept ? std::move(val) : Value();
                Value* slot = created->preagg_int_scalars.TryEmplaceCharged(
                    key, created->build_charge);
                if (slot == nullptr ||
                    (stored.type == ValueType::kVarChar &&
                     !created->build_charge.TryAdd(
                         EstimateScalarValueBytes(stored)))) {
                  group_error = Status::kMemoryLimitExceeded;
                  return;
                }
                *slot = std::move(stored);
              }
            });
          } else {
            created->has_preagg_str_scalars = true;
            created->preagg_str_scalars.reserve(raw_str_groups.size() + 16);
            size_t pending_str_bytes = 0;
            for (auto& [key, group] : raw_str_groups) {
              if (group_error != Status::kSuccess) {
                break;
              }
              bool kept = false;
              Value val;
              eval_group_scalar(group, &kept, &val);
              if (group_error == Status::kSuccess) {
                Value stored = kept ? std::move(val) : Value();
                pending_str_bytes +=
                    key.size() + 64 + EstimateScalarValueBytes(stored);
                if (pending_str_bytes >= 16384) {
                  if (!created->build_charge.TryAdd(pending_str_bytes)) {
                    group_error = Status::kMemoryLimitExceeded;
                    break;
                  }
                  pending_str_bytes = 0;
                }
                created->preagg_str_scalars.emplace(key, std::move(stored));
              }
            }
            if (group_error == Status::kSuccess && pending_str_bytes > 0 &&
                !created->build_charge.TryAdd(pending_str_bytes)) {
              group_error = Status::kMemoryLimitExceeded;
            }
          }
        }
      } else if (integer_key) {
        int_groups.ForEach([&](int64_t key, GroupAggs& group) {
          emit_group(integer_key_value(key).EncodeMemcomparableFormat(), group);
        });
      } else if (packed_two_int_key) {
        int_groups.ForEach([&](int64_t key, GroupAggs& group) {
          emit_group(packed_two_int_key_encoded(key), group);
        });
        for (auto& [key, group] : str_groups) {
          emit_group(key, group);
        }
      } else {
        for (auto& [key, group] : str_groups) {
          emit_group(key, group);
        }
      }
      if (group_error != Status::kSuccess) {
        return std::nullopt;
      }
    } else if (created->exists_residual_fast_path) {
      // Sibling build sharing (TPC-H Q21: an EXISTS/NOT EXISTS pair over the
      // same table with the same correlation column).  Published builds
      // carry no build-time predicates, so a consumer defers its build-side
      // conjuncts into exists_residual_predicates and probes the shared
      // rows instead of re-scanning the base table.  Domain-filtered
      // entries are only shared under the same registration context.
      const bool sharing_disabled =
          SubqueryEnvDisabled("TINYLAMB_DISABLE_SHARED_EXISTS_BUILD");
      const bool shareable = !sharing_disabled && !source.HasSpill() &&
                             statement.Sources().size() == 1 && !from.query &&
                             !from.table.empty() &&
                             created->local_columns.size() == 1;
      std::string share_key;
      if (shareable) {
        // Sibling statements qualify the same physical columns under their
        // own aliases (l2.ord vs l3.ord), so the key uses the bare column
        // name sequence: equal sequences mean the loaded rows are
        // positionally compatible even though the qualifier prefixes
        // differ.  The consumer keeps its own (alias-qualified) schema for
        // residual evaluation and borrows only the row storage.
        share_key = from.table;
        for (size_t i = 0; i < source.schema.ColumnCount(); ++i) {
          share_key.push_back('\x1f');
          share_key += std::string(source.schema.GetColumn(i).Name().name);
        }
        // Sibling EXISTS may correlate on DIFFERENT local columns (l.k vs
        // l.j). The borrowed build's (int64, Row) vector is keyed by those
        // columns, so include them (and the outer column names) in the share
        // key; otherwise a twin keyed on a different column silently probes
        // with the wrong domain.
        for (const slot_t local : created->local_columns) {
          share_key.push_back('\x1e');
          share_key += std::string(source.schema.GetColumn(local).Name().name);
        }
        for (const ColumnName& outer_col : created->outer_columns) {
          share_key.push_back('\x1d');
          share_key += outer_col.ToString();
        }
      }
      const auto shared =
          shareable ? context.execution_runtime()->shared_exists_builds.find(
                          share_key)
                    : context.execution_runtime()->shared_exists_builds.end();
      const bool same_domain =
          shared != context.execution_runtime()->shared_exists_builds.end() &&
          (shared->second.outer_filter_relation == nullptr ||
           (shared->second.outer_filter_relation ==
                context.execution_runtime()->correlated_outer_relation &&
            shared->second.outer_filter_serial ==
                context.execution_runtime()->correlated_outer_serial));
      if (same_domain) {
        created->shared_int_rows = shared->second.rows;
        created->outer_filter_relation = shared->second.outer_filter_relation;
        created->outer_filter_serial = shared->second.outer_filter_serial;
        // The published build applies no predicates; this statement's full
        // residual conjunction (inner-local and outer-referencing alike)
        // evaluates per candidate row at probe time.
        created->exists_residual_predicates = local_predicates;
        created->exists_residual_predicates.insert(
            created->exists_residual_predicates.end(),
            applied_scan_predicates.begin(), applied_scan_predicates.end());
        ++context.execution_runtime()->shared_exists_build_reuses;
      } else {
        const CompiledScanFilter local_filter =
            CompileScanFilter(build_predicates, source.schema);
        const size_t est_vec_bytes =
            source.TotalRows() * sizeof(std::pair<int64_t, Row>);
        if (!created->build_charge.TryAdd(est_vec_bytes)) {
          return std::nullopt;
        }
        created->int_rows.reserve(source.TotalRows());
        size_t pending_row_bytes = 0;
        const Status source_status = source.ForEachRow([&](const Row& row) {
          if (group_error != Status::kSuccess ||
              HasNullKey(row, created->local_columns)) {
            return;
          }
          if (!build_predicates.empty() &&
              !MatchScanFilter(row, source.schema, local_filter, nullptr,
                               context, ctes, &group_error)) {
            return;
          }
          pending_row_bytes += EstimateRowBytes(row);
          if (pending_row_bytes >= 16384) {
            if (!created->build_charge.TryAdd(pending_row_bytes)) {
              group_error = Status::kMemoryLimitExceeded;
              return;
            }
            pending_row_bytes = 0;
          }
          created->int_rows.emplace_back(
              IntegerJoinKey(row, created->local_columns.front()), row);
        });
        if (group_error == Status::kSuccess && pending_row_bytes > 0 &&
            !created->build_charge.TryAdd(pending_row_bytes)) {
          group_error = Status::kMemoryLimitExceeded;
        }
        if (source_status != Status::kSuccess ||
            group_error != Status::kSuccess) {
          return std::nullopt;
        }
        std::sort(created->int_rows.begin(), created->int_rows.end(),
                  [](const auto& left, const auto& right) {
                    return left.first < right.first;
                  });
        if (shareable && build_predicates.empty() &&
            applied_scan_predicates.empty() &&
            context.execution_runtime()->shared_exists_builds.size() <
                ExecutionRuntime::kMaxSharedExistsBuilds &&
            context.execution_runtime()->shared_exists_retained_rows +
                    created->int_rows.size() <=
                ExecutionRuntime::kMaxSharedExistsRetainedRows) {
          // Only builds without build-time predicates may be published: a
          // consumer of this entry probes every loaded row under its own
          // residual conjunction.  T2426: publishing additionally needs
          // headroom under the entry and retained-row caps; a rejected
          // publish keeps the build's rows private (sharing is purely
          // opportunistic, results are cap-invariant).
          auto rows =
              std::make_shared<const std::vector<std::pair<int64_t, Row>>>(
                  std::move(created->int_rows));
          const size_t published_rows = rows->size();
          created->shared_int_rows = rows;
          auto inserted =
              context.execution_runtime()->shared_exists_builds.emplace(
                  std::move(share_key),
                  ExecutionRuntime::SharedExistsBuild{
                      .schema = source.schema,
                      .rows = std::move(rows),
                      .outer_filter_relation = domain_relation,
                      .outer_filter_serial = domain_serial});
          if (inserted.second) {
            context.execution_runtime()->shared_exists_retained_rows +=
                published_rows;
          }
        }
      }
    } else if (!generalized_residual_unnest && exists_only &&
               std::ranges::all_of(
                   created->cache_outer_columns,
                   [&](const ColumnName& column) {
                     // Outer references beyond the correlation equalities
                     // themselves would make existence depend on outer
                     // values the key set cannot see.
                     return std::ranges::find(created->outer_columns, column) !=
                            created->outer_columns.end();
                   }) &&
               statement.GroupBy().empty() && statement.Having() == nullptr &&
               !statement.Distinct() && !statement.HasLimit() &&
               statement.Offset() == 0 &&
               SingleIntegerJoinKey(source.schema, created->local_columns)) {
      // EXISTS key-set build: row existence keyed by the local correlation
      // column is the entire observable result, so the matching rows never
      // need to be retained (the generic branch below copies every one of
      // them into the multimap).
      const CompiledScanFilter local_filter =
          CompileScanFilter(local_predicates, source.schema);
      size_t pending_charge_bytes = 0;
      const Status iteration = source.ForEachRow([&](const Row& row) {
        if (group_error != Status::kSuccess ||
            HasNullKey(row, created->local_columns)) {
          return;
        }
        if (!MatchScanFilter(row, source.schema, local_filter, nullptr, context,
                             ctes, &group_error)) {
          return;
        }
        if (created->exists_keys
                .insert(IntegerJoinKey(row, created->local_columns[0]))
                .second) {
          pending_charge_bytes += 32;
          if (pending_charge_bytes >= 16384) {
            if (!created->build_charge.TryAdd(pending_charge_bytes)) {
              group_error = Status::kMemoryLimitExceeded;
              return;
            }
            pending_charge_bytes = 0;
          }
        }
      });
      if (group_error == Status::kSuccess && pending_charge_bytes > 0 &&
          !created->build_charge.TryAdd(pending_charge_bytes)) {
        group_error = Status::kMemoryLimitExceeded;
      }
      if (iteration != Status::kSuccess || group_error != Status::kSuccess) {
        if (group_error.GetCode() == StatusCode::kQueryCanceled &&
            scalar_error != nullptr) {
          *scalar_error = group_error;
        }
        return std::nullopt;  // Fall back to the generic (diagnostic) path.
      }
      created->exists_key_set = true;
    } else if (!generalized_residual_unnest && quantified_probe != nullptr &&
               quantified_answer != nullptr && !exists_only &&
               !SubqueryEnvDisabled(
                   "TINYLAMB_DISABLE_QUANTIFIED_RANGE_SUMMARY") &&
               !aggregate_only &&
               std::ranges::all_of(
                   created->cache_outer_columns,
                   [&](const ColumnName& column) {
                     return std::ranges::find(created->outer_columns, column) !=
                            created->outer_columns.end();
                   }) &&
               statement.GroupBy().empty() && statement.Having() == nullptr &&
               statement.OrderBy().empty() && !statement.Distinct() &&
               !statement.HasLimit() && statement.Offset() == 0 &&
               SingleIntegerJoinKey(source.schema, created->local_columns) &&
               statement.SelectList().size() == 1 &&
               statement.SelectList()[0].expression != nullptr &&
               statement.SelectList()[0].expression->Type() ==
                   TypeTag::kColumnValue &&
               statement.SelectList()[0]
                       .expression->AsColumnValue()
                       .GetColumnName()
                       .name != "*" &&
               LocalColumnOffset(source.schema, statement.SelectList()[0]
                                                    .expression->AsColumnValue()
                                                    .GetColumnName())
                   .has_value()) {
      // Lean proof: lean/TinylambOpt/ResearchProofs/QuantifiedRangeSummary.lean
      // (sound)
      const size_t proj_slot =
          *LocalColumnOffset(source.schema, statement.SelectList()[0]
                                                .expression->AsColumnValue()
                                                .GetColumnName());
      const Column& proj_col = source.schema.GetColumn(proj_slot);
      if (proj_col.Type() != ValueType::kDate &&
          (proj_col.Type() != ValueType::kInt64 || proj_col.IsUnsigned())) {
        return std::nullopt;
      }
      const ValueType proj_type = proj_col.Type();
      const CompiledScanFilter local_filter =
          CompileScanFilter(local_predicates, source.schema);
      const slot_t key_col = created->local_columns[0];
      bool type_ok = true;
      const Status iteration = source.ForEachRow([&](const Row& row) {
        if (group_error != Status::kSuccess || !type_ok ||
            HasNullKey(row, created->local_columns)) {
          return;
        }
        if (!MatchScanFilter(row, source.schema, local_filter, nullptr, context,
                             ctes, &group_error)) {
          return;
        }
        const int64_t key = IntegerJoinKey(row, key_col);
        auto* entry = created->quantified_int_summaries.TryEmplaceCharged(
            key, created->build_charge);
        if (entry == nullptr) {
          group_error = Status::kMemoryLimitExceeded;
          return;
        }
        const Value& pv = row[proj_slot];
        if (pv.IsNull()) {
          entry->has_null = true;
          return;
        }
        if (pv.type != proj_type ||
            (proj_type == ValueType::kInt64 && pv.IsUnsigned())) {
          type_ok = false;
          return;
        }
        const int64_t v = pv.value.int_value;
        if (!entry->has_non_null) {
          entry->min_val = v;
          entry->max_val = v;
          entry->has_non_null = true;
        } else {
          entry->min_val = std::min(v, entry->min_val);
          entry->max_val = std::max(v, entry->max_val);
        }
      });
      if (!type_ok || iteration != Status::kSuccess ||
          group_error != Status::kSuccess) {
        return std::nullopt;
      }
      created->quantified_value_type = proj_type;
      created->has_quantified_int_summaries = true;
    } else if (!generalized_residual_unnest && scalar_answer != nullptr &&
               scalar_error != nullptr && !exists_only &&
               quantified_probe == nullptr &&
               !SubqueryEnvDisabled("TINYLAMB_DISABLE_DEMAND_SCALAR") &&
               !aggregate_only &&
               std::ranges::all_of(
                   created->cache_outer_columns,
                   [&](const ColumnName& column) {
                     return std::ranges::find(created->outer_columns, column) !=
                            created->outer_columns.end();
                   }) &&
               statement.GroupBy().empty() && statement.Having() == nullptr &&
               statement.OrderBy().empty() && !statement.Distinct() &&
               !statement.HasLimit() && statement.Offset() == 0 &&
               SingleIntegerJoinKey(source.schema, created->local_columns) &&
               statement.SelectList().size() == 1 &&
               statement.SelectList()[0].expression != nullptr &&
               statement.SelectList()[0].expression->Type() ==
                   TypeTag::kColumnValue &&
               statement.SelectList()[0]
                       .expression->AsColumnValue()
                       .GetColumnName()
                       .name != "*" &&
               LocalColumnOffset(source.schema, statement.SelectList()[0]
                                                    .expression->AsColumnValue()
                                                    .GetColumnName())
                   .has_value()) {
      // Lean proof: lean/TinylambOpt/ResearchProofs/DemandScalar.lean (sound)
      const size_t proj_slot =
          *LocalColumnOffset(source.schema, statement.SelectList()[0]
                                                .expression->AsColumnValue()
                                                .GetColumnName());
      const CompiledScanFilter local_filter =
          CompileScanFilter(local_predicates, source.schema);
      const slot_t key_col = created->local_columns[0];
      size_t pending_charge_bytes = 0;
      const Status iteration = source.ForEachRow([&](const Row& row) {
        if (group_error != Status::kSuccess ||
            HasNullKey(row, created->local_columns)) {
          return;
        }
        if (!MatchScanFilter(row, source.schema, local_filter, nullptr, context,
                             ctes, &group_error)) {
          return;
        }
        const int64_t key = IntegerJoinKey(row, key_col);
        bool inserted = false;
        auto* hit = created->demand_int_scalars.TryEmplace(key, &inserted);
        if (inserted) {
          hit->value = row[proj_slot];
          hit->many = false;
          pending_charge_bytes += 64 + EstimateValueBytes(hit->value);
          if (pending_charge_bytes >= 16384) {
            if (!created->build_charge.TryAdd(pending_charge_bytes)) {
              group_error = Status::kMemoryLimitExceeded;
              return;
            }
            pending_charge_bytes = 0;
          }
        } else {
          hit->many = true;
        }
      });
      if (group_error == Status::kSuccess && pending_charge_bytes > 0 &&
          !created->build_charge.TryAdd(pending_charge_bytes)) {
        group_error = Status::kMemoryLimitExceeded;
      }
      if (iteration != Status::kSuccess || group_error != Status::kSuccess) {
        return std::nullopt;
      }
      created->has_demand_int_scalars = true;
    } else {
      const std::vector<Expression>& bucket_build_predicates =
          generalized_residual_unnest ? build_predicates : local_predicates;
      size_t build_rows_seen = 0;
      size_t pending_charge_bytes = 0;
      const Status iteration = source.ForEachRow([&](const Row& row) {
        if (group_error != Status::kSuccess) {
          return;
        }
        if ((build_rows_seen++ & 4095U) == 0) {
          if (const Status ts = Transaction::CheckThreadStatementTimeout();
              ts != Status::kSuccess) {
            group_error = ts;
            return;
          }
        }
        if (HasNullKey(row, created->local_columns)) {
          return;
        }
        if (!bucket_build_predicates.empty()) {
          Scope scope{.row = &row, .schema = &source.schema, .outer = nullptr};
          for (const Expression& predicate : bucket_build_predicates) {
            if (group_error != Status::kSuccess) {
              return;
            }
            StatusOr<Value> keep =
                TryEvaluate(predicate, scope, nullptr, context, ctes);
            if (!keep.HasValue()) {
              group_error = keep.GetStatus();
              return;
            }
            if (!Truthy(keep.Value())) {
              return;
            }
          }
        }
        const std::string key = EncodeJoinKey(row, created->local_columns);
        pending_charge_bytes += key.size() + 64 + EstimateRowBytes(row);
        if (pending_charge_bytes >= 16384) {
          if (!created->build_charge.TryAdd(pending_charge_bytes)) {
            group_error = Status::kMemoryLimitExceeded;
            return;
          }
          pending_charge_bytes = 0;
        }
        created->rows.emplace(key, row);
      });
      if (group_error == Status::kSuccess && pending_charge_bytes > 0 &&
          !created->build_charge.TryAdd(pending_charge_bytes)) {
        group_error = Status::kMemoryLimitExceeded;
      }
      // A failed spill read leaves a partial multimap; caching it would make
      // every later probe answer from the missing keys.
      if (iteration != Status::kSuccess || group_error != Status::kSuccess) {
        if (group_error.GetCode() == StatusCode::kQueryCanceled &&
            scalar_error != nullptr) {
          *scalar_error = group_error;
        }
        return std::nullopt;  // Fall back to the generic (diagnostic) path.
      }
    }
    source.rows.clear();
    source.rows.shrink_to_fit();
    source.columnar.reset();
    source.ReleaseCharge();
    source.spill.reset();
    source.extra_spills.clear();
    source.spill_tail_.reset();
    index = created.get();
    CacheEntryIsCurrent(statement, *context.execution_runtime());
    context.execution_runtime()->correlated_indexes.emplace(&statement,
                                                            std::move(created));
    ++context.execution_runtime()->correlated_index_builds;
  }

probe_cached_index:
  ++context.execution_runtime()->correlated_index_probes;

  if (index->has_interval_count_sweep) {
    // Lean proof: lean/TinylambOpt/ResearchProofs/IntervalCountSweep.lean
    // (sound)
    if (scalar_answer == nullptr) {
      return std::nullopt;
    }
    const Value* outer_ptr = nullptr;
    StatusOr<Value> owned_outer(Status::kSuccess);
    if (outer.outer == nullptr && outer.row != nullptr &&
        outer.schema != nullptr) {
      if (index->cached_outer_schema != outer.schema) {
        index->cached_outer_schema = outer.schema;
        index->cached_outer_slots_valid = false;
        if (const auto off =
                LocalColumnOffset(*outer.schema, index->interval_outer_col);
            off.has_value() && *off < outer.schema->ColumnCount()) {
          const Column& oc = outer.schema->GetColumn(*off);
          if (oc.Type() == index->interval_point_type &&
              (index->interval_point_type == ValueType::kDate ||
               !oc.IsUnsigned())) {
            index->cached_outer_slots[0] = static_cast<slot_t>(*off);
            index->cached_outer_slots_valid = true;
          }
        }
      }
      if (index->cached_outer_slots_valid &&
          index->cached_outer_slots[0] < outer.row->Count()) {
        outer_ptr = &(*outer.row)[index->cached_outer_slots[0]];
      }
    }
    if (outer_ptr == nullptr) {
      owned_outer = TryLookup(index->interval_outer_col, outer);
      if (!owned_outer.HasValue()) {
        return std::nullopt;
      }
      outer_ptr = &owned_outer.Value();
    }
    const Value& probe = *outer_ptr;
    if (probe.IsNull()) {
      *scalar_answer = Value(int64_t{0});
      return Relation{};
    }
    if (probe.type != index->interval_point_type ||
        (index->interval_point_type == ValueType::kInt64 &&
         probe.IsUnsigned())) {
      return std::nullopt;
    }
    const int64_t x = probe.value.int_value;
    const auto& cps = index->interval_checkpoints;
    const auto it = std::upper_bound(
        cps.begin(), cps.end(), x,
        [](int64_t val, const CorrelatedIndex::IntervalCheckpoint& cp) {
          return val < cp.coord;
        });
    const int64_t cnt = (it == cps.begin()) ? 0 : std::prev(it)->count;
    ++context.execution_runtime()->correlated_result_cache_hits;
    *scalar_answer = Value(cnt);
    return Relation{};
  }

  if (index->local_columns.size() != index->outer_columns.size()) {
    return std::nullopt;
  }
  if ((index->has_quantified_int_summaries && quantified_probe != nullptr &&
       quantified_answer != nullptr) ||
      (index->has_demand_int_scalars && scalar_answer != nullptr &&
       scalar_error != nullptr)) {
    bool use_cached_slots = false;
    if (outer.outer == nullptr && outer.row != nullptr &&
        outer.schema != nullptr) {
      if (index->cached_outer_schema != outer.schema) {
        index->cached_outer_schema = outer.schema;
        index->cached_outer_slots_valid = false;
        if (const auto off =
                LocalColumnOffset(*outer.schema, index->outer_columns[0]);
            off.has_value() && *off < outer.schema->ColumnCount()) {
          const Column& oc = outer.schema->GetColumn(*off);
          const Column& lc = index->schema.GetColumn(index->local_columns[0]);
          if (oc.Type() == lc.Type() && oc.IsUnsigned() == lc.IsUnsigned()) {
            index->cached_outer_slots[0] = static_cast<slot_t>(*off);
            index->cached_outer_slots_valid = true;
          }
        }
      }
      use_cached_slots = index->cached_outer_slots_valid;
    }
    const Value* v0_ptr = nullptr;
    StatusOr<Value> ov0(Status::kSuccess);
    if (use_cached_slots && index->cached_outer_slots[0] < outer.row->Count()) {
      v0_ptr = &(*outer.row)[index->cached_outer_slots[0]];
    } else {
      ov0 = TryLookup(index->outer_columns[0], outer);
      if (!ov0.HasValue()) {
        return std::nullopt;
      }
      v0_ptr = &ov0.Value();
    }
    const Value& v0 = *v0_ptr;
    if (index->has_quantified_int_summaries) {
      // Lean proof: lean/TinylambOpt/ResearchProofs/QuantifiedRangeSummary.lean
      // (sound)
      if (v0.IsNull()) {
        index->null_parameter_seen = true;
        *quantified_answer =
            Value(quantified_probe->mode == QuantifierMode::kAll);
        return Relation{};
      }
      if (!use_cached_slots) {
        const Column& c0 = index->schema.GetColumn(index->local_columns[0]);
        const bool ok0 =
            (c0.Type() == ValueType::kDate && v0.type == ValueType::kDate) ||
            (c0.Type() == ValueType::kInt64 && v0.type == ValueType::kInt64 &&
             c0.IsUnsigned() == v0.IsUnsigned());
        if (!ok0) {
          return std::nullopt;
        }
      }
      const int64_t k0 = v0.value.int_value;
      const auto* entry = index->quantified_int_summaries.Find(k0);
      ++context.execution_runtime()->correlated_result_cache_hits;
      if (entry == nullptr) {
        *quantified_answer =
            Value(quantified_probe->mode == QuantifierMode::kAll);
        return Relation{};
      }
      if (!entry->has_non_null || quantified_probe->test_value.IsNull()) {
        *quantified_answer = Value();
        return Relation{};
      }
      const Value& tv = quantified_probe->test_value;
      if (tv.type != index->quantified_value_type ||
          (index->quantified_value_type == ValueType::kInt64 &&
           tv.IsUnsigned())) {
        return std::nullopt;
      }
      const int64_t x = tv.value.int_value;
      const BinaryOperation op = quantified_probe->op;
      if (quantified_probe->mode == QuantifierMode::kAny) {
        bool witness = false;
        switch (op) {
          case BinaryOperation::kLessThan:
            witness = x < entry->max_val;
            break;
          case BinaryOperation::kLessThanEquals:
            witness = x <= entry->max_val;
            break;
          case BinaryOperation::kGreaterThan:
            witness = x > entry->min_val;
            break;
          case BinaryOperation::kGreaterThanEquals:
            witness = x >= entry->min_val;
            break;
          default:
            return std::nullopt;
        }
        if (witness) {
          *quantified_answer = Value(true);
        } else if (entry->has_null) {
          *quantified_answer = Value();
        } else {
          *quantified_answer = Value(false);
        }
      } else {
        bool counterexample = false;
        switch (op) {
          case BinaryOperation::kLessThan:
            counterexample = x >= entry->min_val;
            break;
          case BinaryOperation::kLessThanEquals:
            counterexample = x > entry->min_val;
            break;
          case BinaryOperation::kGreaterThan:
            counterexample = x <= entry->max_val;
            break;
          case BinaryOperation::kGreaterThanEquals:
            counterexample = x < entry->max_val;
            break;
          default:
            return std::nullopt;
        }
        if (counterexample) {
          *quantified_answer = Value(false);
        } else if (entry->has_null) {
          *quantified_answer = Value();
        } else {
          *quantified_answer = Value(true);
        }
      }
      return Relation{};
    }
    // Lean proof: lean/TinylambOpt/ResearchProofs/DemandScalar.lean (sound)
    if (v0.IsNull()) {
      index->null_parameter_seen = true;
      *scalar_answer = Value();
      return Relation{};
    }
    if (!use_cached_slots) {
      const Column& c0 = index->schema.GetColumn(index->local_columns[0]);
      const bool ok0 =
          (c0.Type() == ValueType::kDate && v0.type == ValueType::kDate) ||
          (c0.Type() == ValueType::kInt64 && v0.type == ValueType::kInt64 &&
           c0.IsUnsigned() == v0.IsUnsigned());
      if (!ok0) {
        return std::nullopt;
      }
    }
    const int64_t k0 = v0.value.int_value;
    const auto* hit = index->demand_int_scalars.Find(k0);
    ++context.execution_runtime()->correlated_result_cache_hits;
    if (hit == nullptr) {
      *scalar_answer = Value();
    } else if (hit->many) {
      *scalar_error = StatusError(StatusCode::kInvalidArgument,
                                  "Scalar subquery produced more than one row");
    } else {
      *scalar_answer = hit->value;
    }
    return Relation{};
  }
  if (index->has_quantified_int_summaries || index->has_demand_int_scalars) {
    return std::nullopt;
  }
  if ((index->has_preagg_int_scalars || index->has_preagg_str_scalars) &&
      scalar_answer != nullptr) {
    const size_t nkeys =
        (index->has_preagg_int_scalars && index->preagg_two_int_key) ? 2U : 1U;
    bool use_cached_slots = false;
    if (outer.outer == nullptr && outer.row != nullptr &&
        outer.schema != nullptr) {
      if (index->cached_outer_schema != outer.schema) {
        index->cached_outer_schema = outer.schema;
        index->cached_outer_slots_valid = true;
        for (size_t i = 0; i < nkeys; ++i) {
          const auto off =
              LocalColumnOffset(*outer.schema, index->outer_columns[i]);
          if (!off.has_value() || *off >= outer.schema->ColumnCount()) {
            index->cached_outer_slots_valid = false;
            break;
          }
          const Column& oc = outer.schema->GetColumn(*off);
          const Column& lc = index->schema.GetColumn(index->local_columns[i]);
          if (oc.Type() != lc.Type() || oc.IsUnsigned() != lc.IsUnsigned()) {
            index->cached_outer_slots_valid = false;
            break;
          }
          index->cached_outer_slots[i] = static_cast<slot_t>(*off);
        }
      }
      use_cached_slots = index->cached_outer_slots_valid;
    }
    auto fetch_outer_slot = [&](size_t slot_idx,
                                StatusOr<Value>* owned) -> const Value* {
      if (use_cached_slots &&
          index->cached_outer_slots[slot_idx] < outer.row->Count()) {
        return &(*outer.row)[index->cached_outer_slots[slot_idx]];
      }
      *owned = TryLookup(index->outer_columns[slot_idx], outer);
      if (!owned->HasValue()) {
        return nullptr;
      }
      return &owned->Value();
    };
    if (index->has_preagg_str_scalars) {
      StatusOr<Value> ov0(Status::kSuccess);
      const Value* v0_ptr = fetch_outer_slot(0, &ov0);
      if (v0_ptr == nullptr) {
        return std::nullopt;
      }
      const Value& v0 = *v0_ptr;
      if (v0.IsNull()) {
        index->null_parameter_seen = true;
        *scalar_answer = index->preagg_empty_scalar;
        return Relation{};
      }
      if (!BinaryStringKey(v0)) {
        return std::nullopt;
      }
      const std::string_view key_sv = v0.AsStringView();
      if (!index->preagg_seen_str_keys.contains(key_sv)) {
        index->preagg_seen_str_keys.emplace(key_sv);
        ++index->preagg_distinct_keys;
      }
      if (const auto hit = index->preagg_str_scalars.find(key_sv);
          hit != index->preagg_str_scalars.end()) {
        ++context.execution_runtime()->correlated_result_cache_hits;
        *scalar_answer = hit->second;
      } else {
        *scalar_answer = index->preagg_empty_scalar;
      }
      return Relation{};
    }
    if (!index->preagg_two_int_key) {
      StatusOr<Value> ov0(Status::kSuccess);
      const Value* v0_ptr = fetch_outer_slot(0, &ov0);
      if (v0_ptr == nullptr) {
        return std::nullopt;
      }
      const Value& v0 = *v0_ptr;
      if (v0.IsNull()) {
        index->null_parameter_seen = true;
        *scalar_answer = index->preagg_empty_scalar;
        return Relation{};
      }
      if (!use_cached_slots) {
        const Column& c0 = index->schema.GetColumn(index->local_columns[0]);
        const bool ok0 =
            (c0.Type() == ValueType::kDate && v0.type == ValueType::kDate) ||
            (c0.Type() == ValueType::kInt64 && v0.type == ValueType::kInt64 &&
             c0.IsUnsigned() == v0.IsUnsigned());
        if (!ok0) {
          return std::nullopt;
        }
      }
      const int64_t k0 = v0.value.int_value;
      bool first_probe = false;
      index->preagg_seen_keys.TryEmplace(k0, &first_probe);
      if (first_probe) {
        ++index->preagg_distinct_keys;
      }
      if (const Value* hit = index->preagg_int_scalars.Find(k0);
          hit != nullptr) {
        ++context.execution_runtime()->correlated_result_cache_hits;
        *scalar_answer = *hit;
      } else {
        *scalar_answer = index->preagg_empty_scalar;
      }
      return Relation{};
    }
    const Value* v0_ptr = nullptr;
    const Value* v1_ptr = nullptr;
    StatusOr<Value> ov0(Status::kSuccess);
    StatusOr<Value> ov1(Status::kSuccess);
    if (use_cached_slots && index->cached_outer_slots[0] < outer.row->Count() &&
        index->cached_outer_slots[1] < outer.row->Count()) {
      v0_ptr = &(*outer.row)[index->cached_outer_slots[0]];
      v1_ptr = &(*outer.row)[index->cached_outer_slots[1]];
    } else {
      ov0 = TryLookup(index->outer_columns[0], outer);
      ov1 = TryLookup(index->outer_columns[1], outer);
      if (!ov0.HasValue() || !ov1.HasValue()) {
        return std::nullopt;
      }
      v0_ptr = &ov0.Value();
      v1_ptr = &ov1.Value();
    }
    const Value& v0 = *v0_ptr;
    const Value& v1 = *v1_ptr;
    if (!use_cached_slots) {
      for (size_t i = 0; i < 2; ++i) {
        const Value& vi = i == 0 ? v0 : v1;
        if (vi.IsNull()) {
          continue;
        }
        const Column& ci = index->schema.GetColumn(index->local_columns[i]);
        const bool oki =
            (ci.Type() == ValueType::kDate && vi.type == ValueType::kDate) ||
            (ci.Type() == ValueType::kInt64 && vi.type == ValueType::kInt64 &&
             ci.IsUnsigned() == vi.IsUnsigned());
        if (!oki) {
          return std::nullopt;
        }
      }
    }
    if (v0.IsNull() || v1.IsNull()) {
      index->null_parameter_seen = true;
      *scalar_answer = index->preagg_empty_scalar;
      return Relation{};
    }
    const int64_t k0 = v0.value.int_value;
    const int64_t k1 = v1.value.int_value;
    if (k0 >= std::numeric_limits<int32_t>::min() &&
        k0 <= std::numeric_limits<int32_t>::max() &&
        k1 >= std::numeric_limits<int32_t>::min() &&
        k1 <= std::numeric_limits<int32_t>::max()) {
      const uint64_t u = (static_cast<uint64_t>(
                              static_cast<uint32_t>(static_cast<int32_t>(k0)))
                          << 32) |
                         static_cast<uint64_t>(
                             static_cast<uint32_t>(static_cast<int32_t>(k1)));
      const auto packed = static_cast<int64_t>(u);
      bool first_probe = false;
      index->preagg_seen_keys.TryEmplace(packed, &first_probe);
      if (first_probe) {
        ++index->preagg_distinct_keys;
      }
      if (const Value* hit = index->preagg_int_scalars.Find(packed);
          hit != nullptr) {
        ++context.execution_runtime()->correlated_result_cache_hits;
        *scalar_answer = *hit;
      } else {
        *scalar_answer = index->preagg_empty_scalar;
      }
      return Relation{};
    }
  }
  for (size_t i = 0; i < index->outer_columns.size(); ++i) {
    StatusOr<Value> indexed_outer_value =
        TryLookup(index->outer_columns[i], outer);
    if (!indexed_outer_value.HasValue()) {
      return std::nullopt;
    }
    const Value& outer_value = indexed_outer_value.Value();
    if (outer_value.IsNull()) {
      continue;
    }
    const Column& local_column =
        index->schema.GetColumn(index->local_columns[i]);
    const bool same_domain =
        (local_column.Type() == ValueType::kDate &&
         outer_value.type == ValueType::kDate) ||
        (local_column.Type() == ValueType::kInt64 &&
         outer_value.type == ValueType::kInt64 &&
         local_column.IsUnsigned() == outer_value.IsUnsigned()) ||
        (index->local_columns.size() == 1 &&
         local_column.Type() == ValueType::kVarChar &&
         BinaryStringKey(outer_value));
    if (!same_domain) {
      return std::nullopt;
    }
  }

  if (index->exists_key_set) {
    // Key-set probes answer directly from the build; neither the per-key
    // result cache nor FinishQuery runs.  A NULL correlation key matches
    // nothing under `=` (empty relation), mirroring the generic NULL guard.
    StatusOr<Value> outer_value = TryLookup(index->outer_columns[0], outer);
    if (!outer_value.HasValue()) {
      return std::nullopt;  // Fall back to the generic (diagnostic) path.
    }
    const Value& probe = outer_value.Value();
    if (probe.IsNull()) {
      index->null_parameter_seen = true;
      if (exists_only && (exists_answer != nullptr)) {
        *exists_answer = false;
        return Relation{};
      }
      Relation empty;
      empty.schema = index->schema;
      return empty;
    }
    if (probe.type != ValueType::kInt64 && probe.type != ValueType::kDate) {
      // Type-promoted equality is the generic path's decision, not the
      // bit-equality key set's.
      return std::nullopt;
    }
    if (index->parameter_int_keys_seen.size() <
        CorrelatedIndex::kMaxTrackedParamKeys) {
      index->parameter_int_keys_seen.insert(probe.value.int_value);
    }
    const bool found = index->exists_keys.contains(probe.value.int_value);
    if (exists_only && (exists_answer != nullptr)) {
      *exists_answer = found;
      return Relation{};
    }
    if (!found) {
      Relation empty;
      empty.schema = index->schema;
      return empty;
    }
    Relation one;
    one.schema = index->schema;
    one.AddRow(Row(std::vector<Value>(index->schema.ColumnCount())));
    return one;
  }

  std::vector<Value> cache_values;
  cache_values.reserve(index->cache_outer_columns.size());
  for (const ColumnName& column : index->cache_outer_columns) {
    StatusOr<Value> cached_value = TryLookup(column, outer);
    if (!cached_value.HasValue()) {
      return std::nullopt;  // Fall back to the generic (diagnostic) path.
    }
    cache_values.push_back(cached_value.MoveValue());
  }
  // A NULL correlated value is not a valid equality key.  In particular,
  // LEFT JOIN null-extension reaches this path before the indexed equality
  // guard below; encoding it as a memcomparable row would throw instead of
  // producing the SQL UNKNOWN/empty-result semantics.  Skip the result cache
  // for such probes and let the normal NULL guard handle them.
  const bool cacheable = std::ranges::all_of(
      cache_values, [](const Value& value) { return !value.IsNull(); });
  std::optional<std::string> cache_key;
  if (cacheable) {
    // Fold collation-tagged VARCHARs (and the other peer-equality canonical
    // forms) so 'A' with a CI tag and a plain 'a' share one cache entry, just
    // like EqualUnderCollation does for the predicate itself.
    for (Value& value : cache_values) {
      value = CanonicalDistinctValue(value);
    }
    cache_key = Row(std::move(cache_values)).EncodeMemcomparableFormat();
    if (index->parameter_keys_seen.size() <
        CorrelatedIndex::kMaxTrackedParamKeys) {
      index->parameter_keys_seen.insert(*cache_key);
    }
    if (!index->cached_exists_results.empty()) {
      if (const auto exists_it = index->cached_exists_results.find(*cache_key);
          exists_it != index->cached_exists_results.end()) {
        ++context.execution_runtime()->correlated_result_cache_hits;
        const bool present = exists_it->second;
        if (exists_only && exists_answer != nullptr) {
          *exists_answer = present;
          return Relation{};
        }
        Relation result(context.execution_runtime());
        result.schema = index->schema;
        if (present) {
          result.AddRow(Row(std::vector<Value>(index->schema.ColumnCount())));
        }
        return result;
      }
    }
    if (const auto cached_result = index->cached_results.find(*cache_key);
        cached_result != index->cached_results.end()) {
      ++context.execution_runtime()->correlated_result_cache_hits;
      const Relation* cached_rel = cached_result->second.get();
      if (cached_rel != nullptr && !cached_rel->HasSpill() &&
          !cached_rel->HasColumnarOnly()) {
        const std::span<const Row> cached_rows = cached_rel->InMemoryRows();
        if (exists_only && exists_answer != nullptr) {
          *exists_answer = !cached_rows.empty();
          return Relation{};
        }
        if (scalar_answer != nullptr && !statement.AsStruct() &&
            cached_rel->schema.ColumnCount() == 1 && cached_rows.size() <= 1) {
          *scalar_answer = cached_rows.empty() ? Value() : cached_rows[0][0];
          return Relation{};
        }
      }
      StatusOr<Relation> replayed = MaterializeRelation(*cached_result->second);
      if (!replayed.HasValue()) {
        return std::nullopt;
      }
      return replayed.MoveValue();
    }
  } else {
    // NULL equality parameters do not participate in the result cache, but
    // they are still one distinct parameter tuple for profiling purposes.
    if (index->parameter_keys_seen.size() <
        CorrelatedIndex::kMaxTrackedParamKeys) {
      index->parameter_keys_seen.insert("\xfftinylamb-null-parameter");
    }
  }

  if (index->exists_residual_fast_path) {
    StatusOr<Value> outer_value =
        TryLookup(index->outer_columns.front(), outer);
    if (!outer_value.HasValue()) {
      return std::nullopt;
    }
    const Value& probe = outer_value.Value();
    if (probe.IsNull()) {
      Relation empty;
      empty.schema = index->schema;
      return empty;
    }
    if (probe.type != ValueType::kInt64 && probe.type != ValueType::kDate) {
      return std::nullopt;
    }
    const auto& exist_rows = index->ExistRows();
    const auto begin = std::lower_bound(
        exist_rows.begin(), exist_rows.end(), probe.value.int_value,
        [](const auto& entry, int64_t key) { return entry.first < key; });
    const auto end = std::upper_bound(
        begin, exist_rows.end(), probe.value.int_value,
        [](int64_t key, const auto& entry) { return key < entry.first; });
    bool matched = false;
    Status residual_error{Status::kSuccess};
    for (auto iter = begin; iter != end; ++iter) {
      const Scope scope{
          .row = &iter->second, .schema = &index->schema, .outer = &outer};
      bool rejected = false;
      for (const Expression& predicate : index->exists_residual_predicates) {
        StatusOr<Value> value =
            TryEvaluate(predicate, scope, nullptr, context, ctes);
        if (!value.HasValue()) {
          if (residual_error.ok()) {
            residual_error = value.GetStatus();
          }
          continue;
        }
        if (value.Value().IsNull() || !value.Value().Truthy()) {
          rejected = true;
          break;
        }
      }
      if (rejected) {
        continue;
      }
      if (residual_error != Status::kSuccess) {
        return std::nullopt;
      }
      matched = true;
      break;
    }
    if (residual_error != Status::kSuccess) {
      return std::nullopt;
    }
    const auto make_result = [&](bool present) {
      Relation result(context.execution_runtime());
      result.schema = index->schema;
      if (present) {
        result.AddRow(Row(std::vector<Value>(index->schema.ColumnCount())));
      }
      return result;
    };
    if (cache_key.has_value()) {
      index->TryCacheExistsResult(*cache_key, matched);
    }
    if (exists_only && exists_answer != nullptr) {
      *exists_answer = matched;
      return Relation{};
    }
    return make_result(matched);
  }

  if (index->preaggregated) {
    Relation empty;
    empty.schema = index->schema;
    const SelectStatement* result_statement = &statement;
    std::shared_ptr<SelectStatement> capped;
    bool capped_by_limit = false;
    if (exists_only) {
      capped = PrepareExistsExecution(statement, &capped_by_limit);
      if (capped) {
        result_statement = capped.get();
      }
    }
    if (capped_by_limit) {
      ++context.execution_runtime()->exists_short_circuit_queries;
    }
    StatusOr<Relation> finished = FinishQuery(
        context, *result_statement, std::move(empty), &outer, ctes, false);
    if (!finished.HasValue()) {
      return std::nullopt;
    }
    return finished.MoveValue();
  }

  std::vector<Value> outer_values;
  outer_values.reserve(index->outer_columns.size());
  for (const ColumnName& column : index->outer_columns) {
    StatusOr<Value> outer_value = TryLookup(column, outer);
    if (!outer_value.HasValue()) {
      return std::nullopt;  // Fall back to the generic (diagnostic) path.
    }
    Value value = outer_value.MoveValue();
    if (value.IsNull()) {
      Relation empty;
      empty.schema = index->schema;
      StatusOr<Relation> finished =
          FinishQuery(context, statement, std::move(empty), &outer, ctes);
      if (!finished.HasValue()) {
        return std::nullopt;
      }
      return finished.MoveValue();
    }
    outer_values.push_back(std::move(value));
  }
  const std::string key =
      Row(std::move(outer_values)).EncodeMemcomparableFormat();
  Relation candidates;
  candidates.schema = index->schema;
  const auto [begin, end] = index->rows.equal_range(key);
  for (auto iter = begin; iter != end; ++iter) {
    candidates.AddRow(iter->second);
  }
  candidates.peak_intermediate_rows = candidates.rows.size();
  const SelectStatement* result_statement = &statement;
  std::shared_ptr<SelectStatement> capped;
  bool capped_by_limit = false;
  if (exists_only) {
    capped = PrepareExistsExecution(statement, &capped_by_limit);
    if (capped) {
      result_statement = capped.get();
    }
  }
  if (capped_by_limit) {
    ++context.execution_runtime()->exists_short_circuit_queries;
  }
  StatusOr<Relation> finished_final = FinishQuery(
      context, *result_statement, std::move(candidates), &outer, ctes);
  if (!finished_final.HasValue()) {
    return std::nullopt;
  }
  Relation result = finished_final.MoveValue();
  if (!cache_key.has_value()) {
    StatusOr<Relation> copied = MaterializeRelation(result);
    if (!copied.HasValue()) {
      return std::nullopt;
    }
    return copied.MoveValue();
  }
  result.FreezeSharedRows();
  auto result_ptr = std::make_shared<Relation>(std::move(result));
  // A nested FinishQuery may have inserted this key while we were computing;
  // make the freshly computed result authoritative when it fits within the
  // bounded cache budget.
  index->TryCacheResult(*cache_key, result_ptr);
  StatusOr<Relation> copied = MaterializeRelation(*result_ptr);
  if (!copied.HasValue()) {
    return std::nullopt;
  }
  return copied.MoveValue();
}

bool ExpressionUsesOnlyScopes(  // NOLINT(misc-no-recursion)
    TransactionContext& context, const Expression& expression,
    const std::vector<Relation>& sources, const CteMap& ctes) {
  if (!expression) {
    return true;
  }
  if (expression->Type() == TypeTag::kColumnValue) {
    const ColumnName& column = expression->AsColumnValue().GetColumnName();
    if (column.name == "*") {
      return true;
    }
    return std::ranges::any_of(sources, [&](const Relation& source) {
      return LocalColumnOffset(source.schema, column).has_value();
    });
  }
  if (expression->Type() == TypeTag::kQueryExp) {
    const QueryExpression& query = expression->AsQueryExpression();
    return ExpressionUsesOnlyScopes(context, query.Test(), sources, ctes) &&
           StatementUsesOnlyScopes(context, *query.Query(), sources, ctes);
  }
  return std::ranges::all_of(
      ExpressionChildren(expression),
      [&](const Expression& child) {  // NOLINT(misc-no-recursion)
        return ExpressionUsesOnlyScopes(context, child, sources, ctes);
      });
}

bool StatementUsesOnlyScopes(  // NOLINT(misc-no-recursion)
    TransactionContext& context, const SelectStatement& statement,
    const std::vector<Relation>& outer_sources, const CteMap& ctes) {
  std::vector<Relation> scopes;
  scopes.reserve(outer_sources.size());
  for (const Relation& source : outer_sources) {
    Relation metadata;
    metadata.schema = source.schema;
    scopes.push_back(std::move(metadata));
  }
  for (const SelectSource& source : statement.Sources()) {
    if (source.unnest || source.is_lateral) {
      return false;
    }
    Relation metadata;

    if (source.query) {
      // A derived input has its own scope. Prove it independent before
      // exposing its named output columns to the enclosing scope check.
      const auto& derived = *source.query;
      if (source.alias.empty() || !derived.WithQueries().empty() ||
          !derived.UnionAll().empty() || derived.GetSetOperationTree() ||
          derived.Qualify() ||
          !StatementUsesOnlyScopes(context, derived, {}, ctes)) {
        return false;
      }
      std::vector<Column> columns;
      columns.reserve(derived.SelectList().size());
      for (size_t i = 0; i < derived.SelectList().size(); ++i) {
        const auto& item = derived.SelectList()[i];
        if (!item.expression ||
            (item.expression->Type() == TypeTag::kColumnValue &&
             item.expression->AsColumnValue().GetColumnName().name == "*")) {
          return false;
        }
        columns.emplace_back(ProjectionName(item, i), ValueType::kNull);
      }
      metadata.schema = Schema("", std::move(columns));
    } else if (const auto cte = ctes.find(source.table); cte != ctes.end()) {
      metadata.schema = cte->second->schema;
    } else {
      StatusOr<std::shared_ptr<Table>> table = context.GetTable(source.table);
      if (!table.HasValue()) {
        return false;
      }
      metadata.schema = table.Value()->GetSchema();
    }
    const std::string qualifier =
        source.alias.empty() ? source.table : source.alias;
    if (!qualifier.empty()) {
      metadata.schema = QualifySchema(metadata.schema, qualifier);
    }
    scopes.push_back(std::move(metadata));
    if (!ExpressionUsesOnlyScopes(context, source.join_condition, scopes,
                                  ctes)) {
      return false;
    }
  }
  std::vector<Expression> expressions = SplitConjuncts(statement.WhereClause());
  expressions.reserve(statement.SelectList().size());
  for (const NamedExpression& item : statement.SelectList()) {
    expressions.push_back(item.expression);
  }
  expressions.insert(expressions.end(), statement.GroupBy().begin(),
                     statement.GroupBy().end());
  expressions.insert(expressions.end(), statement.DistinctOn().begin(),
                     statement.DistinctOn().end());
  expressions.push_back(statement.Qualify());
  if (statement.Having()) {
    expressions.push_back(statement.Having());
  }
  for (const SelectStatement::OrderByTerm& term : statement.OrderBy()) {
    expressions.push_back(term.expression);
  }
  return std::ranges::all_of(
      expressions,
      [&](const Expression& expression) {  // NOLINT(misc-no-recursion)
        return ExpressionUsesOnlyScopes(context, expression, scopes, ctes);
      });
}

bool ExpressionsAreLocal(TransactionContext& context,
                         const SelectStatement& statement,
                         const std::vector<Relation>& sources,
                         const CteMap& ctes) {
  std::vector<Expression> expressions = SplitConjuncts(statement.WhereClause());
  for (const NamedExpression& item : statement.SelectList()) {
    expressions.push_back(item.expression);
  }
  expressions.insert(expressions.end(), statement.GroupBy().begin(),
                     statement.GroupBy().end());
  expressions.insert(expressions.end(), statement.DistinctOn().begin(),
                     statement.DistinctOn().end());
  expressions.push_back(statement.Qualify());
  for (const SelectSource& source : statement.Sources()) {
    expressions.push_back(source.join_condition);
  }
  if (statement.Having()) {
    expressions.push_back(statement.Having());
  }
  for (const SelectStatement::OrderByTerm& term : statement.OrderBy()) {
    expressions.push_back(term.expression);
  }
  for (const Expression& expression : expressions) {
    if (!ExpressionUsesOnlyScopes(context, expression, sources, ctes)) {
      return false;
    }
  }
  return true;
}

bool StatementContainsVolatileFunction(const SelectStatement& statement) {
  const auto expression_contains_volatile = [](const Expression& expression,
                                               const auto& self) -> bool {
    if (!expression) {
      return false;
    }
    if (expression->Type() == TypeTag::kFunctionCallExp &&
        GetFunctionVolatility(
            expression->AsFunctionCallExpression().FuncName()) ==
            Volatility::kVolatile) {
      return true;
    }
    if (expression->Type() == TypeTag::kQueryExp) {
      const QueryExpression& query = expression->AsQueryExpression();
      if (query.Query() && StatementContainsVolatileFunction(*query.Query())) {
        return true;
      }
      return self(query.Test(), self);
    }
    if (expression->Type() == TypeTag::kAggregateExp) {
      const auto& aggregate = expression->AsAggregateExpression();
      return self(aggregate.Child(), self) ||
             self(aggregate.HavingCondition(), self) ||
             self(aggregate.SecondaryArg(), self) ||
             self(aggregate.WhereFilter(), self) ||
             std::ranges::any_of(
                 aggregate.TrailingArgs(),
                 [&](const auto& arg) { return self(arg, self); }) ||
             std::ranges::any_of(aggregate.InnerOrderBy(),
                                 [&](const auto& term) {
                                   return self(term.expression, self);
                                 }) ||
             std::ranges::any_of(
                 aggregate.InnerGroupBy(),
                 [&](const auto& key) { return self(key, self); });
    }
    if (expression->Type() == TypeTag::kWindowFunctionExp) {
      const auto& window = expression->AsWindowFunctionCallExpression();
      return std::ranges::any_of(
                 window.args,
                 [&](const auto& arg) { return self(arg, self); }) ||
             self(window.where_filter, self) ||
             std::ranges::any_of(
                 window.partition_by,
                 [&](const auto& key) { return self(key, self); }) ||
             std::ranges::any_of(window.order_by,
                                 [&](const auto& term) {
                                   return self(term.expression, self);
                                 }) ||
             std::ranges::any_of(window.inner_order_by,
                                 [&](const auto& term) {
                                   return self(term.expression, self);
                                 }) ||
             self(window.frame_start.offset, self) ||
             self(window.frame_end.offset, self);
    }
    return std::ranges::any_of(
        ExpressionChildren(expression),
        [&](const Expression& child) { return self(child, self); });
  };
  // A set-operation operand can also appear in the legacy UnionAll list.
  std::unordered_set<const SelectStatement*> visited_operands;
  const auto statement_contains_volatile = [&](const SelectStatement& current,
                                               const auto& self) -> bool {
    for (const NamedExpression& item : current.SelectList()) {
      if (expression_contains_volatile(item.expression,
                                       expression_contains_volatile)) {
        return true;
      }
    }
    for (const Expression& expression : current.GroupBy()) {
      if (expression_contains_volatile(expression,
                                       expression_contains_volatile)) {
        return true;
      }
    }
    for (const Expression& expression : current.DistinctOn()) {
      if (expression_contains_volatile(expression,
                                       expression_contains_volatile)) {
        return true;
      }
    }
    if (expression_contains_volatile(current.WhereClause(),
                                     expression_contains_volatile) ||
        expression_contains_volatile(current.Having(),
                                     expression_contains_volatile) ||
        expression_contains_volatile(current.Qualify(),
                                     expression_contains_volatile)) {
      return true;
    }
    for (const SelectStatement::OrderByTerm& term : current.OrderBy()) {
      if (expression_contains_volatile(term.expression,
                                       expression_contains_volatile)) {
        return true;
      }
    }
    for (const SelectSource& source : current.Sources()) {
      // Sampling consumes randomness just like a volatile expression. Shared
      // inputs and subquery caches must not reuse a sampled evaluation.
      if (source.sample) {
        return true;
      }
      if (expression_contains_volatile(source.join_condition,
                                       expression_contains_volatile) ||
          expression_contains_volatile(source.unnest,
                                       expression_contains_volatile)) {
        return true;
      }
      if (source.query && self(*source.query, self)) {
        return true;
      }
    }
    for (const auto& [name, query] : current.WithQueries()) {
      (void)name;
      if (query && self(*query, self)) {
        return true;
      }
    }
    const auto operand_contains_volatile = [&](const auto& operand) {
      return operand && visited_operands.insert(operand.get()).second &&
             self(*operand, self);
    };
    if (const auto& tree = current.GetSetOperationTree(); tree != nullptr) {
      if (operand_contains_volatile(tree->first) ||
          std::ranges::any_of(tree->branches, operand_contains_volatile)) {
        return true;
      }
    }
    return std::ranges::any_of(current.UnionAll(), operand_contains_volatile);
  };
  return statement_contains_volatile(statement, statement_contains_volatile);
}

bool StatementContainsVolatileFunctionCached(ExecutionRuntime* runtime,
                                             const SelectStatement& statement) {
  if (runtime == nullptr) {
    return StatementContainsVolatileFunction(statement);
  }
  const uint64_t id = statement.RuntimeId();
  auto [it, inserted] =
      runtime->volatile_memo.try_emplace(&statement, id, false);
  if (inserted || it->second.first != id) {
    it->second = {id, StatementContainsVolatileFunction(statement)};
  }
  return it->second.second;
}

std::string UncorrelatedCacheKey(const SelectStatement& statement,
                                 const CteMap& ctes, bool exists_only) {
  // Fingerprint() re-serializes the whole statement; the statement is
  // immutable while pinned by a session, so memoise by address + runtime id.
  struct FingerprintMemo {
    const SelectStatement* stmt{nullptr};
    uint64_t stmt_id{0};
    std::string text;
  };
  static thread_local FingerprintMemo memo;
  const uint64_t id = statement.RuntimeId();
  if (memo.stmt != &statement || memo.stmt_id != id) {
    memo = FingerprintMemo{
        .stmt = &statement, .stmt_id = id, .text = statement.Fingerprint()};
  }
  std::string key = memo.text;
  key += exists_only ? "|mode=exists" : "|mode=rows";
  if (ctes.empty()) {
    return key;
  }
  std::vector<std::string> names;
  names.reserve(ctes.size());
  for (const auto& [name, relation] : ctes) {
    std::ostringstream part;
    part << name.size() << ':' << name << '@'
         << static_cast<const void*>(relation.get());
    names.push_back(part.str());
  }
  std::ranges::sort(names);
  key += "|ctes=";
  for (const std::string& name : names) {
    key += name;
    key.push_back(';');
  }
  return key;
}

StatusOr<std::string> CorrelatedApplyCacheKey(const SelectStatement& statement,
                                              const Scope* outer,
                                              const CteMap& ctes,
                                              bool exists_only) {
  std::string key = UncorrelatedCacheKey(statement, ctes, exists_only);
  key += "|outer=";
  std::unordered_set<ColumnName> referenced_columns;
  std::function<void(const SelectStatement&, bool)> collect_statement;
  std::function<void(const Expression&, bool,
                     const std::unordered_set<std::string>&)>
      collect_expression;
  collect_expression = [&](const Expression& expression,
                           bool include_unqualified,
                           const std::unordered_set<std::string>& local_quals) {
    if (!expression) {
      return;
    }
    if (expression->Type() == TypeTag::kQueryExp) {
      const QueryExpression& query = expression->AsQueryExpression();
      collect_expression(query.Test(), include_unqualified, local_quals);
      if (query.Query()) {
        collect_statement(*query.Query(), /*in_derived_source=*/false);
      }
      return;
    }
    for (const ColumnName& column : expression->TouchedColumns()) {
      if (column.schema.empty()) {
        if (include_unqualified) {
          referenced_columns.insert(column);
        }
      } else if (!local_quals.contains(AsciiToLower(column.schema))) {
        referenced_columns.insert(column);
      }
    }
    for (const Expression& child : ExpressionChildren(expression)) {
      collect_expression(child, include_unqualified, local_quals);
    }
  };
  collect_statement = [&](const SelectStatement& current,
                          bool in_derived_source) {
    std::unordered_set<std::string> local_quals;
    bool has_non_unnest_source = false;
    for (const SelectSource& source : current.Sources()) {
      if (source.unnest == nullptr) {
        has_non_unnest_source = true;
      }
      if (!source.alias.empty()) {
        local_quals.insert(AsciiToLower(source.alias));
      } else if (!source.table.empty()) {
        local_quals.insert(AsciiToLower(source.table));
      }
    }
    // Inside a non-lateral derived table that has its own table/query sources,
    // unqualified column names bind locally rather than to outer tables;
    // including them would pull unrelated outer columns with the same name
    // into the cache key and defeat correlated apply caching. Always collect
    // unqualified references from UNNEST expressions (which may reference
    // outer arrays), from derived queries without non-UNNEST sources, and from
    // subquery-local WITH bodies (whose unqualified names not matched locally
    // resolve against the enclosing outer scope).
    const bool include_unqualified =
        !in_derived_source || !has_non_unnest_source;
    for (const NamedExpression& item : current.SelectList()) {
      collect_expression(item.expression, include_unqualified, local_quals);
    }
    for (const Expression& item : current.GroupBy()) {
      collect_expression(item, include_unqualified, local_quals);
    }
    for (const Expression& item : current.DistinctOn()) {
      collect_expression(item, include_unqualified, local_quals);
    }
    collect_expression(current.WhereClause(), include_unqualified, local_quals);
    collect_expression(current.Having(), include_unqualified, local_quals);
    collect_expression(current.Qualify(), include_unqualified, local_quals);
    for (const SelectStatement::OrderByTerm& item : current.OrderBy()) {
      collect_expression(item.expression, include_unqualified, local_quals);
    }
    const std::unordered_set<std::string> empty_quals;
    for (const SelectSource& source : current.Sources()) {
      collect_expression(source.join_condition, include_unqualified,
                         local_quals);
      collect_expression(source.unnest, /*include_unqualified=*/true,
                         empty_quals);
      if (source.query != nullptr) {
        collect_statement(*source.query,
                          /*in_derived_source=*/!source.is_lateral);
      }
    }
    for (const auto& [_, with_query] : current.WithQueries()) {
      if (with_query != nullptr) {
        collect_statement(*with_query, /*in_derived_source=*/false);
      }
    }
    for (const auto& branch : current.UnionAll()) {
      if (branch != nullptr) {
        collect_statement(*branch, in_derived_source);
      }
    }
    if (const auto& tree = current.GetSetOperationTree(); tree != nullptr) {
      if (tree->first != nullptr && tree->first.get() != &current) {
        collect_statement(*tree->first, in_derived_source);
      }
      for (const auto& branch : tree->branches) {
        if (branch != nullptr && branch.get() != &current) {
          collect_statement(*branch, in_derived_source);
        }
      }
    }
  };
  collect_statement(statement, /*in_derived_source=*/false);
  size_t depth = 0;
  for (const Scope* current = outer; current != nullptr;
       current = current->outer, ++depth) {
    key += std::to_string(depth);
    key.push_back(':');
    if (current->aggregates != nullptr && !current->aggregates->empty()) {
      std::vector<std::pair<const AggregateExpression*, std::string>>
          aggregate_values;
      aggregate_values.reserve(current->aggregates->size());
      for (const auto& [expression, value] : *current->aggregates) {
        aggregate_values.emplace_back(expression,
                                      value.EncodeMemcomparableFormat());
      }
      std::ranges::sort(aggregate_values, [](const auto& left,
                                             const auto& right) {
        return std::less<const AggregateExpression*>()(left.first, right.first);
      });
      key += "|aggregates=";
      for (const auto& [expression, value] : aggregate_values) {
        key += std::to_string(reinterpret_cast<uintptr_t>(expression));
        key.push_back(':');
        key += value;
        key.push_back(';');
      }
    }
    if (current->row == nullptr) {
      key += "<null-row>;";
      continue;
    }
    std::vector<Value> parameters;
    std::string parameter_names;
    if (current->schema != nullptr) {
      for (size_t column = 0; column < current->schema->ColumnCount();
           ++column) {
        const ColumnName& candidate = current->schema->GetColumn(column).Name();
        const bool referenced = std::ranges::any_of(
            referenced_columns, [&](const ColumnName& requested) {
              // Column resolution folds case (IdentifierEqualsIgnoreCase),
              // so the cache key must too or a case-different reference drops
              // the outer column value from the key.
              const auto eq = [](std::string_view a, std::string_view b) {
                return AsciiToLower(a) == AsciiToLower(b);
              };
              return eq(requested.ToString(), candidate.ToString()) ||
                     (requested.schema.empty() &&
                      eq(requested.name, candidate.name));
            });
        if (referenced && column < current->row->values_.size()) {
          parameters.push_back((*current->row)[column]);
          parameter_names += candidate.ToString();
          parameter_names.push_back(',');
        }
      }
    }
    // A query with an opaque/derived source may have no resolvable local
    // metadata. Retain the conservative full-row key in that case.
    if (parameters.empty()) {
      parameters = current->row->values_;
      parameter_names = "<full-row>,";
    }
    key += parameter_names;
    key.push_back('|');
    // The memcomparable index encoding rejects NULL. Apply parameters may be
    // NULL, so use Row's null-bitmap serializer instead.
    const Row parameter_row(std::move(parameters));
    // Row::Serialize CHECK-fails above 32767 columns. This key can fall back
    // to the complete outer row, so validate at this Status boundary first.
    RETURN_IF_FAIL(parameter_row.CheckSerializable());
    std::string encoded(parameter_row.Size(), '\0');
    const size_t serialized = parameter_row.Serialize(encoded.data());
    encoded.resize(serialized);
    key.append(encoded);
    key.push_back(';');
  }
  return key;
}

const Relation* ExecuteCachedUncorrelated(TransactionContext& context,
                                          const SelectStatement& statement,
                                          const CteMap& inherited_ctes,
                                          bool exists_only) {
  if (context.execution_runtime() == nullptr ||
      context.execution_runtime()->noncacheable_queries.contains(&statement) ||
      StatementContainsVolatileFunctionCached(context.execution_runtime(),
                                              statement)) {
    return nullptr;
  }
  auto& runtime = *context.execution_runtime();
  // The result depends only on the inherited bindings the subquery reads.
  // A recursive CTE can rebind a reference without changing the subquery AST,
  // so include those bindings in the cache key.
  CteMap ctes;
  if (!inherited_ctes.empty()) {
    if (!statement.WithQueries().empty() || !statement.UnionAll().empty() ||
        statement.GetSetOperationTree() != nullptr) {
      return nullptr;
    }
    std::unordered_set<std::string> referenced_tables;
    CollectStatementTableRefs(statement, {}, &referenced_tables);
    for (const auto& name : referenced_tables) {
      if (const auto binding = inherited_ctes.find(name);
          binding != inherited_ctes.end()) {
        ctes.insert(*binding);
      }
    }
  }
  // Separate AST nodes can describe the same uncorrelated subquery (for
  // example two identical scalar expressions in one SELECT list).  Use a
  // structural key for supported nodes (opaque aggregate/window/set-operation
  // nodes retain identity).
  // EXISTS may safely execute a capped copy, while scalar/IN consumers need
  // the complete relation (and scalar consumers must still observe a second
  // row as a cardinality violation). Never let the capped representation be
  // reused by a full-result consumer.
  // Fast path first: a current per-node entry answers the overwhelmingly
  // common repeat probe (TPC-H Q22 re-probes its uncorrelated subqueries
  // once per outer row, 61128 times) with one pointer-keyed find. The
  // structural fingerprint lookup below hashes a multi-hundred-byte key
  // string and only needs to run when the node entry is missing.
  std::string structural_key;
  if (!ctes.empty()) {
    structural_key = UncorrelatedCacheKey(statement, ctes, exists_only);
    if (const auto cached = runtime.cte_subquery_results.find(structural_key);
        cached != runtime.cte_subquery_results.end()) {
      ++runtime.uncorrelated_cache_hits;
      return cached->second.result.get();
    }
  } else {
    const auto cached_node = runtime.uncorrelated_results.find(&statement);
    if (cached_node != runtime.uncorrelated_results.end()) {
      if (CacheEntryIsCurrent(statement, runtime)) {
        ++runtime.uncorrelated_cache_hits;
        return cached_node->second.get();
      }
      DropCacheEntry(runtime, &statement);
      runtime.uncorrelated_results.erase(cached_node);
    }
    const uint64_t stmt_id = statement.RuntimeId();
    auto& memo = runtime.uncorrelated_key_memo[&statement];
    if (memo.first != stmt_id) {
      memo = {stmt_id, UncorrelatedCacheKey(statement, ctes, exists_only)};
    }
    structural_key = memo.second;
    if (const auto cached =
            runtime.uncorrelated_results_by_fingerprint.find(structural_key);
        cached != runtime.uncorrelated_results_by_fingerprint.end()) {
      ++runtime.uncorrelated_cache_hits;
      runtime.uncorrelated_results.emplace(&statement, cached->second);
      return cached->second.get();
    }
    CacheEntryIsCurrent(statement, runtime);
  }

  std::vector<Relation> schemas;
  schemas.reserve(statement.Sources().size());
  for (const SelectSource& source : statement.Sources()) {
    Relation metadata;
    if (source.query) {
      if (!StatementUsesOnlyScopes(context, *source.query, {}, ctes)) {
        context.execution_runtime()->noncacheable_queries.insert(&statement);
        return nullptr;
      }
      std::vector<Column> columns;
      columns.reserve(source.query->SelectList().size());
      for (size_t i = 0; i < source.query->SelectList().size(); ++i) {
        const NamedExpression& projection = source.query->SelectList()[i];
        if (projection.expression->Type() == TypeTag::kColumnValue &&
            projection.expression->AsColumnValue().GetColumnName().name ==
                "*") {
          context.execution_runtime()->noncacheable_queries.insert(&statement);
          return nullptr;
        }
        std::string col_name = ProjectionName(projection, i);
        if (source.query->SelectList().size() == 1 && !source.alias.empty() &&
            projection.name.empty()) {
          col_name = source.alias;
        }
        columns.emplace_back(std::move(col_name), ValueType::kNull);
      }
      metadata.schema = Schema("", std::move(columns));
    } else if (source.unnest) {
      std::string col_name = source.alias.empty() ? "unnest" : source.alias;
      std::vector<Column> columns;
      columns.emplace_back(col_name, ValueType::kNull);
      if (!source.offset_alias.empty()) {
        columns.emplace_back(source.offset_alias, ValueType::kInt64);
      }
      metadata.schema = Schema("", std::move(columns));
      // The array expression itself must be resolvable from the local scope:
      // cached execution runs without an outer scope, so an UNNEST over an
      // outer column (UNNEST(outer.a) WITH OFFSET) is correlated.
      for (const ColumnName& column : source.unnest->TouchedColumns()) {
        if (!LocalColumnOffset(metadata.schema, column)) {
          context.execution_runtime()->noncacheable_queries.insert(&statement);
          return nullptr;
        }
      }
    } else if (const auto cte = ctes.find(source.table); cte != ctes.end()) {
      metadata.schema = cte->second->schema;
    } else {
      StatusOr<std::shared_ptr<Table>> table = context.GetTable(source.table);
      if (!table.HasValue()) {
        context.execution_runtime()->noncacheable_queries.insert(&statement);
        return nullptr;
      }
      metadata.schema = table.Value()->GetSchema();
    }
    const std::string qualifier =
        source.alias.empty() ? source.table : source.alias;
    if (!qualifier.empty() && !source.unnest) {
      metadata.schema = QualifySchema(metadata.schema, qualifier);
    }
    schemas.push_back(std::move(metadata));
  }
  // An UNNEST source whose argument references columns outside this
  // statement's own sources is inherently correlated (`FROM t.Info.str_value`
  // inside a subquery); it must never run with a detached (null) outer scope.
  for (const SelectSource& source : statement.Sources()) {
    if (!source.unnest) {
      continue;
    }
    if (!ExpressionUsesOnlyScopes(context, source.unnest, schemas, ctes)) {
      context.execution_runtime()->noncacheable_queries.insert(&statement);
      return nullptr;
    }
  }
  if (!ExpressionsAreLocal(context, statement, schemas, ctes)) {
    context.execution_runtime()->noncacheable_queries.insert(&statement);
    return nullptr;
  }
  const SelectStatement* execution_statement = &statement;
  std::shared_ptr<SelectStatement> capped;
  bool capped_by_limit = false;
  // EXISTS is insensitive to the order or payload of rows after the first
  // qualifying row.  Apply the cap only when it cannot override an explicit
  // LIMIT 0, and retain the original statement as the cache key.
  if (exists_only) {
    capped = PrepareExistsExecution(statement, &capped_by_limit);
    if (capped) {
      execution_statement = capped.get();
    }
  }
  if (capped) {
    context.execution_runtime()->retained_statements.push_back(capped);
  }
  if (capped_by_limit) {
    ++context.execution_runtime()->exists_short_circuit_queries;
  }
  StatusOr<Relation> executed = ExecuteQuery(
      context, *execution_statement, nullptr, ctes, nullptr, !exists_only);
  if (!executed.HasValue()) {
    return nullptr;
  }
  auto result = std::make_shared<Relation>(executed.MoveValue());
  result->FreezeSharedRows();
  if (!ctes.empty()) {
    const auto [iter, inserted] = runtime.cte_subquery_results.try_emplace(
        structural_key,
        ExecutionRuntime::CteSubqueryResult{.bindings = std::move(ctes),
                                            .result = std::move(result)});
    return iter->second.result.get();
  }
  const auto [iter, inserted] =
      runtime.uncorrelated_results.emplace(&statement, std::move(result));
  runtime.uncorrelated_results_by_fingerprint.emplace(structural_key,
                                                      iter->second);
  return iter->second.get();
}

void MaterializeArenaRange(const BaseRelationArena& arena, const Schema& schema,
                           size_t begin, size_t end, std::vector<Row>* rows) {
  const size_t stride = arena.stride;
  for (size_t index = begin; index < end; ++index) {
    const int64_t* cells = arena.cells.data() + (index * stride);
    Row& row = (*rows)[index];
    row.values_.resize(stride);
    for (size_t c = 0; c < stride; ++c) {
      if (arena.IsNull(index, c)) {
        row.values_[c] = Value();
        continue;
      }
      const ValueType type = arena.slot_types.size() == stride
                                 ? arena.slot_types[c]
                                 : schema.GetColumn(c).Type();
      if (type == ValueType::kVarChar) {
        Value cell(std::string(arena.Varchar(index, c)));
        // Interval columns are VARCHAR cells carrying an interval tag; the
        // arena's slot_types record only the ValueType, so restore the tag
        // from the schema or the boxed row stops matching itself.
        if (c < schema.ColumnCount() && schema.GetColumn(c).IsInterval()) {
          cell.SetInterval();
        }
        row.values_[c] = std::move(cell);
      } else if (type == ValueType::kDouble) {
        Value value;
        value.type = ValueType::kDouble;
        value.value.double_value = std::bit_cast<double>(cells[c]);
        row.values_[c] = value;
      } else {
        Value value;
        value.type = type;
        value.value.int_value = cells[c];
        if (type == ValueType::kInt64 && schema.ColumnCount() > c &&
            schema.GetColumn(c).IsUnsigned()) {
          value.SetUnsigned();
        }
        row.values_[c] = value;
      }
    }
  }
}

void MaterializeCacheRowsIfNeeded(const std::string& cache_key,
                                  Relation* cached, ExecutionRuntime* runtime) {
  if (cached == nullptr || runtime == nullptr) {
    return;
  }
  const auto arena_it = runtime->base_relation_arenas.find(cache_key);
  if (arena_it != runtime->base_relation_arenas.end() && arena_it->second &&
      arena_it->second->rows_boxed) {
    return;  // already boxed, even if the cached relation is legitimately empty
  }
  const auto arena = arena_it;
  if (arena == runtime->base_relation_arenas.end() ||
      arena->second->rows == 0 || !arena->second->published_rowsless ||
      arena->second->rows_boxed) {
    return;
  }
  arena->second->PrepareVarcharOrdinals();
  cached->rows.resize(arena->second->rows);
  MaterializeArenaRange(*arena->second, cached->schema, 0, arena->second->rows,
                        &cached->rows);
  arena->second->rows_boxed = true;
}

Status MaterializeCacheRowsParallel(const std::string& cache_key,
                                    Relation* cached,
                                    ExecutionRuntime* runtime) {
  if (cached == nullptr || runtime == nullptr || !cached->rows.empty()) {
    return Status::kSuccess;
  }
  const auto arena = runtime->base_relation_arenas.find(cache_key);
  if (arena == runtime->base_relation_arenas.end() ||
      arena->second->rows == 0 || !arena->second->published_rowsless ||
      arena->second->rows_boxed) {
    return Status::kSuccess;
  }
  BaseRelationArena& a = *arena->second;
  // Workers below read the arena concurrently; fill its lazy caches first.
  a.PrepareVarcharOrdinals();
  const size_t workers =
      ParallelWorkerCount(std::numeric_limits<size_t>::max());
  // RunParallelTasks is the Status boundary for worker bodies: allocation
  // failures while boxing VARCHAR cells surface as a failed Status after the
  // join instead of terminating the process or unwinding across threads.
  cached->rows.resize(a.rows);
  const int64_t deadline_ns = Transaction::ThreadStatementDeadlineNs();
  std::atomic<bool> timed_out{false};
  Status status = RunParallelTasks(workers, [&](size_t w) {
    Transaction::ScopedThreadStatementDeadline deadline_guard(deadline_ns);
    const size_t begin = a.rows * w / workers;
    const size_t end = a.rows * (w + 1) / workers;
    for (size_t pos = begin; pos < end; pos += 4096) {
      if (timed_out.load(std::memory_order_relaxed)) {
        return;
      }
      if (Transaction::CheckThreadStatementTimeout() != Status::kSuccess) {
        timed_out.store(true, std::memory_order_relaxed);
        return;
      }
      MaterializeArenaRange(a, cached->schema, pos, std::min(end, pos + 4096),
                            &cached->rows);
    }
  });
  if (timed_out.load(std::memory_order_relaxed)) {
    cached->rows.clear();
    return Transaction::CheckThreadStatementTimeout();
  }
  if (status != Status::kSuccess) {
    cached->rows.clear();
    return status;
  }
  a.rows_boxed = true;
  return Status::kSuccess;
}

namespace {

void CollectExpressionTableRefs(const Expression& expression,
                                const std::unordered_set<std::string>& shadowed,
                                std::unordered_set<std::string>* names) {
  if (!expression) {
    return;
  }
  if (expression->Type() == TypeTag::kQueryExp) {
    const QueryExpression& query = expression->AsQueryExpression();
    if (query.Query() != nullptr) {
      CollectStatementTableRefs(*query.Query(), shadowed, names);
    }
    CollectExpressionTableRefs(query.Test(), shadowed, names);
    return;
  }
  for (const Expression& child : ExpressionChildren(expression)) {
    CollectExpressionTableRefs(child, shadowed, names);
  }
}

}  // namespace

void CollectStatementTableRefs(const SelectStatement& statement,
                               const std::unordered_set<std::string>& shadowed,
                               std::unordered_set<std::string>* names) {
  std::unordered_set<std::string> local = shadowed;
  const size_t base_local = local.size();
  local.reserve(base_local + statement.WithQueries().size());
  for (const auto& [cte_name, body] : statement.WithQueries()) {
    (void)body;
    local.insert(cte_name);
  }
  for (const SelectSource& source : statement.Sources()) {
    if (!source.table.empty() && !local.contains(source.table)) {
      names->insert(source.table);
    }
    if (source.query != nullptr) {
      CollectStatementTableRefs(*source.query, local, names);
    }
    CollectExpressionTableRefs(source.join_condition, local, names);
    CollectExpressionTableRefs(source.unnest, local, names);
    if (source.sample.has_value()) {
      CollectExpressionTableRefs(source.sample->size, local, names);
      if (source.sample->repeatable_seed.has_value()) {
        CollectExpressionTableRefs(*source.sample->repeatable_seed, local,
                                   names);
      }
      for (const Expression& part : source.sample->partition_by) {
        CollectExpressionTableRefs(part, local, names);
      }
    }
    if (const auto& search = source.vector_search; search.has_value()) {
      if (source.table.empty() && !search->table.empty() &&
          !local.contains(search->table)) {
        names->insert(search->table);
      }
      CollectExpressionTableRefs(search->query, local, names);
      CollectExpressionTableRefs(search->top_k, local, names);
      CollectExpressionTableRefs(search->ef_search, local, names);
    }
  }
  CollectExpressionTableRefs(statement.WhereClause(), local, names);
  for (const NamedExpression& item : statement.SelectList()) {
    CollectExpressionTableRefs(item.expression, local, names);
  }
  for (const Expression& expression : statement.GroupBy()) {
    CollectExpressionTableRefs(expression, local, names);
  }
  for (const Expression& expression : statement.DistinctOn()) {
    CollectExpressionTableRefs(expression, local, names);
  }
  CollectExpressionTableRefs(statement.Having(), local, names);
  CollectExpressionTableRefs(statement.Qualify(), local, names);
  for (const SelectStatement::OrderByTerm& term : statement.OrderBy()) {
    CollectExpressionTableRefs(term.expression, local, names);
  }
  for (const auto& branch : statement.UnionAll()) {
    if (branch != nullptr) {
      CollectStatementTableRefs(*branch, local, names);
    }
  }
  if (const auto& tree = statement.GetSetOperationTree(); tree != nullptr) {
    if (tree->first != nullptr) {
      CollectStatementTableRefs(*tree->first, local, names);
    }
    for (const auto& branch : tree->branches) {
      if (branch != nullptr) {
        CollectStatementTableRefs(*branch, local, names);
      }
    }
  }
  for (const auto& [cte_name, body] : statement.WithQueries()) {
    if (body == nullptr) {
      continue;
    }
    std::unordered_set<std::string> body_scope = local;
    if (!statement.IsRecursiveWith(cte_name) && !shadowed.contains(cte_name)) {
      // A non-recursive entry is not visible inside its own definition, so a
      // self-named reference there resolves to the enclosing scope (which may
      // be an outer CTE) instead of the entry itself.
      body_scope.erase(cte_name);
    }
    CollectStatementTableRefs(*body, body_scope, names);
  }
}

void CollectCteBodyOuterRefs(const SelectStatement& statement,
                             const std::string& entry_name,
                             std::unordered_set<std::string>* names) {
  const auto body_it = statement.WithQueries().find(entry_name);
  if (body_it == statement.WithQueries().end() || body_it->second == nullptr) {
    return;
  }
  // `{}` keeps the siblings visible (they are the entries this one may wait
  // on); the body's own nested WITH names are added by the scan itself.
  CollectStatementTableRefs(*body_it->second, {}, names);
  names->erase(entry_name);
}

Status CteCycleStatus(std::vector<std::string> names) {
  std::sort(names.begin(), names.end());
  std::string listed;
  for (const std::string& name : names) {
    if (!listed.empty()) {
      listed += ", ";
    }
    listed += name;
  }
  return StatusError(StatusCode::kInvalidArgument,
                     "cyclic CTE reference among " + listed +
                         "; mutual references have no dependency order");
}

Status ValidateCteDependencies(const SelectStatement& statement) {
  if (statement.WithQueries().empty()) {
    return Status::kSuccess;
  }
  std::unordered_set<std::string> pending;
  for (const auto& [name, body] : statement.WithQueries()) {
    (void)body;
    pending.insert(name);
  }
  while (!pending.empty()) {
    bool progress = false;
    for (auto iter = pending.begin(); iter != pending.end();) {
      const std::string& name = *iter;
      std::unordered_set<std::string> referenced;
      CollectCteBodyOuterRefs(statement, name, &referenced);
      bool ready = true;
      for (const std::string& table : referenced) {
        if (pending.contains(table)) {
          ready = false;
          break;
        }
      }
      if (ready) {
        iter = pending.erase(iter);
        progress = true;
      } else {
        ++iter;
      }
    }
    if (!progress) {
      return CteCycleStatus({pending.begin(), pending.end()});
    }
  }
  return Status::kSuccess;
}

}  // namespace tinylamb::relational_detail
