/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <algorithm>
#include <array>
#include <bit>
#include <cctype>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <iterator>
#include <limits>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/container_util.hpp"
#include "common/hash.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/query_parallelism.hpp"
#include "common/runtime_filter.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/build_input_internal.hpp"
#include "executor/detail/columnar_table.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/flat_int_key_map.hpp"
#include "executor/detail/join_driver_filter.hpp"
#include "executor/detail/planning_heuristics.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/detail/window_eval.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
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
#include "query/statement.hpp"
#include "table/lstable_bridge.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "table/tlcs_file.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb::relational_detail {

Schema ConcatRelationSchemas(const std::vector<Relation>& relations) {
  Schema combined;
  for (const Relation& relation : relations) {
    combined = combined.ColumnCount() == 0 ? relation.schema
                                           : combined + relation.schema;
  }
  return combined;
}

// Expands a lateral (correlated) UNNEST source against the relation
// accumulated from the preceding FROM items: for every prefix row the array
// expression is evaluated with that row in scope and each element becomes an
// output row joined with the prefix row.
// GCC 15 emits a spurious -Wfree-nonheap-object inside the inlined
// std::vector deallocation here even though every container lifetime is
// standard; suppress it just for this function.
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wfree-nonheap-object"

StatusOr<Relation> LateralExpandRelation(TransactionContext& context,
                                         const SelectSource& source,
                                         Relation& prefix, const Scope* outer,
                                         const CteMap& ctes) {
  Relation output(context.execution_runtime());
  const std::string qualifier = source.alias.empty() ? "unnest" : source.alias;
  auto element_schema_of = [&](const Value& array_val) {
    Relation elements = UnnestValueToRelation(source, array_val);
    if (!qualifier.empty()) {
      elements.schema = QualifySchema(elements.schema, qualifier);
    }
    return elements;
  };
  const Expression condition =
      source.join_condition ? source.join_condition : nullptr;
  // USING(name) equalities bind positionally: both operands share one bare
  // name, so combined-scope evaluation would be ambiguous (and after
  // coalescing, trivially true).  Each such conjunct resolves to a
  // prefix-side column and an element-side name. Bind that name against the
  // actual expansion schema, which includes STRUCT and subquery columns.
  struct UsingEquality {
    size_t prefix_column;
    ColumnName element_name;
  };
  std::vector<UsingEquality> using_equalities;
  std::vector<Expression> residual_condition =
      condition ? SplitConjuncts(condition) : std::vector<Expression>{};
  if (!source.using_columns.empty() && condition) {
    auto declared = [&](const ColumnName& name) {
      if (!name.schema.empty()) {
        return false;
      }
      return std::ranges::any_of(
          source.using_columns, [&](const std::string& candidate) {
            return candidate.size() == name.name.size() &&
                   std::equal(
                       candidate.begin(), candidate.end(), name.name.begin(),
                       [](char lhs, char rhs) {
                         return std::tolower(static_cast<unsigned char>(lhs)) ==
                                std::tolower(static_cast<unsigned char>(rhs));
                       });
          });
    };
    for (size_t conjunct_index = 0;
         conjunct_index < residual_condition.size();) {
      const Expression& conjunct = residual_condition[conjunct_index];
      bool handled = false;
      if (IsColumnEqualityPredicate(conjunct)) {
        const BinaryExpression& binary = conjunct->AsBinaryExpression();
        const ColumnName& ln = binary.Left()->AsColumnValue().GetColumnName();
        const ColumnName& rn = binary.Right()->AsColumnValue().GetColumnName();
        if (declared(ln) && declared(rn)) {
          const auto prefix_offset = LocalColumnOffset(prefix.schema, ln);
          if (!prefix_offset) {
            return StatusError(StatusCode::kInvalidArgument,
                               "unresolved LATERAL USING column: " + ln.name);
          }
          using_equalities.push_back({*prefix_offset, rn});
          handled = true;
        }
      }
      if (handled) {
        residual_condition.erase(residual_condition.begin() +
                                 static_cast<ptrdiff_t>(conjunct_index));
      } else {
        ++conjunct_index;
      }
    }
  }
  const bool want_left_nulls = source.join_type == JoinType::kLeft ||
                               source.join_type == JoinType::kFull;
  const bool want_right_nulls = source.join_type == JoinType::kRight ||
                                source.join_type == JoinType::kFull;
  if (!source.using_columns.empty()) {
    output.using_columns =
        std::make_shared<const std::vector<std::string>>(source.using_columns);
  }
  const bool left_outer = want_left_nulls;
  bool any_prefix_row = false;
  bool schema_initialized = false;
  bool schema_from_nonempty = false;
  std::optional<Schema> fallback_elements_schema;
  Relation pending_left_nulls(context.execution_runtime());
  auto flush_pending_left_nulls = [&]() -> Status {
    if (pending_left_nulls.TotalRows() == 0) {
      return Status::kSuccess;
    }
    RETURN_IF_FAIL(pending_left_nulls.FinishSpill());
    const size_t pad =
        output.schema.ColumnCount() - prefix.schema.ColumnCount();
    const Status flush_status =
        pending_left_nulls.ForEachRow([&](const Row& pending_row) {
          std::vector<Value> nulls(pad, Value());
          output.AddRow(ConcatRows(pending_row, Row(std::move(nulls))));
        });
    pending_left_nulls.ResetContents();
    return flush_status;
  };
  const Relation* shared_elements = nullptr;
  Schema shared_elements_schema;
  std::vector<char> shared_element_matched;
  if (want_right_nulls && source.query && !source.unnest &&
      source.query->WithQueries().empty() &&
      context.execution_runtime() != nullptr) {
    shared_elements = ExecuteCachedUncorrelated(context, *source.query, ctes);
    if (shared_elements != nullptr) {
      shared_elements_schema = shared_elements->schema;
      if (!source.alias.empty()) {
        shared_elements_schema =
            QualifySchema(shared_elements_schema, source.alias);
      }
      shared_element_matched.assign(shared_elements->TotalRows(), 0);
    }
  }
  RETURN_IF_FAIL(prefix.FinishSpill());
  Status elements_status = Status::kSuccess;
  const Status prefix_status = prefix.ForEachRow([&](const Row& row) -> void {
    if (elements_status != Status::kSuccess) {
      return;
    }
    any_prefix_row = true;
    Scope scope{.row = &row, .schema = &prefix.schema, .outer = outer};
    Relation elements(context.execution_runtime());
    const Relation* elements_view = nullptr;
    const Schema* elements_schema = nullptr;
    if (source.unnest) {
      StatusOr<Value> array_or =
          TryEvaluate(source.unnest, scope, nullptr, context, ctes);
      if (!array_or.HasValue()) {
        if (elements_status == Status::kSuccess) {
          elements_status = array_or.GetStatus();
        }
        return;
      }
      const Value array_val = array_or.MoveValue();
      elements = element_schema_of(array_val);
      elements_view = &elements;
      elements_schema = &elements.schema;
    } else if (source.query) {
      if (shared_elements != nullptr) {
        elements_view = shared_elements;
        elements_schema = &shared_elements_schema;
      } else {
        StatusOr<Relation> elements_query =
            ExecuteQuery(context, *source.query, &scope, ctes);
        if (!elements_query.HasValue()) {
          elements_status = elements_query.GetStatus();
          return;
        }
        elements = elements_query.MoveValue();
        if (!source.alias.empty()) {
          elements.schema = QualifySchema(elements.schema, source.alias);
        }
        elements_view = &elements;
        elements_schema = &elements.schema;
      }
    }
    if (elements_view == nullptr) {
      elements_view = &elements;
      elements_schema = &elements.schema;
    }
    elements_status = const_cast<Relation*>(elements_view)->FinishSpill();
    if (elements_status != Status::kSuccess) {
      return;
    }
    if (!schema_from_nonempty) {
      if (elements_view->TotalRows() == 0) {
        if (!fallback_elements_schema.has_value()) {
          fallback_elements_schema = *elements_schema;
        }
        if (left_outer) {
          pending_left_nulls.AddRow(row);
        }
        return;
      }
      output.schema = prefix.schema + *elements_schema;
      schema_initialized = true;
      schema_from_nonempty = true;
      elements_status = flush_pending_left_nulls();
      if (elements_status != Status::kSuccess) {
        return;
      }
    }
    std::vector<size_t> element_columns;
    if (elements_view->TotalRows() != 0) {
      element_columns.reserve(using_equalities.size());
      for (const auto& key : using_equalities) {
        const auto column =
            LocalColumnOffset(*elements_schema, key.element_name);
        if (!column) {
          elements_status = StatusError(
              StatusCode::kInvalidArgument,
              "unresolved LATERAL USING column: " + key.element_name.name);
          return;
        }
        element_columns.push_back(*column);
      }
    }
    std::vector<char> row_element_matched(
        want_right_nulls && elements_view != shared_elements
            ? elements_view->TotalRows()
            : 0,
        0);
    std::vector<char>& element_matched = elements_view == shared_elements
                                             ? shared_element_matched
                                             : row_element_matched;
    size_t element_index = 0;
    bool matched = false;
    const Status iteration =
        elements_view->ForEachRow([&](const Row& element_row) {
          const size_t this_element = element_index++;
          Row combined = row + element_row;
          if (combined.values_.size() > output.schema.ColumnCount()) {
            elements_status =
                StatusError(StatusCode::kInvalidArgument,
                            "LATERAL element row is wider than output schema");
            return;
          }
          combined.values_.resize(output.schema.ColumnCount());
          if (condition) {
            Scope combined_scope{
                .row = &combined, .schema = &output.schema, .outer = outer};
            if (!source.using_columns.empty()) {
              combined_scope.using_columns = &source.using_columns;
            }
            bool all_match = true;
            for (size_t k = 0; k < element_columns.size(); ++k) {
              const size_t left = using_equalities[k].prefix_column;
              const size_t right = element_columns[k];
              if (left >= row.values_.size() ||
                  right >= element_row.values_.size()) {
                all_match = false;
                break;
              }
              const Value& left_value = row[left];
              const Value& right_value = element_row[right];
              const StatusOr<Value> eq_val = TryEvaluateBinary(
                  BinaryOperation::kEquals, left_value, right_value);
              if (!eq_val.HasValue()) {
                if (elements_status == Status::kSuccess) {
                  elements_status = eq_val.GetStatus();
                }
                return;
              }
              if (!Truthy(eq_val.Value())) {
                all_match = false;
                break;
              }
            }
            if (all_match) {
              for (const Expression& conjunct : residual_condition) {
                StatusOr<Value> conjunct_value = TryEvaluate(
                    conjunct, combined_scope, nullptr, context, ctes);
                if (!conjunct_value.HasValue()) {
                  if (elements_status == Status::kSuccess) {
                    elements_status = conjunct_value.GetStatus();
                  }
                  return;
                }
                if (!Truthy(conjunct_value.Value())) {
                  all_match = false;
                  break;
                }
              }
            }
            if (!all_match) {
              return;
            }
          }
          if (want_right_nulls && this_element < element_matched.size()) {
            element_matched[this_element] = 1;
          }
          matched = true;
          output.AddRow(std::move(combined));
        });
    if (iteration != Status::kSuccess) {
      elements_status = iteration;
    }
    if (elements_status != Status::kSuccess) {
      return;
    }
    if (!matched && left_outer &&
        (condition != nullptr || elements_view->TotalRows() == 0)) {
      std::vector<Value> nulls(output.schema.ColumnCount() - row.values_.size(),
                               Value());
      output.AddRow(ConcatRows(row, Row(std::move(nulls))));
    }
    if (want_right_nulls && elements_view != shared_elements &&
        !element_matched.empty()) {
      size_t replay_index = 0;
      elements_status = elements_view->ForEachRow([&](const Row& element_row) {
        const size_t index = replay_index++;
        if (index < element_matched.size() && element_matched[index] == 0) {
          std::vector<Value> nulls(prefix.schema.ColumnCount(), Value());
          Row unmatched = Row(std::move(nulls)) + element_row;
          unmatched.values_.resize(output.schema.ColumnCount(), Value());
          output.AddRow(std::move(unmatched));
        }
      });
    }
  });
  RETURN_IF_FAIL(prefix_status);
  RETURN_IF_FAIL(elements_status);
  if (!schema_initialized && fallback_elements_schema.has_value()) {
    output.schema = prefix.schema + *fallback_elements_schema;
    schema_initialized = true;
  }
  if (schema_initialized) {
    RETURN_IF_FAIL(flush_pending_left_nulls());
  }
  if (shared_elements != nullptr) {
    if (!schema_initialized) {
      output.schema = prefix.schema + shared_elements_schema;
      schema_initialized = true;
    }
    if (want_right_nulls && !shared_element_matched.empty()) {
      size_t replay_index = 0;
      const Status replay_status =
          shared_elements->ForEachRow([&](const Row& element_row) {
            const size_t index = replay_index++;
            if (index < shared_element_matched.size() &&
                shared_element_matched[index] == 0) {
              std::vector<Value> nulls(prefix.schema.ColumnCount(), Value());
              Row unmatched = Row(std::move(nulls)) + element_row;
              unmatched.values_.resize(output.schema.ColumnCount(), Value());
              output.AddRow(std::move(unmatched));
            }
          });
      if (replay_status != Status::kSuccess) {
        return replay_status;
      }
    }
  }
  if (!any_prefix_row || !schema_initialized) {
    if (!schema_initialized) {
      Row representative(
          std::vector<Value>(prefix.schema.ColumnCount(), Value()));
      Scope scope{
          .row = &representative, .schema = &prefix.schema, .outer = outer};
      Relation elements(context.execution_runtime());
      if (source.unnest) {
        StatusOr<Value> array_or =
            TryEvaluate(source.unnest, scope, nullptr, context, ctes);
        if (!array_or.HasValue()) {
          return array_or.GetStatus();
        }
        const Value array_val = array_or.MoveValue();
        elements = element_schema_of(array_val);
      } else if (source.query) {
        StatusOr<Relation> elements_query =
            ExecuteQuery(context, *source.query, &scope, ctes);
        if (!elements_query.HasValue()) {
          return elements_query.GetStatus();
        }
        elements = elements_query.MoveValue();
        if (!source.alias.empty()) {
          elements.schema = QualifySchema(elements.schema, source.alias);
        }
      }
      output.schema = prefix.schema + elements.schema;
      schema_initialized = true;
    }
  }
  RETURN_IF_FAIL(output.FinishSpill());
  if (elements_status != Status::kSuccess) {
    return elements_status;
  }
  return output;
}

#pragma GCC diagnostic pop

// A filtered dimension bounds the join key of every UNION ALL branch. Keep
// the original join (and its multiplicity); the range is only a necessary
// prefilter, derived from this execution's snapshot.
std::shared_ptr<SelectStatement> RestrictUnionInput(
    TransactionContext& context, const SelectStatement& parent, size_t target,
    const CteMap& ctes) {
  const auto& source = parent.Sources()[target];
  const SelectStatement* query = source.query.get();
  for (size_t depth = 0; query != nullptr && depth < 16; ++depth) {
    if (query->Sources().size() != 1 || !query->Sources()[0].query ||
        !query->UnionAll().empty() || query->GetSetOperationTree() ||
        !query->WithQueries().empty() || !query->GroupBy().empty() ||
        query->IsGroupAll() || query->WhereClause() || query->Having() ||
        query->Qualify() || query->Distinct() || !query->DistinctOn().empty() ||
        query->HasLimit() || query->Offset() != 0 ||
        !query->OrderBy().empty() || query->AsStruct() || query->ForUpdate()) {
      break;
    }
    const auto& input = query->Sources()[0];
    const auto& nested = *input.query;
    if (input.sample || input.unnest || input.is_lateral ||
        input.from_nested_join || input.join_condition ||
        !input.using_columns.empty() || query->SelectList().empty() ||
        query->SelectList().size() != nested.SelectList().size()) {
      break;
    }
    bool identity = true;
    std::unordered_set<std::string> names;
    names.reserve(query->SelectList().size());
    for (size_t i = 0; i < query->SelectList().size(); ++i) {
      const auto& item = query->SelectList()[i];
      const auto name = ProjectionName(nested.SelectList()[i], i);
      if (!item.expression ||
          item.expression->Type() != TypeTag::kColumnValue ||
          ProjectionName(item, i) != name || !names.insert(name).second) {
        identity = false;
        break;
      }
      const auto& column = item.expression->AsColumnValue().GetColumnName();
      if (column.name != name || column.name == "*" ||
          (!column.schema.empty() && column.schema != input.alias)) {
        identity = false;
        break;
      }
    }
    if (!identity) {
      break;
    }
    query = &nested;
  }
  if (query == nullptr || source.sample || query->UnionAll().empty() ||
      query->UnionAll().size() > 32 || !query->WithQueries().empty() ||
      query->HasLimit() || query->Offset() != 0 || query->UnionByName() ||
      (query->GetSetOperationTree() && query->GetSetOperationTree()->grouped) ||
      std::ranges::any_of(query->SetOperationKinds(), [](auto kind) {
        return kind != SetOperationKind::kUnionAll;
      })) {
    return nullptr;
  }
  for (size_t i = 0; i < query->UnionAll().size(); ++i) {
    const auto match = query->MatchFor(i);
    if (match.by_name || match.corresponding || !match.columns.empty()) {
      return nullptr;
    }
  }
  std::vector<Schema> schemas(parent.Sources().size());
  for (size_t i = 0; i < parent.Sources().size(); ++i) {
    if (i == target) {
      continue;
    }
    const auto& other = parent.Sources()[i];
    if (other.query || other.unnest || other.sample ||
        ctes.contains(other.table)) {
      return nullptr;
    }
    auto table = context.GetTable(other.table);
    if (!table.HasValue()) {
      return nullptr;
    }
    schemas[i] = QualifySchema(table.Value()->GetSchema(),
                               other.alias.empty() ? other.table : other.alias);
  }
  std::vector<Column> projected;
  projected.reserve(query->SelectList().size());
  for (size_t i = 0; i < query->SelectList().size(); ++i) {
    const auto& item = query->SelectList()[i];
    if (!item.expression ||
        (item.expression->Type() == TypeTag::kColumnValue &&
         item.expression->AsColumnValue().GetColumnName().name == "*")) {
      return nullptr;
    }
    projected.emplace_back(ProjectionName(item, i), ValueType::kNull);
  }
  schemas[target] =
      QualifySchema(Schema("", std::move(projected)), source.alias);
  auto predicates = SplitConjuncts(parent.WhereClause());
  for (const auto& item : parent.Sources()) {
    const auto terms = SplitConjuncts(item.join_condition);
    predicates.insert(predicates.end(), terms.begin(), terms.end());
  }
  for (const auto& predicate : predicates) {
    if (!IsColumnEqualityPredicate(predicate) ||
        predicate->AsBinaryExpression().Op() != BinaryOperation::kEquals) {
      continue;
    }
    const auto& binary = predicate->AsBinaryExpression();
    Expression key = binary.Left();
    Expression dimension_key = binary.Right();
    if (!LocalColumnOffset(schemas[target],
                           key->AsColumnValue().GetColumnName())) {
      std::swap(key, dimension_key);
    }
    const auto slot = LocalColumnOffset(schemas[target],
                                        key->AsColumnValue().GetColumnName());
    if (!slot ||
        LocalColumnOffset(schemas[target],
                          dimension_key->AsColumnValue().GetColumnName())) {
      continue;
    }
    size_t dimension = schemas.size();
    std::optional<size_t> dimension_slot;
    bool ambiguous = false;
    for (size_t i = 0; i < schemas.size(); ++i) {
      if (i == target) {
        continue;
      }
      if (LocalColumnOffset(schemas[i], key->AsColumnValue().GetColumnName())) {
        ambiguous = true;
      }
      if (auto found = LocalColumnOffset(
              schemas[i], dimension_key->AsColumnValue().GetColumnName())) {
        ambiguous |= dimension_slot.has_value();
        dimension = i;
        dimension_slot = found;
      }
    }
    if (ambiguous || !dimension_slot) {
      continue;
    }
    const auto& column = schemas[dimension].GetColumn(*dimension_slot);
    if (column.Type() != ValueType::kInt64 || column.IsUnsigned()) {
      continue;
    }
    std::vector<Expression> local;
    for (const auto& term : SplitConjuncts(parent.WhereClause())) {
      if (IsNonThrowingScanComparison(term, schemas[dimension]) &&
          !term->TouchedColumns().empty() &&
          std::ranges::all_of(term->TouchedColumns(), [&](const auto& name) {
            return std::ranges::count_if(schemas, [&](const Schema& schema) {
                     return LocalColumnOffset(schema, name).has_value();
                   }) == 1;
          })) {
        local.push_back(term);
      }
    }
    if (local.empty()) {
      continue;
    }
    auto statistics = context.GetStats(parent.Sources()[dimension].table);
    const auto filter = CombineConjuncts(local);
    if (!statistics.HasValue() || statistics.Value()->Rows() == 0 ||
        (statistics.Value()->Rows() > 100000 &&
         static_cast<double>(statistics.Value()->Rows()) *
                 statistics.Value()->EstimateSelectivity(schemas[dimension],
                                                         filter) >
             4096)) {
      continue;
    }
    std::vector<const SelectStatement*> parts{query};
    parts.reserve(query->UnionAll().size() + 1);
    for (const auto& branch : query->UnionAll()) {
      parts.push_back(branch.get());
    }
    bool valid = true;
    for (const auto* part : parts) {
      if (part == nullptr ||
          part->SelectList().size() != query->SelectList().size() ||
          !part->GroupBy().empty() || part->IsGroupAll() || part->Having() ||
          part->Qualify() || part->Distinct() || part->HasLimit() ||
          part->Offset() != 0 || !part->WithQueries().empty() ||
          (part != query && !part->UnionAll().empty()) ||
          HasWindowFunctions(*part) ||
          StatementContainsVolatileFunction(*part) ||
          std::ranges::any_of(part->Sources(),
                              [&](const auto& input) {
                                return input.sample || input.unnest ||
                                       input.query ||
                                       ctes.contains(input.table) ||
                                       input.is_lateral;
                              }) ||
          std::ranges::any_of(part->SelectList(), [](const auto& item) {
            return ContainsAggregate(item.expression) ||
                   ContainsQuery(item.expression);
          })) {
        valid = false;
        break;
      }
      const auto& expr = part->SelectList()[*slot].expression;
      size_t matches = 0;
      bool integer_key = false;
      if (expr->Type() == TypeTag::kColumnValue) {
        for (const auto& input : part->Sources()) {
          if (input.query || input.unnest || ctes.contains(input.table)) {
            continue;
          }
          auto table = context.GetTable(input.table);
          if (!table.HasValue()) {
            continue;
          }
          const auto schema =
              QualifySchema(table.Value()->GetSchema(),
                            input.alias.empty() ? input.table : input.alias);
          if (const auto offset = LocalColumnOffset(
                  schema, expr->AsColumnValue().GetColumnName())) {
            const auto& physical = schema.GetColumn(*offset);
            ++matches;
            integer_key =
                physical.Type() == ValueType::kInt64 && !physical.IsUnsigned();
          }
        }
      }
      valid &= matches == 1 && integer_key;
    }
    if (!valid) {
      continue;
    }
    auto dimension_source = parent.Sources()[dimension];
    dimension_source.join_type = JoinType::kCross;
    dimension_source.join_condition = nullptr;
    auto domain = std::make_shared<SelectStatement>(
        std::vector<NamedExpression>{NamedExpression("key", dimension_key)},
        std::vector<std::string>{}, filter);
    domain->SetSources({dimension_source});
    domain->SetLimit(4097);
    if (auto* runtime = context.execution_runtime()) {
      runtime->retained_statements.push_back(domain);
    }
    auto selected = ExecuteQuery(context, *domain, nullptr, ctes);
    if (!selected.HasValue() || selected.Value().TotalRows() > 4096 ||
        selected.Value().HasSpill()) {
      continue;
    }
    std::optional<int64_t> minimum, maximum;
    for (const auto& row : selected.Value().InMemoryRows()) {
      if (!row[0].IsNull()) {
        const auto value = row[0].value.int_value;
        minimum = minimum ? std::min(*minimum, value) : value;
        maximum = maximum ? std::max(*maximum, value) : value;
      }
    }
    const auto restrict = [&](const SelectStatement& part) {
      auto result = std::make_shared<SelectStatement>(part);
      auto terms = SplitConjuncts(part.WhereClause());
      const auto& input_key = part.SelectList()[*slot].expression;
      if (minimum) {
        terms.push_back(BinaryExpressionExp(input_key,
                                            BinaryOperation::kGreaterThanEquals,
                                            ConstantValueExp(Value(*minimum))));
        terms.push_back(BinaryExpressionExp(input_key,
                                            BinaryOperation::kLessThanEquals,
                                            ConstantValueExp(Value(*maximum))));
      } else {
        terms.push_back(ConstantValueExp(Value(0)));
      }
      result->SetWhereClause(CombineConjuncts(terms));
      return result;
    };
    auto rewritten = restrict(*query);
    rewritten->ClearUnionAll();
    rewritten->SetSetOperationTree(nullptr);
    for (const auto& branch : query->UnionAll()) {
      rewritten->AddSetOperation(SetOperationKind::kUnionAll,
                                 restrict(*branch));
    }
    return rewritten;
  }
  return nullptr;
}

namespace {

void CollectColumnsRecursive(  // NOLINT(misc-no-recursion)
    const Expression& expression, std::unordered_set<ColumnName>* columns) {
  if (!expression) {
    return;
  }
  if (expression->Type() == TypeTag::kQueryExp) {
    const QueryExpression& query = expression->AsQueryExpression();
    CollectStatementColumns(*query.Query(), columns);
    CollectColumnsRecursive(query.Test(), columns);
    return;
  }
  std::unordered_set<ColumnName> touched = expression->TouchedColumns();
  columns->merge(touched);
  for (const Expression& child : ExpressionChildren(expression)) {
    CollectColumnsRecursive(child, columns);
  }
}

bool HasUniqueSchemaColumnNames(const Schema& schema) {
  std::unordered_set<std::string> seen;
  seen.reserve(schema.ColumnCount());
  for (size_t c = 0; c < schema.ColumnCount(); ++c) {
    const ColumnName& cn = schema.GetColumn(c).Name();
    std::string key = AsciiToLower(cn.schema) + "." + AsciiToLower(cn.name);
    if (!seen.insert(std::move(key)).second) {
      return false;
    }
  }
  return true;
}

Status PruneRelationColumns(Relation* relation,
                            const std::vector<slot_t>& live_cols) {
  if (relation == nullptr ||
      live_cols.size() >= relation->schema.ColumnCount()) {
    return Status::kSuccess;
  }
  if (relation->HasColumnarOnly()) {
    bool all_uniform = true;
    ASSIGN_OR_RETURN(std::shared_ptr<ColumnarTable>, proj_col,
                     TryProjectColumnarTableBySlots(*relation->columnar,
                                                    live_cols, &all_uniform));
    relation->columnar = std::move(proj_col);
    relation->uniform_cell_types = all_uniform;
    relation->schema = ProjectSchema(relation->schema, live_cols);
    return Status::kSuccess;
  }
  if (relation->HasSharedRowsOnly()) {
    RETURN_IF_FAIL(relation->EnsureRowsMaterialized());
  }
  const size_t n_rows = relation->rows.size();
  const size_t workers = ParallelWorkerCount(n_rows / 8192);
  RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t w) {
    const size_t begin = n_rows * w / workers;
    const size_t end = n_rows * (w + 1) / workers;
    for (size_t r = begin; r < end; ++r) {
      auto& vals = relation->rows[r].values_;
      // RequiredColumns is strictly ascending, so forward compaction never
      // overwrites an unread slot.
      for (size_t c = 0; c < live_cols.size(); ++c) {
        if (c != live_cols[c]) {
          vals[c] = std::move(vals[live_cols[c]]);
        }
      }
      vals.resize(live_cols.size());
    }
  }));
  relation->schema = ProjectSchema(relation->schema, live_cols);
  return Status::kSuccess;
}

bool SelectListOnlyCountsRows(const SelectStatement& statement) {
  if (statement.SelectList().empty()) {
    return false;
  }
  for (const NamedExpression& item : statement.SelectList()) {
    if (!item.expression) {
      return false;
    }
    const TypeTag tag = item.expression->Type();
    if (tag != TypeTag::kAggregateExp && tag != TypeTag::kConstantValue) {
      return false;
    }
  }
  return true;
}

bool AllUniformIntOrDateColumn(const ColumnarTable& table, slot_t col,
                               ValueType expected_type) {
  for (const ColumnarChunk& ch : table.chunks) {
    if (ch.rows == 0) {
      continue;
    }
    if (col >= ch.columns.size()) {
      return false;
    }
    const ColumnarColumn& cc = ch.columns[col];
    if (!cc.is_uniform) {
      return false;
    }
    if (cc.type == ValueType::kNull) {
      continue;
    }
    if (cc.is_unsigned || cc.is_interval || cc.type != expected_type) {
      return false;
    }
  }
  return true;
}

StatusOr<std::optional<Relation>> TryBuildCountOnlyInnerEquijoin(
    TransactionContext& context, const SelectStatement& statement,
    const Scope* outer, bool* where_fully_applied, bool columnar_output,
    const std::vector<Relation>& relations,
    const std::vector<PredicateInfo>& predicates,
    const std::vector<std::vector<Expression>>& local_predicates,
    const std::vector<std::vector<Expression>>& post_load_exists_predicates,
    std::vector<Expression>* join_residual,
    std::chrono::steady_clock::time_point planning_begin,
    double join_estimate_ms) {
  if (outer != nullptr || relations.size() != 2 || !columnar_output ||
      !*where_fully_applied || relations[0].HasSpill() ||
      relations[1].HasSpill() || relations[0].using_columns != nullptr ||
      relations[1].using_columns != nullptr || statement.Distinct() ||
      statement.HasDistinctOn() || statement.ForUpdate() ||
      statement.AsStruct() || statement.WithTies() ||
      statement.IsGroupByAll() || statement.Qualify() != nullptr ||
      StatementContainsVolatileFunction(statement) ||
      !SelectListOnlyCountsRows(statement)) {
    return std::optional<Relation>{};
  }
  const Schema combined_schema = relations[0].schema + relations[1].schema;
  SelectStatement non_where(statement);
  non_where.SetSources({});
  non_where.SetWhereClause(nullptr);
  if (!RequiredColumns(non_where, combined_schema, /*ignore_star=*/false)
           .empty()) {
    return std::optional<Relation>{};
  }

  std::unordered_set<const ExpressionBase*> already_applied;
  for (size_t s = 0; s < 2; ++s) {
    for (const Expression& e : local_predicates[s]) {
      if (e) {
        already_applied.insert(e.get());
      }
    }
    for (const Expression& e : post_load_exists_predicates[s]) {
      if (e) {
        already_applied.insert(e.get());
      }
    }
  }
  std::vector<Expression> join_preds;
  join_preds.reserve(predicates.size());
  for (const PredicateInfo& p : predicates) {
    if (p.expression && already_applied.contains(p.expression.get())) {
      continue;
    }
    if (!p.resolved || p.contains_query || p.sources.size() != 2 ||
        !SafeToReduceEvaluationCountWithSchema(p.expression, combined_schema)) {
      return std::optional<Relation>{};
    }
    join_preds.push_back(p.expression);
  }
  if (join_preds.empty()) {
    return std::optional<Relation>{};
  }

  const size_t build_idx =
      relations[0].TotalRows() <= relations[1].TotalRows() ? 0 : 1;
  const size_t probe_idx = 1 - build_idx;
  const Relation& build_rel = relations[build_idx];
  const Relation& probe_rel = relations[probe_idx];

  const std::vector<EqualityKey> keys =
      EqualityKeys(build_rel.schema, probe_rel.schema, join_preds);
  const std::vector<Expression> residuals =
      ResidualJoinPredicates(build_rel.schema, probe_rel.schema, join_preds);
  if (keys.empty() || !residuals.empty() ||
      HasMixedKeySignednessOrType(build_rel, probe_rel, keys)) {
    return std::optional<Relation>{};
  }
  for (const EqualityKey& key : keys) {
    ASSIGN_OR_RETURN(bool, collated,
                     RequiresCollatedJoinComparison(build_rel, probe_rel, key));
    if (collated) {
      return std::optional<Relation>{};
    }
  }

  std::vector<slot_t> build_cols;
  std::vector<slot_t> probe_cols;
  build_cols.reserve(keys.size());
  probe_cols.reserve(keys.size());
  bool all_int_or_date = keys.size() <= CompositeIntKey::kMaxParts;
  for (const EqualityKey& key : keys) {
    if (key.null_safe || key.left_offset != 0 || key.right_offset != 0 ||
        key.left >= build_rel.schema.ColumnCount() ||
        key.right >= probe_rel.schema.ColumnCount()) {
      return std::optional<Relation>{};
    }
    const Column& bc = build_rel.schema.GetColumn(key.left);
    const Column& pc = probe_rel.schema.GetColumn(key.right);
    if (bc.Type() == ValueType::kStruct || bc.Type() == ValueType::kArray ||
        pc.Type() == ValueType::kStruct || pc.Type() == ValueType::kArray) {
      return std::optional<Relation>{};
    }
    if (all_int_or_date &&
        (bc.IsUnsigned() || pc.IsUnsigned() || bc.IsInterval() ||
         pc.IsInterval() || bc.Type() != pc.Type() ||
         (bc.Type() != ValueType::kInt64 && bc.Type() != ValueType::kDate))) {
      all_int_or_date = false;
    }
    build_cols.push_back(static_cast<slot_t>(key.left));
    probe_cols.push_back(static_cast<slot_t>(key.right));
  }
  if (all_int_or_date && build_rel.HasColumnarOnly()) {
    for (size_t k = 0; k < build_cols.size(); ++k) {
      if (!AllUniformIntOrDateColumn(
              *build_rel.columnar, build_cols[k],
              build_rel.schema.GetColumn(build_cols[k]).Type())) {
        all_int_or_date = false;
        break;
      }
    }
  }
  if (all_int_or_date && probe_rel.HasColumnarOnly()) {
    for (size_t k = 0; k < probe_cols.size(); ++k) {
      if (!AllUniformIntOrDateColumn(
              *probe_rel.columnar, probe_cols[k],
              probe_rel.schema.GetColumn(probe_cols[k]).Type())) {
        all_int_or_date = false;
        break;
      }
    }
  }

  uint64_t match_count = 0;
  constexpr uint64_t kMaxFastCountRows = 10000000000ULL;
  if (all_int_or_date && keys.size() == 1) {
    FlatIntKeyMap<uint64_t> counts;
    QueryMemoryCharge charge;
    const slot_t bcol = build_cols[0];
    const slot_t pcol = probe_cols[0];
    bool oom = false;
    size_t scanned = 0;
    auto insert_key = [&](int64_t key) -> Status {
      if ((++scanned & 4095U) == 0) {
        RETURN_IF_FAIL(context.txn_.CheckThreadStatementTimeout());
      }
      bool inserted = false;
      uint64_t* slot_ptr = counts.TryEmplaceCharged(key, charge, &inserted);
      if (slot_ptr == nullptr) {
        oom = true;
        return Status::kSuccess;
      }
      *slot_ptr = inserted ? 1ULL : (*slot_ptr + 1ULL);
      return Status::kSuccess;
    };
    if (build_rel.HasColumnarOnly()) {
      for (const ColumnarChunk& ch : build_rel.columnar->chunks) {
        const ColumnarColumn& cc = ch.columns[bcol];
        for (size_t r = 0; r < ch.rows && !oom; ++r) {
          int64_t v = 0;
          if (cc.TryReadNonNullInt(r, &v)) {
            RETURN_IF_FAIL(insert_key(v));
          }
        }
        if (oom) {
          return std::optional<Relation>{};
        }
      }
    } else {
      RETURN_IF_FAIL(build_rel.ForEachRow([&](const Row& row) {
        if (oom || row[bcol].IsNull()) {
          return;
        }
        (void)insert_key(row[bcol].value.int_value);
      }));
      RETURN_IF_FAIL(context.txn_.CheckThreadStatementTimeout());
      if (oom) {
        return std::optional<Relation>{};
      }
    }
    if (!counts.Empty()) {
      size_t probe_scanned = 0;
      if (probe_rel.HasColumnarOnly()) {
        for (const ColumnarChunk& ch : probe_rel.columnar->chunks) {
          const ColumnarColumn& cc = ch.columns[pcol];
          for (size_t r = 0; r < ch.rows; ++r) {
            if ((++probe_scanned & 4095U) == 0) {
              RETURN_IF_FAIL(context.txn_.CheckThreadStatementTimeout());
            }
            int64_t v = 0;
            if (!cc.TryReadNonNullInt(r, &v)) {
              continue;
            }
            if (const uint64_t* hit = counts.Find(v); hit != nullptr) {
              if (match_count > kMaxFastCountRows - *hit) {
                return std::optional<Relation>{};
              }
              match_count += *hit;
            }
          }
        }
      } else {
        bool overflow = false;
        RETURN_IF_FAIL(probe_rel.ForEachRow([&](const Row& row) {
          if (overflow || row[pcol].IsNull()) {
            return;
          }
          if (const uint64_t* hit = counts.Find(row[pcol].value.int_value);
              hit != nullptr) {
            if (match_count > kMaxFastCountRows - *hit) {
              overflow = true;
              return;
            }
            match_count += *hit;
          }
        }));
        RETURN_IF_FAIL(context.txn_.CheckThreadStatementTimeout());
        if (overflow) {
          return std::optional<Relation>{};
        }
      }
    }
  } else if (all_int_or_date) {
    const size_t nkeys = keys.size();
    const size_t build_rows = build_rel.TotalRows();
    std::shared_ptr<QueryMemoryCharge> charge =
        TryReserveQueryMemory((build_rows * 80) + 256);
    if (!charge) {
      return std::optional<Relation>{};
    }
    std::unordered_map<CompositeIntKey, uint64_t, CompositeIntKeyHash> counts;
    counts.reserve(std::max<size_t>(build_rows, 16));
    size_t scanned = 0;
    if (build_rel.HasColumnarOnly()) {
      for (const ColumnarChunk& ch : build_rel.columnar->chunks) {
        for (size_t r = 0; r < ch.rows; ++r) {
          if ((++scanned & 4095U) == 0) {
            RETURN_IF_FAIL(context.txn_.CheckThreadStatementTimeout());
          }
          CompositeIntKey ck{};
          ck.count = static_cast<uint8_t>(nkeys);
          bool any_null = false;
          for (size_t k = 0; k < nkeys; ++k) {
            if (!ch.columns[build_cols[k]].TryReadNonNullInt(r, &ck.parts[k])) {
              any_null = true;
              break;
            }
          }
          if (!any_null) {
            ++counts[ck];
          }
        }
      }
    } else {
      RETURN_IF_FAIL(build_rel.ForEachRow([&](const Row& row) {
        CompositeIntKey ck{};
        ck.count = static_cast<uint8_t>(nkeys);
        for (size_t k = 0; k < nkeys; ++k) {
          const Value& v = row[build_cols[k]];
          if (v.IsNull()) {
            return;
          }
          ck.parts[k] = v.value.int_value;
        }
        ++counts[ck];
      }));
      RETURN_IF_FAIL(context.txn_.CheckThreadStatementTimeout());
    }
    if (!counts.empty()) {
      size_t probe_scanned = 0;
      if (probe_rel.HasColumnarOnly()) {
        for (const ColumnarChunk& ch : probe_rel.columnar->chunks) {
          for (size_t r = 0; r < ch.rows; ++r) {
            if ((++probe_scanned & 4095U) == 0) {
              RETURN_IF_FAIL(context.txn_.CheckThreadStatementTimeout());
            }
            CompositeIntKey ck{};
            ck.count = static_cast<uint8_t>(nkeys);
            bool any_null = false;
            for (size_t k = 0; k < nkeys; ++k) {
              if (!ch.columns[probe_cols[k]].TryReadNonNullInt(r,
                                                               &ck.parts[k])) {
                any_null = true;
                break;
              }
            }
            if (any_null) {
              continue;
            }
            if (const auto it = counts.find(ck); it != counts.end()) {
              if (match_count > kMaxFastCountRows - it->second) {
                return std::optional<Relation>{};
              }
              match_count += it->second;
            }
          }
        }
      } else {
        bool overflow = false;
        RETURN_IF_FAIL(probe_rel.ForEachRow([&](const Row& row) {
          if (overflow) {
            return;
          }
          CompositeIntKey ck{};
          ck.count = static_cast<uint8_t>(nkeys);
          for (size_t k = 0; k < nkeys; ++k) {
            const Value& v = row[probe_cols[k]];
            if (v.IsNull()) {
              return;
            }
            ck.parts[k] = v.value.int_value;
          }
          if (const auto it = counts.find(ck); it != counts.end()) {
            if (match_count > kMaxFastCountRows - it->second) {
              overflow = true;
              return;
            }
            match_count += it->second;
          }
        }));
        RETURN_IF_FAIL(context.txn_.CheckThreadStatementTimeout());
        if (overflow) {
          return std::optional<Relation>{};
        }
      }
    }
  } else {
    if (build_rel.TotalRows() > 262144) {
      return std::optional<Relation>{};
    }
    QueryMemoryCharge charge;
    std::unordered_map<std::string, uint64_t> counts;
    if (!charge.TryAdd((build_rel.TotalRows() * 16) + 256)) {
      return std::optional<Relation>{};
    }
    counts.reserve(std::max<size_t>(build_rel.TotalRows(), 16));
    bool oom = false;
    RETURN_IF_FAIL(build_rel.ForEachRow([&](const Row& row) {
      if (oom || HasNullKey(row, build_cols)) {
        return;
      }
      std::string encoded = EncodeJoinKey(row, build_cols);
      auto [it, inserted] = counts.emplace(std::move(encoded), 1ULL);
      if (!inserted) {
        ++it->second;
      } else if (!charge.TryAdd(64 + it->first.size())) {
        oom = true;
      }
    }));
    RETURN_IF_FAIL(context.txn_.CheckThreadStatementTimeout());
    if (oom) {
      return std::optional<Relation>{};
    }
    if (!counts.empty()) {
      bool overflow = false;
      RETURN_IF_FAIL(probe_rel.ForEachRow([&](const Row& row) {
        if (overflow || HasNullKey(row, probe_cols)) {
          return;
        }
        const std::string encoded = EncodeJoinKey(row, probe_cols);
        if (const auto it = counts.find(encoded); it != counts.end()) {
          if (match_count > kMaxFastCountRows - it->second) {
            overflow = true;
            return;
          }
          match_count += it->second;
        }
      }));
      RETURN_IF_FAIL(context.txn_.CheckThreadStatementTimeout());
      if (overflow) {
        return std::optional<Relation>{};
      }
    }
  }

  Relation out(context.execution_runtime());
  out.schema = combined_schema;
  if (match_count > 0) {
    auto col_table = std::make_shared<ColumnarTable>();
    const size_t ncols = combined_schema.ColumnCount();
    size_t remaining_rows = static_cast<size_t>(match_count);
    while (remaining_rows > 0) {
      RETURN_IF_FAIL(context.txn_.CheckThreadStatementTimeout());
      const size_t n = std::min<size_t>(remaining_rows, size_t{1} << 24);
      ColumnarChunk chunk;
      chunk.rows = n;
      chunk.columns.resize(ncols);
      for (size_t c = 0; c < ncols; ++c) {
        const Column& sc = combined_schema.GetColumn(c);
        chunk.columns[c].SetConstantNull(sc.Type(), sc.IsUnsigned(),
                                         sc.IsInterval(), n);
      }
      RETURN_IF_FAIL(col_table->TryAppendChunkStatus(std::move(chunk)));
      remaining_rows -= n;
    }
    const bool all_uniform =
        !col_table->chunks.empty() &&
        std::ranges::all_of(
            col_table->chunks.front().columns,
            [](const ColumnarColumn& c) { return c.is_uniform; });
    out.SetColumnarTable(std::move(col_table), all_uniform);
  }
  ++out.hash_joins;
  ++out.in_memory_hash_joins;
  join_residual->clear();
  *where_fully_applied = true;
  if (context.execution_runtime() != nullptr) {
    context.execution_runtime()->join_estimate_ms += join_estimate_ms;
    context.execution_runtime()->planning_ms +=
        ElapsedMs(planning_begin) - join_estimate_ms;
  }
  return std::optional<Relation>(std::move(out));
}

StatusOr<Relation> BuildOrderedJoinInputImpl(
    TransactionContext& context, const SelectStatement& statement,
    const Scope* outer, const CteMap& ctes, bool* where_fully_applied,
    bool columnar_output, std::vector<Relation>& relations,
    const std::vector<bool>& base_sources,
    std::vector<std::vector<slot_t>>& projections) {
  const bool disable_join_reorder =
      ::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_JOIN_REORDER");
  const Schema ordered_all_schema = ConcatRelationSchemas(relations);
  std::vector<PredicateInfo> ordered_predicates =
      AnalyzePredicates(statement.WhereClause(), relations);
  const size_t where_predicate_count = ordered_predicates.size();
  // INNER ON predicates constrain the whole inner prefix, not a fixed
  // edge of its syntactic chain. Place them when their operands become
  // available so a dimension can join through a WHERE equality before
  // the fact table mentioned by its original ON. Later LEFT joins keep
  // this prefix preserved; RIGHT/FULL joins must retain the original ON.
  std::vector<bool> lifted_inner_on(relations.size(), false);
  size_t inner_end = 1;
  while (inner_end < statement.Sources().size()) {
    const auto& source = statement.Sources()[inner_end];
    if ((source.join_type != JoinType::kInner &&
         source.join_type != JoinType::kCross) ||
        source.unnest || source.is_lateral || source.from_nested_join ||
        !source.using_columns.empty()) {
      break;
    }
    ++inner_end;
  }
  if (!disable_join_reorder && inner_end > 2 &&
      !StatementContainsVolatileFunction(statement) &&
      std::ranges::all_of(statement.Sources(), [](const auto& source) {
        return source.join_type != JoinType::kRight &&
               source.join_type != JoinType::kFull && !source.unnest &&
               !source.is_lateral && !source.from_nested_join &&
               source.using_columns.empty();
      })) {
    std::vector<PredicateInfo> inner_predicates;
    bool eligible = true;
    for (size_t i = 1; i < inner_end; ++i) {
      auto predicates =
          AnalyzePredicates(statement.Sources()[i].join_condition, relations);
      for (auto& predicate : predicates) {
        if (!predicate.resolved || predicate.contains_query ||
            predicate.sources.empty() ||
            !SafeToReduceEvaluationCountWithSchema(predicate.expression,
                                                   ordered_all_schema) ||
            !std::ranges::all_of(predicate.sources, [&](size_t owner) {
              return owner < inner_end;
            })) {
          eligible = false;
        }
        inner_predicates.push_back(std::move(predicate));
      }
    }
    if (eligible) {
      for (size_t i = 1; i < inner_end; ++i) {
        lifted_inner_on[i] = true;
      }
      ordered_predicates.insert(
          ordered_predicates.end(),
          std::make_move_iterator(inner_predicates.begin()),
          std::make_move_iterator(inner_predicates.end()));
    }
  }
  // An INNER ON equality also constrains both preserved inputs. Keep the
  // original ON condition; the extra edge is only a necessary prefilter.
  for (const auto& source : statement.Sources()) {
    if (source.join_type != JoinType::kInner) {
      continue;
    }
    for (const auto& term : SplitConjuncts(source.join_condition)) {
      if (IsColumnEqualityPredicate(term) &&
          term->AsBinaryExpression().Op() == BinaryOperation::kEquals) {
        auto edges = AnalyzePredicates(term, relations);
        ordered_predicates.insert(ordered_predicates.end(), edges.begin(),
                                  edges.end());
      }
    }
  }
  std::vector<PredicateInfo> disjunct_edges =
      SynthesizeDisjunctEqualityPredicates(ordered_predicates, relations);
  ordered_predicates.insert(ordered_predicates.end(),
                            std::make_move_iterator(disjunct_edges.begin()),
                            std::make_move_iterator(disjunct_edges.end()));
  std::vector<bool> predicate_placed(ordered_predicates.size(), false);
  const auto placeable = [&](const PredicateInfo& predicate) {
    return predicate.resolved && !predicate.contains_query &&
           SafeToReduceEvaluationCountWithSchema(predicate.expression,
                                                 ordered_all_schema);
  };
  std::vector<char> filter_safe(relations.size(), 1);
  std::vector<size_t> last_null_extension(relations.size(), 0);
  for (size_t i = 1; i < statement.Sources().size(); ++i) {
    const JoinType type = statement.Sources()[i].join_type;
    if (type == JoinType::kLeft || type == JoinType::kFull) {
      filter_safe[i] = 0;
      last_null_extension[i] = i;
    }
    if (type == JoinType::kRight || type == JoinType::kFull) {
      for (size_t j = 0; j < i; ++j) {
        filter_safe[j] = 0;
        last_null_extension[j] = i;
      }
    }
  }
  const auto all_where_placed = [&] {
    for (size_t p = 0; p < where_predicate_count; ++p) {
      if (!predicate_placed[p]) {
        return false;
      }
    }
    return true;
  };
  std::vector<std::vector<Expression>> ordered_local(relations.size());
  for (size_t p = 0; p < ordered_predicates.size(); ++p) {
    const PredicateInfo& predicate = ordered_predicates[p];
    if (!placeable(predicate) || predicate.sources.size() != 1) {
      continue;
    }
    const size_t owner = *predicate.sources.begin();
    if (!static_cast<bool>(filter_safe[owner]) ||
        statement.Sources()[owner].sample.has_value()) {
      continue;
    }
    ordered_local[owner].push_back(predicate.expression);
    predicate_placed[p] = true;
  }
  for (size_t i = 1; i < relations.size(); ++i) {
    if (statement.Sources()[i].join_type != JoinType::kLeft) {
      continue;
    }
    for (const Expression& predicate :
         SplitConjuncts(statement.Sources()[i].join_condition)) {
      if (IsNonThrowingScanFilter(predicate, relations[i].schema)) {
        ordered_local[i].push_back(predicate);
      }
    }
  }

  std::vector<bool> loaded(relations.size(), false);
  const bool relative_filters_disabled = ::tinylamb::platform::EnvTruthy(
      "TINYLAMB_DISABLE_RELATIVE_ORDERED_FILTERS");
  std::vector<size_t> ordered_rows(relations.size(), 0);
  size_t largest_scan = 0;
  for (size_t i = 0; i < relations.size(); ++i) {
    if (base_sources[i]) {
      const auto stats = context.GetStats(statement.Sources()[i].table);
      if (stats.HasValue()) {
        ordered_rows[i] = stats.Value()->Rows();
        largest_scan = std::max(largest_scan, ordered_rows[i]);
      }
    }
  }
  std::vector<std::shared_ptr<QueryMemoryCharge>> ordered_filter_charges;
  const bool allow_ord_col =
      columnar_output &&
      std::ranges::none_of(statement.Sources(), [](const SelectSource& src) {
        return !src.using_columns.empty();
      });
  const auto ordered_binding = [&](size_t i) {
    std::optional<ScanRuntimeFilter> binding;
    std::set<std::array<size_t, 3>> bound_edges;
    const auto try_attach_edge = [&](size_t other, slot_t left_col,
                                     slot_t right_col,
                                     size_t max_other_rows) -> bool {
      const size_t other_rows = relations[other].TotalRows();
      if (other == i || !loaded[other] || relations[other].HasSpill() ||
          other_rows == 0 || other_rows > max_other_rows ||
          (binding && binding->extra.size() >= 7)) {
        return false;
      }
      const auto& left = relations[i].schema.GetColumn(left_col);
      const auto& right = relations[other].schema.GetColumn(right_col);
      if (left.Type() != right.Type() || left.IsUnsigned() ||
          right.IsUnsigned() ||
          (left.Type() != ValueType::kInt64 &&
           left.Type() != ValueType::kDate)) {
        return false;
      }
      const auto projected = std::ranges::find(projections[i], left_col);
      if (projected == projections[i].end()) {
        return false;
      }
      if (!relative_filters_disabled &&
          !bound_edges.insert({other, left_col, right_col}).second) {
        return false;
      }
      std::shared_ptr<QueryMemoryCharge> filter_charge;
      if (other_rows > 4096) {
        const size_t tracked =
            std::min(other_rows, RuntimeFilterBuilder::kMaxJoinTrackedKeys);
        const size_t per_key_bytes = tracked > 1000000 ? 12 : 64;
        filter_charge =
            TryReserveQueryMemory((tracked * per_key_bytes) +
                                  (RuntimeFilterGroup::kMaxDenseSpan / 8) + 8);
        if (!filter_charge) {
          return false;
        }
      }
      RuntimeFilterBuilder builder(RuntimeFilterBuilder::kMaxJoinTrackedKeys);
      builder.Reserve(other_rows);
      if (relations[other].HasColumnarOnly()) {
        for (const ColumnarChunk& chunk : relations[other].columnar->chunks) {
          if (chunk.rows == 0) {
            continue;
          }
          const ColumnarColumn& cc = chunk.columns[right_col];
          if (cc.is_uniform && !cc.is_unsigned &&
              (cc.type == ValueType::kInt64 || cc.type == ValueType::kDate)) {
            for (size_t r = 0; r < chunk.rows; ++r) {
              if (!cc.IsNull(r)) {
                builder.Observe(cc.IntAt(r));
              }
            }
          } else {
            Value val;
            for (size_t r = 0; r < chunk.rows; ++r) {
              cc.WriteValueInto(r, &val);
              if (!val.IsNull()) {
                builder.Observe(val.value.int_value);
              }
            }
          }
        }
      } else {
        for (const auto& row : relations[other].InMemoryRows()) {
          const auto& key = row[right_col];
          if (!key.IsNull()) {
            builder.Observe(key.value.int_value);
          }
        }
      }
      auto group = builder.Build(false);
      if (!group || group->empty()) {
        return false;
      }
      if (filter_charge) {
        ordered_filter_charges.push_back(std::move(filter_charge));
      }
      ScanRuntimeFilter filter{.group = std::move(group),
                               .column = static_cast<slot_t>(std::distance(
                                   projections[i].begin(), projected)),
                               .type = left.Type()};
      if (binding) {
        binding->extra.push_back(std::move(filter));
      } else {
        binding = std::move(filter);
      }
      return true;
    };
    if (outer == nullptr && filter_safe[i] != 0 &&
        !statement.Sources()[i].sample) {
      struct OrderedFilterCandidate {
        size_t other{0};
        slot_t left_col{0};
        slot_t right_col{0};
        size_t rows{0};
      };
      std::vector<OrderedFilterCandidate> candidates;
      const size_t max_other_rows = std::max<size_t>(
          4096, relative_filters_disabled ? 0 : ordered_rows[i] / 2);
      for (const auto& predicate : ordered_predicates) {
        if (!predicate.resolved || predicate.contains_query ||
            predicate.sources.size() != 2 || !predicate.sources.contains(i) ||
            !IsColumnEqualityPredicate(predicate.expression) ||
            predicate.expression->AsBinaryExpression().Op() !=
                BinaryOperation::kEquals) {
          continue;
        }
        for (const size_t other : predicate.sources) {
          if (other == i || !loaded[other] || filter_safe[other] == 0) {
            continue;
          }
          const auto keys =
              EqualityKeys(relations[i].schema, relations[other].schema,
                           {predicate.expression});
          if (keys.size() != 1) {
            continue;
          }
          const size_t other_rows = relations[other].TotalRows();
          if (!relations[other].HasSpill() && other_rows > 0 &&
              other_rows <= max_other_rows) {
            candidates.push_back(OrderedFilterCandidate{
                .other = other,
                .left_col = static_cast<slot_t>(keys[0].left),
                .right_col = static_cast<slot_t>(keys[0].right),
                .rows = other_rows,
            });
          }
        }
      }
      std::ranges::stable_sort(candidates, [](const OrderedFilterCandidate& a,
                                              const OrderedFilterCandidate& b) {
        return a.rows < b.rows;
      });
      for (const OrderedFilterCandidate& cand : candidates) {
        try_attach_edge(cand.other, cand.left_col, cand.right_col,
                        max_other_rows);
      }
    } else if (outer == nullptr &&
               statement.Sources()[i].join_type == JoinType::kLeft &&
               last_null_extension[i] == i && !statement.Sources()[i].sample &&
               statement.Sources()[i].using_columns.empty() &&
               statement.Sources()[i].join_condition != nullptr) {
      struct LeftFilterCandidate {
        size_t src{0};
        slot_t left_col{0};
        slot_t src_col{0};
        size_t rows{0};
      };
      std::vector<LeftFilterCandidate> candidates;
      const size_t max_other_rows = std::max<size_t>(
          4096, relative_filters_disabled ? 0 : (ordered_rows[i] * 3) / 4);
      for (const Expression& conjunct :
           SplitConjuncts(statement.Sources()[i].join_condition)) {
        if (!conjunct || !IsColumnEqualityPredicate(conjunct) ||
            conjunct->AsBinaryExpression().Op() != BinaryOperation::kEquals) {
          continue;
        }
        const std::vector<PredicateInfo> analyzed =
            AnalyzePredicates(conjunct, relations);
        if (analyzed.size() != 1 || !analyzed[0].resolved ||
            analyzed[0].contains_query || analyzed[0].sources.size() != 2 ||
            !analyzed[0].sources.contains(i)) {
          continue;
        }
        size_t other = *analyzed[0].sources.begin();
        if (other == i) {
          other = *std::next(analyzed[0].sources.begin());
        }
        if (other >= i ||
            (filter_safe[other] == 0 && last_null_extension[other] != other)) {
          continue;
        }
        const auto keys = EqualityKeys(relations[i].schema,
                                       relations[other].schema, {conjunct});
        if (keys.size() != 1 || keys[0].null_safe || keys[0].left_offset != 0 ||
            keys[0].right_offset != 0) {
          continue;
        }
        const size_t other_rows = relations[other].TotalRows();
        if (loaded[other] && !relations[other].HasSpill() && other_rows > 0 &&
            other_rows <= max_other_rows) {
          candidates.push_back(
              LeftFilterCandidate{.src = other,
                                  .left_col = static_cast<slot_t>(keys[0].left),
                                  .src_col = static_cast<slot_t>(keys[0].right),
                                  .rows = other_rows});
        }
        if (filter_safe[other] != 0) {
          std::vector<std::pair<size_t, slot_t>> queue{
              {other, static_cast<slot_t>(keys[0].right)}};
          std::set<std::pair<size_t, slot_t>> visited{
              {other, static_cast<slot_t>(keys[0].right)}};
          for (size_t q = 0; q < queue.size(); ++q) {
            const auto [cur_rel, cur_col] = queue[q];
            for (const auto& pred : ordered_predicates) {
              if (!pred.resolved || pred.contains_query ||
                  pred.sources.size() != 2 || !pred.sources.contains(cur_rel) ||
                  !IsColumnEqualityPredicate(pred.expression) ||
                  pred.expression->AsBinaryExpression().Op() !=
                      BinaryOperation::kEquals) {
                continue;
              }
              size_t partner = *pred.sources.begin();
              if (partner == cur_rel) {
                partner = *std::next(pred.sources.begin());
              }
              if (partner == i || filter_safe[partner] == 0) {
                continue;
              }
              const auto pkeys =
                  EqualityKeys(relations[cur_rel].schema,
                               relations[partner].schema, {pred.expression});
              if (pkeys.size() != 1 || pkeys[0].null_safe ||
                  pkeys[0].left_offset != 0 || pkeys[0].right_offset != 0 ||
                  pkeys[0].left != cur_col) {
                continue;
              }
              const auto partner_col = static_cast<slot_t>(pkeys[0].right);
              if (!visited.insert({partner, partner_col}).second) {
                continue;
              }
              queue.emplace_back(partner, partner_col);
              const size_t partner_rows = relations[partner].TotalRows();
              if (loaded[partner] && !relations[partner].HasSpill() &&
                  partner_rows > 0 && partner_rows <= max_other_rows) {
                candidates.push_back(LeftFilterCandidate{
                    .src = partner,
                    .left_col = static_cast<slot_t>(keys[0].left),
                    .src_col = partner_col,
                    .rows = partner_rows});
              }
            }
          }
        }
      }
      std::ranges::stable_sort(candidates, [](const LeftFilterCandidate& a,
                                              const LeftFilterCandidate& b) {
        return a.rows < b.rows;
      });
      std::unordered_set<slot_t> bound_left_cols;
      bound_left_cols.reserve(candidates.size());
      for (const LeftFilterCandidate& cand : candidates) {
        if (bound_left_cols.contains(cand.left_col)) {
          continue;
        }
        if (try_attach_edge(cand.src, cand.left_col, cand.src_col,
                            max_other_rows)) {
          bound_left_cols.insert(cand.left_col);
        }
      }
    }
    return binding;
  };
  // Materialize selective preserved dimension chains before loading large
  // fact tables so key-domain runtime filters prune scans across joins.
  while (outer == nullptr) {
    size_t next = relations.size();
    size_t next_rows = SIZE_MAX;
    std::optional<ScanRuntimeFilter> next_binding;
    for (size_t i = 0; i < relations.size(); ++i) {
      if (loaded[i] || !base_sources[i] || filter_safe[i] == 0 ||
          statement.Sources()[i].sample ||
          !std::ranges::all_of(ordered_local[i], [&](const auto& predicate) {
            return IsNonThrowingScanFilter(predicate, relations[i].schema);
          })) {
        continue;
      }
      const auto stats = context.GetStats(statement.Sources()[i].table);
      if (!stats.HasValue() || stats.Value()->Rows() == 0 ||
          (stats.Value()->Rows() > 100000 &&
           (relative_filters_disabled || ordered_local[i].empty() ||
            stats.Value()->Rows() > 500000 ||
            stats.Value()->Rows() > largest_scan / 4)) ||
          stats.Value()->Rows() >= next_rows) {
        continue;
      }
      auto binding = ordered_binding(i);
      if (!binding && ordered_local[i].empty()) {
        continue;
      }
      next = i;
      next_rows = stats.Value()->Rows();
      next_binding = std::move(binding);
    }
    if (next == relations.size()) {
      break;
    }
    ASSIGN_OR_RETURN(
        Relation, dimension,
        (LoadSource(
            context, statement.Sources()[next], nullptr, ctes,
            &projections[next],
            ordered_local[next].empty() ? nullptr : &ordered_local[next],
            next_binding ? &*next_binding : nullptr, nullptr, allow_ord_col)));
    relations[next] = std::move(dimension);
    loaded[next] = true;
  }

  for (size_t i = 0; i < relations.size(); ++i) {
    if (loaded[i]) {
      continue;
    }
    if (base_sources[i]) {
      auto binding = ordered_binding(i);
      ASSIGN_OR_RETURN(
          Relation, loaded_rel,
          (LoadSource(context, statement.Sources()[i], outer, ctes,
                      &projections[i],
                      ordered_local[i].empty() ? nullptr : &ordered_local[i],
                      binding ? &*binding : nullptr, nullptr, allow_ord_col)));
      relations[i] = std::move(loaded_rel);
      loaded[i] = true;
    } else if (!ordered_local[i].empty()) {
      RETURN_IF_FAIL(FilterRelation(context, &relations[i], ordered_local[i],
                                    outer, ctes));
    }
  }

  // Reorder maximal runs of associative/commutative inner/cross sources
  // greedily by connectivity, while outer/USING/nested/lateral boundaries stay
  // in syntactic order.
  std::vector<size_t> visit_order;
  visit_order.reserve(relations.size());
  {
    const auto reorderable = [&](size_t i) {
      const SelectSource& s = statement.Sources()[i];
      return (s.join_type == JoinType::kInner ||
              s.join_type == JoinType::kCross) &&
             !s.from_nested_join && !s.unnest && !s.is_lateral &&
             s.using_columns.empty();
    };
    struct ConnectiveConjunct {
      std::unordered_set<size_t> sources;
    };
    std::vector<ConnectiveConjunct> connectives;
    const auto collect = [&](const Expression& conjunct) {
      if (!conjunct) {
        return;
      }
      const std::vector<PredicateInfo> analyzed =
          AnalyzePredicates(conjunct, relations);
      if (analyzed.size() == 1 && analyzed[0].resolved) {
        connectives.push_back({analyzed[0].sources});
      }
    };
    for (size_t i = 1; i < relations.size(); ++i) {
      if (reorderable(i)) {
        for (const Expression& conjunct :
             SplitConjuncts(statement.Sources()[i].join_condition)) {
          collect(conjunct);
        }
      }
    }
    for (size_t p = 0; p < ordered_predicates.size(); ++p) {
      const PredicateInfo& predicate = ordered_predicates[p];
      if (!predicate_placed[p] && placeable(predicate) &&
          predicate.sources.size() >= 2) {
        connectives.push_back({predicate.sources});
      }
    }
    const auto connected_to = [&](size_t candidate,
                                  const std::unordered_set<size_t>& joined) {
      std::unordered_set<size_t> with_candidate = joined;
      with_candidate.insert(candidate);
      const auto connects_candidate = [&](const ConnectiveConjunct& conjunct) {
        return conjunct.sources.contains(candidate) &&
               conjunct.sources.size() >= 2 &&
               IsSubset(conjunct.sources, with_candidate) &&
               !IsSubset(conjunct.sources, joined);
      };
      return std::ranges::any_of(connectives, connects_candidate);
    };
    std::vector<std::unordered_set<size_t>> on_sources(relations.size());
    for (size_t i = 1; i < relations.size(); ++i) {
      if (lifted_inner_on[i]) {
        continue;
      }
      for (const Expression& conjunct :
           SplitConjuncts(statement.Sources()[i].join_condition)) {
        if (!conjunct) {
          continue;
        }
        const std::vector<PredicateInfo> analyzed =
            AnalyzePredicates(conjunct, relations);
        if (analyzed.size() == 1 && analyzed[0].resolved) {
          on_sources[i].insert(analyzed[0].sources.begin(),
                               analyzed[0].sources.end());
        }
      }
    }
    const auto on_bindable = [&](size_t candidate,
                                 const std::unordered_set<size_t>& joined) {
      std::unordered_set<size_t> with_candidate = joined;
      with_candidate.insert(candidate);
      return IsSubset(on_sources[candidate], with_candidate);
    };
    struct OrderedEqEdge {
      size_t a{0};
      size_t b{0};
      slot_t col_a{0};
      slot_t col_b{0};
    };
    std::vector<OrderedEqEdge> eq_edges;
    auto collect_eq_edge = [&](const Expression& conjunct) {
      if (!conjunct || !IsColumnEqualityPredicate(conjunct) ||
          conjunct->AsBinaryExpression().Op() != BinaryOperation::kEquals) {
        return;
      }
      const std::vector<PredicateInfo> analyzed =
          AnalyzePredicates(conjunct, relations);
      if (analyzed.size() != 1 || !analyzed[0].resolved ||
          analyzed[0].sources.size() != 2) {
        return;
      }
      auto it = analyzed[0].sources.begin();
      const size_t s0 = *it++;
      const size_t s1 = *it;
      const auto keys =
          EqualityKeys(relations[s0].schema, relations[s1].schema, {conjunct});
      if (keys.size() == 1 && !keys[0].null_safe && keys[0].left_offset == 0 &&
          keys[0].right_offset == 0) {
        eq_edges.push_back(
            OrderedEqEdge{.a = s0,
                          .b = s1,
                          .col_a = static_cast<slot_t>(keys[0].left),
                          .col_b = static_cast<slot_t>(keys[0].right)});
      }
    };
    for (size_t i = 1; i < relations.size(); ++i) {
      if (reorderable(i)) {
        for (const Expression& conjunct :
             SplitConjuncts(statement.Sources()[i].join_condition)) {
          collect_eq_edge(conjunct);
        }
      }
    }
    for (size_t p = 0; p < ordered_predicates.size(); ++p) {
      const PredicateInfo& predicate = ordered_predicates[p];
      if (!predicate_placed[p] && placeable(predicate) &&
          predicate.sources.size() == 2) {
        collect_eq_edge(predicate.expression);
      }
    }
    auto is_expansive_candidate =
        [&](size_t cand, const std::unordered_set<size_t>& joined) -> bool {
      if (!loaded[cand] || relations[cand].HasSpill()) {
        return false;
      }
      const size_t total = relations[cand].TotalRows();
      if (total <= 1 || total > 65536) {
        return false;
      }
      std::vector<slot_t> cand_cols;
      cand_cols.reserve(eq_edges.size());
      for (const OrderedEqEdge& edge : eq_edges) {
        if (edge.a == cand && joined.contains(edge.b)) {
          if (std::ranges::find(cand_cols, edge.col_a) == cand_cols.end()) {
            cand_cols.push_back(edge.col_a);
          }
        } else if (edge.b == cand && joined.contains(edge.a)) {
          if (std::ranges::find(cand_cols, edge.col_b) == cand_cols.end()) {
            cand_cols.push_back(edge.col_b);
          }
        }
      }
      if (cand_cols.size() != 1) {
        return false;
      }
      const slot_t kc = cand_cols[0];
      const Column& col_meta = relations[cand].schema.GetColumn(kc);
      if (col_meta.GetConstraint().IsUnique() || col_meta.IsUnsigned() ||
          (col_meta.Type() != ValueType::kInt64 &&
           col_meta.Type() != ValueType::kDate)) {
        return false;
      }
      constexpr size_t kMaxSample = 4096;
      std::vector<int64_t> vals;
      vals.reserve(std::min(total, kMaxSample));
      if (relations[cand].HasColumnarOnly()) {
        for (const ColumnarChunk& ch : relations[cand].columnar->chunks) {
          const ColumnarColumn& cc = ch.columns[kc];
          for (size_t r = 0; r < ch.rows && vals.size() < kMaxSample; ++r) {
            int64_t v = 0;
            if (cc.TryReadNonNullInt(r, &v)) {
              vals.push_back(v);
            }
          }
          if (vals.size() >= kMaxSample) {
            break;
          }
        }
      } else {
        const std::span<const Row> cand_rows = relations[cand].InMemoryRows();
        const size_t limit = std::min(cand_rows.size(), kMaxSample);
        for (size_t r = 0; r < limit; ++r) {
          const Value& v = cand_rows[r][kc];
          if (!v.IsNull()) {
            vals.push_back(v.value.int_value);
          }
        }
      }
      if (vals.size() <= 1) {
        return false;
      }
      const size_t non_null_rows = vals.size();
      std::ranges::sort(vals);
      const auto unique_end = std::ranges::unique(vals).begin();
      const size_t distinct = static_cast<size_t>(unique_end - vals.begin());
      return distinct > 0 && non_null_rows > distinct + (distinct / 2);
    };

    size_t run_begin = 1;
    while (run_begin < relations.size()) {
      if (disable_join_reorder || !reorderable(run_begin)) {
        visit_order.push_back(run_begin);
        ++run_begin;
        continue;
      }
      size_t run_end = run_begin;
      while (run_end < relations.size() && reorderable(run_end)) {
        ++run_end;
      }
      std::unordered_set<size_t> prefix;
      prefix.reserve(run_begin);
      for (size_t i = 0; i < run_begin; ++i) {
        prefix.insert(i);
      }
      size_t start = run_begin;
      bool have_start = false;
      bool start_connected = false;
      for (size_t candidate = run_begin; candidate < run_end; ++candidate) {
        if (!on_bindable(candidate, prefix)) {
          continue;
        }
        const bool connected = connected_to(candidate, prefix);
        const size_t rows = relations[candidate].TotalRows();
        const size_t start_rows = relations[start].TotalRows();
        if (!have_start || (connected && !start_connected) ||
            (connected == start_connected && rows < start_rows)) {
          have_start = true;
          start = candidate;
          start_connected = connected;
        }
      }
      if (!have_start) {
        for (size_t idx = run_begin; idx < run_end; ++idx) {
          visit_order.push_back(idx);
        }
        run_begin = run_end;
        continue;
      }
      std::vector<size_t> order{start};
      order.reserve(run_end - run_begin);
      std::unordered_set<size_t> sim_joined = prefix;
      sim_joined.reserve(relations.size());
      sim_joined.insert(start);
      std::vector<size_t> remaining;
      remaining.reserve(run_end - run_begin);
      for (size_t i = run_begin; i < run_end; ++i) {
        if (i != start) {
          remaining.push_back(i);
        }
      }
      while (!remaining.empty()) {
        bool any_bindable = false;
        for (size_t candidate : remaining) {
          any_bindable = any_bindable || on_bindable(candidate, sim_joined);
        }
        if (!any_bindable) {
          for (const size_t idx : remaining) {
            order.push_back(idx);
          }
          break;
        }
        size_t next = remaining.front();
        bool next_bindable = on_bindable(next, sim_joined);
        bool next_connected = next_bindable && connected_to(next, sim_joined);
        for (size_t candidate : remaining) {
          const bool cand_bindable = on_bindable(candidate, sim_joined);
          const bool cand_connected =
              cand_bindable && connected_to(candidate, sim_joined);
          const bool cand_expands =
              cand_connected && is_expansive_candidate(candidate, sim_joined);
          const bool next_expands =
              next_connected && is_expansive_candidate(next, sim_joined);
          const size_t raw_cand_rows = relations[candidate].TotalRows();
          const size_t raw_next_rows = relations[next].TotalRows();
          const size_t cand_rows =
              cand_expands ? (1000000ULL + raw_cand_rows) : raw_cand_rows;
          const size_t next_rows =
              next_expands ? (1000000ULL + raw_next_rows) : raw_next_rows;
          const bool cheaper = cand_rows < next_rows;
          if ((cand_connected && !next_connected) ||
              (cand_connected == next_connected && cand_bindable &&
               !next_bindable) ||
              (cand_connected == next_connected &&
               cand_bindable == next_bindable && cheaper)) {
            next = candidate;
            next_connected = cand_connected;
            next_bindable = cand_bindable;
          }
        }
        order.push_back(next);
        sim_joined.insert(next);
        std::erase(remaining, next);
      }
      for (const size_t idx : order) {
        visit_order.push_back(idx);
      }
      run_begin = run_end;
    }
  }

  Relation result = std::move(relations.front());
  std::unordered_set<size_t> available{0};
  const bool prune_columns_disabled =
      ::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_ORDERED_COLUMN_PRUNE");
  const bool can_prune_columns =
      !prune_columns_disabled && !statement.HasDistinctOn() &&
      !statement.ForUpdate() &&
      std::ranges::all_of(statement.Sources(), [](const auto& source) {
        return source.using_columns.empty() && !source.is_lateral &&
               !source.unnest && !source.from_nested_join;
      });
  const auto prune_consumed_columns = [&]() -> Status {
    if (!can_prune_columns || available.size() == relations.size() ||
        result.HasSpill() || result.using_columns ||
        !HasUniqueSchemaColumnNames(result.schema)) {
      return Status::kSuccess;
    }
    SelectStatement future(statement);
    std::vector<SelectSource> remaining_sources;
    remaining_sources.reserve(statement.Sources().size());
    for (size_t r = 0; r < statement.Sources().size(); ++r) {
      if (!available.contains(r)) {
        auto rem = statement.Sources()[r];
        if (lifted_inner_on[r]) {
          rem.join_condition.reset();
        }
        remaining_sources.push_back(std::move(rem));
      }
    }
    future.SetSources(std::move(remaining_sources));
    std::vector<Expression> remaining_predicates;
    remaining_predicates.reserve(ordered_predicates.size() + 1);
    if (!all_where_placed() && statement.WhereClause()) {
      remaining_predicates.push_back(statement.WhereClause());
    }
    for (size_t p = 0; p < ordered_predicates.size(); ++p) {
      if (!predicate_placed[p]) {
        remaining_predicates.push_back(ordered_predicates[p].expression);
      }
    }
    future.SetWhereClause(CombineConjuncts(remaining_predicates));
    std::vector<slot_t> columns = RequiredColumns(future, result.schema);
    if (columns.empty() && result.schema.ColumnCount() > 0) {
      columns.push_back(0);
    }
    return PruneRelationColumns(&result, columns);
  };

  for (const size_t i : visit_order) {
    available.insert(i);
    SelectSource step = statement.Sources()[i];
    if (lifted_inner_on[i]) {
      step.join_condition.reset();
    }
    if ((step.join_type == JoinType::kInner ||
         step.join_type == JoinType::kCross) &&
        step.using_columns.empty() && !step.sample.has_value()) {
      std::vector<Expression> attached;
      attached.reserve(ordered_predicates.size());
      const Schema combined_step_schema = result.schema + relations[i].schema;
      for (size_t p = 0; p < ordered_predicates.size(); ++p) {
        const PredicateInfo& pred = ordered_predicates[p];
        if (predicate_placed[p] || !placeable(pred) ||
            pred.sources.size() < 2 || !pred.sources.contains(i) ||
            !IsSubset(pred.sources, available) ||
            !std::ranges::all_of(
                pred.sources,
                [&](size_t u) { return static_cast<bool>(filter_safe[u]); }) ||
            !IsNonThrowingScanFilter(pred.expression, combined_step_schema)) {
          continue;
        }
        attached.push_back(pred.expression);
        predicate_placed[p] = true;
      }
      if (!attached.empty()) {
        if (step.join_condition) {
          attached.push_back(step.join_condition);
        }
        step.join_condition = CombineConjuncts(attached);
        if (step.join_type == JoinType::kCross) {
          step.join_type = JoinType::kInner;
        }
      }
    }
    ASSIGN_OR_RETURN(Relation, joined,
                     (Join(context, std::move(result), std::move(relations[i]),
                           step, outer, ctes)));
    result = std::move(joined);

    std::vector<Expression> post_join;
    post_join.reserve(where_predicate_count);
    for (size_t p = 0; p < where_predicate_count; ++p) {
      const auto& predicate = ordered_predicates[p];
      if (predicate_placed[p] || !placeable(predicate) ||
          predicate.sources.empty() ||
          !IsSubset(predicate.sources, available) ||
          !std::ranges::all_of(predicate.sources, [&](size_t idx) {
            return available.contains(last_null_extension[idx]);
          })) {
        continue;
      }
      post_join.push_back(predicate.expression);
      predicate_placed[p] = true;
    }
    if (!post_join.empty()) {
      RETURN_IF_FAIL(FilterRelation(context, &result, post_join, outer, ctes));
    }
    RETURN_IF_FAIL(prune_consumed_columns());
  }
  *where_fully_applied = all_where_placed();
  if (!columnar_output && result.HasColumnarOnly()) {
    RETURN_IF_FAIL(result.EnsureRowsMaterialized());
  }
  return result;
}

}  // namespace

StatusOr<Relation> BuildInput(TransactionContext& context,
                              const SelectStatement& statement,
                              const Scope* outer, const CteMap& ctes,
                              bool* where_fully_applied,
                              bool ignore_projection_star, bool columnar_output,
                              const PushedScanProjection* pushed_projection,
                              bool* pushed_projection_applied) {
  *where_fully_applied = false;
  if (pushed_projection_applied != nullptr) {
    *pushed_projection_applied = false;
  }
  bool pushed_proj_applied_local = false;
  const auto planning_begin = std::chrono::steady_clock::now();
  if (statement.Sources().empty()) {
    Relation singleton;
    singleton.rows.emplace_back();
    singleton.peak_intermediate_rows = 1;
    return singleton;
  }

  // Lateral UNNEST / LATERAL subquery: a FROM item whose UNNEST or LATERAL
  // subquery argument references columns of sibling FROM items or enclosing
  // scopes cannot be materialized in isolation; it expands per-row against
  // the relations accumulated so far.
  {
    bool lateral = false;
    for (const SelectSource& source : statement.Sources()) {
      if (source.is_lateral) {
        lateral = true;
        break;
      }
      if (source.unnest) {
        std::unordered_set<ColumnName> touched;
        CollectColumnsRecursive(source.unnest, &touched);
        if (!touched.empty()) {
          lateral = true;
          break;
        }
      }
    }
    if (lateral) {
      Relation result(context.execution_runtime());
      bool first = true;
      for (const SelectSource& source : statement.Sources()) {
        Relation relation(context.execution_runtime());
        if (source.unnest || source.is_lateral) {
          if (first) {
            Relation singleton(context.execution_runtime());
            singleton.schema = Schema("", std::vector<Column>{});
            singleton.rows.emplace_back();
            singleton.peak_intermediate_rows = 1;
            StatusOr<Relation> expanded =
                LateralExpandRelation(context, source, singleton, outer, ctes);
            if (!expanded.HasValue()) {
              return expanded.GetStatus();
            }
            relation = expanded.MoveValue();
          } else {
            StatusOr<Relation> expanded =
                LateralExpandRelation(context, source, result, outer, ctes);
            if (!expanded.HasValue()) {
              return expanded.GetStatus();
            }
            relation = expanded.MoveValue();
          }
          result = std::move(relation);
          first = false;
        } else {
          ASSIGN_OR_RETURN(Relation, relation_r,
                           (LoadSource(context, source, outer, ctes)));
          relation = std::move(relation_r);
          if (first) {
            result = std::move(relation);
            first = false;
          } else {
            ASSIGN_OR_RETURN(Relation, result_r,
                             (Join(context, std::move(result),
                                   std::move(relation), source, outer, ctes)));
            result = std::move(result_r);
          }
        }
      }
      return result;
    }
  }

  std::vector<Relation> relations(statement.Sources().size());
  std::vector<bool> base_sources(statement.Sources().size(), false);
  std::vector<std::vector<slot_t>> projections(statement.Sources().size());
  const bool pure_inner_join =
      statement.Sources().size() >= 2 &&
      std::ranges::all_of(statement.Sources(), [](const SelectSource& s) {
        return !s.from_nested_join && !s.unnest && !s.is_lateral &&
               s.using_columns.empty() &&
               (s.join_type == JoinType::kInner ||
                s.join_type == JoinType::kCross);
      });
  for (size_t i = 0; i < statement.Sources().size(); ++i) {
    const SelectSource& source = statement.Sources()[i];
    base_sources[i] =
        !source.query && !source.unnest && !ctes.contains(source.table);
    if (!base_sources[i]) {
      const auto cte = ctes.find(source.table);
      if (pure_inner_join && outer == nullptr && !source.query &&
          !source.unnest && !source.sample && cte != ctes.end() &&
          !cte->second->using_columns) {
        const std::string qualifier =
            source.alias.empty() ? source.table : source.alias;
        const Schema view = QualifySchema(cte->second->schema, qualifier);
        std::vector<Expression> early_predicates;
        for (const auto& predicate : SplitConjuncts(statement.WhereClause())) {
          const auto columns = predicate->TouchedColumns();
          if (!columns.empty() &&
              std::ranges::all_of(columns,
                                  [&](const ColumnName& column) {
                                    return IdentifierEquals(column.schema,
                                                            qualifier);
                                  }) &&
              IsNonThrowingScanComparison(predicate, view)) {
            early_predicates.push_back(predicate);
          }
        }
        const auto kept =
            RequiredColumns(statement, view, ignore_projection_star);
        if (!cte->second->HasSpill() && cte->second->HasColumnarOnly() &&
            early_predicates.empty()) {
          RETURN_IF_FAIL(cte->second->GetStatus());
          bool copy_full_row = kept.size() == view.ColumnCount();
          if (copy_full_row) {
            for (size_t k = 0; k < kept.size(); ++k) {
              if (kept[k] != static_cast<slot_t>(k)) {
                copy_full_row = false;
                break;
              }
            }
          }
          Relation filtered(context.execution_runtime());
          filtered.schema = ProjectSchema(view, kept);
          if (copy_full_row) {
            filtered.SetColumnarTable(cte->second->columnar,
                                      cte->second->uniform_cell_types);
          } else {
            bool all_uniform = false;
            ASSIGN_OR_RETURN(std::shared_ptr<ColumnarTable>, proj_col,
                             TryProjectColumnarTableBySlots(
                                 *cte->second->columnar, kept, &all_uniform));
            filtered.SetColumnarTable(std::move(proj_col), all_uniform);
          }
          RETURN_IF_FAIL(filtered.FinishSpill());
          RETURN_IF_FAIL(filtered.GetStatus());
          relations[i] = std::move(filtered);
          continue;
        }
        if (!early_predicates.empty() ||
            (!cte->second->HasSpill() && !cte->second->HasColumnarOnly() &&
             (kept.size() < view.ColumnCount() ||
              (!cte->second->HasSharedRowsOnly() &&
               cte->second->rows.size() >= 16384)))) {
          const FilterCompileEnv env{.context = &context,
                                     .outer = outer,
                                     .ctes = &ctes,
                                     .input_rows = cte->second->TotalRows()};
          const auto filter = CompileScanFilter(early_predicates, view, &env);
          Relation filtered(context.execution_runtime());
          filtered.schema = ProjectSchema(view, kept);
          bool copy_full_row = kept.size() == view.ColumnCount();
          if (copy_full_row) {
            for (size_t k = 0; k < kept.size(); ++k) {
              if (kept[k] != static_cast<slot_t>(k)) {
                copy_full_row = false;
                break;
              }
            }
          }
          const auto append_projection = [&](Relation& output, const Row& row) {
            if (copy_full_row) {
              output.AddRow(row);
              return;
            }
            std::vector<Value> values;
            values.reserve(kept.size());
            for (const slot_t column : kept) {
              values.push_back(row[column]);
            }
            output.AddRow(Row(std::move(values)));
          };
          RETURN_IF_FAIL(cte->second->GetStatus());
          const bool no_filter =
              early_predicates.empty() && !filter.compile_decided_reject;
          const std::span<const Row> cte_rows = cte->second->InMemoryRows();
          const size_t workers =
              !cte->second->HasSpill() && !cte->second->HasColumnarOnly() &&
                      !filter.needs_unsigned_tagging &&
                      filter.simple.size() == early_predicates.size()
                  ? ParallelWorkerCount(cte_rows.size() / 4096)
                  : 1;
          if (workers > 1) {
            std::vector<ExecutionRuntime> runtimes(workers);
            std::vector<Relation> shards(workers);
            for (size_t w = 0; w < workers; ++w) {
              shards[w].set_runtime(&runtimes[w]);
            }
            RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t w) {
              if (filter.compile_decided_reject) {
                return;
              }
              const std::span<const Row> rows = cte_rows;
              const size_t begin = rows.size() * w / workers;
              const size_t end = rows.size() * (w + 1) / workers;
              if (no_filter) {
                shards[w].rows.reserve(end - begin);
                for (size_t r = begin; r < end; ++r) {
                  append_projection(shards[w], rows[r]);
                }
              } else {
                for (size_t r = begin; r < end; ++r) {
                  if (std::ranges::all_of(filter.simple, [&](const auto& pred) {
                        return MatchSimpleCompare(rows[r], pred);
                      })) {
                    append_projection(shards[w], rows[r]);
                  }
                }
              }
              if (cte->second->uniform_cell_types && !shards[w].HasSpill()) {
                shards[w].uniform_cell_types = true;
              }
            }));
            if (filtered.runtime() != nullptr) {
              for (size_t w = 0; w < workers; ++w) {
                filtered.runtime()->relation_spills +=
                    runtimes[w].relation_spills;
              }
            }
            RETURN_IF_FAIL(Relation::MergeShardsInto(shards, &filtered));
            if (cte->second->uniform_cell_types && !filtered.HasSpill()) {
              filtered.uniform_cell_types = true;
            }
          } else {
            if (no_filter && !cte->second->HasSpill()) {
              filtered.rows.reserve(cte_rows.size());
            }
            Status error{Status::kSuccess};
            ColumnLookupCache lookup;
            RETURN_IF_FAIL(cte->second->ForEachRow([&](const Row& row) {
              if (error.ok() &&
                  MatchScanFilter(row, view, filter, outer, context, ctes,
                                  &error, &lookup)) {
                append_projection(filtered, row);
              }
            }));
            RETURN_IF_FAIL(error);
            if (!cte->second->HasSpill() && cte->second->uniform_cell_types &&
                !filtered.HasSpill()) {
              filtered.uniform_cell_types = true;
            }
          }
          RETURN_IF_FAIL(filtered.FinishSpill());
          RETURN_IF_FAIL(filtered.GetStatus());
          relations[i] = std::move(filtered);
          continue;
        }
      }
      const SelectStatement* derived = source.query.get();
      auto restricted =
          pure_inner_join && outer == nullptr && derived != nullptr
              ? RestrictUnionInput(context, statement, i, ctes)
              : nullptr;
      SelectSource loading = source;
      if (restricted) {
        loading.query = restricted;
        if (context.execution_runtime() != nullptr) {
          context.execution_runtime()->retained_statements.push_back(
              restricted);
        }
      }
      const bool single_derived_columnar =
          columnar_output && !statement.Sources()[i].from_nested_join;
      ASSIGN_OR_RETURN(
          Relation, loaded_rel,
          (LoadSource(context, loading, outer, ctes, nullptr, nullptr, nullptr,
                      nullptr, single_derived_columnar)));
      relations[i] = std::move(loaded_rel);
      if (derived != nullptr && derived->WhereClause() &&
          derived->WhereClause()->Type() == TypeTag::kConstantValue &&
          !derived->WhereClause()->AsConstantValue().GetValue().Truthy() &&
          derived->GroupBy().empty() && !derived->Distinct() &&
          !std::ranges::any_of(
              derived->SelectList(), [](const NamedExpression& item) {
                return item.expression && ContainsAggregate(item.expression);
              })) {
        relations[i].ResetContents();
      }
      continue;
    }

    StatusOr<std::shared_ptr<Table>> table = context.GetTable(source.table);
    if (!table.HasValue()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "table " + source.table + " not found");
    }
    const std::string qualifier =
        source.alias.empty() ? source.table : source.alias;
    Schema base_schema = table.Value()->GetSchema();
    if (!context.txn_.HasAnyPageVersionChains()) {
      const uint64_t gen = table.Value()->LayoutGeneration();
      const page_id_t first_pid = table.Value()->FirstPageId();
      const bool clean_txn =
          context.txn_.IsReadOnly() || context.txn_.WriteSetEmpty();
      std::shared_ptr<const LSTableStore> lst_store =
          table.Value()->GetLSTableStore();
      const bool valid_store = lst_store != nullptr &&
                               lst_store->uncommitted_owner_txn == 0 &&
                               lst_store->layout_generation == gen &&
                               lst_store->first_pid == first_pid;
      std::shared_ptr<const TlcsFile> backing_tlcs =
          table.Value()->GetBackingTlcsStore();
      const bool valid_tlcs =
          gen != 0 && !table.Value()->RowsRewrittenInPlace() && clean_txn &&
          backing_tlcs != nullptr && backing_tlcs->LayoutGeneration() == gen &&
          backing_tlcs->FirstPageId() == first_pid &&
          backing_tlcs->HasColumnSynopses();
      bool any_promoted = false;
      std::vector<Column> cols;
      cols.reserve(base_schema.ColumnCount());
      for (size_t ci = 0; ci < base_schema.ColumnCount(); ++ci) {
        Column col = base_schema.GetColumn(ci);
        if (col.GetConstraint().ctype == Constraint::kNothing) {
          bool is_unique_nonnull =
              valid_store && ci < lst_store->column_is_unique_nonnull.size() &&
              lst_store->column_is_unique_nonnull[ci] != 0;
          if (!is_unique_nonnull && valid_tlcs &&
              ci < backing_tlcs->ColumnSynopses().size() &&
              backing_tlcs->ColumnSynopses()[ci].is_unique_nonnull) {
            is_unique_nonnull = true;
          }
          if (!is_unique_nonnull && gen != 0 &&
              !table.Value()->RowsRewrittenInPlace() && clean_txn) {
            if (auto cached = table.Value()->GetCachedLSTableColumn(
                    static_cast<slot_t>(ci), gen);
                cached != nullptr && cached->is_unique_nonnull) {
              is_unique_nonnull = true;
            }
          }
          if (is_unique_nonnull) {
            col = Column(col.Name(), col.Type(),
                         Constraint(Constraint::kPrimaryKey));
            any_promoted = true;
          }
        }
        cols.push_back(std::move(col));
      }
      if (any_promoted) {
        base_schema = Schema(base_schema.Name(), std::move(cols));
      }
    }
    relations[i].schema = qualifier.empty()
                              ? std::move(base_schema)
                              : QualifySchema(base_schema, qualifier);
    projections[i] =
        RequiredColumns(statement, relations[i].schema, ignore_projection_star);
    const uint64_t columnar_rows = table.Value()->BackingColumnarRowCount();
    const auto* runtime = context.execution_runtime();
    const bool independent_columnar_scan =
        columnar_rows > 131072 &&
        (runtime == nullptr || runtime->base_relation_arenas.empty());
    if (const std::vector<slot_t>* shared =
            independent_columnar_scan
                ? nullptr
                : ReusableProjection(context, source.table)) {
      std::vector<slot_t> merged(projections[i]);
      merged.reserve(projections[i].size() + shared->size());
      for (const slot_t slot : *shared) {
        if (std::ranges::find(merged, slot) == merged.end()) {
          merged.push_back(slot);
        }
      }
      if (columnar_rows <= 16384 ||
          merged.size() <= projections[i].size() + 3) {
        std::ranges::sort(merged);
        projections[i] = std::move(merged);
      }
    }
  }

  // Multi-alias tables share one projected cache entry: take the union of
  // columns required by every reference so each alias can reuse the scan.
  {
    std::unordered_map<std::string, std::set<slot_t>> column_union;
    for (size_t i = 0; i < statement.Sources().size(); ++i) {
      if (!base_sources[i] ||
          !ReusesBaseRelation(context, statement.Sources()[i])) {
        continue;
      }
      auto& columns = column_union[statement.Sources()[i].table];
      for (slot_t column : projections[i]) {
        columns.insert(column);
      }
    }
    for (size_t i = 0; i < statement.Sources().size(); ++i) {
      if (!base_sources[i] ||
          !ReusesBaseRelation(context, statement.Sources()[i])) {
        continue;
      }
      const auto& columns = column_union[statement.Sources()[i].table];
      projections[i].assign(columns.begin(), columns.end());
    }
  }

  bool all_outer_reducible = false;
  const std::vector<SelectSource> reduced_sources =
      ReduceOuterJoinsToInner(statement, relations, &all_outer_reducible);
  if (all_outer_reducible) {
    SelectStatement reduced_statement(statement);
    reduced_statement.SetSources(reduced_sources);
    return BuildInput(context, reduced_statement, outer, ctes,
                      where_fully_applied, ignore_projection_star,
                      columnar_output, pushed_projection,
                      pushed_projection_applied);
  }

  const bool has_nested_join = std::any_of(
      statement.Sources().begin(), statement.Sources().end(),
      [](const SelectSource& source) { return source.from_nested_join; });
  const bool has_ordered_join = std::any_of(
      statement.Sources().begin() + 1, statement.Sources().end(),
      [](const SelectSource& source) {
        return source.join_type == JoinType::kLeft ||
               source.join_type == JoinType::kRight ||
               source.join_type == JoinType::kFull || source.from_nested_join ||
               source.unnest || !source.using_columns.empty();
      });
  if (has_nested_join) {
    size_t nested_begin = 0;
    while (nested_begin < statement.Sources().size() &&
           !statement.Sources()[nested_begin].from_nested_join) {
      ++nested_begin;
    }
    for (size_t i = 0; i < relations.size(); ++i) {
      if (base_sources[i]) {
        ASSIGN_OR_RETURN(Relation, loaded_rel,
                         (LoadSource(context, statement.Sources()[i], outer,
                                     ctes, &projections[i])));
        relations[i] = std::move(loaded_rel);
      }
    }
    Relation prefix;
    if (nested_begin != 0) {
      prefix = std::move(relations.front());
      for (size_t i = 1; i < nested_begin; ++i) {
        ASSIGN_OR_RETURN(
            Relation, prefix_r,
            (Join(context, std::move(prefix), std::move(relations[i]),
                  statement.Sources()[i], outer, ctes)));
        prefix = std::move(prefix_r);
      }
    }
    Relation nested = std::move(relations[nested_begin]);
    for (size_t i = nested_begin + 1; i < relations.size(); ++i) {
      ASSIGN_OR_RETURN(
          Relation, nested_r,
          (Join(context, std::move(nested), std::move(relations[i]),
                statement.Sources()[i], outer, ctes)));
      nested = std::move(nested_r);
    }
    if (nested_begin == 0) {
      return nested;
    }
    return Join(context, std::move(prefix), std::move(nested),
                statement.Sources()[nested_begin], outer, ctes);
  }
  if (has_ordered_join) {
    return BuildOrderedJoinInputImpl(context, statement, outer, ctes,
                                     where_fully_applied, columnar_output,
                                     relations, base_sources, projections);
  }

  // An already materialized inner-join input which is empty makes the whole
  // join empty.
  for (size_t i = 0; i < relations.size(); ++i) {
    if (!base_sources[i] && relations[i].TotalRows() == 0) {
      Relation empty(context.execution_runtime());
      empty.schema = ConcatRelationSchemas(relations);
      for (size_t j = 1; j < statement.Sources().size(); ++j) {
        RETURN_IF_FAIL(ValidateExpressionColumnsInScope(
            statement.Sources()[j].join_condition, empty.schema, outer));
      }
      *where_fully_applied = true;
      if (context.execution_runtime() != nullptr) {
        context.execution_runtime()->empty_build_short_circuit = true;
      }
      return empty;
    }
  }

  std::vector<Expression> all_predicates =
      SplitConjuncts(statement.WhereClause());
  for (size_t i = 1; i < statement.Sources().size(); ++i) {
    const Expression& condition = statement.Sources()[i].join_condition;
    if (condition) {
      all_predicates.push_back(condition);
    }
  }
  double join_estimate_ms = 0;
  std::vector<Expression> join_residual;
  auto mark_applied = [&join_residual](const Expression& expression) {
    if (!expression) {
      return;
    }
    std::erase_if(join_residual, [&](const Expression& kept) {
      return kept.get() == expression.get();
    });
  };
  std::vector<PredicateInfo> predicates = AnalyzePredicates(
      all_predicates.empty() ? Expression() : CombineConjuncts(all_predicates),
      relations);
  {
    std::vector<PredicateInfo> disjunct_edges =
        SynthesizeDisjunctEqualityPredicates(predicates, relations);
    predicates.insert(predicates.end(),
                      std::make_move_iterator(disjunct_edges.begin()),
                      std::make_move_iterator(disjunct_edges.end()));
  }
  {
    const Schema joined_schema = ConcatRelationSchemas(relations);
    std::unordered_set<const ExpressionBase*> from_joins;
    from_joins.reserve(predicates.size());
    for (size_t i = 1; i < statement.Sources().size(); ++i) {
      for (const Expression& conjunct :
           SplitConjuncts(statement.Sources()[i].join_condition)) {
        if (conjunct) {
          from_joins.insert(conjunct.get());
        }
      }
    }
    for (const PredicateInfo& predicate : predicates) {
      const Expression& expr = predicate.expression;
      if (!expr || !from_joins.contains(expr.get())) {
        continue;
      }
      if (!predicate.resolved) {
        RETURN_IF_FAIL(
            ValidateExpressionColumnsInScope(expr, joined_schema, outer));
      }
      join_residual.push_back(expr);
    }
  }
  const std::vector<PredicateInfo> where_predicates =
      AnalyzePredicates(statement.WhereClause(), relations);
  auto is_prebuildable_exists_tree =
      [&](const auto& self, const Expression& expr, const Schema& outer_schema,
          std::vector<ColumnName>* out_outer_cols) -> bool {
    if (!expr) {
      return false;
    }
    if (expr->Type() == TypeTag::kBinaryExp) {
      const auto& bin = expr->AsBinaryExpression();
      if (bin.Op() == BinaryOperation::kAnd ||
          bin.Op() == BinaryOperation::kOr) {
        return self(self, bin.Left(), outer_schema, out_outer_cols) &&
               self(self, bin.Right(), outer_schema, out_outer_cols);
      }
      return false;
    }
    if (expr->Type() != TypeTag::kQueryExp) {
      return false;
    }
    const auto& query = expr->AsQueryExpression();
    if (!query.Exists() || query.Test() || query.ArrayResult() ||
        !query.Query()) {
      return false;
    }
    const SelectStatement& sub = *query.Query();
    if (sub.Sources().empty() || !sub.WithQueries().empty() ||
        !sub.UnionAll().empty() || sub.GetSetOperationTree() || sub.Qualify() ||
        sub.HasLimit() || sub.Offset() != 0 || !sub.GroupBy().empty() ||
        sub.Having() || sub.Distinct() || !sub.OrderBy().empty() ||
        sub.AsStruct() || sub.ForUpdate() || sub.HasDistinctOn() ||
        StatementContainsVolatileFunction(sub)) {
      return false;
    }
    Schema local_schema;
    for (const auto& source : sub.Sources()) {
      if (source.query || source.unnest || source.sample ||
          source.join_condition ||
          (source.join_type != JoinType::kCross &&
           source.join_type != JoinType::kInner)) {
        return false;
      }
      const std::string& qualifier =
          source.alias.empty() ? source.table : source.alias;
      Schema part;
      if (ctes.contains(source.table)) {
        const Relation* cte = ctes.at(source.table).get();
        if (cte == nullptr) {
          return false;
        }
        part = qualifier.empty() ? cte->schema
                                 : QualifySchema(cte->schema, qualifier);
      } else {
        auto table = context.GetTable(source.table);
        auto stats = context.GetStats(source.table);
        if (!table.HasValue() || !stats.HasValue() ||
            stats.Value()->Rows() == 0) {
          return false;
        }
        part = qualifier.empty()
                   ? table.Value()->GetSchema()
                   : QualifySchema(table.Value()->GetSchema(), qualifier);
      }
      local_schema = local_schema.ColumnCount() == 0 ? std::move(part)
                                                     : (local_schema + part);
    }
    for (const auto& item : sub.SelectList()) {
      if (!item.expression ||
          (item.expression->Type() != TypeTag::kConstantValue &&
           (item.expression->Type() != TypeTag::kColumnValue ||
            (item.expression->AsColumnValue().GetColumnName().name != "*" &&
             !LocalColumnOffset(
                 local_schema,
                 item.expression->AsColumnValue().GetColumnName()))))) {
        return false;
      }
    }
    Expression local_key;
    ColumnName outer_key;
    Expression local_key2;
    ColumnName outer_key2;
    const bool allow_cte_pair_key =
        sub.Sources().size() == 1 && !sub.Sources()[0].query &&
        !sub.Sources()[0].unnest && !sub.Sources()[0].sample &&
        ctes.contains(sub.Sources()[0].table);
    Expression local_witness;
    ColumnName outer_witness;
    for (const auto& conjunct : SplitConjuncts(sub.WhereClause())) {
      if (!conjunct || ContainsQuery(conjunct) ||
          ContainsParameterSlot(conjunct) || ContainsVolatileCall(conjunct)) {
        return false;
      }
      if (conjunct->Type() == TypeTag::kBinaryExp) {
        const auto& binary = conjunct->AsBinaryExpression();
        if (binary.Op() == BinaryOperation::kEquals && binary.Left() &&
            binary.Right() && binary.Left()->Type() == TypeTag::kColumnValue &&
            binary.Right()->Type() == TypeTag::kColumnValue) {
          const auto& left = binary.Left()->AsColumnValue().GetColumnName();
          const auto& right = binary.Right()->AsColumnValue().GetColumnName();
          const bool left_local =
              LocalColumnOffset(local_schema, left).has_value();
          const bool right_local =
              LocalColumnOffset(local_schema, right).has_value();
          if (left_local != right_local) {
            if (!local_key) {
              local_key = left_local ? binary.Left() : binary.Right();
              outer_key = left_local ? right : left;
              continue;
            }
            if (allow_cte_pair_key && !local_key2) {
              local_key2 = left_local ? binary.Left() : binary.Right();
              outer_key2 = left_local ? right : left;
              continue;
            }
            return false;
          }
        }
        if (binary.Op() == BinaryOperation::kNotEquals && binary.Left() &&
            binary.Right() && binary.Left()->Type() == TypeTag::kColumnValue &&
            binary.Right()->Type() == TypeTag::kColumnValue) {
          const auto& left = binary.Left()->AsColumnValue().GetColumnName();
          const auto& right = binary.Right()->AsColumnValue().GetColumnName();
          const bool left_local =
              LocalColumnOffset(local_schema, left).has_value();
          const bool right_local =
              LocalColumnOffset(local_schema, right).has_value();
          if (left_local != right_local) {
            if (local_witness) {
              return false;
            }
            local_witness = left_local ? binary.Left() : binary.Right();
            outer_witness = left_local ? right : left;
            continue;
          }
        }
      }
      if (!SafeToReduceEvaluationCountWithSchema(conjunct, local_schema)) {
        return false;
      }
      for (const ColumnName& col : conjunct->TouchedColumns()) {
        if (!LocalColumnOffset(local_schema, col).has_value()) {
          return false;
        }
      }
    }
    const auto probe = LocalColumnOffset(outer_schema, outer_key);
    if (!local_key || !probe) {
      return false;
    }
    const auto local = LocalColumnOffset(
        local_schema, local_key->AsColumnValue().GetColumnName());
    if (!local) {
      return false;
    }
    const Column& inner_col =
        local_schema.GetColumn(static_cast<size_t>(*local));
    const Column& outer_col =
        outer_schema.GetColumn(static_cast<size_t>(*probe));
    if ((inner_col.Type() != ValueType::kInt64 &&
         inner_col.Type() != ValueType::kDate) ||
        inner_col.Type() != outer_col.Type() || inner_col.IsUnsigned() ||
        outer_col.IsUnsigned()) {
      return false;
    }
    out_outer_cols->push_back(outer_key);
    if (local_key2) {
      if (local_witness) {
        return false;
      }
      const auto probe2 = LocalColumnOffset(outer_schema, outer_key2);
      const auto local2 = LocalColumnOffset(
          local_schema, local_key2->AsColumnValue().GetColumnName());
      if (!probe2 || !local2 || *local2 == *local) {
        return false;
      }
      const Column& inner_col2 =
          local_schema.GetColumn(static_cast<size_t>(*local2));
      const Column& outer_col2 =
          outer_schema.GetColumn(static_cast<size_t>(*probe2));
      if ((inner_col2.Type() != ValueType::kInt64 &&
           inner_col2.Type() != ValueType::kDate) ||
          inner_col2.Type() != outer_col2.Type() || inner_col2.IsUnsigned() ||
          outer_col2.IsUnsigned()) {
        return false;
      }
      out_outer_cols->push_back(outer_key2);
    }
    if (local_witness) {
      const auto w_probe = LocalColumnOffset(outer_schema, outer_witness);
      const auto w_local = LocalColumnOffset(
          local_schema, local_witness->AsColumnValue().GetColumnName());
      if (!w_probe || !w_local) {
        return false;
      }
      const Column& iw_col =
          local_schema.GetColumn(static_cast<size_t>(*w_local));
      const Column& ow_col =
          outer_schema.GetColumn(static_cast<size_t>(*w_probe));
      if ((iw_col.Type() != ValueType::kInt64 &&
           iw_col.Type() != ValueType::kDate) ||
          iw_col.Type() != ow_col.Type() || iw_col.IsUnsigned() ||
          ow_col.IsUnsigned()) {
        return false;
      }
      out_outer_cols->push_back(outer_witness);
    }
    return true;
  };
  auto post_load_exists_owner =
      [&](const PredicateInfo& predicate) -> std::optional<size_t> {
    if (outer != nullptr || relations.size() <= 1 || !predicate.resolved ||
        predicate.sources.size() > 1 || !predicate.contains_query ||
        ContainsOnlyUncorrelatedQueries(context, predicate.expression, ctes)) {
      return std::nullopt;
    }
    std::optional<size_t> matched_owner;
    for (size_t cand = 0; cand < relations.size(); ++cand) {
      if (!predicate.sources.empty() && !predicate.sources.contains(cand)) {
        continue;
      }
      if (base_sources[cand]) {
        uint64_t est = 0;
        if (StatusOr<std::shared_ptr<Table>> tbl =
                context.GetTable(statement.Sources()[cand].table);
            tbl.HasValue() && tbl.Value() != nullptr) {
          est = tbl.Value()->BackingColumnarRowCount();
        }
        if (StatusOr<std::shared_ptr<TableStatistics>> st =
                context.GetStats(statement.Sources()[cand].table);
            st.HasValue()) {
          est = std::max<uint64_t>(est, st.Value()->Rows());
        }
        if (est > 250000) {
          continue;
        }
      }
      std::vector<ColumnName> outer_cols;
      if (!is_prebuildable_exists_tree(is_prebuildable_exists_tree,
                                       predicate.expression,
                                       relations[cand].schema, &outer_cols) ||
          outer_cols.empty()) {
        continue;
      }
      std::vector<Relation> single_scope(1);
      single_scope[0].schema = relations[cand].schema;
      if (!ExpressionUsesOnlyScopes(context, predicate.expression, single_scope,
                                    ctes)) {
        continue;
      }
      const bool touches_other =
          std::ranges::any_of(outer_cols, [&](const ColumnName& col) {
            for (size_t r = 0; r < relations.size(); ++r) {
              if (r != cand &&
                  LocalColumnOffset(relations[r].schema, col).has_value()) {
                return true;
              }
            }
            return false;
          });
      if (touches_other) {
        continue;
      }
      if (matched_owner.has_value()) {
        return std::nullopt;
      }
      matched_owner = cand;
    }
    return matched_owner;
  };
  auto post_load_exists_evaluable = [&](const PredicateInfo& predicate) {
    return post_load_exists_owner(predicate).has_value();
  };
  auto locally_evaluable = [&](const PredicateInfo& predicate) {
    if (!predicate.resolved || predicate.sources.size() != 1) {
      return false;
    }
    if (!predicate.contains_query) {
      return true;
    }
    if (ContainsOnlyUncorrelatedQueries(context, predicate.expression, ctes)) {
      return true;
    }
    if (post_load_exists_evaluable(predicate)) {
      return false;
    }
    const size_t src_idx = *predicate.sources.begin();
    if (outer == nullptr && relations.size() > 1) {
      size_t src_est_rows = std::numeric_limits<size_t>::max();
      if (base_sources[src_idx]) {
        if (StatusOr<std::shared_ptr<TableStatistics>> st =
                context.GetStats(statement.Sources()[src_idx].table);
            st.HasValue()) {
          src_est_rows = st.Value()->Rows();
        }
      } else {
        src_est_rows = relations[src_idx].TotalRows();
      }
      if (src_est_rows <= 50000) {
        std::vector<Relation> single_scope(1);
        single_scope[0].schema = relations[src_idx].schema;
        if (ExpressionUsesOnlyScopes(context, predicate.expression,
                                     single_scope, ctes)) {
          std::unordered_set<ColumnName> all_cols;
          CollectExpressionColumns(predicate.expression, &all_cols);
          const bool touches_other_relation =
              std::ranges::any_of(all_cols, [&](const ColumnName& col) {
                if (col.name == "*") {
                  return false;
                }
                for (size_t r = 0; r < relations.size(); ++r) {
                  if (r != src_idx &&
                      LocalColumnOffset(relations[r].schema, col).has_value()) {
                    return true;
                  }
                }
                return false;
              });
          if (!touches_other_relation) {
            return true;
          }
        }
      }
    }
    if (outer == nullptr && relations.size() == 1 && base_sources[src_idx] &&
        predicate.expression) {
      std::vector<ColumnName> outer_cols;
      std::vector<Relation> single_scope(1);
      single_scope[0].schema = relations[src_idx].schema;
      if (is_prebuildable_exists_tree(is_prebuildable_exists_tree,
                                      predicate.expression,
                                      relations[src_idx].schema, &outer_cols) &&
          !outer_cols.empty() &&
          ExpressionUsesOnlyScopes(context, predicate.expression, single_scope,
                                   ctes)) {
        return true;
      }
      if (predicate.expression->Type() == TypeTag::kQueryExp) {
        const QueryExpression& q = predicate.expression->AsQueryExpression();
        if (q.Exists() && !q.Test() && !q.ArrayResult() &&
            q.Query() != nullptr && q.Query()->Sources().size() == 1 &&
            !q.Query()->Sources()[0].query && !q.Query()->Sources()[0].unnest &&
            !ctes.contains(q.Query()->Sources()[0].table)) {
          StatusOr<std::shared_ptr<Table>> out_t =
              context.GetTable(statement.Sources()[src_idx].table);
          StatusOr<std::shared_ptr<Table>> in_t =
              context.GetTable(q.Query()->Sources()[0].table);
          if (out_t.HasValue() && in_t.HasValue()) {
            return true;
          }
        }
      }
    }
    return false;
  };
  *where_fully_applied = std::ranges::all_of(
      where_predicates, [&](const PredicateInfo& predicate) {
        return locally_evaluable(predicate) ||
               post_load_exists_evaluable(predicate) ||
               (predicate.resolved && !predicate.contains_query &&
                predicate.sources.size() > 1);
      });
  std::vector<std::vector<Expression>> local_predicates(relations.size());
  std::vector<std::vector<Expression>> post_load_exists_predicates(
      relations.size());
  for (size_t i = 0; i < relations.size(); ++i) {
    std::vector<Expression>& local = local_predicates[i];
    std::vector<Expression>& post_exists = post_load_exists_predicates[i];
    for (const PredicateInfo& predicate : predicates) {
      if (predicate.sources.contains(i) && locally_evaluable(predicate)) {
        local.push_back(predicate.expression);
        mark_applied(predicate.expression);
      } else if (post_load_exists_owner(predicate) == i) {
        post_exists.push_back(predicate.expression);
        mark_applied(predicate.expression);
      } else if (predicate.resolved && !predicate.contains_query &&
                 predicate.sources.size() > 1) {
        Expression implied =
            NecessaryLocalDisjunction(predicate.expression, i, relations);
        if (implied) {
          local.push_back(std::move(implied));
        }
      }
    }
  }

  // Push uncorrelated `col IN (SELECT ...)` results as integer key filters
  // before scanning the owning base table.
  if (context.execution_runtime() != nullptr) {
    for (const Expression& expression :
         SplitConjuncts(statement.WhereClause())) {
      if (!expression || expression->Type() != TypeTag::kQueryExp) {
        continue;
      }
      const QueryExpression& query = expression->AsQueryExpression();
      if (query.Exists() || query.Negated() || !query.Test() ||
          query.Test()->Type() != TypeTag::kColumnValue) {
        continue;
      }
      if (query.Mode() != QuantifierMode::kIn &&
          (query.Mode() != QuantifierMode::kAny ||
           query.Op() != BinaryOperation::kEquals)) {
        continue;
      }
      context.execution_runtime()->retained_statements.push_back(query.Query());
      const Relation* membership =
          ExecuteCachedUncorrelated(context, *query.Query(), ctes);
      if (membership == nullptr || membership->TotalRows() == 0) {
        continue;
      }
      std::vector<int64_t> keys;
      keys.reserve(membership->TotalRows());
      ValueType membership_type = ValueType::kNull;
      bool all_int = true;
      bool saw_null = false;
      bool membership_unsigned = false;
      bool unsigned_decided = false;
      bool mixed_unsigned = false;
      auto consume_row = [&](const Row& row) {
        if (row.values_.empty()) {
          return;
        }
        if (row[0].IsNull()) {
          saw_null = true;
          return;
        }
        if (row[0].type != ValueType::kInt64 &&
            row[0].type != ValueType::kDate) {
          all_int = false;
          return;
        }
        if (membership_type == ValueType::kNull) {
          membership_type = row[0].type;
        } else if (membership_type != row[0].type) {
          all_int = false;
          return;
        }
        if (!unsigned_decided) {
          membership_unsigned = row[0].IsUnsigned();
          unsigned_decided = true;
        } else if (membership_unsigned != row[0].IsUnsigned()) {
          mixed_unsigned = true;
        }
        keys.push_back(row[0].value.int_value);
      };
      if (membership->HasColumnarOnly() || membership->HasSpill()) {
        RETURN_IF_FAIL(membership->ForEachRow(consume_row));
      } else {
        for (const Row& row : membership->InMemoryRows()) {
          consume_row(row);
        }
      }
      if (!all_int || mixed_unsigned || keys.empty()) {
        continue;
      }
      std::shared_ptr<const RuntimeFilterGroup> membership_filter =
          RuntimeFilterBuilder::FromKeys(keys, 32768);
      if (membership_filter == nullptr) {
        continue;
      }
      const bool exact_in =
          !saw_null && (membership_filter->has_dense_bits() ||
                        membership_filter->ExactKeys() != nullptr);
      const size_t membership_keys = membership_filter->DistinctKeys();
      const ColumnName& column = query.Test()->AsColumnValue().GetColumnName();
      for (size_t i = 0; i < relations.size(); ++i) {
        if (!base_sources[i]) {
          continue;
        }
        const auto offset = LocalColumnOffset(relations[i].schema, column);
        if (!offset) {
          continue;
        }
        if (!SingleIntegerJoinKey(relations[i].schema,
                                  {static_cast<slot_t>(*offset)})) {
          continue;
        }
        if (relations[i].schema.GetColumn(*offset).Type() != membership_type) {
          continue;
        }
        const bool exact_in_here =
            exact_in && relations[i].schema.GetColumn(*offset).IsUnsigned() ==
                            membership_unsigned;
        TableKeyFilter& stored =
            context.execution_runtime()
                ->table_key_filters[TableKeyFilterKey(statement.Sources()[i])];
        if (stored.empty() || membership_keys < stored.key_count) {
          stored.filter = membership_filter;
          stored.type = membership_type;
          stored.key_count = membership_keys;
          stored.column = static_cast<slot_t>(*offset);
          stored.SetOwner(statement);
          stored.source_expr = expression.get();
          stored.exact_in = exact_in_here;
        }
      }
    }
  }

  for (size_t i = 0; i < relations.size(); ++i) {
    if (!base_sources[i]) {
      if (!local_predicates[i].empty()) {
        RETURN_IF_FAIL(FilterRelation(context, &relations[i],
                                      local_predicates[i], outer, ctes));
      }
      for (const Expression& ep : post_load_exists_predicates[i]) {
        RETURN_IF_FAIL(
            FilterRelation(context, &relations[i], {ep}, outer, ctes));
      }
    }
  }
  std::vector<size_t> estimated_rows(relations.size(),
                                     std::numeric_limits<size_t>::max());
  for (size_t i = 0; i < relations.size(); ++i) {
    if (!base_sources[i]) {
      estimated_rows[i] = relations[i].TotalRows();
      continue;
    }
    if (StatusOr<std::shared_ptr<TableStatistics>> stats =
            context.GetStats(statement.Sources()[i].table);
        stats.HasValue() && stats.Value()->Rows() > 0) {
      estimated_rows[i] = stats.Value()->Rows();
    } else if (StatusOr<std::shared_ptr<Table>> tbl =
                   context.GetTable(statement.Sources()[i].table);
               tbl.HasValue()) {
      if (const uint64_t bc = tbl.Value()->BackingColumnarRowCount(); bc > 0) {
        estimated_rows[i] = static_cast<size_t>(bc);
      } else if (const auto ls = tbl.Value()->GetLSTableStore();
                 ls != nullptr && ls->total_rows > 0) {
        estimated_rows[i] = static_cast<size_t>(ls->total_rows);
      } else if (const auto pls = tbl.Value()->GetProjectedLSTableStore();
                 pls != nullptr && pls->total_rows > 0) {
        estimated_rows[i] = static_cast<size_t>(pls->total_rows);
      }
    }
  }
  std::vector<size_t> load_order;
  load_order.reserve(relations.size());
  for (size_t i = 0; i < relations.size(); ++i) {
    load_order.push_back(i);
  }
  std::vector<bool> loaded(relations.size(), false);
  for (size_t i = 0; i < relations.size(); ++i) {
    if (!base_sources[i]) {
      loaded[i] = true;
    }
  }

  struct RelColKey {
    size_t rel;
    ColumnName column;
    bool operator==(const RelColKey& other) const = default;
  };
  struct RelColKeyHash {
    size_t operator()(const RelColKey& key) const noexcept {
      return (std::hash<size_t>()(key.rel) * 0x9e3779b97f4a7c15ULL) ^
             std::hash<ColumnName>()(key.column);
    }
  };
  std::unordered_map<RelColKey, size_t, RelColKeyHash> key_class_node;
  std::vector<size_t> key_class_parent;
  const bool transitive_filter_disabled =
      ::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_TRANSITIVE_KEY_FILTER");
  const auto key_class_find = [&](size_t node) {
    while (key_class_parent[node] != node) {
      key_class_parent[node] = key_class_parent[key_class_parent[node]];
      node = key_class_parent[node];
    }
    return node;
  };
  const auto key_class_node_id = [&](const RelColKey& key) {
    const size_t next_id = key_class_parent.size();
    const auto [it, inserted] = key_class_node.emplace(key, next_id);
    if (inserted) {
      key_class_parent.push_back(next_id);
    }
    return it->second;
  };
  const auto key_class_union = [&](size_t a, size_t b) {
    a = key_class_find(a);
    b = key_class_find(b);
    if (a != b) {
      key_class_parent[b] = a;
    }
  };
  for (const PredicateInfo& predicate : predicates) {
    if (!predicate.resolved || predicate.contains_query ||
        predicate.sources.size() != 2 ||
        !IsColumnEqualityPredicate(predicate.expression) ||
        predicate.expression->AsBinaryExpression().Op() !=
            BinaryOperation::kEquals ||
        transitive_filter_disabled) {
      continue;
    }
    const size_t left_rel = *predicate.sources.begin();
    const size_t right_rel = *std::next(predicate.sources.begin());
    const BinaryExpression& binary = predicate.expression->AsBinaryExpression();
    const ColumnName& lhs = binary.Left()->AsColumnValue().GetColumnName();
    const ColumnName& rhs = binary.Right()->AsColumnValue().GetColumnName();
    const auto left_of_lhs = LocalColumnOffset(relations[left_rel].schema, lhs);
    const auto right_of_rhs =
        LocalColumnOffset(relations[right_rel].schema, rhs);
    const auto left_of_rhs = LocalColumnOffset(relations[left_rel].schema, rhs);
    const auto right_of_lhs =
        LocalColumnOffset(relations[right_rel].schema, lhs);
    const bool forward = left_of_lhs.has_value() && right_of_rhs.has_value() &&
                         !left_of_rhs.has_value() && !right_of_lhs.has_value();
    const bool crossed = left_of_rhs.has_value() && right_of_lhs.has_value() &&
                         !left_of_lhs.has_value() && !right_of_rhs.has_value();
    if (forward) {
      const Column& lc = relations[left_rel].schema.GetColumn(*left_of_lhs);
      const Column& rc = relations[right_rel].schema.GetColumn(*right_of_rhs);
      if (lc.Type() == rc.Type() && lc.IsUnsigned() == rc.IsUnsigned()) {
        key_class_union(key_class_node_id({.rel = left_rel, .column = lhs}),
                        key_class_node_id({.rel = right_rel, .column = rhs}));
      }
    } else if (crossed) {
      const Column& lc = relations[left_rel].schema.GetColumn(*left_of_rhs);
      const Column& rc = relations[right_rel].schema.GetColumn(*right_of_lhs);
      if (lc.Type() == rc.Type() && lc.IsUnsigned() == rc.IsUnsigned()) {
        key_class_union(key_class_node_id({.rel = left_rel, .column = rhs}),
                        key_class_node_id({.rel = right_rel, .column = lhs}));
      }
    }
  }
  if (!transitive_filter_disabled && key_class_node.size() > 2) {
    std::unordered_set<std::string> known_pairs;
    known_pairs.reserve(predicates.size());
    for (const PredicateInfo& predicate : predicates) {
      if (!predicate.resolved || predicate.contains_query ||
          predicate.sources.size() != 2 ||
          !IsColumnEqualityPredicate(predicate.expression) ||
          predicate.expression->AsBinaryExpression().Op() !=
              BinaryOperation::kEquals) {
        continue;
      }
      const BinaryExpression& binary =
          predicate.expression->AsBinaryExpression();
      known_pairs.insert(
          EqualityPairKey(binary.Left()->AsColumnValue().GetColumnName(),
                          binary.Right()->AsColumnValue().GetColumnName()));
    }
    for (const auto& [member_a, id_a] : key_class_node) {
      const auto col_a =
          LocalColumnOffset(relations[member_a.rel].schema, member_a.column);
      if (!col_a.has_value()) {
        continue;
      }
      const size_t rep_a = key_class_find(id_a);
      for (const auto& [member_b, id_b] : key_class_node) {
        if (member_a.rel >= member_b.rel || key_class_find(id_b) != rep_a) {
          continue;
        }
        const auto col_b =
            LocalColumnOffset(relations[member_b.rel].schema, member_b.column);
        if (!col_b.has_value() ||
            !SameSingleIntegerJoinKey(relations[member_a.rel].schema,
                                      {static_cast<slot_t>(*col_a)},
                                      relations[member_b.rel].schema,
                                      {static_cast<slot_t>(*col_b)})) {
          continue;
        }
        if (!known_pairs
                 .insert(EqualityPairKey(member_a.column, member_b.column))
                 .second) {
          continue;
        }
        Expression eq = BinaryExpressionExp(ColumnValueExp(member_a.column),
                                            BinaryOperation::kEquals,
                                            ColumnValueExp(member_b.column));
        const std::vector<PredicateInfo> analyzed_eq =
            AnalyzePredicates(eq, relations);
        if (analyzed_eq.size() == 1 && analyzed_eq[0].resolved &&
            !analyzed_eq[0].contains_query &&
            analyzed_eq[0].sources.size() == 2) {
          predicates.push_back(analyzed_eq[0]);
        }
      }
    }
  }
  const auto is_derived_selective = [&](size_t index) {
    if (base_sources[index] || statement.Sources()[index].query == nullptr) {
      return false;
    }
    const SelectStatement& q = *statement.Sources()[index].query;
    return q.WhereClause() != nullptr || !q.GroupBy().empty() ||
           q.Having() != nullptr || q.Distinct() || q.HasLimit();
  };
  const auto selective_source = [&](size_t index) {
    if (is_derived_selective(index)) {
      return true;
    }
    if (loaded[index] && estimated_rows[index] >= 100) {
      return relations[index].TotalRows() * 10 <= estimated_rows[index] * 8;
    }
    if (!local_predicates[index].empty() ||
        !post_load_exists_predicates[index].empty()) {
      return true;
    }
    if (context.execution_runtime() == nullptr) {
      return false;
    }
    const auto stored = context.execution_runtime()->table_key_filters.find(
        TableKeyFilterKey(statement.Sources()[index]));
    return stored != context.execution_runtime()->table_key_filters.end() &&
           stored->second.OwnedBy(statement) && !stored->second.empty();
  };
  std::vector<std::vector<size_t>> filter_neighbours(relations.size());
  for (const PredicateInfo& predicate : predicates) {
    if (!predicate.resolved || predicate.contains_query ||
        predicate.sources.size() != 2 ||
        !IsColumnEqualityPredicate(predicate.expression) ||
        predicate.expression->AsBinaryExpression().Op() !=
            BinaryOperation::kEquals) {
      continue;
    }
    const size_t index = *predicate.sources.begin();
    const size_t other = *std::next(predicate.sources.begin());
    const auto& binary = predicate.expression->AsBinaryExpression();
    auto own_column =
        LocalColumnOffset(relations[index].schema,
                          binary.Left()->AsColumnValue().GetColumnName());
    auto other_column =
        LocalColumnOffset(relations[other].schema,
                          binary.Right()->AsColumnValue().GetColumnName());
    if (!own_column || !other_column) {
      own_column =
          LocalColumnOffset(relations[index].schema,
                            binary.Right()->AsColumnValue().GetColumnName());
      other_column =
          LocalColumnOffset(relations[other].schema,
                            binary.Left()->AsColumnValue().GetColumnName());
    }
    if (own_column && other_column &&
        SameSingleIntegerJoinKey(
            relations[index].schema, {static_cast<slot_t>(*own_column)},
            relations[other].schema, {static_cast<slot_t>(*other_column)})) {
      filter_neighbours[index].push_back(other);
      filter_neighbours[other].push_back(index);
    }
  }
  if (!transitive_filter_disabled) {
    for (const auto& [member_a, id_a] : key_class_node) {
      const auto col_a =
          LocalColumnOffset(relations[member_a.rel].schema, member_a.column);
      if (!col_a.has_value()) {
        continue;
      }
      const size_t rep_a = key_class_find(id_a);
      for (const auto& [member_b, id_b] : key_class_node) {
        if (member_a.rel >= member_b.rel || key_class_find(id_b) != rep_a) {
          continue;
        }
        const auto col_b =
            LocalColumnOffset(relations[member_b.rel].schema, member_b.column);
        if (col_b.has_value() &&
            SameSingleIntegerJoinKey(relations[member_a.rel].schema,
                                     {static_cast<slot_t>(*col_a)},
                                     relations[member_b.rel].schema,
                                     {static_cast<slot_t>(*col_b)})) {
          filter_neighbours[member_a.rel].push_back(member_b.rel);
          filter_neighbours[member_b.rel].push_back(member_a.rel);
        }
      }
    }
  }
  std::vector<uint8_t> selective(relations.size(), 0);
  std::vector<uint8_t> small_domain_filtered(relations.size(), 0);
  std::vector<double> small_domain_ratio(relations.size(), 1.0);
  const auto effective_load_rows = [&](size_t index) -> double {
    double best_ratio = small_domain_ratio[index];
    for (size_t other : filter_neighbours[index]) {
      if (loaded[other] && selective[other] && estimated_rows[other] > 0) {
        const double ratio = static_cast<double>(relations[other].TotalRows()) /
                             static_cast<double>(estimated_rows[other]);
        best_ratio = std::min(best_ratio, ratio);
      }
    }
    return static_cast<double>(estimated_rows[index]) * best_ratio;
  };
  const auto load_rank = [&](size_t index) {
    const bool has_selective_neighbour = std::ranges::any_of(
        filter_neighbours[index],
        [&](size_t other) { return loaded[other] && selective[other]; });
    const bool awaits_smaller_selective_neighbour =
        (local_predicates[index].empty() ||
         !post_load_exists_predicates[index].empty()) &&
        std::ranges::any_of(filter_neighbours[index], [&](size_t other) {
          if (loaded[other] ||
              (local_predicates[other].empty() &&
               post_load_exists_predicates[other].empty()) ||
              estimated_rows[other] >= estimated_rows[index]) {
            return false;
          }
          if (!local_predicates[index].empty() &&
              post_load_exists_predicates[index].empty()) {
            return (estimated_rows[other] <= 500000 &&
                    estimated_rows[other] * 4 < estimated_rows[index]) ||
                   (estimated_rows[other] <= 2500000 &&
                    estimated_rows[other] * 32 < estimated_rows[index]);
          }
          if (!post_load_exists_predicates[index].empty()) {
            return true;
          }
          const bool other_has_sel = std::ranges::any_of(
              filter_neighbours[other],
              [&](size_t nb) { return loaded[nb] && selective[nb]; });
          return !has_selective_neighbour || !other_has_sel ||
                 estimated_rows[other] < 5000000 ||
                 effective_load_rows(index) * 2.0 >= effective_load_rows(other);
        });
    if (((selective[index] && has_selective_neighbour) ||
         small_domain_filtered[index] != 0) &&
        estimated_rows[index] <= 500000 &&
        !awaits_smaller_selective_neighbour) {
      return -1;
    }
    if ((selective[index] || has_selective_neighbour) &&
        !awaits_smaller_selective_neighbour) {
      return 0;
    }
    if (selective[index] || has_selective_neighbour) {
      return 1;
    }
    return 2;
  };
  struct ExactFilteredEdge {
    slot_t projected_col{0};
    size_t driver_rel{0};
  };
  std::vector<std::vector<ExactFilteredEdge>> exact_filtered_by(
      relations.size());
  struct CachedDriverFilter {
    bool valid{false};
    std::shared_ptr<const RuntimeFilterGroup> filter;
    int64_t observed_min{0};
    int64_t observed_max{-1};
    bool saw_null{false};
    bool cand_exact{false};
    size_t distinct_keys{0};
  };
  std::unordered_map<uint64_t, CachedDriverFilter> driver_filter_cache;
  const auto get_driver_filter = [&](size_t drel,
                                     slot_t dcol) -> const CachedDriverFilter& {
    const uint64_t cache_key =
        (static_cast<uint64_t>(drel) << 32) | static_cast<uint64_t>(dcol);
    auto [it, inserted] = driver_filter_cache.try_emplace(cache_key);
    if (!inserted) {
      return it->second;
    }
    CachedDriverFilter& entry = it->second;
    JoinDriverFilterBuilder builder;
    if (!builder.Reserve(relations[drel].TotalRows()) ||
        relations[drel].FinishSpill() != Status::kSuccess) {
      return entry;
    }
    const auto observe_val = [&](int64_t iv) { builder.Observe(iv); };
    Status iteration = Status::kSuccess;
    if (relations[drel].HasColumnarOnly()) {
      for (const ColumnarChunk& chunk : relations[drel].columnar->chunks) {
        if (chunk.rows == 0 || dcol >= chunk.columns.size()) {
          continue;
        }
        const ColumnarColumn& c = chunk.columns[dcol];
        if (c.encoding == ColumnarColumn::Encoding::kConstant && c.is_uniform) {
          if (c.const_is_null || c.type == ValueType::kNull) {
            builder.ObserveNull();
          } else if (c.type == ValueType::kInt64 ||
                     c.type == ValueType::kDate) {
            observe_val(c.const_int);
          } else {
            Value v;
            c.WriteValueInto(0, &v);
            if (v.IsNull()) {
              builder.ObserveNull();
            } else if (v.type == ValueType::kInt64 ||
                       v.type == ValueType::kDate) {
              observe_val(v.value.int_value);
            }
          }
        } else if (c.encoding == ColumnarColumn::Encoding::kFlat &&
                   c.is_uniform &&
                   (c.type == ValueType::kInt64 ||
                    c.type == ValueType::kDate)) {
          const int64_t* ints = c.ints.data();
          if (!c.has_null) {
            builder.Observe(std::span<const int64_t>(ints, chunk.rows));
          } else {
            const uint8_t* nulls = c.nulls.data();
            for (size_t r = 0; r < chunk.rows; ++r) {
              if (nulls[r] != 0) {
                builder.ObserveNull();
              } else {
                observe_val(ints[r]);
              }
            }
          }
        } else if (c.is_uniform && (c.type == ValueType::kInt64 ||
                                    c.type == ValueType::kDate)) {
          std::array<int64_t, 1024> keys{};
          size_t count = 0;
          for (size_t r = 0; r < chunk.rows; ++r) {
            int64_t iv = 0;
            if (!c.TryReadNonNullInt(r, &iv)) {
              builder.ObserveNull();
            } else {
              keys[count++] = iv;
              if (count == keys.size()) {
                builder.Observe(std::span<const int64_t>(keys.data(), count));
                count = 0;
              }
            }
          }
          builder.Observe(std::span<const int64_t>(keys.data(), count));
        } else {
          Value v;
          for (size_t r = 0; r < chunk.rows; ++r) {
            c.WriteValueInto(r, &v);
            if (v.IsNull()) {
              builder.ObserveNull();
            } else if (v.type == ValueType::kInt64 ||
                       v.type == ValueType::kDate) {
              observe_val(v.value.int_value);
            }
          }
        }
      }
    } else {
      iteration = relations[drel].ForEachRow([&](const Row& row) {
        const Value& value = row[dcol];
        if (value.IsNull()) {
          builder.ObserveNull();
        } else if (value.type == ValueType::kInt64 ||
                   value.type == ValueType::kDate) {
          observe_val(value.value.int_value);
        }
      });
    }
    if (iteration != Status::kSuccess) {
      return entry;
    }
    entry.filter = builder.Finish();
    if (entry.filter == nullptr || entry.filter->empty() ||
        entry.filter->Has(RuntimeFilterKind::kRejectAll)) {
      entry.filter.reset();
      return entry;
    }
    entry.observed_min = entry.filter->Lo();
    entry.observed_max = entry.filter->Hi();
    entry.saw_null = builder.saw_null();
    entry.distinct_keys = entry.filter->DistinctKeys();
    entry.cand_exact =
        !entry.saw_null && (entry.filter->has_dense_bits() ||
                            entry.filter->ExactKeys() != nullptr);
    entry.valid = true;
    return entry;
  };
  const bool selects_star = std::ranges::any_of(
      statement.SelectList(), [](const NamedExpression& proj) {
        return proj.expression &&
               proj.expression->Type() == TypeTag::kColumnValue &&
               proj.expression->AsColumnValue().GetColumnName().name == "*";
      });
  const bool plain_inner_sources =
      std::ranges::all_of(statement.Sources(), [](const SelectSource& s) {
        return (s.join_type == JoinType::kInner ||
                s.join_type == JoinType::kCross) &&
               s.join_condition == nullptr && !s.sample.has_value();
      });
  Schema empty_input_schema;
  for (const Relation& relation : relations) {
    empty_input_schema = empty_input_schema.ColumnCount() == 0
                             ? relation.schema
                             : empty_input_schema + relation.schema;
  }
  std::set<std::pair<size_t, size_t>> pushed_small_domain_edges;
  const auto propagate_small_domain = [&](size_t src_idx) {
    if (outer != nullptr || !plain_inner_sources ||
        relations[src_idx].TotalRows() == 0 ||
        relations[src_idx].TotalRows() > 128 || relations[src_idx].HasSpill()) {
      return;
    }
    for (const PredicateInfo& predicate : predicates) {
      if (!predicate.resolved || predicate.contains_query ||
          predicate.sources.size() != 2 ||
          !predicate.sources.contains(src_idx) ||
          !IsColumnEqualityPredicate(predicate.expression) ||
          predicate.expression->AsBinaryExpression().Op() !=
              BinaryOperation::kEquals) {
        continue;
      }
      size_t other = *predicate.sources.begin();
      if (other == src_idx) {
        other = *std::next(predicate.sources.begin());
      }
      if (loaded[other] || !base_sources[other]) {
        continue;
      }
      const BinaryExpression& bin = predicate.expression->AsBinaryExpression();
      const Expression& lexp = bin.Left();
      const Expression& rexp = bin.Right();
      const auto l_src = LocalColumnOffset(
          relations[src_idx].schema, lexp->AsColumnValue().GetColumnName());
      const auto r_oth = LocalColumnOffset(
          relations[other].schema, rexp->AsColumnValue().GetColumnName());
      const auto r_src = LocalColumnOffset(
          relations[src_idx].schema, rexp->AsColumnValue().GetColumnName());
      const auto l_oth = LocalColumnOffset(
          relations[other].schema, lexp->AsColumnValue().GetColumnName());
      const bool lr_match = l_src.has_value() && r_oth.has_value();
      const bool rl_match = r_src.has_value() && l_oth.has_value();
      if (lr_match == rl_match) {
        continue;
      }
      const size_t own_col = lr_match ? *l_src : *r_src;
      const size_t other_col = lr_match ? *r_oth : *l_oth;
      const Expression& other_expr = lr_match ? rexp : lexp;
      if (own_col >= relations[src_idx].schema.ColumnCount() ||
          other_col >= relations[other].schema.ColumnCount()) {
        continue;
      }
      const Column& own_c = relations[src_idx].schema.GetColumn(own_col);
      const Column& other_c = relations[other].schema.GetColumn(other_col);
      if (own_c.IsInterval() || other_c.IsInterval() ||
          own_c.Type() != other_c.Type() ||
          own_c.IsUnsigned() != other_c.IsUnsigned()) {
        continue;
      }
      if (own_c.Type() != ValueType::kVarChar &&
          own_c.Type() != ValueType::kDouble &&
          (!own_c.IsUnsigned() || (own_c.Type() != ValueType::kInt64 &&
                                   own_c.Type() != ValueType::kDate))) {
        continue;
      }
      if (pushed_small_domain_edges.contains({other, other_col})) {
        continue;
      }
      constexpr size_t kMaxSmallDomainValues = 32;
      std::vector<Expression> in_items;
      std::unordered_set<std::string> seen_strings;
      std::unordered_set<uint64_t> seen_scalars;
      bool valid = true;
      const Status domain_iter =
          relations[src_idx].ForEachRow([&](const Row& row) {
            if (!valid) {
              return;
            }
            const Value& v = row[own_col];
            if (v.IsNull()) {
              return;
            }
            if (own_c.Type() == ValueType::kVarChar) {
              if (v.Collation() != 0) {
                valid = false;
                return;
              }
              if (seen_strings.emplace(v.value.varchar_value).second) {
                if (seen_strings.size() > kMaxSmallDomainValues) {
                  valid = false;
                  return;
                }
                in_items.push_back(ConstantValueExp(
                    Value(std::string(v.value.varchar_value))));
              }
            } else if (own_c.Type() == ValueType::kDouble) {
              double d = v.value.double_value;
              if (std::isnan(d)) {
                return;
              }
              if (d == 0.0) {
                d = 0.0;
              }
              const auto bits = std::bit_cast<uint64_t>(d);
              if (seen_scalars.insert(bits).second) {
                if (seen_scalars.size() > kMaxSmallDomainValues) {
                  valid = false;
                  return;
                }
                in_items.push_back(ConstantValueExp(Value(d)));
              }
            } else {
              const auto bits = static_cast<uint64_t>(v.value.int_value);
              if (seen_scalars.insert(bits).second) {
                if (seen_scalars.size() > kMaxSmallDomainValues) {
                  valid = false;
                  return;
                }
                Value c = (own_c.Type() == ValueType::kDate)
                              ? Value::DateFromDays(v.value.int_value)
                              : Value(v.value.int_value);
                if (own_c.IsUnsigned()) {
                  c.SetUnsigned();
                }
                in_items.push_back(ConstantValueExp(c));
              }
            }
          });
      if (!domain_iter.ok() || !valid || in_items.empty()) {
        continue;
      }
      const Expression probe_cmp = BinaryExpressionExp(
          other_expr, BinaryOperation::kEquals, in_items.front());
      if (!IsNonThrowingScanComparison(probe_cmp, relations[other].schema)) {
        continue;
      }
      pushed_small_domain_edges.emplace(other, other_col);
      local_predicates[other].push_back(InExpressionExp(other_expr, in_items));
      small_domain_filtered[other] = 1;
      const double est_other =
          std::max<double>(1.0, static_cast<double>(estimated_rows[other]));
      const double ratio = std::min(
          0.1,
          std::max(0.001, static_cast<double>(in_items.size()) / est_other));
      small_domain_ratio[other] = std::min(small_domain_ratio[other], ratio);
    }
  };

  for (size_t position = 0; position < load_order.size(); ++position) {
    for (size_t i = 0; i < selective.size(); ++i) {
      selective[i] = static_cast<uint8_t>(selective_source(i));
    }
    auto best = load_order.begin() + static_cast<std::ptrdiff_t>(position);
    for (auto candidate = std::next(best); candidate != load_order.end();
         ++candidate) {
      const int rank = load_rank(*candidate), best_rank = load_rank(*best);
      if (rank < best_rank) {
        best = candidate;
      } else if (rank == best_rank) {
        const double cand_eff = effective_load_rows(*candidate);
        const double best_eff = effective_load_rows(*best);
        if (cand_eff + 1e-6 < best_eff ||
            (std::abs(cand_eff - best_eff) <= 1e-6 &&
             (estimated_rows[*candidate] < estimated_rows[*best] ||
              (estimated_rows[*candidate] == estimated_rows[*best] &&
               *candidate < *best)))) {
          best = candidate;
        }
      }
    }
    std::iter_swap(load_order.begin() + static_cast<std::ptrdiff_t>(position),
                   best);
    const size_t idx = load_order[position];
    if (!base_sources[idx]) {
      loaded[idx] = true;
      propagate_small_domain(idx);
      continue;
    }
    if (loaded[idx]) {
      continue;
    }
    auto target_stats = context.GetStats(statement.Sources()[idx].table);
    std::shared_ptr<const RuntimeFilterGroup> key_filter;
    ValueType key_filter_type{ValueType::kNull};
    std::optional<slot_t> key_column;
    size_t best_driver_rows = std::numeric_limits<size_t>::max();
    double best_driver_coverage = 1.0;
    bool best_driver_selective = false;
    size_t best_driver_rel = std::numeric_limits<size_t>::max();
    bool best_driver_exact = false;
    struct SecondaryColFilter {
      std::shared_ptr<const RuntimeFilterGroup> filter;
      ValueType type{ValueType::kNull};
      slot_t projected_col{0};
      size_t driver_rows{std::numeric_limits<size_t>::max()};
      double coverage{1.0};
      size_t driver_rel{std::numeric_limits<size_t>::max()};
      bool exact{false};
    };
    std::vector<SecondaryColFilter> col_filters;
    const auto record_secondary =
        [&](slot_t pcol, ValueType ptype,
            const std::shared_ptr<const RuntimeFilterGroup>& cand, size_t drows,
            double cov, bool is_selective, size_t drel, bool is_exact) {
          if (!is_selective || cov > 0.50) {
            return;
          }
          for (SecondaryColFilter& sf : col_filters) {
            if (sf.projected_col == pcol) {
              if (cov < sf.coverage - 1e-9 ||
                  (cov <= sf.coverage + 1e-9 && drows < sf.driver_rows)) {
                sf.filter = cand;
                sf.type = ptype;
                sf.driver_rows = drows;
                sf.coverage = cov;
                sf.driver_rel = drel;
                sf.exact = is_exact;
              }
              return;
            }
          }
          col_filters.push_back(SecondaryColFilter{.filter = cand,
                                                   .type = ptype,
                                                   .projected_col = pcol,
                                                   .driver_rows = drows,
                                                   .coverage = cov,
                                                   .driver_rel = drel,
                                                   .exact = is_exact});
        };
    for (const PredicateInfo& predicate : predicates) {
      if (!predicate.resolved || predicate.contains_query ||
          predicate.sources.size() != 2 || !predicate.sources.contains(idx) ||
          !IsColumnEqualityPredicate(predicate.expression) ||
          predicate.expression->AsBinaryExpression().Op() !=
              BinaryOperation::kEquals) {
        continue;
      }
      size_t other = *predicate.sources.begin();
      if (other == idx) {
        other = *std::next(predicate.sources.begin());
      }
      if (!loaded[other]) {
        continue;
      }
      const size_t driver_rows = relations[other].TotalRows();
      const bool other_selective =
          is_derived_selective(other) ||
          (estimated_rows[other] >= 100 &&
           driver_rows * 10 <= estimated_rows[other] * 8) ||
          ((!local_predicates[other].empty() ||
            (context.execution_runtime() != nullptr &&
             [&] {
               const auto stored =
                   context.execution_runtime()->table_key_filters.find(
                       TableKeyFilterKey(statement.Sources()[other]));
               return stored != context.execution_runtime()
                                    ->table_key_filters.end() &&
                      stored->second.OwnedBy(statement);
             }())) &&
           (estimated_rows[other] < 100 ||
            driver_rows * 10 <= estimated_rows[other] * 8));
      if (key_column && best_driver_selective && !other_selective) {
        continue;
      }
      if (!other_selective &&
          (driver_rows > 250000 ||
           (estimated_rows[idx] < std::numeric_limits<size_t>::max() &&
            driver_rows * 4 > estimated_rows[idx]))) {
        continue;
      }
      if (driver_rows > 100000 &&
          estimated_rows[idx] < std::numeric_limits<size_t>::max() &&
          driver_rows * 2 > estimated_rows[idx]) {
        continue;
      }
      const BinaryExpression& binary =
          predicate.expression->AsBinaryExpression();
      const ColumnName& lhs = binary.Left()->AsColumnValue().GetColumnName();
      const ColumnName& rhs = binary.Right()->AsColumnValue().GetColumnName();
      const auto idx_left = LocalColumnOffset(relations[idx].schema, lhs);
      const auto idx_right = LocalColumnOffset(relations[idx].schema, rhs);
      const auto other_left = LocalColumnOffset(relations[other].schema, lhs);
      const auto other_right = LocalColumnOffset(relations[other].schema, rhs);
      std::optional<slot_t> idx_col;
      std::optional<slot_t> other_col;
      if (idx_left && other_right) {
        idx_col = static_cast<slot_t>(*idx_left);
        other_col = static_cast<slot_t>(*other_right);
      } else if (idx_right && other_left) {
        idx_col = static_cast<slot_t>(*idx_right);
        other_col = static_cast<slot_t>(*other_left);
      }
      if (!idx_col || !other_col) {
        continue;
      }
      if (!SameSingleIntegerJoinKey(relations[idx].schema, {*idx_col},
                                    relations[other].schema, {*other_col})) {
        continue;
      }
      const auto& proj = projections[idx];
      const auto proj_it = std::ranges::find(proj, *idx_col);
      if (proj_it == proj.end()) {
        continue;
      }
      const auto projected_col =
          static_cast<slot_t>(std::distance(proj.begin(), proj_it));
      if (relations[idx].schema.GetColumn(*idx_col).GetConstraint().ctype ==
              Constraint::kPrimaryKey &&
          estimated_rows[idx] <= 100000 &&
          driver_rows >= estimated_rows[idx] * 2) {
        continue;
      }
      if (key_column.has_value() && *key_column == projected_col &&
          best_driver_selective && best_driver_exact &&
          driver_rows >= best_driver_rows) {
        continue;
      }
      if (other_selective &&
          std::ranges::any_of(
              exact_filtered_by[other], [&](const ExactFilteredEdge& e) {
                return e.projected_col == *other_col && loaded[e.driver_rel] &&
                       selective[e.driver_rel] != 0U &&
                       relations[e.driver_rel].TotalRows() < driver_rows;
              })) {
        continue;
      }
      if (key_filter != nullptr && best_driver_selective &&
          best_driver_coverage <= 0.25 && local_predicates[other].empty() &&
          relations[other].schema.GetColumn(*other_col).GetConstraint().ctype !=
              Constraint::kPrimaryKey &&
          !std::ranges::any_of(exact_filtered_by[other],
                               [&](const ExactFilteredEdge& e) {
                                 return e.projected_col == *other_col;
                               }) &&
          target_stats.HasValue() &&
          *idx_col < target_stats.Value()->Columns()) {
        const size_t col_distinct =
            target_stats.Value()->Column(*idx_col).Distinct();
        if (col_distinct > 0 && driver_rows >= col_distinct * 2) {
          continue;
        }
      }

      const CachedDriverFilter& built = get_driver_filter(other, *other_col);
      if (!built.valid) {
        continue;
      }
      const std::shared_ptr<const RuntimeFilterGroup>& candidate = built.filter;
      const int64_t observed_min = built.observed_min;
      const int64_t observed_max = built.observed_max;
      const bool cand_exact = built.cand_exact;
      double coverage = 1.0;
      if (observed_max >= observed_min) {
        double domain_size = static_cast<double>(observed_max) -
                             static_cast<double>(observed_min) + 1.0;
        if (other_selective &&
            relations[other]
                    .schema.GetColumn(*other_col)
                    .GetConstraint()
                    .ctype == Constraint::kPrimaryKey &&
            estimated_rows[other] >= candidate->DistinctKeys() &&
            estimated_rows[other] > 0) {
          domain_size = static_cast<double>(estimated_rows[other]);
        } else if (other_selective && target_stats.HasValue() &&
                   *idx_col < target_stats.Value()->Columns()) {
          const size_t col_distinct =
              target_stats.Value()->Column(*idx_col).Distinct();
          if (col_distinct >= candidate->DistinctKeys() && col_distinct > 0) {
            domain_size = static_cast<double>(col_distinct);
          }
        }
        coverage =
            std::min(1.0, static_cast<double>(candidate->DistinctKeys()) /
                              std::max(1.0, domain_size));
      }
      if (!other_selective && !built.saw_null &&
          candidate->DistinctKeys() >= driver_rows && driver_rows >= 1000 &&
          !candidate->Has(RuntimeFilterKind::kMinMax)) {
        continue;
      }
      const ValueType col_type =
          relations[idx].schema.GetColumn(*idx_col).Type();
      record_secondary(projected_col, col_type, candidate, driver_rows,
                       coverage, other_selective, other, cand_exact);
      const bool better = !key_filter ||
                          (other_selective && !best_driver_selective) ||
                          (other_selective == best_driver_selective &&
                           (coverage < best_driver_coverage - 1e-9 ||
                            (coverage <= best_driver_coverage + 1e-9 &&
                             driver_rows < best_driver_rows)));
      if (!better) {
        continue;
      }
      key_filter = candidate;
      key_filter_type = col_type;
      key_column = projected_col;
      best_driver_rows = driver_rows;
      best_driver_selective = other_selective;
      best_driver_coverage = coverage;
      best_driver_rel = other;
      best_driver_exact = cand_exact;
    }
    if (!transitive_filter_disabled) {
      for (const PredicateInfo& predicate : predicates) {
        if (!predicate.resolved || predicate.contains_query ||
            predicate.sources.size() != 2 || !predicate.sources.contains(idx) ||
            !IsColumnEqualityPredicate(predicate.expression) ||
            predicate.expression->AsBinaryExpression().Op() !=
                BinaryOperation::kEquals) {
          continue;
        }
        size_t other = *predicate.sources.begin();
        if (other == idx) {
          other = *std::next(predicate.sources.begin());
        }
        const BinaryExpression& binary =
            predicate.expression->AsBinaryExpression();
        const ColumnName& lhs = binary.Left()->AsColumnValue().GetColumnName();
        const ColumnName& rhs = binary.Right()->AsColumnValue().GetColumnName();
        const auto idx_left = LocalColumnOffset(relations[idx].schema, lhs);
        const auto idx_right = LocalColumnOffset(relations[idx].schema, rhs);
        const auto other_left = LocalColumnOffset(relations[other].schema, lhs);
        const auto other_right =
            LocalColumnOffset(relations[other].schema, rhs);
        std::optional<slot_t> idx_col;
        ColumnName partner_column;
        const bool forward = idx_left.has_value() && other_right.has_value() &&
                             !idx_right.has_value() && !other_left.has_value();
        const bool crossed = idx_right.has_value() && other_left.has_value() &&
                             !idx_left.has_value() && !other_right.has_value();
        if (forward) {
          idx_col = static_cast<slot_t>(*idx_left);
          partner_column = rhs;
        } else if (crossed) {
          idx_col = static_cast<slot_t>(*idx_right);
          partner_column = lhs;
        }
        if (!idx_col.has_value() || partner_column.Empty()) {
          continue;
        }
        const auto node_it = key_class_node.find({other, partner_column});
        if (node_it == key_class_node.end()) {
          continue;
        }
        const size_t rep = key_class_find(node_it->second);
        for (const auto& [member, member_id] : key_class_node) {
          if (key_class_find(member_id) != rep || member.rel == idx ||
              member.rel == other || !loaded[member.rel]) {
            continue;
          }
          const auto member_col =
              LocalColumnOffset(relations[member.rel].schema, member.column);
          if (!member_col.has_value()) {
            continue;
          }
          if (!SameSingleIntegerJoinKey(relations[idx].schema, {*idx_col},
                                        relations[member.rel].schema,
                                        {static_cast<slot_t>(*member_col)})) {
            continue;
          }
          const auto& proj = projections[idx];
          const auto proj_it = std::ranges::find(proj, *idx_col);
          if (proj_it == proj.end()) {
            continue;
          }
          const auto projected_col =
              static_cast<slot_t>(std::distance(proj.begin(), proj_it));
          if (relations[idx].schema.GetColumn(*idx_col).GetConstraint().ctype ==
                  Constraint::kPrimaryKey &&
              estimated_rows[idx] <= 100000 &&
              relations[member.rel].TotalRows() >= estimated_rows[idx] * 2) {
            continue;
          }
          if (key_column.has_value() && *key_column == projected_col &&
              best_driver_selective && best_driver_exact &&
              relations[member.rel].TotalRows() >= best_driver_rows) {
            continue;
          }
          const size_t member_rows = relations[member.rel].TotalRows();
          const bool member_is_selective =
              is_derived_selective(member.rel) ||
              (estimated_rows[member.rel] >= 100 &&
               member_rows * 10 <= estimated_rows[member.rel] * 8) ||
              !local_predicates[member.rel].empty() ||
              (context.execution_runtime() != nullptr && [&] {
                const auto stored =
                    context.execution_runtime()->table_key_filters.find(
                        TableKeyFilterKey(statement.Sources()[member.rel]));
                return stored != context.execution_runtime()
                                     ->table_key_filters.end() &&
                       stored->second.OwnedBy(statement);
              }());
          if (!member_is_selective &&
              (member_rows > 250000 ||
               (estimated_rows[idx] < std::numeric_limits<size_t>::max() &&
                member_rows * 4 > estimated_rows[idx]))) {
            continue;
          }
          if (member_rows > 100000 &&
              estimated_rows[idx] < std::numeric_limits<size_t>::max() &&
              member_rows * 2 > estimated_rows[idx]) {
            continue;
          }
          const CachedDriverFilter& built =
              get_driver_filter(member.rel, static_cast<slot_t>(*member_col));
          if (!built.valid) {
            continue;
          }
          const std::shared_ptr<const RuntimeFilterGroup>& candidate =
              built.filter;
          const int64_t observed_min = built.observed_min;
          const int64_t observed_max = built.observed_max;
          const bool cand_exact = built.cand_exact;
          const size_t driver_rows = relations[member.rel].TotalRows();
          const bool member_selective =
              is_derived_selective(member.rel) ||
              (estimated_rows[member.rel] >= 100 &&
               driver_rows * 10 <= estimated_rows[member.rel] * 8) ||
              !local_predicates[member.rel].empty() ||
              (context.execution_runtime() != nullptr && [&] {
                const auto stored =
                    context.execution_runtime()->table_key_filters.find(
                        TableKeyFilterKey(statement.Sources()[member.rel]));
                return stored != context.execution_runtime()
                                     ->table_key_filters.end() &&
                       stored->second.OwnedBy(statement);
              }());
          double coverage = 1.0;
          if (observed_max >= observed_min) {
            double domain_size = static_cast<double>(observed_max) -
                                 static_cast<double>(observed_min) + 1.0;
            if (member_selective && target_stats.HasValue() &&
                *idx_col < target_stats.Value()->Columns()) {
              const size_t col_distinct =
                  target_stats.Value()->Column(*idx_col).Distinct();
              if (col_distinct >= candidate->DistinctKeys() &&
                  col_distinct > 0) {
                domain_size = static_cast<double>(col_distinct);
              }
            }
            coverage =
                std::min(1.0, static_cast<double>(candidate->DistinctKeys()) /
                                  std::max(1.0, domain_size));
          }
          if (!member_selective && !built.saw_null &&
              candidate->DistinctKeys() >= driver_rows && driver_rows >= 1000 &&
              !candidate->Has(RuntimeFilterKind::kMinMax)) {
            continue;
          }
          const ValueType col_type =
              relations[idx].schema.GetColumn(*idx_col).Type();
          record_secondary(projected_col, col_type, candidate, driver_rows,
                           coverage, member_selective, member.rel, cand_exact);
          const bool better = !key_filter ||
                              (member_selective && !best_driver_selective) ||
                              (member_selective == best_driver_selective &&
                               (coverage < best_driver_coverage - 1e-9 ||
                                (coverage <= best_driver_coverage + 1e-9 &&
                                 driver_rows < best_driver_rows)));
          if (!better) {
            continue;
          }
          key_filter = candidate;
          key_filter_type = col_type;
          key_column = projected_col;
          best_driver_rows = driver_rows;
          best_driver_selective = member_selective;
          best_driver_coverage = coverage;
          best_driver_rel = member.rel;
          best_driver_exact = cand_exact;
        }
      }
    }
    const ExpressionBase* exact_in_source_expr = nullptr;
    std::shared_ptr<const RuntimeFilterGroup> exact_in_filter;
    if (context.execution_runtime() != nullptr) {
      const auto& filters = context.execution_runtime()->table_key_filters;
      const auto stored =
          filters.find(TableKeyFilterKey(statement.Sources()[idx]));
      if (stored != filters.end() && stored->second.OwnedBy(statement) &&
          !stored->second.empty()) {
        if (stored->second.exact_in && stored->second.source_expr != nullptr) {
          exact_in_source_expr = stored->second.source_expr;
          exact_in_filter = stored->second.filter;
        }
        const auto& proj = projections[idx];
        const auto found = std::ranges::find(proj, stored->second.column);
        if (found != proj.end() &&
            stored->second.column < relations[idx].schema.ColumnCount() &&
            relations[idx].schema.GetColumn(stored->second.column).Type() ==
                stored->second.type) {
          auto statistics = context.GetStats(statement.Sources()[idx].table);
          const auto coverage = [&](const RuntimeFilterGroup& filter,
                                    slot_t column, ValueType type) {
            if (!statistics.HasValue() || statistics.Value()->Rows() == 0 ||
                column >= statistics.Value()->Columns()) {
              return 1.0;
            }
            const auto& stats = statistics.Value()->Column(column);
            if (const auto* exact = filter.ExactKeys();
                exact &&
                !relations[idx].schema.GetColumn(column).IsUnsigned()) {
              double matches = 0;
              for (int64_t key : *exact) {
                if (filter.Reject(key)) {
                  continue;
                }
                Value value(key);
                value.type = type;
                matches += stats.EstimateEqual(value);
              }
              return std::clamp(
                  matches / static_cast<double>(statistics.Value()->Rows()),
                  0.0, 1.0);
            }
            return std::min(
                1.0, static_cast<double>(filter.DistinctKeys()) /
                         std::max(1.0, static_cast<double>(stats.Distinct())));
          };
          const auto stored_proj_col =
              static_cast<slot_t>(std::distance(proj.begin(), found));
          const double stored_cov =
              coverage(*stored->second.filter, stored->second.column,
                       stored->second.type);
          record_secondary(stored_proj_col, stored->second.type,
                           stored->second.filter, stored->second.key_count,
                           stored_cov, true, std::numeric_limits<size_t>::max(),
                           false);
          if (!key_column || !key_filter ||
              stored_cov <
                  coverage(*key_filter, proj[*key_column], key_filter_type)) {
            key_filter = stored->second.filter;
            key_filter_type = stored->second.type;
            key_column = stored_proj_col;
            best_driver_exact = stored->second.exact_in;
            best_driver_rel = std::numeric_limits<size_t>::max();
          }
        }
      }
    }
    const bool use_key_filter = key_column.has_value() && key_filter != nullptr;
    ScanRuntimeFilter binding;
    const bool direct_base_scan =
        base_sources[idx] && !statement.Sources()[idx].sample;
    if (use_key_filter && context.execution_runtime() != nullptr) {
      ++context.execution_runtime()->key_filter_scans;
      context.execution_runtime()->key_filter_keys +=
          key_filter->DistinctKeys();
      if (key_filter->Has(RuntimeFilterKind::kMinMax)) {
        ++context.execution_runtime()->key_filter_minmax;
      }
      if (key_filter->Has(RuntimeFilterKind::kBloom)) {
        ++context.execution_runtime()->key_filter_bloom;
      }
      context.execution_runtime()->key_filter_bytes +=
          key_filter->MemoryBytes();
      const auto& proj = projections[idx];
      const slot_t full_slot = proj[*key_column];
      TableKeyFilter& stored =
          context.execution_runtime()
              ->table_key_filters[TableKeyFilterKey(statement.Sources()[idx])];
      stored.filter = key_filter;
      stored.type = key_filter_type;
      stored.key_count = key_filter->DistinctKeys();
      stored.column = full_slot;
      stored.SetOwner(statement);
      if (key_filter != exact_in_filter) {
        stored.source_expr = nullptr;
        stored.exact_in = false;
      }
      binding.group = key_filter;
      binding.type = key_filter_type;
      binding.column = *key_column;
      if (direct_base_scan && best_driver_exact &&
          best_driver_rel < relations.size()) {
        exact_filtered_by[idx].push_back(ExactFilteredEdge{
            .projected_col = *key_column, .driver_rel = best_driver_rel});
      }
      for (const SecondaryColFilter& sf : col_filters) {
        if (sf.filter != key_filter && sf.filter != nullptr &&
            !sf.filter->empty()) {
          ScanRuntimeFilter ext;
          ext.group = sf.filter;
          ext.column = sf.projected_col;
          ext.type = sf.type;
          binding.extra.push_back(std::move(ext));
          if (direct_base_scan && sf.exact &&
              sf.driver_rel < relations.size()) {
            exact_filtered_by[idx].push_back(
                ExactFilteredEdge{.projected_col = sf.projected_col,
                                  .driver_rel = sf.driver_rel});
          }
        }
      }
    } else if (context.execution_runtime() != nullptr) {
      const auto stored = context.execution_runtime()->table_key_filters.find(
          TableKeyFilterKey(statement.Sources()[idx]));
      if (stored != context.execution_runtime()->table_key_filters.end() &&
          stored->second.OwnedBy(statement) && !stored->second.empty()) {
        const auto& proj = projections[idx];
        const auto proj_it = std::ranges::find(proj, stored->second.column);
        if (proj_it != proj.end()) {
          binding.group = stored->second.filter;
          binding.type = stored->second.type;
          binding.column =
              static_cast<slot_t>(std::distance(proj.begin(), proj_it));
        }
      }
    }
    if (direct_base_scan && context.execution_runtime() != nullptr &&
        !context.execution_runtime()->scoped_extra_table_rfs.empty()) {
      const std::string& tbl_name = statement.Sources()[idx].table;
      const std::string src_qual = statement.Sources()[idx].alias.empty()
                                       ? tbl_name
                                       : statement.Sources()[idx].alias;
      const auto& proj = projections[idx];
      for (const auto& erf :
           context.execution_runtime()->scoped_extra_table_rfs) {
        if (erf.table_name != tbl_name || erf.group == nullptr) {
          continue;
        }
        if (!erf.source_alias.empty() && erf.source_alias != src_qual) {
          continue;
        }
        const auto orig_col = LocalColumnOffset(
            relations[idx].schema, ColumnName("", erf.column_name));
        if (!orig_col.has_value()) {
          continue;
        }
        const Column& col_def =
            relations[idx].schema.GetColumn(static_cast<size_t>(*orig_col));
        if (col_def.IsUnsigned() || (col_def.Type() != ValueType::kInt64 &&
                                     col_def.Type() != ValueType::kDate)) {
          continue;
        }
        slot_t target_col = *orig_col;
        if (!proj.empty()) {
          const auto pit = std::ranges::find(proj, *orig_col);
          if (pit == proj.end()) {
            continue;
          }
          target_col = static_cast<slot_t>(std::distance(proj.begin(), pit));
        }
        ScanRuntimeFilter injected{
            .group = erf.group,
            .column = target_col,
            .type = col_def.Type(),
        };
        if (!binding.enabled()) {
          binding = std::move(injected);
        } else if (binding.extra.size() < 7) {
          binding.extra.push_back(std::move(injected));
        }
      }
    }
    const std::vector<Expression>* load_preds_ptr = &local_predicates[idx];
    std::vector<Expression> filtered_local_preds;
    if (direct_base_scan && exact_in_source_expr != nullptr &&
        exact_in_filter != nullptr && exact_in_filter->has_dense_bits() &&
        exact_in_filter->DistinctKeys() >= 4096 &&
        (binding.group == exact_in_filter ||
         std::ranges::any_of(binding.extra, [&](const ScanRuntimeFilter& ext) {
           return ext.group == exact_in_filter;
         }))) {
      filtered_local_preds.reserve(local_predicates[idx].size());
      for (const Expression& lp : local_predicates[idx]) {
        if (lp.get() != exact_in_source_expr) {
          filtered_local_preds.push_back(lp);
        }
      }
      load_preds_ptr = &filtered_local_preds;
    }

    const bool allow_col =
        columnar_output && !has_nested_join && !has_ordered_join;
    bool allow_star_fact_col = false;
    if (!allow_col && columnar_output && relations.size() >= 3 &&
        relations.size() <= 9 && !has_nested_join && !has_ordered_join &&
        plain_inner_sources && !selects_star && base_sources[idx] &&
        !ReusesBaseRelation(context, statement.Sources()[idx])) {
      if (auto tbl = context.GetTable(statement.Sources()[idx].table);
          tbl.HasValue() && tbl.Value()->BackingColumnarRowCount() >= 262144) {
        allow_star_fact_col = true;
      }
    }
    const bool allow_pushed = allow_col && outer == nullptr &&
                              *where_fully_applied && join_residual.empty() &&
                              pushed_projection != nullptr &&
                              pushed_projection_applied != nullptr;
    bool call_pushed_applied = false;
    ASSIGN_OR_RETURN(
        Relation, loaded_rel,
        (LoadSource(context, statement.Sources()[idx], outer, ctes,
                    &projections[idx], load_preds_ptr, &binding, nullptr,
                    allow_col || allow_star_fact_col,
                    allow_pushed ? pushed_projection : nullptr,
                    allow_pushed ? &call_pushed_applied : nullptr)));

    relations[idx] = std::move(loaded_rel);
    loaded[idx] = true;
    RETURN_IF_FAIL(relations[idx].GetStatus());
    if (!post_load_exists_predicates[idx].empty() &&
        relations[idx].TotalRows() > 0) {
      std::vector<Expression> ordered_exists = post_load_exists_predicates[idx];
      std::ranges::stable_sort(
          ordered_exists, [](const Expression& a, const Expression& b) {
            const bool a_simple = a && a->Type() == TypeTag::kQueryExp;
            const bool b_simple = b && b->Type() == TypeTag::kQueryExp;
            return a_simple && !b_simple;
          });
      for (const Expression& ep : ordered_exists) {
        RETURN_IF_FAIL(
            FilterRelation(context, &relations[idx], {ep}, outer, ctes));
        if (relations[idx].TotalRows() == 0) {
          break;
        }
      }
      RETURN_IF_FAIL(relations[idx].GetStatus());
    }
    if (relations[idx].TotalRows() == 0) {
      Relation empty(context.execution_runtime());
      empty.schema = std::move(empty_input_schema);
      *where_fully_applied = true;
      if (pushed_projection_applied != nullptr) {
        *pushed_projection_applied = false;
      }
      if (auto* runtime = context.execution_runtime()) {
        runtime->empty_build_short_circuit = true;
        runtime->planning_ms += ElapsedMs(planning_begin);
      }
      return empty;
    }
    pushed_proj_applied_local = call_pushed_applied;
    if (direct_base_scan && load_preds_ptr->empty() &&
        post_load_exists_predicates[idx].empty() && binding.group != nullptr &&
        binding.extra.empty() &&
        binding.column < relations[idx].schema.ColumnCount() &&
        relations[idx].schema.GetColumn(binding.column).GetConstraint().ctype ==
            Constraint::kPrimaryKey &&
        !relations[idx].schema.GetColumn(binding.column).IsUnsigned() &&
        relations[idx].TotalRows() == binding.group->DistinctKeys() &&
        (binding.group->has_dense_bits() ||
         binding.group->ExactKeys() != nullptr)) {
      const uint64_t cache_key = (static_cast<uint64_t>(idx) << 32) |
                                 static_cast<uint64_t>(binding.column);
      CachedDriverFilter& entry = driver_filter_cache[cache_key];
      entry.valid = true;
      entry.filter = binding.group;
      entry.observed_min = binding.group->Lo();
      entry.observed_max = binding.group->Hi();
      entry.saw_null = false;
      entry.cand_exact = true;
      entry.distinct_keys = binding.group->DistinctKeys();
    }
    propagate_small_domain(idx);
  }

  // Pick the best starting table using greedy join simulation.
  const bool legacy_planner =
      ::tinylamb::platform::EnvTruthy("TINYLAMB_LEGACY_PLANNER");
  std::unordered_map<const Relation*, std::vector<JoinKeyFrequencyMaps>>
      frequency_cache;
  std::unordered_map<uint64_t, size_t> sim_pair_cache;
  const auto rel_row_count = [&](size_t r) -> size_t {
    return relations[r].TotalRows();
  };
  const auto estimate_sim_pair = [&](size_t u,
                                     size_t v) -> std::optional<size_t> {
    if (legacy_planner || relations.size() > 16 || relations[u].HasSpill() ||
        relations[v].HasSpill()) {
      return std::nullopt;
    }
    const size_t lo = std::min(u, v);
    const size_t hi = std::max(u, v);
    const uint64_t key =
        (static_cast<uint64_t>(lo) << 32U) | static_cast<uint64_t>(hi);
    if (const auto it = sim_pair_cache.find(key); it != sim_pair_cache.end()) {
      return it->second;
    }
    std::vector<Expression> pair_preds;
    for (const PredicateInfo& p : predicates) {
      if (!p.resolved || p.contains_query || p.sources.size() != 2 ||
          !p.sources.contains(lo) || !p.sources.contains(hi)) {
        continue;
      }
      if (IsColumnEqualityPredicate(p.expression)) {
        pair_preds.push_back(p.expression);
      }
    }
    if (pair_preds.empty()) {
      return std::nullopt;
    }
    const size_t est = EstimateJoinRowsCached(relations[lo], relations[hi],
                                              pair_preds, &frequency_cache);
    sim_pair_cache.emplace(key, est);
    return est;
  };
  {
    ASSIGN_OR_RETURN(std::optional<Relation>, count_only,
                     (TryBuildCountOnlyInnerEquijoin(
                         context, statement, outer, where_fully_applied,
                         columnar_output, relations, predicates,
                         local_predicates, post_load_exists_predicates,
                         &join_residual, planning_begin, join_estimate_ms)));
    if (count_only.has_value()) {
      return std::move(*count_only);
    }
  }
  size_t first = 0;
  size_t best_peak = std::numeric_limits<size_t>::max();
  size_t best_total_sim = std::numeric_limits<size_t>::max();
  size_t best_start_rows = std::numeric_limits<size_t>::max();
  for (size_t start = 0; start < relations.size(); ++start) {
    size_t sim_current = rel_row_count(start);
    size_t sim_peak = sim_current;
    size_t sim_total = 0;
    std::unordered_set<size_t> sim_joined{start};
    std::unordered_set<size_t> sim_remaining;
    sim_remaining.reserve(relations.size());
    for (size_t i = 0; i < relations.size(); ++i) {
      if (i != start) {
        sim_remaining.insert(i);
      }
    }
    while (!sim_remaining.empty()) {
      size_t sim_next = *sim_remaining.begin();
      size_t sim_est = std::numeric_limits<size_t>::max();
      bool sim_next_equijoin = false;
      bool sim_next_connected = false;
      for (size_t cand : sim_remaining) {
        std::unordered_set<size_t> after = sim_joined;
        after.insert(cand);
        size_t app_count = 0;
        bool has_equi = false;
        for (const PredicateInfo& p : predicates) {
          if (!p.resolved || p.contains_query || p.sources.size() < 2 ||
              !p.sources.contains(cand) || !IsSubset(p.sources, after)) {
            continue;
          }
          ++app_count;
          if (!has_equi && IsColumnEqualityPredicate(p.expression)) {
            has_equi = true;
          }
        }
        const bool connected = app_count > 0;
        const size_t cand_rows = rel_row_count(cand);
        const size_t max_prod = SaturatingMul(sim_current, cand_rows);
        size_t est = max_prod;
        if (has_equi) {
          if (sim_current == 0 || cand_rows == 0) {
            est = 0;
          } else {
            bool used_pair_est = false;
            size_t best_pair_bound = max_prod;
            for (size_t u : sim_joined) {
              const std::optional<size_t> pair_est = estimate_sim_pair(u, cand);
              if (!pair_est.has_value()) {
                continue;
              }
              used_pair_est = true;
              if (sim_joined.size() == 1) {
                best_pair_bound = std::min(best_pair_bound, *pair_est);
              } else {
                const size_t u_rows = std::max<size_t>(1, rel_row_count(u));
                const double fanout = static_cast<double>(*pair_est) /
                                      static_cast<double>(u_rows);
                const double scaled = static_cast<double>(sim_current) * fanout;
                const size_t bounded = scaled >= static_cast<double>(max_prod)
                                           ? max_prod
                                           : static_cast<size_t>(scaled + 0.5);
                best_pair_bound = std::min(best_pair_bound, bounded);
              }
            }
            est = used_pair_est ? best_pair_bound
                                : std::min(sim_current, cand_rows);
          }
        }
        const bool cheaper =
            est < sim_est ||
            (est == sim_est && cand_rows < rel_row_count(sim_next));
        if ((has_equi && !sim_next_equijoin) ||
            (has_equi == sim_next_equijoin &&
             ((connected && !sim_next_connected) ||
              (connected == sim_next_connected && cheaper)))) {
          sim_next = cand;
          sim_est = est;
          sim_next_equijoin = has_equi;
          sim_next_connected = connected;
        }
      }
      sim_current = sim_est;
      sim_peak = std::max(sim_peak, sim_current);
      sim_total = SaturatingAdd(sim_total, sim_current);
      sim_joined.insert(sim_next);
      sim_remaining.erase(sim_next);
    }
    const size_t start_rows = rel_row_count(start);
    if (sim_peak < best_peak ||
        (sim_peak == best_peak &&
         (sim_total < best_total_sim ||
          (sim_total == best_total_sim && start_rows < best_start_rows)))) {
      best_peak = sim_peak;
      best_total_sim = sim_total;
      best_start_rows = start_rows;
      first = start;
    }
  }
  std::vector<Schema> initial_schemas;
  initial_schemas.reserve(relations.size());
  for (const Relation& rel : relations) {
    initial_schemas.push_back(rel.schema);
  }
  Relation result = std::move(relations[first]);
  frequency_cache.erase(&relations[first]);
  std::unordered_set<size_t> joined{first};
  std::unordered_set<size_t> remaining;
  for (size_t i = 0; i < relations.size(); ++i) {
    if (i != first) {
      remaining.insert(i);
    }
  }
  const auto collect_deduped_applicable =
      [&](size_t target_rel, const std::unordered_set<size_t>& after_set,
          std::vector<Expression>* out_applicable, bool mark) {
        struct SeenTargetEquality {
          size_t target_col{0};
          size_t other_rel{0};
          size_t other_col{0};
        };
        std::vector<SeenTargetEquality> seen_target_cols;
        const Schema& target_schema =
            relations[target_rel].schema.ColumnCount() > 0
                ? relations[target_rel].schema
                : initial_schemas[target_rel];
        std::unordered_map<uint64_t, size_t> uf_node_id;
        std::vector<size_t> uf_parent;
        const auto uf_get = [&](size_t r, size_t col) -> size_t {
          const uint64_t k =
              (static_cast<uint64_t>(r) << 32) | static_cast<uint64_t>(col);
          auto [it, ins] = uf_node_id.emplace(k, uf_parent.size());
          if (ins) {
            uf_parent.push_back(it->second);
          }
          return it->second;
        };
        const auto uf_find = [&](size_t x) -> size_t {
          while (uf_parent[x] != x) {
            uf_parent[x] = uf_parent[uf_parent[x]];
            x = uf_parent[x];
          }
          return x;
        };
        if (!transitive_filter_disabled) {
          for (const PredicateInfo& p : predicates) {
            if (!p.resolved || p.contains_query || p.sources.size() != 2 ||
                p.sources.contains(target_rel) ||
                !IsColumnEqualityPredicate(p.expression) ||
                p.expression->AsBinaryExpression().Op() !=
                    BinaryOperation::kEquals) {
              continue;
            }
            auto sit = p.sources.begin();
            const size_t r0 = *sit++;
            const size_t r1 = *sit;
            if (!after_set.contains(r0) || !after_set.contains(r1)) {
              continue;
            }
            const Schema& s0 = relations[r0].schema.ColumnCount() > 0
                                   ? relations[r0].schema
                                   : initial_schemas[r0];
            const Schema& s1 = relations[r1].schema.ColumnCount() > 0
                                   ? relations[r1].schema
                                   : initial_schemas[r1];
            const BinaryExpression& pbin = p.expression->AsBinaryExpression();
            const ColumnName& pl = pbin.Left()->AsColumnValue().GetColumnName();
            const ColumnName& pr =
                pbin.Right()->AsColumnValue().GetColumnName();
            const auto l0 = LocalColumnOffset(s0, pl);
            const auto r0o = LocalColumnOffset(s0, pr);
            const auto l1 = LocalColumnOffset(s1, pl);
            const auto r1o = LocalColumnOffset(s1, pr);
            std::optional<size_t> c0;
            std::optional<size_t> c1;
            if (l0.has_value() && r1o.has_value() && !r0o.has_value() &&
                !l1.has_value()) {
              c0 = static_cast<size_t>(*l0);
              c1 = static_cast<size_t>(*r1o);
            } else if (r0o.has_value() && l1.has_value() && !l0.has_value() &&
                       !r1o.has_value()) {
              c0 = static_cast<size_t>(*r0o);
              c1 = static_cast<size_t>(*l1);
            }
            if (!c0.has_value() || !c1.has_value()) {
              continue;
            }
            const Column& col0 = s0.GetColumn(*c0);
            const Column& col1 = s1.GetColumn(*c1);
            if ((col0.Type() != ValueType::kInt64 &&
                 col0.Type() != ValueType::kDate) ||
                col0.Type() != col1.Type() || col0.IsUnsigned() ||
                col1.IsUnsigned() || col0.IsInterval() || col1.IsInterval()) {
              continue;
            }
            const size_t ra = uf_find(uf_get(r0, *c0));
            const size_t rb = uf_find(uf_get(r1, *c1));
            if (ra != rb) {
              uf_parent[rb] = ra;
            }
          }
        }
        for (const PredicateInfo& predicate : predicates) {
          if (!predicate.resolved || predicate.contains_query ||
              predicate.sources.size() < 2 ||
              !predicate.sources.contains(target_rel) ||
              !IsSubset(predicate.sources, after_set)) {
            continue;
          }
          if (mark) {
            mark_applied(predicate.expression);
          }
          if (!transitive_filter_disabled && predicate.sources.size() == 2 &&
              IsColumnEqualityPredicate(predicate.expression) &&
              predicate.expression->AsBinaryExpression().Op() ==
                  BinaryOperation::kEquals) {
            size_t other_rel = *predicate.sources.begin();
            if (other_rel == target_rel) {
              other_rel = *std::next(predicate.sources.begin());
            }
            const Schema& other_schema =
                relations[other_rel].schema.ColumnCount() > 0
                    ? relations[other_rel].schema
                    : initial_schemas[other_rel];
            const BinaryExpression& bin =
                predicate.expression->AsBinaryExpression();
            const ColumnName& lhs = bin.Left()->AsColumnValue().GetColumnName();
            const ColumnName& rhs =
                bin.Right()->AsColumnValue().GetColumnName();
            const auto t_l = LocalColumnOffset(target_schema, lhs);
            const auto t_r = LocalColumnOffset(target_schema, rhs);
            const auto o_l = LocalColumnOffset(other_schema, lhs);
            const auto o_r = LocalColumnOffset(other_schema, rhs);
            std::optional<size_t> t_col;
            std::optional<size_t> o_col;
            if (t_l.has_value() && o_r.has_value() && !t_r.has_value() &&
                !o_l.has_value()) {
              t_col = t_l;
              o_col = o_r;
            } else if (t_r.has_value() && o_l.has_value() && !t_l.has_value() &&
                       !o_r.has_value()) {
              t_col = t_r;
              o_col = o_l;
            }
            if (t_col.has_value() && o_col.has_value()) {
              bool redundant = false;
              for (const SeenTargetEquality& prev : seen_target_cols) {
                if (prev.target_col != *t_col) {
                  continue;
                }
                if (prev.other_rel == other_rel && prev.other_col == *o_col) {
                  redundant = true;
                  break;
                }
                if (prev.other_rel != other_rel) {
                  const Schema& prev_schema =
                      relations[prev.other_rel].schema.ColumnCount() > 0
                          ? relations[prev.other_rel].schema
                          : initial_schemas[prev.other_rel];
                  const Column& prev_c = prev_schema.GetColumn(prev.other_col);
                  const Column& cur_c = other_schema.GetColumn(*o_col);
                  const Column& tgt_c = target_schema.GetColumn(*t_col);
                  if ((prev_c.Type() == ValueType::kInt64 ||
                       prev_c.Type() == ValueType::kDate) &&
                      prev_c.Type() == cur_c.Type() &&
                      prev_c.Type() == tgt_c.Type() && !prev_c.IsUnsigned() &&
                      !cur_c.IsUnsigned() && !tgt_c.IsUnsigned() &&
                      !prev_c.IsInterval() && !cur_c.IsInterval() &&
                      !tgt_c.IsInterval()) {
                    const auto it_a = uf_node_id.find(
                        (static_cast<uint64_t>(prev.other_rel) << 32) |
                        static_cast<uint64_t>(prev.other_col));
                    const auto it_b = uf_node_id.find(
                        (static_cast<uint64_t>(other_rel) << 32) |
                        static_cast<uint64_t>(*o_col));
                    if (it_a != uf_node_id.end() && it_b != uf_node_id.end() &&
                        uf_find(it_a->second) == uf_find(it_b->second)) {
                      redundant = true;
                    }
                  }
                  if (redundant) {
                    break;
                  }
                }
              }
              if (redundant) {
                continue;
              }
              seen_target_cols.push_back(
                  SeenTargetEquality{.target_col = *t_col,
                                     .other_rel = other_rel,
                                     .other_col = *o_col});
            }
          }
          out_applicable->push_back(predicate.expression);
        }
      };
  while (!remaining.empty()) {
    size_t next = *remaining.begin();
    size_t next_estimate = std::numeric_limits<size_t>::max();
    bool next_equijoin = false;
    bool next_connected = false;
    const auto has_equijoin = [&](size_t cand,
                                  const std::vector<Expression>& app) -> bool {
      return !app.empty() &&
             !EqualityKeys(result.schema, relations[cand].schema, app).empty();
    };
    const auto pick_better = [&](size_t candidate, bool cand_equijoin,
                                 bool cand_connected, size_t cand_estimate) {
      const bool cheaper =
          cand_estimate < next_estimate ||
          (cand_estimate == next_estimate &&
           relations[candidate].TotalRows() < relations[next].TotalRows());
      if ((cand_equijoin && !next_equijoin) ||
          (cand_equijoin == next_equijoin &&
           ((cand_connected && !next_connected) ||
            (cand_connected == next_connected && cheaper)))) {
        next = candidate;
        next_estimate = cand_estimate;
        next_equijoin = cand_equijoin;
        next_connected = cand_connected;
      }
    };
    for (size_t candidate : remaining) {
      if (remaining.size() == 1) {
        break;
      }
      std::unordered_set<size_t> after = joined;
      after.insert(candidate);
      std::vector<Expression> applicable;
      collect_deduped_applicable(candidate, after, &applicable, false);
      const auto estimate_begin = std::chrono::steady_clock::now();
      const size_t estimate =
          legacy_planner
              ? EstimateJoinRows(result, relations[candidate], applicable)
              : EstimateJoinRowsCached(result, relations[candidate], applicable,
                                       &frequency_cache);
      join_estimate_ms += ElapsedMs(estimate_begin);
      const bool connected = !applicable.empty();
      const bool equijoin = has_equijoin(candidate, applicable);
      pick_better(candidate, equijoin, connected, estimate);
    }

    std::unordered_set<size_t> after = joined;
    after.insert(next);
    std::vector<Expression> applicable;
    collect_deduped_applicable(next, after, &applicable, true);
    ASSIGN_OR_RETURN(
        Relation, result_r,
        (InnerJoin(context, std::move(result), std::move(relations[next]),
                   applicable, outer, ctes)));
    result = std::move(result_r);
    joined.insert(next);
    remaining.erase(next);
    const bool post_join_prune_disabled = ::tinylamb::platform::EnvTruthy(
        "TINYLAMB_DISABLE_POST_JOIN_DEAD_COL_PRUNE");
    const auto can_prune_inner_sources = [&]() {
      return outer == nullptr && !post_join_prune_disabled && !selects_star &&
             !statement.AsStruct() && !result.HasSpill() &&
             result.using_columns == nullptr && !statement.HasDistinctOn() &&
             !statement.ForUpdate() && !statement.Sources().empty() &&
             std::ranges::all_of(statement.Sources(),
                                 [](const auto& s) {
                                   return s.using_columns.empty() &&
                                          !s.is_lateral && !s.unnest &&
                                          !s.from_nested_join;
                                 }) &&
             HasUniqueSchemaColumnNames(result.schema);
    };
    if (!remaining.empty() && can_prune_inner_sources()) {
      SelectStatement future(statement);
      std::vector<SelectSource> rem_sources;
      rem_sources.reserve(remaining.size());
      for (size_t r = 0; r < statement.Sources().size(); ++r) {
        if (remaining.contains(r)) {
          rem_sources.push_back(statement.Sources()[r]);
        }
      }
      future.SetSources(std::move(rem_sources));
      std::vector<Expression> rem_preds;
      for (const PredicateInfo& p : predicates) {
        if (!p.resolved || !IsSubset(p.sources, joined)) {
          if (p.expression) {
            rem_preds.push_back(p.expression);
          }
        }
      }
      for (const Expression& jr : join_residual) {
        if (jr) {
          rem_preds.push_back(jr);
        }
      }
      if (!*where_fully_applied && statement.WhereClause()) {
        rem_preds.push_back(statement.WhereClause());
      }
      future.SetWhereClause(CombineConjuncts(rem_preds));
      std::vector<slot_t> live_cols = RequiredColumns(future, result.schema);
      if (live_cols.empty() && result.schema.ColumnCount() > 0) {
        live_cols.push_back(0);
      }
      if (live_cols.size() < result.schema.ColumnCount()) {
        RETURN_IF_FAIL(PruneRelationColumns(&result, live_cols));
      }
    }
  }
  if (!join_residual.empty()) {
    RETURN_IF_FAIL(
        FilterRelation(context, &result, join_residual, outer, ctes));
  }
  {
    const bool post_join_prune_disabled = ::tinylamb::platform::EnvTruthy(
        "TINYLAMB_DISABLE_POST_JOIN_DEAD_COL_PRUNE");
    const bool has_multi_source_join_predicate =
        std::ranges::any_of(predicates, [](const PredicateInfo& p) {
          return p.resolved && p.sources.size() >= 2;
        });
    if (outer == nullptr && !post_join_prune_disabled && relations.size() > 1 &&
        !selects_star && !statement.AsStruct() && !result.HasSpill() &&
        result.using_columns == nullptr && !statement.HasDistinctOn() &&
        !statement.ForUpdate() && has_multi_source_join_predicate &&
        std::ranges::all_of(statement.Sources(),
                            [](const auto& s) {
                              return s.using_columns.empty() && !s.is_lateral &&
                                     !s.unnest && !s.from_nested_join;
                            }) &&
        HasUniqueSchemaColumnNames(result.schema)) {
      SelectStatement final_future(statement);
      final_future.SetSources({});
      final_future.SetWhereClause(
          *where_fully_applied ? nullptr : statement.WhereClause());
      std::vector<slot_t> live_cols =
          RequiredColumns(final_future, result.schema);
      if (live_cols.empty() && result.schema.ColumnCount() > 0) {
        live_cols.push_back(0);
      }
      if (live_cols.size() < result.schema.ColumnCount()) {
        RETURN_IF_FAIL(PruneRelationColumns(&result, live_cols));
      }
    }
  }
  {
    size_t total_dead_rows = 0;
    for (const Relation& rel : relations) {
      total_dead_rows += rel.rows.size();
    }
    if (total_dead_rows >= 32768) {
      std::vector<std::pair<Row*, size_t>> ranges;
      ranges.reserve(relations.size());
      for (Relation& rel : relations) {
        if (!rel.rows.empty()) {
          ranges.emplace_back(rel.rows.data(), rel.rows.size());
        }
      }
      const size_t nw =
          ParallelWorkerCount(std::max<size_t>(1, total_dead_rows / 16384));
      if (nw > 1) {
        auto clear_shard = [&](size_t w) {
          const size_t lo = (total_dead_rows * w) / nw;
          const size_t hi = (total_dead_rows * (w + 1)) / nw;
          size_t base = 0;
          for (const auto& [ptr, len] : ranges) {
            const size_t next_base = base + len;
            if (next_base > lo && base < hi) {
              const size_t r_lo = lo > base ? lo - base : 0;
              const size_t r_hi = std::min(len, hi - base);
              for (size_t i = r_lo; i < r_hi; ++i) {
                std::vector<Value>().swap(ptr[i].values_);
              }
            }
            base = next_base;
          }
        };
        (void)RunParallelTasks(nw, clear_shard);
      }
      for (Relation& rel : relations) {
        std::vector<Row>().swap(rel.rows);
      }
    }
  }
  if (pushed_projection_applied != nullptr) {
    *pushed_projection_applied =
        pushed_proj_applied_local && join_residual.empty();
  }
  if (context.execution_runtime() != nullptr) {
    context.execution_runtime()->join_estimate_ms += join_estimate_ms;
    context.execution_runtime()->planning_ms +=
        ElapsedMs(planning_begin) - join_estimate_ms;
  }
  return result;
}

}  // namespace tinylamb::relational_detail
