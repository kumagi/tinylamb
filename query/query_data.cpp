/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "query_data.hpp"

#include <algorithm>
#include <cstddef>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "database/transaction_context.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/proto_schema.hpp"
#include "expression/rewrite.hpp"
#include "plan/plan.hpp"
#include "table/table.hpp"
#include "type/column_name.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"

namespace tinylamb {

namespace {

struct RewriteScope {
  std::unordered_set<std::string> relations;
  std::unordered_map<std::string, std::string> col_table_map;
  std::unordered_map<std::string, ValueType> col_types;
  std::unordered_set<std::string> ambiguous;
  std::vector<ColumnName> all_cols;
  std::unordered_set<std::string> proto_value_relations;
  std::unordered_map<std::string, std::string> expandable_proto_types;
  std::string* ambiguous_out{nullptr};

  [[nodiscard]] bool ExpandProto() const noexcept {
    return !expandable_proto_types.empty();
  }
};

auto FindRelation(const std::unordered_set<std::string>& relations,
                  const std::string& name) {
  if (const auto exact = relations.find(name); exact != relations.end()) {
    return exact;
  }
  return std::ranges::find_if(relations, [&](const std::string& r) {
    return IdentifierEquals(r, name);
  });
}

bool CanBindFieldPathBase(std::string_view column, const RewriteScope& sc) {
  const std::string lower = AsciiToLower(column);
  if (sc.ambiguous.contains(lower)) {
    return false;
  }
  const auto it = sc.col_types.find(lower);
  return it != sc.col_types.end() &&
         (it->second == ValueType::kVarChar ||
          it->second == ValueType::kStruct || it->second == ValueType::kNull);
}

Expression MakeGetFieldSafe(Expression base, std::string_view field) {
  return FunctionCallExp(
      "__get_field_safe",
      {std::move(base), ConstantValueExp(Value(std::string(field)))});
}

Expression ChainFieldReads(Expression current, std::string_view path,
                           bool skip_empty = false) {
  while (!path.empty()) {
    const size_t dot = path.find('.');
    const std::string_view part =
        dot == std::string_view::npos ? path : path.substr(0, dot);
    if (!skip_empty || !part.empty()) {
      current = MakeGetFieldSafe(std::move(current), part);
    }
    if (dot == std::string_view::npos) {
      break;
    }
    path.remove_prefix(dot + 1);
  }
  return current;
}

Expression MakeWholeRowStruct(const std::vector<ColumnName>& all_cols,
                              std::string_view rel) {
  std::vector<Expression> args;
  args.reserve(all_cols.size() * 2);
  for (const ColumnName& col : all_cols) {
    if (IdentifierEquals(col.schema, rel)) {
      args.push_back(ConstantValueExp(Value(std::string(col.name))));
      args.push_back(ColumnValueExp(col));
    }
  }
  return FunctionCallExp("__struct_json__", std::move(args));
}

template <typename MapFn>
Expression RebuildAggregate(const AggregateExpression& agg, MapFn&& map_sub,
                            const bool* changed, bool map_having = true) {
  Expression child = map_sub(agg.Child());
  Expression wf = map_sub(agg.WhereFilter());
  Expression hc =
      map_having ? map_sub(agg.HavingCondition()) : agg.HavingCondition();
  Expression sec = map_sub(agg.SecondaryArg());
  std::vector<WindowOrderTerm> order = agg.InnerOrderBy();
  for (WindowOrderTerm& t : order) {
    t.expression = map_sub(t.expression);
  }
  std::vector<Expression> trailing = agg.TrailingArgs();
  for (Expression& a : trailing) {
    a = map_sub(a);
  }
  std::vector<Expression> group_by = agg.InnerGroupBy();
  for (Expression& g : group_by) {
    g = map_sub(g);
  }
  if (!*changed) {
    return nullptr;
  }
  auto fresh = std::make_shared<AggregateExpression>(
      agg.GetType(), std::move(child), agg.Distinct());
  fresh->SetNullHandling(agg.GetNullHandling());
  if (agg.Having() != AggregateHavingModifier::kNone) {
    fresh->SetHaving(agg.Having(), std::move(hc));
  }
  if (!order.empty()) {
    fresh->SetInnerOrderBy(std::move(order));
  }
  if (agg.InnerLimit().has_value()) {
    fresh->SetInnerLimit(agg.InnerLimit());
  }
  if (sec) {
    fresh->SetSecondaryArg(std::move(sec));
  }
  if (!trailing.empty()) {
    fresh->SetTrailingArgs(std::move(trailing));
  }
  if (wf) {
    fresh->SetWhereFilter(std::move(wf));
  }
  if (!agg.ArrayElementSqlType().empty()) {
    fresh->SetArrayElementSqlType(agg.ArrayElementSqlType());
  }
  if (!group_by.empty()) {
    fresh->SetInnerGroupBy(std::move(group_by));
  }
  return fresh;
}

template <typename LeafFn, typename SkipFn>
Expression RewriteTreeWithAggs(const Expression& expr, const SkipFn& skip,
                               const LeafFn& leaf) {
  if (!expr || skip(expr)) {
    return expr;
  }
  if (expr->Type() == TypeTag::kColumnValue) {
    Expression mapped = leaf(expr->AsColumnValue().GetColumnName());
    return mapped ? mapped : expr;
  }
  if (expr->Type() == TypeTag::kAggregateExp) {
    bool changed = false;
    auto map_sub = [&](const Expression& sub) -> Expression {
      if (!sub) {
        return sub;
      }
      Expression mapped = RewriteTreeWithAggs(sub, skip, leaf);
      if (mapped.get() != sub.get()) {
        changed = true;
      }
      return mapped;
    };
    Expression rebuilt =
        RebuildAggregate(expr->AsAggregateExpression(), map_sub, &changed);
    return rebuilt ? rebuilt : expr;
  }
  std::vector<Expression> children = ExpressionChildren(expr);
  bool changed = false;
  for (Expression& child : children) {
    if (!child) {
      continue;
    }
    Expression mapped = RewriteTreeWithAggs(child, skip, leaf);
    if (mapped.get() != child.get()) {
      changed = true;
      child = std::move(mapped);
    }
  }
  return changed ? WithExpressionChildren(expr, std::move(children)) : expr;
}

// Rewrites dotted column-qualified and proto-value-table field references into
// chained __get_field_safe calls over the base column.
Expression BindColumnQualifiedFieldReads(const Expression& expr,
                                         const RewriteScope& sc) {
  const auto skip = [&](const Expression& e) {
    if (e->Type() != TypeTag::kFunctionCallExp ||
        e->AsFunctionCallExpression().FuncName() != "__get_field_safe") {
      return false;
    }
    const auto& args = e->AsFunctionCallExpression().Args();
    return !args.empty() && args[0] &&
           args[0]->Type() == TypeTag::kColumnValue &&
           FindRelation(sc.proto_value_relations,
                        args[0]->AsColumnValue().GetColumnName().schema) !=
               sc.proto_value_relations.end();
  };
  const auto leaf = [&](const ColumnName& name) -> Expression {
    if (name.schema.empty() || name.name.empty() || name.name == "*") {
      return nullptr;
    }
    if (FindRelation(sc.relations, name.schema) != sc.relations.end()) {
      const auto proto_rel =
          FindRelation(sc.proto_value_relations, name.schema);
      if (proto_rel == sc.proto_value_relations.end()) {
        return nullptr;
      }
      std::string only_col;
      for (const auto& [col, rel] : sc.col_table_map) {
        if (!IdentifierEquals(rel, name.schema)) {
          continue;
        }
        if (!only_col.empty()) {
          return nullptr;
        }
        only_col = col;
      }
      if (only_col.empty() || IdentifierEquals(name.name, only_col)) {
        return nullptr;
      }
      return ChainFieldReads(ColumnValueExp(ColumnName(*proto_rel, only_col)),
                             name.name);
    }
    const size_t dot = name.schema.find('.');
    const std::string head =
        dot == std::string::npos ? name.schema : name.schema.substr(0, dot);
    if (!CanBindFieldPathBase(head, sc)) {
      return nullptr;
    }
    const auto it = sc.col_table_map.find(AsciiToLower(head));
    if (it == sc.col_table_map.end()) {
      return nullptr;
    }
    Expression cur = ColumnValueExp(ColumnName(it->second, head));
    if (dot != std::string::npos) {
      cur = ChainFieldReads(std::move(cur),
                            std::string_view(name.schema).substr(dot + 1),
                            /*skip_empty=*/true);
    }
    return ChainFieldReads(std::move(cur), name.name, /*skip_empty=*/true);
  };
  return RewriteTreeWithAggs(expr, skip, leaf);
}

Expression BindFieldPaths(const Expression& exp, const RewriteScope& sc) {
  return RewriteTreeWithAggs(
      exp, [](const Expression&) { return false; },
      [&](const ColumnName& name) -> Expression {
        if (name.schema.empty() || name.name.empty() || name.name == "*" ||
            FindRelation(sc.relations, name.schema) != sc.relations.end() ||
            !CanBindFieldPathBase(name.schema, sc)) {
          return nullptr;
        }
        const auto it = sc.col_table_map.find(AsciiToLower(name.schema));
        if (it == sc.col_table_map.end()) {
          return nullptr;
        }
        return ChainFieldReads(
            ColumnValueExp(ColumnName(it->second, name.schema)), name.name);
      });
}

// Single-level SELECT-list alias inlining for QUALIFY; base columns win.
Expression InlineSelectAliases(
    const Expression& expression,
    const std::unordered_map<std::string, Expression>& aliases,
    const std::unordered_map<std::string, std::string>& col_table_map) {
  if (!expression || expression->Type() == TypeTag::kQueryExp) {
    return expression;
  }
  if (expression->Type() == TypeTag::kColumnValue) {
    const ColumnName& name = expression->AsColumnValue().GetColumnName();
    if (!name.schema.empty() || name.name == "*") {
      return expression;
    }
    const std::string lower = AsciiToLower(name.name);
    if (col_table_map.contains(lower)) {
      return expression;
    }
    const auto found = aliases.find(lower);
    return found != aliases.end() ? found->second : expression;
  }
  std::vector<Expression> children = ExpressionChildren(expression);
  bool changed = false;
  for (Expression& child : children) {
    if (!child) {
      continue;
    }
    Expression mapped = InlineSelectAliases(child, aliases, col_table_map);
    if (mapped != child) {
      changed = true;
      child = std::move(mapped);
    }
  }
  return changed ? WithExpressionChildren(expression, std::move(children))
                 : expression;
}

const std::vector<ProtoFieldSchema>* ExpandableProtoFieldsFor(
    const std::string& proto_type_name) {
  if (proto_type_name.empty()) {
    return nullptr;
  }
  const auto* fields = FindProtoMessageFields(proto_type_name);
  if (fields == nullptr || fields->empty() ||
      std::ranges::any_of(*fields, &ProtoFieldSchema::is_message)) {
    return nullptr;
  }
  return fields;
}

std::string LookupExpandedProtoTypeForRelation(
    std::string_view relation,
    const std::unordered_map<std::string, std::string>& expandable_proto_types,
    const std::vector<ProtoFieldSchema>** fields_out) {
  for (const auto& [rel_name, proto_type] : expandable_proto_types) {
    if (!IdentifierEquals(rel_name, relation)) {
      continue;
    }
    if (const auto* fields = ExpandableProtoFieldsFor(proto_type)) {
      if (fields_out != nullptr) {
        *fields_out = fields;
      }
      return proto_type;
    }
  }
  return {};
}

struct ProtoValueTableKey {
  uint64_t catalog_id{0};
  std::string table_lower;
  bool operator==(const ProtoValueTableKey&) const = default;
};

struct ProtoValueTableKeyHash {
  size_t operator()(const ProtoValueTableKey& k) const noexcept {
    return std::hash<uint64_t>{}(k.catalog_id) ^
           (std::hash<std::string>{}(k.table_lower) * 0x9e3779b97f4a7c15ULL);
  }
};

struct ProtoValueTableRegistry {
  std::mutex mu;
  std::unordered_map<ProtoValueTableKey, std::string, ProtoValueTableKeyHash>
      entries;
};

ProtoValueTableRegistry& SharedProtoValueTableRegistry() {
  static auto* registry = new ProtoValueTableRegistry();
  return *registry;
}

Status ResolveExpression(Expression& exp, const RewriteScope& sc) {
  if (!exp) {
    return Status::kSuccess;
  }
  if (exp->Type() == TypeTag::kColumnValue) {
    auto& cv = exp->AsColumnValue();
    const ColumnName& col = cv.GetColumnName();
    if (!col.schema.empty()) {
      const auto rel = FindRelation(sc.relations, col.schema);
      if (rel == sc.relations.end()) {
        return StatusError(StatusCode::kNotExists,
                           "relation not found: " + col.schema);
      }
      if (!sc.ExpandProto() && col.name != "*") {
        bool has_known = false;
        bool exists = false;
        const size_t dot = col.name.find('.');
        const std::string_view root =
            dot == std::string::npos
                ? std::string_view(col.name)
                : std::string_view(col.name).substr(0, dot);
        for (const ColumnName& known : sc.all_cols) {
          if (!IdentifierEquals(known.schema, col.schema)) {
            continue;
          }
          has_known = true;
          if (IdentifierEquals(known.name, col.name) ||
              IdentifierEquals(known.name, root)) {
            exists = true;
            break;
          }
        }
        if (has_known && !exists) {
          return StatusError(
              StatusCode::kNotExists,
              "column not found: " + col.schema + "." + col.name);
        }
      }
      cv.SetSchemaName(*rel);
      return Status::kSuccess;
    }
    const std::string lower = AsciiToLower(col.name);
    if (sc.ambiguous.contains(lower)) {
      if (sc.ambiguous_out != nullptr && sc.ambiguous_out->empty()) {
        *sc.ambiguous_out = col.name;
      }
      return Status::kAmbiguousQuery;
    }
    if (const auto it = sc.col_table_map.find(lower);
        it != sc.col_table_map.end()) {
      cv.SetSchemaName(it->second);
      return Status::kSuccess;
    }
    if (FindRelation(sc.relations, col.name) != sc.relations.end()) {
      exp = MakeWholeRowStruct(sc.all_cols, col.name);
      return Status::kSuccess;
    }
    if (sc.ExpandProto() && sc.all_cols.size() == 1 && col.name != "*") {
      exp = MakeGetFieldSafe(ColumnValueExp(sc.all_cols.front()), col.name);
      return Status::kSuccess;
    }
    return StatusError(StatusCode::kNotExists, "column not found: " + col.name);
  }
  switch (exp->Type()) {
    case TypeTag::kBinaryExp:
    case TypeTag::kUnaryExp:
    case TypeTag::kCaseExp:
    case TypeTag::kInExp:
    case TypeTag::kFunctionCallExp:
    case TypeTag::kCastExp:
    case TypeTag::kArrayExp:
      break;
    case TypeTag::kAggregateExp: {
      const AggregateExpression& src = exp->AsAggregateExpression();
      const Expression& child = src.Child();
      if (!child || (child->Type() == TypeTag::kColumnValue &&
                     child->AsColumnValue().GetColumnName().name == "*")) {
        return Status::kSuccess;
      }
      Status err = Status::kSuccess;
      bool changed = true;
      auto map_sub = [&](const Expression& in) -> Expression {
        if (!in || !err.ok()) {
          return in;
        }
        Expression out = in;
        err = ResolveExpression(out, sc);
        return out;
      };
      Expression rebuilt = RebuildAggregate(src, map_sub, &changed,
                                            /*map_having=*/false);
      RETURN_IF_FAIL(err);
      exp = std::move(rebuilt);
      return Status::kSuccess;
    }
    default:
      return Status::kSuccess;
  }
  std::vector<Expression> children = ExpressionChildren(exp);
  bool changed = false;
  for (Expression& child : children) {
    const Expression before = child;
    RETURN_IF_FAIL(ResolveExpression(child, sc));
    changed |= before != child;
  }
  if (changed) {
    exp = WithExpressionChildren(exp, std::move(children));
  }
  return Status::kSuccess;
}

Status ResolveSelect(std::vector<NamedExpression>& select,
                     const RewriteScope& sc) {
  const auto insert_proto_fields =
      [&](std::vector<NamedExpression>::iterator pos, const ColumnName& base,
          const std::vector<ProtoFieldSchema>& fields) {
        for (const ProtoFieldSchema& f : fields) {
          pos = select.insert(
              pos, NamedExpression(
                       f.name, MakeGetFieldSafe(ColumnValueExp(base), f.name)));
          ++pos;
        }
        return pos;
      };
  const auto try_proto_star = [&](const std::vector<ColumnName>& cols)
      -> const std::vector<ProtoFieldSchema>* {
    if (cols.size() != 1) {
      return nullptr;
    }
    const std::vector<ProtoFieldSchema>* fields = nullptr;
    if (!LookupExpandedProtoTypeForRelation(cols.front().schema,
                                            sc.expandable_proto_types, &fields)
             .empty() &&
        fields != nullptr &&
        (cols.front().name == "$expr0" ||
         IdentifierEquals(cols.front().name, fields->front().name))) {
      return fields;
    }
    return nullptr;
  };
  for (auto it = select.begin(); it != select.end();) {
    if (it->expression->Type() == TypeTag::kColumnValue) {
      const ColumnName col = it->expression->AsColumnValue().GetColumnName();
      if (col.name == "*") {
        std::vector<ColumnName> matched;
        const std::vector<ColumnName>* cols = &sc.all_cols;
        if (!col.schema.empty()) {
          for (const ColumnName& c : sc.all_cols) {
            if (IdentifierEquals(c.schema, col.schema)) {
              matched.push_back(c);
            }
          }
          if (matched.empty()) {
            if (sc.ambiguous_out != nullptr) {
              *sc.ambiguous_out = col.schema;
            }
            return StatusError(StatusCode::kNotExists,
                               "relation not found: " + col.schema);
          }
          cols = &matched;
        }
        it = select.erase(it);
        if (const auto* fields = try_proto_star(*cols)) {
          it = insert_proto_fields(it, cols->front(), *fields);
        } else {
          for (const ColumnName& c : *cols) {
            it = select.insert(it, NamedExpression(c.name, ColumnValueExp(c)));
            ++it;
          }
        }
        continue;
      }
      if (col.schema.empty() && sc.all_cols.size() == 1 &&
          !sc.ambiguous.contains(AsciiToLower(col.name)) &&
          !sc.col_table_map.contains(AsciiToLower(col.name)) &&
          FindRelation(sc.relations, col.name) != sc.relations.end()) {
        if (std::string pt = LookupExpandedProtoTypeForRelation(
                col.name, sc.expandable_proto_types, nullptr);
            !pt.empty()) {
          it->expression = FunctionCallExp(
              "__struct_json__",
              {ConstantValueExp(Value(std::string(col.name))),
               FunctionCallExp("__value_table_proto_existing",
                               {ConstantValueExp(Value(std::move(pt))),
                                ColumnValueExp(sc.all_cols.front())})});
          ++it;
          continue;
        }
      }
    }
    RETURN_IF_FAIL(ResolveExpression(it->expression, sc));
    ++it;
  }
  const std::vector<ProtoFieldSchema>* single_fields = nullptr;
  if (sc.all_cols.size() == 1 && select.size() == 1 &&
      select.front().expression->Type() == TypeTag::kColumnValue &&
      select.front().expression->AsColumnValue().GetColumnName().name ==
          sc.all_cols.front().name &&
      !LookupExpandedProtoTypeForRelation(sc.all_cols.front().schema,
                                          sc.expandable_proto_types,
                                          &single_fields)
           .empty() &&
      single_fields != nullptr) {
    select.clear();
    (void)insert_proto_fields(select.end(), sc.all_cols.front(),
                              *single_fields);
  }
  return Status::kSuccess;
}

}  // namespace

Status QueryData::Rewrite(TransactionContext& ctx) {
  RewriteScope sc;
  sc.relations.insert(from_.begin(), from_.end());
  sc.ambiguous_out = &ambiguous_column_;
  std::unordered_map<std::string, size_t> rel_col_counts;
  const auto record_column = [&](const std::string& rel,
                                 const std::string& name, ValueType type) {
    sc.all_cols.emplace_back(rel, name);
    const std::string lower = AsciiToLower(name);
    if (sc.col_table_map.emplace(lower, rel).second) {
      sc.col_types.emplace(lower, type);
    } else {
      sc.ambiguous.emplace(lower);
    }
  };
  const auto record_schema = [&](const std::string& rel, const Schema& schema) {
    rel_col_counts[rel] = (schema.ColumnCount() == 1 &&
                           schema.GetColumn(0).Type() != ValueType::kVarChar &&
                           schema.GetColumn(0).Type() != ValueType::kNull)
                              ? 2
                              : schema.ColumnCount();
    for (size_t i = 0; i < schema.ColumnCount(); ++i) {
      const Column& col = schema.GetColumn(i);
      record_column(rel, col.Name().name, col.Type());
    }
    if (const auto s = samples_.find(rel);
        s != samples_.end() && s->second.with_weight) {
      ++rel_col_counts[rel];
      record_column(rel, s->second.weight_alias, ValueType::kDouble);
    }
  };
  const auto physical_of = [&](const std::string& rel) -> const std::string& {
    const auto it = aliases_.find(rel);
    return it == aliases_.end() ? rel : it->second;
  };

  for (const auto& rel : from_) {
    const Schema* leaf = nullptr;
    if (const auto m = lifted_ctes_.cells.find(rel);
        m != lifted_ctes_.cells.end() && m->second != nullptr) {
      leaf = &m->second->schema;
    } else if (const auto r = lifted_ctes_.recursive.find(rel);
               r != lifted_ctes_.recursive.end()) {
      leaf = &r->second.output_schema;
    } else if (const auto d = derived_plans_.find(rel);
               d != derived_plans_.end() && d->second != nullptr) {
      leaf = &d->second->GetSchema();
    }
    if (leaf != nullptr) {
      record_schema(rel, *leaf);
      continue;
    }
    ASSIGN_OR_RETURN(std::shared_ptr<Table>, tbl,
                     ctx.GetTable(physical_of(rel)));
    record_schema(rel, tbl->GetSchema());
  }

  const auto apply_main = [&](auto&& fn) {
    for (auto& item : select_) {
      item.expression = fn(item.expression);
    }
    where_ = fn(where_);
    qualify_ = fn(qualify_);
    for (OuterJoinEdge& edge : outer_joins_) {
      edge.on_condition = fn(edge.on_condition);
    }
  };
  apply_main([&](const Expression& e) { return BindFieldPaths(e, sc); });
  for (auto& [_, sample] : samples_) {
    for (Expression& p : sample.partition_by) {
      p = BindFieldPaths(p, sc);
    }
  }

  const uint64_t catalog_id =
      ctx.GetCatalog() != nullptr ? ctx.GetCatalog()->CatalogInstanceId() : 0;
  for (const std::string& rel : from_) {
    if (const auto it = rel_col_counts.find(rel);
        it == rel_col_counts.end() || it->second != 1) {
      continue;
    }
    const std::string& phys = physical_of(rel);
    std::string proto_type;
    if (const auto it = proto_value_table_types_.find(rel);
        it != proto_value_table_types_.end()) {
      proto_type = it->second;
    } else if (const auto pit =
                   proto_value_table_types_.find(AsciiToLower(phys));
               pit != proto_value_table_types_.end()) {
      proto_type = pit->second;
    } else if (const auto reg = LookupProtoValueTable(catalog_id, phys)) {
      proto_type = *reg;
    }
    if (!proto_type.empty() && FindProtoMessageFields(proto_type) != nullptr) {
      sc.proto_value_relations.insert(rel);
      if (ExpandableProtoFieldsFor(proto_type) != nullptr) {
        sc.expandable_proto_types.emplace(rel, std::move(proto_type));
      }
    }
  }

  apply_main([&](const Expression& e) {
    return BindColumnQualifiedFieldReads(e, sc);
  });

  const auto check = [&](const Status& st) {
    return st == Status::kSuccess ? st
                                  : RecordAmbiguousColumn(st, sc.ambiguous);
  };
  for (Expression& order : order_expressions_) {
    if (order && order->Type() == TypeTag::kColumnValue) {
      const ColumnName& name = order->AsColumnValue().GetColumnName();
      if (name.schema.empty() && name.name.starts_with("$order")) {
        continue;
      }
      if (name.schema.empty() && name.name != "*" &&
          !sc.col_table_map.contains(AsciiToLower(name.name))) {
        for (const NamedExpression& sel : select_) {
          if (!sel.name.empty() && IdentifierEquals(sel.name, name.name)) {
            order = sel.expression;
            break;
          }
        }
      }
    }
    if (order) {
      order = BindColumnQualifiedFieldReads(BindFieldPaths(order, sc), sc);
    }
    RETURN_IF_FAIL(check(ResolveExpression(order, sc)));
  }
  RETURN_IF_FAIL(check(ResolveSelect(select_, sc)));
  RETURN_IF_FAIL(check(ResolveExpression(where_, sc)));
  if (qualify_) {
    std::unordered_map<std::string, Expression> aliases;
    for (const NamedExpression& sel : select_) {
      if (!sel.name.empty() && sel.expression) {
        aliases.emplace(AsciiToLower(sel.name), sel.expression);
      }
    }
    qualify_ = InlineSelectAliases(qualify_, aliases, sc.col_table_map);
  }
  RETURN_IF_FAIL(check(ResolveExpression(qualify_, sc)));
  for (OuterJoinEdge& edge : outer_joins_) {
    RETURN_IF_FAIL(check(ResolveExpression(edge.on_condition, sc)));
  }
  for (auto& [_, sample] : samples_) {
    for (Expression& p : sample.partition_by) {
      RETURN_IF_FAIL(check(ResolveExpression(p, sc)));
    }
  }
  return Status::kSuccess;
}

Status QueryData::RecordAmbiguousColumn(
    Status status, const std::unordered_set<std::string>& ambiguous_names) {
  if (status == Status::kAmbiguousQuery && ambiguous_column_.empty() &&
      ambiguous_names.size() == 1) {
    ambiguous_column_ = *ambiguous_names.begin();
  }
  return status;
}

void RegisterProtoValueTable(uint64_t catalog_instance_id,
                             std::string_view physical_table,
                             std::string_view proto_type_name) {
  if (physical_table.empty() || proto_type_name.empty()) {
    return;
  }
  ProtoValueTableRegistry& reg = SharedProtoValueTableRegistry();
  std::scoped_lock lk(reg.mu);
  reg.entries[ProtoValueTableKey{.catalog_id = catalog_instance_id,
                                 .table_lower = AsciiToLower(physical_table)}] =
      std::string(proto_type_name);
}

void UnregisterProtoValueTable(uint64_t catalog_instance_id,
                               std::string_view physical_table) {
  if (physical_table.empty()) {
    return;
  }
  ProtoValueTableRegistry& reg = SharedProtoValueTableRegistry();
  std::scoped_lock lk(reg.mu);
  reg.entries.erase(
      ProtoValueTableKey{.catalog_id = catalog_instance_id,
                         .table_lower = AsciiToLower(physical_table)});
}

std::optional<std::string> LookupProtoValueTable(
    uint64_t catalog_instance_id, std::string_view physical_table) {
  if (physical_table.empty()) {
    return std::nullopt;
  }
  ProtoValueTableRegistry& reg = SharedProtoValueTableRegistry();
  std::scoped_lock lk(reg.mu);
  const auto it = reg.entries.find(
      ProtoValueTableKey{.catalog_id = catalog_instance_id,
                         .table_lower = AsciiToLower(physical_table)});
  return it == reg.entries.end() ? std::nullopt
                                 : std::optional<std::string>(it->second);
}

std::string ExtractProtoValueTableTypeFromSelect(
    const SelectStatement& select, uint64_t catalog_instance_id,
    const std::unordered_map<std::string, std::string>* known_relations) {
  std::unordered_map<std::string, std::string> local_known;
  if (known_relations != nullptr) {
    local_known = *known_relations;
  }
  for (const auto& [cte_name, cte_stmt] : select.WithQueries()) {
    if (!cte_stmt) {
      continue;
    }
    if (std::string t = ExtractProtoValueTableTypeFromSelect(
            *cte_stmt, catalog_instance_id, &local_known);
        !t.empty()) {
      local_known[AsciiToLower(cte_name)] = std::move(t);
    }
  }
  for (const SelectSource& src : select.Sources()) {
    const std::string& rel = src.alias.empty() ? src.table : src.alias;
    if (rel.empty()) {
      continue;
    }
    const std::string rel_lower = AsciiToLower(rel);
    if (src.query != nullptr) {
      if (std::string t = ExtractProtoValueTableTypeFromSelect(
              *src.query, catalog_instance_id, &local_known);
          !t.empty()) {
        local_known[rel_lower] = std::move(t);
      }
      continue;
    }
    if (!src.table.empty() && !local_known.contains(rel_lower)) {
      const std::string phys =
          ResolveSessionTempTable(catalog_instance_id, src.table)
              .value_or(src.table);
      const std::string tbl_lower = AsciiToLower(src.table);
      if (const auto reg = LookupProtoValueTable(catalog_instance_id, phys)) {
        local_known[rel_lower] = *reg;
        local_known[tbl_lower] = *reg;
      } else if (const auto it = local_known.find(tbl_lower);
                 it != local_known.end()) {
        local_known[rel_lower] = it->second;
      }
    }
  }
  const SelectStatement* target = &select;
  if (select.GetSetOperationTree() != nullptr &&
      select.GetSetOperationTree()->first != nullptr) {
    target = select.GetSetOperationTree()->first.get();
  }
  if (target->SelectList().size() != 1 || !target->SelectList()[0].expression) {
    return {};
  }
  const Expression& expr = target->SelectList()[0].expression;
  if (expr->Type() == TypeTag::kFunctionCallExp) {
    const auto& fn = expr->AsFunctionCallExpression();
    if ((fn.FuncName() == "__proto_new" ||
         fn.FuncName() == "__value_table_proto" ||
         fn.FuncName() == "__value_table_proto_existing") &&
        !fn.Args().empty() && fn.Args()[0] &&
        fn.Args()[0]->Type() == TypeTag::kConstantValue &&
        fn.Args()[0]->AsConstantValue().GetValue().type ==
            ValueType::kVarChar) {
      return std::string(
          fn.Args()[0]->AsConstantValue().GetValue().AsStringView());
    }
  }
  if (expr->Type() == TypeTag::kColumnValue) {
    const ColumnName& col = expr->AsColumnValue().GetColumnName();
    if (col.schema.empty()) {
      if (const auto it = local_known.find(AsciiToLower(col.name));
          it != local_known.end()) {
        return it->second;
      }
      if (col.name == "*" && select.Sources().size() == 1) {
        const SelectSource& src = select.Sources().front();
        const std::string& rel = src.alias.empty() ? src.table : src.alias;
        if (const auto it = local_known.find(AsciiToLower(rel));
            it != local_known.end()) {
          return it->second;
        }
      }
    }
  }
  return {};
}

}  // namespace tinylamb
