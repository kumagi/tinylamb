/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/query_data.hpp"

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
namespace rg = std::ranges;
using TT = TypeTag;
using VT = ValueType;
using CN = ColumnName;
using NE = NamedExpression;
using Expr = Expression;
using SV = std::string_view;
using Str = std::string;
constexpr auto& IdEq = IdentifierEquals;
Str Low(SV s) { return AsciiToLower(s); }

struct RewriteScope {
  std::unordered_set<Str> relations;
  std::unordered_map<Str, Str> col_table_map;
  std::unordered_map<Str, VT> col_types;
  std::unordered_set<Str> ambiguous;
  std::vector<CN> all_cols;
  std::unordered_set<Str> proto_value_relations;
  std::unordered_set<Str> scalar_value_relations;
  std::unordered_map<Str, Str> expandable_proto_types;
  Str* ambiguous_out{nullptr};

  [[nodiscard]] bool ExpandProto() const noexcept {
    return !expandable_proto_types.empty();
  }
};

auto FindRelation(const std::unordered_set<Str>& rels, const Str& name) {
  if (const auto exact = rels.find(name); exact != rels.end()) {
    return exact;
  }
  return rg::find_if(rels, [&](const Str& r) { return IdEq(r, name); });
}

bool CanBindFieldPathBase(SV column, const RewriteScope& sc) {
  const Str lower = Low(column);
  if (sc.ambiguous.contains(lower)) {
    return false;
  }
  const auto it = sc.col_types.find(lower);
  return it != sc.col_types.end() &&
         (it->second == VT::kVarChar || it->second == VT::kStruct ||
          it->second == VT::kArray || it->second == VT::kNull);
}

Expr MakeGetFieldSafe(Expr base, SV field) {
  return FunctionCallExp(
      "__get_field_safe",
      {std::move(base), ConstantValueExp(Value(Str(field)))});
}

Expr ChainFieldReads(Expr cur, SV path, bool skip_empty = false) {
  while (!path.empty()) {
    const size_t dot = path.find('.');
    const SV part = dot == SV::npos ? path : path.substr(0, dot);
    if (!skip_empty || !part.empty()) {
      cur = MakeGetFieldSafe(std::move(cur), part);
    }
    if (dot == SV::npos) {
      break;
    }
    path.remove_prefix(dot + 1);
  }
  return cur;
}

Expr BindColPath(const RewriteScope& sc, SV base, SV tail,
                 bool skip_empty = false) {
  if (!CanBindFieldPathBase(base, sc)) {
    return nullptr;
  }
  const auto it = sc.col_table_map.find(Low(base));
  if (it == sc.col_table_map.end()) {
    return nullptr;
  }
  return ChainFieldReads(ColumnValueExp(CN(it->second, base)), tail,
                         skip_empty);
}

Expr MakeWholeRowStruct(const std::vector<CN>& all_cols, SV rel) {
  std::vector<Expr> args;
  args.reserve(all_cols.size() * 2);
  for (const CN& col : all_cols) {
    if (IdEq(col.schema, rel)) {
      args.push_back(ConstantValueExp(Value(Str(col.name))));
      args.push_back(ColumnValueExp(col));
    }
  }
  return FunctionCallExp("__struct_json__", std::move(args));
}

template <typename MapFn>
Expr RebuildAggregate(const AggregateExpression& agg, MapFn&& map_sub,
                      const bool* changed, bool map_having = true) {
  Expr child = map_sub(agg.Child());
  Expr wf = map_sub(agg.WhereFilter());
  Expr hc = map_having ? map_sub(agg.HavingCondition()) : agg.HavingCondition();
  Expr sec = map_sub(agg.SecondaryArg());
  auto order = agg.InnerOrderBy();
  for (WindowOrderTerm& t : order) {
    t.expression = map_sub(t.expression);
  }
  auto trailing = agg.TrailingArgs();
  for (Expr& a : trailing) {
    a = map_sub(a);
  }
  auto group_by = agg.InnerGroupBy();
  for (Expr& g : group_by) {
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
  fresh->SetInnerLimit(agg.InnerLimit());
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
  fresh->SetPartialMode(agg.GetPartialMode());
  return fresh;
}

template <typename LeafFn, typename SkipFn>
Expr RewriteTreeWithAggs(const Expr& expr, const SkipFn& skip,
                         const LeafFn& leaf) {
  if (!expr || skip(expr)) {
    return expr;
  }
  if (expr->Type() == TT::kColumnValue) {
    Expr mapped = leaf(expr->AsColumnValue().GetColumnName());
    return mapped ? mapped : expr;
  }
  if (expr->Type() == TT::kAggregateExp) {
    bool changed = false;
    auto map_sub = [&](const Expr& sub) -> Expr {
      if (!sub) {
        return sub;
      }
      Expr mapped = RewriteTreeWithAggs(sub, skip, leaf);
      changed |= mapped.get() != sub.get();
      return mapped;
    };
    Expr rebuilt =
        RebuildAggregate(expr->AsAggregateExpression(), map_sub, &changed);
    return rebuilt ? rebuilt : expr;
  }
  auto children = ExpressionChildren(expr);
  bool changed = false;
  for (Expr& child : children) {
    if (!child) {
      continue;
    }
    Expr mapped = RewriteTreeWithAggs(child, skip, leaf);
    if (mapped.get() != child.get()) {
      changed = true;
      child = std::move(mapped);
    }
  }
  return changed ? WithExpressionChildren(expr, std::move(children)) : expr;
}

Expr BindColumnQualifiedFieldReads(const Expr& expr, const RewriteScope& sc) {
  const auto skip = [&](const Expr& e) {
    if (e->Type() != TT::kFunctionCallExp ||
        e->AsFunctionCallExpression().FuncName() != "__get_field_safe") {
      return false;
    }
    const auto& args = e->AsFunctionCallExpression().Args();
    return !args.empty() && args[0] && args[0]->Type() == TT::kColumnValue &&
           FindRelation(sc.proto_value_relations,
                        args[0]->AsColumnValue().GetColumnName().schema) !=
               sc.proto_value_relations.end();
  };
  return RewriteTreeWithAggs(expr, skip, [&](const CN& name) -> Expr {
    if (name.schema.empty() || name.name.empty() || name.name == "*") {
      return nullptr;
    }
    if (const auto rel_it = FindRelation(sc.relations, name.schema);
        rel_it != sc.relations.end()) {
      if (const size_t dot = name.name.find('.'); dot != Str::npos) {
        const SV base = SV(name.name).substr(0, dot);
        const SV tail = SV(name.name).substr(dot + 1);
        for (const CN& c : sc.all_cols) {
          if (IdEq(c.schema, *rel_it) && IdEq(c.name, base)) {
            return ChainFieldReads(ColumnValueExp(c), tail, true);
          }
        }
      }
      const auto pr = FindRelation(sc.proto_value_relations, name.schema);
      if (pr == sc.proto_value_relations.end()) {
        return nullptr;
      }
      Str only_col;
      for (const auto& [col, rel] : sc.col_table_map) {
        if (!IdEq(rel, name.schema)) {
          continue;
        }
        if (!only_col.empty()) {
          return nullptr;
        }
        only_col = col;
      }
      if (only_col.empty() || IdEq(name.name, only_col)) {
        return nullptr;
      }
      return ChainFieldReads(ColumnValueExp(CN(*pr, only_col)), name.name);
    }
    const size_t dot = name.schema.find('.');
    const Str head =
        dot == Str::npos ? name.schema : name.schema.substr(0, dot);
    Expr cur = BindColPath(
        sc, head, dot == Str::npos ? SV{} : SV(name.schema).substr(dot + 1),
        true);
    return cur ? ChainFieldReads(std::move(cur), name.name, true) : nullptr;
  });
}

Expr BindFieldPaths(const Expr& exp, const RewriteScope& sc) {
  return RewriteTreeWithAggs(
      exp, [](const Expr&) { return false; },
      [&](const CN& name) -> Expr {
        if (name.schema.empty() || name.name.empty() || name.name == "*" ||
            FindRelation(sc.relations, name.schema) != sc.relations.end()) {
          return nullptr;
        }
        return BindColPath(sc, name.schema, name.name);
      });
}

Expr InlineSelectAliases(const Expr& expr,
                         const std::unordered_map<Str, Expr>& aliases,
                         const std::unordered_map<Str, Str>& col_table_map) {
  if (!expr || expr->Type() == TT::kQueryExp) {
    return expr;
  }
  if (expr->Type() == TT::kColumnValue) {
    const CN& name = expr->AsColumnValue().GetColumnName();
    if (!name.schema.empty() || name.name == "*") {
      return expr;
    }
    const Str lower = Low(name.name);
    if (col_table_map.contains(lower)) {
      return expr;
    }
    const auto found = aliases.find(lower);
    return found != aliases.end() ? found->second : expr;
  }
  auto children = ExpressionChildren(expr);
  bool changed = false;
  for (Expr& child : children) {
    if (!child) {
      continue;
    }
    Expr mapped = InlineSelectAliases(child, aliases, col_table_map);
    if (mapped != child) {
      changed = true;
      child = std::move(mapped);
    }
  }
  return changed ? WithExpressionChildren(expr, std::move(children)) : expr;
}

const std::vector<ProtoFieldSchema>* ExpandableProtoFieldsFor(
    const Str& proto_type_name) {
  if (proto_type_name.empty()) {
    return nullptr;
  }
  const auto* fields = FindProtoMessageFields(proto_type_name);
  return (fields == nullptr || fields->empty() ||
          rg::any_of(*fields, &ProtoFieldSchema::is_message))
             ? nullptr
             : fields;
}

Str LookupExpandedProtoTypeForRelation(
    SV relation, const std::unordered_map<Str, Str>& expandable_proto_types,
    const std::vector<ProtoFieldSchema>** fields_out) {
  for (const auto& [rel_name, proto_type] : expandable_proto_types) {
    if (IdEq(rel_name, relation)) {
      if (const auto* fields = ExpandableProtoFieldsFor(proto_type)) {
        if (fields_out != nullptr) {
          *fields_out = fields;
        }
        return proto_type;
      }
    }
  }
  return {};
}

struct ProtoValueTableKey {
  uint64_t catalog_id{0};
  Str table_lower;
  bool operator==(const ProtoValueTableKey&) const = default;
};

struct ProtoValueTableKeyHash {
  size_t operator()(const ProtoValueTableKey& k) const noexcept {
    return std::hash<uint64_t>{}(k.catalog_id) ^
           (std::hash<Str>{}(k.table_lower) * 0x9e3779b97f4a7c15ULL);
  }
};

struct ProtoValueTableRegistry {
  std::mutex mu;
  std::unordered_map<ProtoValueTableKey, Str, ProtoValueTableKeyHash> entries;
};

ProtoValueTableRegistry& SharedProtoValueTableRegistry() {
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory): avoid teardown-order race.
  static auto* registry = new ProtoValueTableRegistry();
  return *registry;
}

template <typename Fn>
auto WithProtoRegistry(uint64_t catalog_id, SV physical_table, Fn&& fn) {
  ProtoValueTableRegistry& registry = SharedProtoValueTableRegistry();
  std::scoped_lock lk(registry.mu);
  return fn(registry.entries,
            ProtoValueTableKey{.catalog_id = catalog_id,
                               .table_lower = Low(physical_table)});
}

Status ResolveExpression(Expr& exp, const RewriteScope& sc) {
  if (!exp) {
    return Status::kSuccess;
  }
  if (exp->Type() == TT::kColumnValue) {
    auto& cv = exp->AsColumnValue();
    const CN& col = cv.GetColumnName();
    if (!col.schema.empty()) {
      const auto rel = FindRelation(sc.relations, col.schema);
      if (rel == sc.relations.end()) {
        return StatusError(StatusCode::kNotExists,
                           "relation not found: " + col.schema);
      }
      if (!sc.ExpandProto() && col.name != "*") {
        bool has_known = false, exists = false;
        const size_t dot = col.name.find('.');
        const SV root =
            dot == SV::npos ? SV(col.name) : SV(col.name).substr(0, dot);
        for (const CN& known : sc.all_cols) {
          if (!IdEq(known.schema, col.schema)) {
            continue;
          }
          has_known = true;
          if (IdEq(known.name, col.name) || IdEq(known.name, root)) {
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
    const Str lower = Low(col.name);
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
    if (const auto rel = FindRelation(sc.relations, col.name);
        rel != sc.relations.end()) {
      CN only_col;
      size_t rel_cols = 0;
      for (const CN& c : sc.all_cols) {
        if (IdEq(c.schema, *rel)) {
          only_col = c;
          ++rel_cols;
        }
      }
      if (rel_cols == 1 &&
          (FindRelation(sc.proto_value_relations, *rel) !=
               sc.proto_value_relations.end() ||
           FindRelation(sc.scalar_value_relations, *rel) !=
               sc.scalar_value_relations.end() ||
           only_col.name.starts_with("__value_table_value("))) {
        exp = ColumnValueExp(only_col);
        return Status::kSuccess;
      }
      exp = MakeWholeRowStruct(sc.all_cols, col.name);
      return Status::kSuccess;
    }
    if (!sc.proto_value_relations.empty() && sc.all_cols.size() == 1 &&
        col.name != "*" &&
        FindRelation(sc.proto_value_relations, sc.all_cols.front().schema) !=
            sc.proto_value_relations.end()) {
      exp = MakeGetFieldSafe(ColumnValueExp(sc.all_cols.front()), col.name);
      return Status::kSuccess;
    }
    return StatusError(StatusCode::kNotExists, "column not found: " + col.name);
  }
  if (exp->Type() == TT::kFunctionCallExp) {
    const auto& fn = exp->AsFunctionCallExpression();
    if (fn.FuncName() == "__value_table_proto" && fn.Args().size() == 2 &&
        fn.Args()[1]) {
      const Expr* star_arg = &fn.Args()[1];
      if ((*star_arg)->Type() == TT::kFunctionCallExp &&
          (*star_arg)->AsFunctionCallExpression().FuncName() ==
              "__value_table_value" &&
          (*star_arg)->AsFunctionCallExpression().Args().size() == 1 &&
          (*star_arg)->AsFunctionCallExpression().Args()[0]) {
        star_arg = &(*star_arg)->AsFunctionCallExpression().Args()[0];
      }
      if ((*star_arg)->Type() == TT::kColumnValue) {
        const CN star = (*star_arg)->AsColumnValue().GetColumnName();
        if (star.name == "*") {
          CN matched_col;
          size_t matched_count = 0;
          for (const CN& c : sc.all_cols) {
            if (star.schema.empty() || IdEq(c.schema, star.schema)) {
              matched_col = c;
              ++matched_count;
            }
          }
          if (matched_count == 1 &&
              FindRelation(sc.proto_value_relations, matched_col.schema) !=
                  sc.proto_value_relations.end()) {
            exp = FunctionCallExp(fn.FuncName(),
                                  {fn.Args()[0], ColumnValueExp(matched_col)});
            return Status::kSuccess;
          }
        }
      }
    }
  }
  switch (exp->Type()) {
    case TT::kBinaryExp:
    case TT::kUnaryExp:
    case TT::kCaseExp:
    case TT::kInExp:
    case TT::kFunctionCallExp:
    case TT::kCastExp:
    case TT::kArrayExp:
      break;
    case TT::kAggregateExp: {
      const AggregateExpression& src = exp->AsAggregateExpression();
      const Expr& child = src.Child();
      if (!child || (child->Type() == TT::kColumnValue &&
                     child->AsColumnValue().GetColumnName().name == "*")) {
        return Status::kSuccess;
      }
      Status err = Status::kSuccess;
      bool changed = true;
      auto map_sub = [&](const Expr& in) -> Expr {
        if (!in || !err.ok()) {
          return in;
        }
        Expr out = in;
        err = ResolveExpression(out, sc);
        return out;
      };
      Expr rebuilt = RebuildAggregate(src, map_sub, &changed, false);
      RETURN_IF_FAIL(err);
      exp = std::move(rebuilt);
      return Status::kSuccess;
    }
    default:
      return Status::kSuccess;
  }
  auto children = ExpressionChildren(exp);
  bool changed = false;
  for (Expr& child : children) {
    const Expr before = child;
    RETURN_IF_FAIL(ResolveExpression(child, sc));
    changed |= before != child;
  }
  if (changed) {
    exp = WithExpressionChildren(exp, std::move(children));
  }
  return Status::kSuccess;
}

Status ResolveSelect(std::vector<NE>& select, const RewriteScope& sc) {
  const auto insert_proto_fields =
      [&](std::vector<NE>::iterator pos, const CN& base,
          const std::vector<ProtoFieldSchema>& fields) {
        for (const ProtoFieldSchema& f : fields) {
          pos = select.insert(
              pos, NE(f.name, MakeGetFieldSafe(ColumnValueExp(base), f.name)));
          ++pos;
        }
        return pos;
      };
  const auto try_proto_star =
      [&](const std::vector<CN>& cols) -> const std::vector<ProtoFieldSchema>* {
    if (cols.size() != 1) {
      return nullptr;
    }
    const std::vector<ProtoFieldSchema>* fields = nullptr;
    if (!LookupExpandedProtoTypeForRelation(cols.front().schema,
                                            sc.expandable_proto_types, &fields)
             .empty() &&
        fields != nullptr) {
      return fields;
    }
    return nullptr;
  };
  for (auto it = select.begin(); it != select.end();) {
    if (it->expression->Type() == TT::kColumnValue) {
      const CN col = it->expression->AsColumnValue().GetColumnName();
      if (col.name == "*") {
        std::vector<CN> matched;
        const std::vector<CN>* cols = &sc.all_cols;
        if (!col.schema.empty()) {
          for (const CN& c : sc.all_cols) {
            if (IdEq(c.schema, col.schema)) {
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
          for (const CN& c : *cols) {
            it = select.insert(it, NE(c.name, ColumnValueExp(c)));
            ++it;
          }
        }
        continue;
      }
      if (col.schema.empty() && sc.all_cols.size() == 1 &&
          !sc.ambiguous.contains(Low(col.name)) &&
          !sc.col_table_map.contains(Low(col.name)) &&
          FindRelation(sc.relations, col.name) != sc.relations.end()) {
        if (Str pt = LookupExpandedProtoTypeForRelation(
                col.name, sc.expandable_proto_types, nullptr);
            !pt.empty()) {
          it->expression = FunctionCallExp(
              "__struct_json__",
              {ConstantValueExp(Value(Str(col.name))),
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
      select.front().expression->Type() == TT::kColumnValue &&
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
    if (const auto r = lifted_ctes_.recursive.find(rel);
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
    auto apply_tree = [&](auto& self,
                          const std::shared_ptr<JoinTreeNode>& n) -> void {
      if (!n) {
        return;
      }
      if (n->on_condition) {
        n->on_condition = fn(n->on_condition);
      }
      self(self, n->left);
      self(self, n->right);
    };
    apply_tree(apply_tree, join_tree_);
  };
  apply_main([&](const Expression& e) { return BindFieldPaths(e, sc); });
  for (auto& [_, sample] : samples_) {
    for (Expression& p : sample.partition_by) {
      p = BindFieldPaths(p, sc);
    }
  }

  sc.scalar_value_relations = scalar_value_relations_;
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
  auto resolve_tree = [&](auto& self,
                          const std::shared_ptr<JoinTreeNode>& n) -> Status {
    if (!n) {
      return Status::kSuccess;
    }
    if (n->on_condition) {
      RETURN_IF_FAIL(check(ResolveExpression(n->on_condition, sc)));
    }
    RETURN_IF_FAIL(self(self, n->left));
    return self(self, n->right);
  };
  RETURN_IF_FAIL(resolve_tree(resolve_tree, join_tree_));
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
  WithProtoRegistry(catalog_instance_id, physical_table,
                    [&](auto& entries, ProtoValueTableKey key) {
                      entries[std::move(key)] = Str(proto_type_name);
                    });
}

void UnregisterProtoValueTable(uint64_t catalog_instance_id,
                               std::string_view physical_table) {
  if (!physical_table.empty()) {
    WithProtoRegistry(catalog_instance_id, physical_table,
                      [](auto& entries, const ProtoValueTableKey& key) {
                        entries.erase(key);
                      });
  }
}

std::optional<std::string> LookupProtoValueTable(
    uint64_t catalog_instance_id, std::string_view physical_table) {
  if (physical_table.empty()) {
    return std::nullopt;
  }
  return WithProtoRegistry(
      catalog_instance_id, physical_table,
      [](const auto& entries,
         const ProtoValueTableKey& key) -> std::optional<Str> {
        const auto it = entries.find(key);
        return it == entries.end() ? std::nullopt
                                   : std::optional<Str>(it->second);
      });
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

bool QueryData::IsShadowedCte(std::string_view table) const {
  return !shadowed_cte_names_.empty() &&
         shadowed_cte_names_.contains(AsciiToLower(table));
}

bool IsScalarValueTableSelect(const SelectStatement& select) {
  const SelectStatement* target = &select;
  if (select.GetSetOperationTree() != nullptr &&
      select.GetSetOperationTree()->first != nullptr) {
    target = select.GetSetOperationTree()->first.get();
  }
  if (target->SelectList().size() != 1 || !target->SelectList()[0].expression) {
    return false;
  }
  const Expression& expr = target->SelectList()[0].expression;
  return expr->Type() == TypeTag::kFunctionCallExp &&
         expr->AsFunctionCallExpression().FuncName() == "__value_table_value";
}

}  // namespace tinylamb
