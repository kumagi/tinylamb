/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <algorithm>
#include <array>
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
#include <new>
#include <optional>
#include <ranges>
#include <sstream>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/join_kind.hpp"
#include "common/log_message.hpp"
#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/query_grant.hpp"
#include "common/statement_deadline.hpp"
#include "common/string_util.hpp"
#include "common/value_type.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/cost_model.hpp"
#include "executor/detail/lowering_admission.hpp"
#include "executor/detail/query_memory.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "index/index.hpp"
#include "plan/aggregation_plan.hpp"
#include "plan/apply_plan.hpp"
#include "plan/band_join_plan.hpp"
#include "plan/cascades.hpp"
#include "plan/cascades_rules_internal.hpp"
#include "plan/empty_plan.hpp"
#include "plan/free_join_plan.hpp"
#include "plan/full_scan_plan.hpp"
#include "plan/implementation_rules.hpp"
#include "plan/incremental_sort_plan.hpp"
#include "plan/index_only_scan_plan.hpp"
#include "plan/index_scan_plan.hpp"
#include "plan/join_ce.hpp"
#include "plan/late_materialization_join_plan.hpp"
#include "plan/limit_plan.hpp"
#include "plan/merge_join_plan.hpp"
#include "plan/normalize/rbo_passes.hpp"
#include "plan/order_util.hpp"
#include "plan/output_statistics.hpp"
#include "plan/product_plan.hpp"
#include "plan/projection_plan.hpp"
#include "plan/query_data.hpp"
#include "plan/relation_rename_plan.hpp"
#include "plan/sample_plan.hpp"
#include "plan/search/order_fsm.hpp"
#include "plan/selection_plan.hpp"
#include "plan/set_operation_plan.hpp"
#include "plan/skip_scan_distinct_plan.hpp"
#include "plan/sort_distinct_plan.hpp"
#include "plan/sort_plan.hpp"
#include "plan/topn_plan.hpp"
#include "plan/vector_search_plan.hpp"
#include "plan/window_plan.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "type/collation.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/value.hpp"

namespace tinylamb::cascades {
namespace {

namespace rg = std::ranges;
using LO = LogicalOperator;
using LE = LogicalExpression;
using PP = PhysicalProperties;
using Expr = Expression;
using NE = NamedExpression;
using Col = ColumnName;
using TT = TypeTag;
using VT = ValueType;
using StrSet = std::unordered_set<std::string>;
using StrVec = std::vector<std::string>;
using OpBuckets = std::array<std::vector<size_t>, kLogicalOperatorCount>;
using SchemaMap = std::unordered_map<std::string, Schema>;

constexpr size_t kMaxPatternDepth = 512;
constexpr size_t kMaxExploreRuleSteps = 50000;
constexpr size_t kMaxExploreSteps = 20000;
constexpr size_t kDefaultMaxOptSteps = 200000;
constexpr size_t kMaxSize = std::numeric_limits<size_t>::max();
thread_local size_t tls_pattern_depth = 0;

using rule_detail::ColOf;
using rule_detail::Has;
using rule_detail::IsCol;
using rule_detail::OneOf;
void SetFlag(bool* f) {
  if (f != nullptr) {
    *f = true;
  }
}

struct DepthGuard {  // NOLINT(cppcoreguidelines-special-member-functions)
  bool entered{false};
  DepthGuard() {
    if (tls_pattern_depth < kMaxPatternDepth) {
      ++tls_pattern_depth;
      entered = true;
    }
  }
  ~DepthGuard() {
    if (entered) {
      --tls_pattern_depth;
    }
  }
};

bool MatchPropCol(std::string_view a, std::string_view b, bool single) {
  if (a == b || !single) {
    return a == b;
  }
  const auto da = a.find('.'), db = b.find('.');
  constexpr auto npos = std::string_view::npos;
  return (da == npos && db != npos && a == b.substr(db + 1)) ||
         (db == npos && da != npos && b == a.substr(da + 1));
}
bool SetMatches(const StrSet& set, std::string_view tgt, bool single) {
  return rg::any_of(
      set, [&](const std::string& s) { return MatchPropCol(s, tgt, single); });
}
const Column* FindCol(const SchemaMap& schemas, const std::string& rel,
                      const std::string& name) {
  const auto it = schemas.find(rel);
  return it == schemas.end() ? nullptr
                             : rule_detail::LookupSchemaCol(it->second, name);
}
std::string SetKey(const StrSet& items) {
  StrVec sorted(items.begin(), items.end());
  rg::sort(sorted);
  std::string key;
  for (const std::string& m : sorted) {
    AppendInteger(key, m.size());
    key.append(1, ':').append(m).push_back('\x1f');
  }
  return key;
}
bool PushUnique(std::vector<StrSet>& dst, StrSet& seen, StrSet s, size_t min) {
  if (s.size() >= min && seen.insert(SetKey(s)).second) {
    dst.push_back(std::move(s));
    return true;
  }
  return false;
}
const BinaryExpression* AsEq(const Expr& c) {
  if (!c || c->Type() != TT::kBinaryExp) {
    return nullptr;
  }
  const auto& b = c->AsBinaryExpression();
  return (b.Op() == BinaryOperation::kEquals && b.Left() && b.Right())
             ? &b
             : nullptr;
}

// Resolves `col` within `scope_rels` first, then falls back to an unambiguous
// unqualified synthetic column (e.g. a kAggregation output alias with invalid
// TableOccId) so base columns from outside `scope_rels` are never matched.
std::optional<plan_ir::ColumnId> ResolveScopedOrSyntheticColumnId(
    const Memo& memo, const Col& col, const StrVec* scope_rels) {
  if (auto cid = memo.ResolveColumnId(col, scope_rels)) {
    return cid;
  }
  if (col.schema.empty() && !col.name.empty()) {
    const auto& reg = memo.Columns();
    if (const auto cid = reg.FindColumn("", col.name)) {
      const auto* info = reg.LookupColumn(*cid);
      if (info != nullptr && !info->table_occ.Valid() &&
          info->qualifier.empty() &&
          memo.SyntheticAliasOwner(col.name) != kInvalidGroup) {
        return cid;
      }
    }
  }
  return std::nullopt;
}

bool NameShadowsTableColumn(const SchemaMap& table_schemas,
                            const plan_ir::ColumnRegistry& reg,
                            std::string_view bare) {
  if (bare.empty()) {
    return true;
  }
  for (const auto& [rel, sc] : table_schemas) {
    (void)rel;
    for (size_t ci = 0; ci < sc.ColumnCount(); ++ci) {
      if (IdentifierEquals(sc.GetColumn(ci).Name().name, bare)) {
        return true;
      }
    }
  }
  for (size_t ci = 0; ci < reg.ColumnCount(); ++ci) {
    const auto* info =
        reg.LookupColumn(plan_ir::ColumnId{static_cast<uint32_t>(ci)});
    if (info != nullptr && info->table_occ.Valid() &&
        IdentifierEquals(info->name, bare)) {
      return true;
    }
  }
  return false;
}

// Operators whose output columns are named by `target_list`.
bool DefinesTargetAliases(LO op) noexcept {
  return OneOf(op, LO::kAggregation, LO::kProjection, LO::kWindow);
}
// Leaf-like operators whose output columns are named by their schema.
bool DefinesSchemaAliases(LO op) noexcept {
  return OneOf(op, LO::kValues, LO::kDerivedPlan, LO::kRecursiveCte,
               LO::kCteConsumer, LO::kVectorSearch) ||
         OneOf(op, LO::kUnion, LO::kUnionAll, LO::kIntersect, LO::kIntersectAll,
               LO::kExcept, LO::kExceptAll);
}
// Derived inputs and CTE consumers need not duplicate their output schema on
// the logical expression. A consumer's table alias may refer to a base table
// with unrelated columns, so it is not a source of schema metadata here.
const Schema& EffectiveExprSchema(const LE& e,
                                  const plan_ir::CteRegistry& ctes) {
  if (e.output_schema.ColumnCount() > 0) {
    return e.output_schema;
  }
  if (e.operation == LO::kDerivedPlan && e.derived_plan != nullptr) {
    return e.derived_plan->GetSchema();
  }
  if (e.operation == LO::kCteConsumer) {
    if (const auto* meta = ctes.Find(e.cte_id);
        meta != nullptr && meta->output_schema.ColumnCount() > 0) {
      return meta->output_schema;
    }
  }
  return e.output_schema;
}
bool IsBareCol(const Expr& e) {
  return e && IsCol(e) && ColOf(e).schema.empty();
}
// `a AS a` over an unqualified input column forwards the child's own alias
// instead of defining a new one.
bool ForwardsChildAlias(const Expr& e, std::string_view out) {
  return IsBareCol(e) && IdentifierEquals(ColOf(e).name, out);
}
const std::vector<Expr>& GroupingKeys(const LE& e) {
  return e.grouping_sets.empty() ? e.partition_by : e.grouping_sets;
}
// Bare name `e.output_schema` gives to `e.target_list[ti]` where it takes
// effect (a kProjection's schema overrides the target's own name, otherwise it
// names unnamed targets only), or empty.
std::string_view SchemaAliasOfTarget(const LE& e, size_t ti) {
  const size_t cols = e.output_schema.ColumnCount();
  const size_t targets = e.target_list.size();
  size_t pos = ti;
  if (e.operation != LO::kProjection) {
    if (!e.target_list[ti].name.empty()) {
      return {};
    }
    // kWindow appends its targets to the child's columns; a kAggregation
    // schema lists the targets, optionally after the grouping keys.
    const size_t lead = cols >= targets ? cols - targets : 0;
    if (cols < targets || (e.operation == LO::kAggregation && lead != 0 &&
                           lead != GroupingKeys(e).size())) {
      return {};
    }
    pos += lead;
  }
  if (pos >= cols) {
    return {};
  }
  const Col& name = e.output_schema.GetColumn(pos).Name();
  return name.schema.empty() ? std::string_view(name.name) : std::string_view{};
}
// Whether `e.target_list[ti]` emits the bare output column `name`.
bool TargetEmits(const LE& e, size_t ti, std::string_view name) {
  const NE& t = e.target_list[ti];
  return IdentifierEquals(t.name, name) ||
         IdentifierEquals(SchemaAliasOfTarget(e, ti), name) ||
         (t.name.empty() && ForwardsChildAlias(t.expression, name));
}

// A bare output column that an expression defines itself instead of forwarding
// it from a child.
struct OwnAlias {
  static constexpr size_t kNoTarget = kMaxSize;
  std::string name;
  size_t target{kNoTarget};  // Index into `target_list`, if any.
  bool duplicate{false};     // Another output column has the same name.
  plan_ir::ColumnMeta meta;  // Only for aliases without a target.
};
std::vector<OwnAlias> CollectOwnAliases(const LE& e,
                                        const plan_ir::CteRegistry& ctes) {
  std::vector<OwnAlias> out;
  std::unordered_map<std::string, size_t> counts;
  const auto add = [&](std::string_view name, size_t target,
                       const plan_ir::ColumnMeta& meta = {}) {
    if (!name.empty() && name.find('.') == std::string_view::npos) {
      out.push_back(
          {.name = std::string(name), .target = target, .meta = meta});
    }
  };
  const auto add_typed = [&](std::string_view name, VT type) {
    if (name.empty()) {
      return;
    }
    plan_ir::ColumnMeta meta;
    meta.type = type;
    ++counts[AsciiToLower(name)];
    add(name, OwnAlias::kNoTarget, meta);
  };
  if (DefinesTargetAliases(e.operation)) {
    for (size_t ti = 0; ti < e.target_list.size(); ++ti) {
      const NE& t = e.target_list[ti];
      const std::string_view schema_name = SchemaAliasOfTarget(e, ti);
      if (!schema_name.empty()) {
        ++counts[AsciiToLower(schema_name)];
      } else if (!t.name.empty()) {
        ++counts[AsciiToLower(t.name)];
      } else if (t.expression && IsCol(t.expression)) {
        ++counts[AsciiToLower(ColOf(t.expression).name)];
      }
      if (!ForwardsChildAlias(t.expression, t.name)) {
        add(t.name, ti);
      }
      if (!IdentifierEquals(schema_name, t.name) &&
          !ForwardsChildAlias(t.expression, schema_name)) {
        add(schema_name, ti);
      }
    }
  } else if (e.operation == LO::kUnnest) {
    add_typed(e.unnest_alias, VT::kNull);
    add_typed(e.offset_alias, VT::kInt64);
  } else if (OneOf(e.operation, LO::kJoin, LO::kApply)) {
    if (e.join_type == static_cast<uint8_t>(JoinKind::kMark) &&
        e.mark_column.schema.empty()) {
      add_typed(e.mark_column.name.empty()
                    ? std::string_view("__mark")
                    : std::string_view(e.mark_column.name),
                VT::kInt64);
    }
  } else if (e.operation == LO::kSample && e.sample_with_weight) {
    add_typed(e.sample_weight_alias, VT::kDouble);
  }
  // Bare schema columns not covered above (whatever the schema's layout), for
  // operators whose schema lists no forwarded child column other than through
  // a target or grouping key.
  std::unordered_map<std::string, size_t> schema_counts;
  const bool schema_is_own =
      DefinesSchemaAliases(e.operation) ||
      OneOf(e.operation, LO::kUnnest, LO::kProjection, LO::kAggregation);
  const Schema& schema = EffectiveExprSchema(e, ctes);
  for (size_t ci = 0; ci < schema.ColumnCount(); ++ci) {
    const Column& oc = schema.GetColumn(ci);
    const std::string& name = oc.Name().name;
    if (!oc.Name().schema.empty() || ++schema_counts[AsciiToLower(name)] != 1 ||
        !schema_is_own) {
      continue;
    }
    const bool covered =
        rg::any_of(out,
                   [&](const OwnAlias& a) {
                     return IdentifierEquals(a.name, name);
                   }) ||
        rg::any_of(e.target_list,
                   [&](const NE& t) {
                     return ForwardsChildAlias(t.expression, name);
                   }) ||
        rg::any_of(GroupingKeys(e),
                   [&](const Expr& k) { return ForwardsChildAlias(k, name); });
    if (!covered) {
      add(name, OwnAlias::kNoTarget, plan_ir::ColumnMeta::FromColumn(oc));
    }
  }
  for (OwnAlias& a : out) {
    const std::string low = AsciiToLower(a.name);
    a.duplicate = counts[low] > 1 || schema_counts[low] > 1;
  }
  return out;
}

// Column metadata of source column `cc` within `relations` (kNull type when
// unknown or ambiguous).
plan_ir::ColumnMeta InferSourceColumnMeta(const Col& cc, const Memo& memo,
                                          const StrVec& relations) {
  if (const auto cid = memo.ResolveColumnId(cc, &relations)) {
    if (const auto* info = memo.Columns().LookupColumn(*cid);
        info != nullptr && info->meta.type != VT::kNull) {
      return info->meta;
    }
  }
  if (!cc.schema.empty()) {
    const Column* col = FindCol(memo.GetTableSchemas(), cc.schema, cc.name);
    return col != nullptr ? plan_ir::ColumnMeta::FromColumn(*col)
                          : plan_ir::ColumnMeta{};
  }
  const Column* hit = nullptr;
  for (const std::string& r : relations) {
    if (const Column* col = FindCol(memo.GetTableSchemas(), r, cc.name)) {
      if (hit != nullptr) {
        return {};
      }
      hit = col;
    }
  }
  return hit != nullptr ? plan_ir::ColumnMeta::FromColumn(*hit)
                        : plan_ir::ColumnMeta{};
}

// Metadata of the output alias `name` (`e.target_list[idx]`) of a
// kAggregation / kProjection / kWindow expression (kNull type when unknown).
plan_ir::ColumnMeta InferOutputAliasMeta(const LE& e, size_t idx,
                                         const std::string& name,
                                         const Memo& memo,
                                         const StrVec& relations) {
  if (idx < e.output_schema.ColumnCount()) {
    const Column& oc = e.output_schema.GetColumn(idx);
    if (IdentifierEquals(oc.Name().name, name) && oc.Type() != VT::kNull) {
      return plan_ir::ColumnMeta::FromColumn(oc);
    }
  }
  for (size_t si = 0; si < e.output_schema.ColumnCount(); ++si) {
    const Column& oc = e.output_schema.GetColumn(si);
    if (IdentifierEquals(oc.Name().name, name) && oc.Type() != VT::kNull) {
      return plan_ir::ColumnMeta::FromColumn(oc);
    }
  }
  if (idx < e.target_list.size() && e.target_list[idx].expression &&
      IsCol(e.target_list[idx].expression)) {
    return InferSourceColumnMeta(ColOf(e.target_list[idx].expression), memo,
                                 relations);
  }
  if (idx < e.target_list.size() && e.target_list[idx].expression &&
      e.target_list[idx].expression->Type() == TT::kAggregateExp) {
    const auto& ae = e.target_list[idx].expression->AsAggregateExpression();
    plan_ir::ColumnMeta meta;
    switch (ae.GetType()) {
      case AggregationType::kCount:
        meta.type = VT::kInt64;
        return meta;
      case AggregationType::kSum:
        meta.type = VT::kInt64;
        if (ae.Child() && IsCol(ae.Child())) {
          const Col& cc = ColOf(ae.Child());
          if (const auto cid = memo.ResolveColumnId(cc, &relations)) {
            if (const auto* info = memo.Columns().LookupColumn(*cid);
                info != nullptr && info->meta.type != VT::kNull) {
              meta.type = info->meta.type;
              meta.is_unsigned = info->meta.is_unsigned;
              meta.numeric_scale = info->meta.numeric_scale;
            }
          }
        }
        return meta;
      case AggregationType::kAvg:
        meta.type = VT::kDouble;
        return meta;
      case AggregationType::kMin:
      case AggregationType::kMax:
      case AggregationType::kAnyValue:
        if (ae.Child() && IsCol(ae.Child())) {
          return InferSourceColumnMeta(ColOf(ae.Child()), memo, relations);
        }
        break;
      default:
        break;
    }
  }
  return {};
}

// Resolves an FD column's collation: returns `kCaseInsensitive` only when
// explicitly proven `und:ci`, `kBinary` when explicitly proven non-`und:ci`,
// and `std::nullopt` when unknown or ambiguous (callers fail closed).
// A bare name is followed through the operators that define or forward it
// (including `a AS a` and unprojected grouping keys) down to its source column
// or declared schema. The group's base tables answer only when the walk ends at
// scans of that very column without meeting a redefinition. The global
// ColumnRegistry is never consulted: its entry for a bare alias may describe
// another group's column. `plan_sc` is the last resort (setting
// `*used_plan_sc = true`).
std::optional<Collation> ResolveFdColCollation(  // NOLINT(misc-no-recursion)
    const Memo& memo, const Group& grp, const Schema* plan_sc,
    const std::string& name, bool* used_plan_sc = nullptr,
    size_t alias_depth = 0) {
  constexpr uint8_t kCiByte = static_cast<uint8_t>(Collation::kCaseInsensitive);
  const auto from_col = [&](const Column* c) -> std::optional<Collation> {
    if (c == nullptr || c->Type() == VT::kNull) {
      return std::nullopt;
    }
    return c->GetCollation() == kCiByte ? Collation::kCaseInsensitive
                                        : Collation::kBinary;
  };
  const auto& tschemas = memo.GetTableSchemas();
  const auto dot = name.rfind('.');
  if (dot != std::string::npos) {
    const std::string rel = name.substr(0, dot);
    const std::string cname = name.substr(dot + 1);
    if (const Column* col = FindCol(tschemas, rel, cname)) {
      return from_col(col);
    }
    if (plan_sc != nullptr) {
      if (used_plan_sc != nullptr) {
        *used_plan_sc = true;
      }
      if (const int off = plan_sc->Offset(Col(rel, cname)); off >= 0) {
        return from_col(&plan_sc->GetColumn(static_cast<size_t>(off)));
      }
    }
    return std::nullopt;
  }
  const Column* base = nullptr;
  for (const std::string& r : grp.relations) {
    if (const Column* col = FindCol(tschemas, r, name)) {
      if (base != nullptr) {
        return std::nullopt;
      }
      base = col;
    }
  }
  constexpr size_t kMaxAliasDepth = 4;
  constexpr size_t kMaxForwardDepth = 16;
  const auto from_child =
      [&](const Group& cur, const LE& e,
          const std::string& src) -> std::optional<Collation> {
    if (alias_depth >= kMaxAliasDepth || e.children.size() != 1 ||
        e.children[0] >= memo.GroupCount()) {
      return std::nullopt;
    }
    const GroupId cg = memo.FindGroup(e.children[0]);
    return cg == cur.id ? std::nullopt
                        : ResolveFdColCollation(
                              memo, memo.Get(cg), /*plan_sc=*/nullptr, src,
                              /*used_plan_sc=*/nullptr, alias_depth + 1);
  };
  const auto from_target = [&](const Group& cur, const LE& e,
                               size_t ti) -> std::optional<Collation> {
    const Expr& te = e.target_list[ti].expression;
    // MIN / MAX / ANY_VALUE return one of their input values unchanged.
    const Expr* src = te && IsCol(te) ? &te : nullptr;
    if (te && te->Type() == TT::kAggregateExp) {
      const auto& ae = te->AsAggregateExpression();
      if (OneOf(ae.GetType(), AggregationType::kMin, AggregationType::kMax,
                AggregationType::kAnyValue) &&
          ae.Child() && IsCol(ae.Child())) {
        src = &ae.Child();
      }
    }
    // A bare source may be the child's alias, which InferOutputAliasMeta()
    // would mistake for a base column of the same name.
    if (src == nullptr || !IsBareCol(*src) || e.children.empty()) {
      const plan_ir::ColumnMeta meta =
          InferOutputAliasMeta(e, ti, name, memo, cur.relations);
      if (meta.type != VT::kNull) {
        return meta.collation == kCiByte ? Collation::kCaseInsensitive
                                         : Collation::kBinary;
      }
    }
    return src != nullptr ? from_child(cur, e, ColOf(*src).ToString())
                          : std::nullopt;
  };
  bool redefined = false;
  bool at_leaf = false;
  std::optional<Collation> found;
  const Group* cur = &grp;
  for (size_t depth = 0; cur != nullptr && !redefined && !found.has_value() &&
                         depth < kMaxForwardDepth;
       ++depth) {
    const Group* next = nullptr;
    // The original scope can include a hidden relation (e.g. the RHS of a
    // semi join). Only a scan of the same schema entry proves provenance.
    at_leaf = base != nullptr && !cur->expressions.empty() &&
              rg::all_of(cur->expressions, [&](const LE& e) {
                return e.operation == LO::kScan &&
                       FindCol(tschemas, e.table, name) == base;
              });
    for (const LE& e : cur->expressions) {
      const Schema& schema = EffectiveExprSchema(e, memo.Ctes());
      if (e.operation == LO::kCteConsumer && e.children.empty() &&
          schema.ColumnCount() == 0) {
        return std::nullopt;  // A materialized consumer may reuse a base alias.
      }
      const Column* hit = nullptr;
      for (size_t si = 0; si < schema.ColumnCount(); ++si) {
        const Column& oc = schema.GetColumn(si);
        if (IdentifierEquals(oc.Name().name, name)) {
          if (hit != nullptr) {
            return std::nullopt;
          }
          hit = &oc;
        }
      }
      found = from_col(hit);
      if (found.has_value()) {
        break;
      }
      // Even an unknown-typed output can rename a different child column.
      // UnnestPlan also appends a default `unnest` field without a schema.
      if ((hit != nullptr &&
           (DefinesSchemaAliases(e.operation) || e.operation == LO::kUnnest)) ||
          (e.operation == LO::kUnnest && schema.ColumnCount() == 0 &&
           e.unnest_alias.empty() && IdentifierEquals(name, "unnest"))) {
        redefined = true;
        continue;
      }
      bool forwards = OneOf(e.operation, LO::kSelection, LO::kLimit, LO::kSort,
                            LO::kTopN, LO::kDistinct, LO::kSample, LO::kUnnest,
                            LO::kCteProducer, LO::kCteConsumer, LO::kEmpty);
      if (DefinesTargetAliases(e.operation)) {
        bool emitted = false;
        for (size_t ti = 0; ti < e.target_list.size() && !found.has_value();
             ++ti) {
          if (TargetEmits(e, ti, name)) {
            emitted = true;
            found = from_target(*cur, e, ti);
          }
        }
        if (e.operation == LO::kAggregation && !emitted) {
          if (rg::any_of(GroupingKeys(e), [&](const Expr& k) {
                return ForwardsChildAlias(k, name);
              })) {
            emitted = true;
            found = from_child(*cur, e, name);
          }
        }
        redefined = redefined || emitted;
        // Only kWindow keeps the child's other columns.
        forwards = e.operation == LO::kWindow || e.target_list.empty();
      } else if (!DefinesSchemaAliases(e.operation)) {
        // Schema-only aliases were checked above, including qualified names.
        for (const OwnAlias& a : CollectOwnAliases(e, memo.Ctes())) {
          if (IdentifierEquals(a.name, name)) {
            redefined = true;
            if (a.meta.type != VT::kNull) {
              found = a.meta.collation == kCiByte ? Collation::kCaseInsensitive
                                                  : Collation::kBinary;
            }
          }
        }
      }
      if (found.has_value()) {
        break;
      }
      // Operators exposing exactly one child's columns.
      std::optional<size_t> kid;
      if (forwards && e.children.size() == 1) {
        kid = 0;
      } else if (e.children.size() == 2) {
        if (OneOf(e.operation, LO::kSemiJoin, LO::kAntiJoin)) {
          kid = 0;
        } else if (e.operation == LO::kCteAnchor) {
          kid = 1;
        }
      }
      if (next == nullptr && kid && e.children[*kid] < memo.GroupCount()) {
        const GroupId cg = memo.FindGroup(e.children[*kid]);
        if (cg != cur->id) {
          next = &memo.Get(cg);
        }
      }
    }
    cur = next;
  }
  if (found.has_value()) {
    // An alias shadowing a base column of another collation is ambiguous.
    return base != nullptr && from_col(base) != found ? std::nullopt : found;
  }
  if (!redefined) {
    if (cur != nullptr) {
      return std::nullopt;  // Truncated: a deeper operator may redefine it.
    }
    if (at_leaf) {
      return from_col(base);
    }
  }
  if (plan_sc == nullptr) {
    return std::nullopt;
  }
  if (used_plan_sc != nullptr) {
    *used_plan_sc = true;
  }
  const Column* hit = nullptr;
  for (size_t si = 0; si < plan_sc->ColumnCount(); ++si) {
    const Column& pc = plan_sc->GetColumn(si);
    if (IdentifierEquals(pc.Name().name, name)) {
      if (hit != nullptr) {
        return std::nullopt;
      }
      hit = &pc;
    }
  }
  found = from_col(hit);
  return base != nullptr && from_col(base) != found ? std::nullopt : found;
}

// Fail-closed LHS/RHS FD collation resolution: LHS is `kCaseInsensitive` only
// when every determinant column is explicitly proven `und:ci` (binary or
// unknown stays `kBinary`, the strictest guard); RHS is `kCaseInsensitive`
// whenever any dependent column is `und:ci` or unknown, without weakening LHS.
std::pair<Collation, Collation> ResolveFdCollations(
    const Memo& memo, const Group& grp, const Schema* plan_sc,
    const FunctionalDependency& fd, bool* used_plan_sc = nullptr) {
  Collation det_c = Collation::kCaseInsensitive;
  for (const std::string& d : fd.determinant) {
    if (ResolveFdColCollation(memo, grp, plan_sc, d, used_plan_sc) !=
        Collation::kCaseInsensitive) {
      det_c = Collation::kBinary;
      break;
    }
  }
  Collation dep_c = Collation::kBinary;
  for (const std::string& d : fd.dependent) {
    const auto cc = ResolveFdColCollation(memo, grp, plan_sc, d, used_plan_sc);
    if (!cc.has_value() || *cc == Collation::kCaseInsensitive) {
      dep_c = Collation::kCaseInsensitive;
      break;
    }
  }
  return {det_c, dep_c};
}

template <typename R>
void IndexOne(const std::vector<R>& rules, OpBuckets& by_op,
              std::vector<size_t>& all, size_t idx) {
  all.push_back(idx);
  for (size_t op = 0; op < kLogicalOperatorCount; ++op) {
    if (rules[idx].MayApply(static_cast<LO>(op))) {
      by_op[op].push_back(idx);
    }
  }
}
template <typename R>
void RebuildIdx(const std::vector<R>& rules, OpBuckets& by_op,
                std::vector<size_t>& all) {
  for (auto& b : by_op) {
    b.clear();
  }
  all.clear();
  all.reserve(rules.size());
  for (size_t i = 0; i < rules.size(); ++i) {
    IndexOne(rules, by_op, all, i);
  }
}
template <typename R>
bool RemoveRule(std::vector<R>& rules, OpBuckets& by_op,
                std::vector<size_t>& all, std::string_view name) {
  const size_t n = rules.size();
  std::erase_if(rules, [&](const R& r) { return r.Name() == name; });
  if (n == rules.size()) {
    return false;
  }
  RebuildIdx(rules, by_op, all);
  return true;
}
template <typename R>
void AddRule(std::vector<R>& rules, OpBuckets& by_op, std::vector<size_t>& all,
             R rule) {
  RemoveRule(rules, by_op, all, rule.Name());
  rules.push_back(std::move(rule));
  IndexOne(rules, by_op, all, rules.size() - 1);
}

double MsSince(std::chrono::steady_clock::time_point t0) {
  return std::chrono::duration<double, std::milli>(
             std::chrono::steady_clock::now() - t0)
      .count();
}
void ClearOrdering(PP& p) {
  p.ordering.clear();
  p.sort_ascending.clear();
  p.sort_nulls_first.clear();
  p.sort_collations.clear();
  p.collation.clear();
  p.ordering_required = false;
}
constexpr double kDefaultSelectionLimitSelectivity = 0.1;
constexpr double kDefaultJoinLimitSelectivity = 0.25;
constexpr double kMinLimitSelectivity = 1e-4;
constexpr double kMaxAttenuatedLimit = 1e18;

size_t AttenuateLimitHint(size_t limit_hint, double selectivity,
                          double fallback_selectivity) noexcept {
  if (limit_hint == kMaxSize || limit_hint == 0) {
    return limit_hint;
  }
  const double raw = (std::isfinite(selectivity) && selectivity > 0.0)
                         ? selectivity
                         : fallback_selectivity;
  const double sel = std::clamp(raw, kMinLimitSelectivity, 1.0);
  const double scaled = std::ceil(static_cast<double>(limit_hint) / sel);
  if (!std::isfinite(scaled) || scaled >= static_cast<double>(kMaxSize) ||
      scaled >= kMaxAttenuatedLimit) {
    return kMaxSize;
  }
  return std::max(limit_hint, static_cast<size_t>(scaled));
}

double QuantizeJoinLimitSelectivity(double selectivity) noexcept {
  if (!std::isfinite(selectivity) || selectivity <= 0.0) {
    return kDefaultJoinLimitSelectivity;
  }
  if (selectivity >= 1.0) {
    return 1.0;
  }
  const double clamped = std::clamp(selectivity, kMinLimitSelectivity, 1.0);
  double bucket = 1.0;
  while (bucket * 0.5 >= clamped && bucket > kMinLimitSelectivity) {
    bucket *= 0.5;
  }
  return bucket;
}

std::pair<const TableStatistics*, const Table*> ResolveStatsAndTable(
    const RuleContext& context, const std::string& rel);

double EstimateSelectionLimitSelectivity(const Memo& m, const LE& e,
                                         const RuleContext& ctx) {
  if (!e.predicate || !*e.predicate) {
    return 1.0;
  }
  const Expr& pred = *e.predicate;
  if (pred->Type() == TT::kConstantValue) {
    return pred->AsConstantValue().GetValue().Truthy() ? 1.0
                                                       : kMinLimitSelectivity;
  }
  if (e.children.size() != 1 || e.children[0] >= m.GroupCount()) {
    return kDefaultSelectionLimitSelectivity;
  }
  const Group& cg = m.Get(e.children[0]);
  double prod_sel = 1.0;
  bool any_est = false;
  for (const Expr& conj : SplitConjuncts(pred)) {
    if (!conj) {
      continue;
    }
    const auto touched = conj->TouchedColumns();
    if (touched.empty()) {
      if (conj->Type() == TT::kConstantValue &&
          !conj->AsConstantValue().GetValue().Truthy()) {
        return kMinLimitSelectivity;
      }
      continue;
    }
    std::string rel;
    bool single_rel = true;
    for (const Col& c : touched) {
      const std::string& cand =
          !c.schema.empty()
              ? c.schema
              : (cg.relations.size() == 1 ? cg.relations[0] : std::string{});
      if (cand.empty()) {
        single_rel = false;
        break;
      }
      if (rel.empty()) {
        rel = cand;
      } else if (!IdentifierEquals(rel, cand)) {
        single_rel = false;
        break;
      }
    }
    if (!single_rel || rel.empty()) {
      prod_sel *= kDefaultSelectionLimitSelectivity;
      any_est = true;
      continue;
    }
    const auto [st, tbl] = ResolveStatsAndTable(ctx, rel);
    if (st == nullptr || tbl == nullptr) {
      prod_sel *= kDefaultSelectionLimitSelectivity;
      any_est = true;
      continue;
    }
    const Schema& phys = tbl->GetSchema();
    std::vector<Column> qcols;
    qcols.reserve(phys.ColumnCount());
    for (size_t i = 0; i < phys.ColumnCount(); ++i) {
      Column c = phys.GetColumn(i);
      c.Name() = Col(rel, c.Name().name);
      qcols.push_back(std::move(c));
    }
    const Schema rel_sc(rel, std::move(qcols));
    const double s = st->EstimateSelectivity(rel_sc, conj);
    if (std::isfinite(s) && s >= 0.0) {
      prod_sel *= std::clamp(s, kMinLimitSelectivity, 1.0);
    } else {
      prod_sel *= kDefaultSelectionLimitSelectivity;
    }
    any_est = true;
  }
  return any_est ? std::clamp(prod_sel, kMinLimitSelectivity, 1.0)
                 : kDefaultSelectionLimitSelectivity;
}

size_t CappedLimit(size_t off, size_t cnt, size_t outer) {
  const size_t eff = std::min(cnt, outer);
  return off > kMaxSize - eff ? kMaxSize : off + eff;
}
std::vector<Expr> OrderingExprs(const std::vector<Col>& ordering) {
  std::vector<Expr> out;
  out.reserve(ordering.size());
  for (const Col& c : ordering) {
    out.push_back(ColumnValueExp(c));
  }
  return out;
}
std::string FormatProps(const PP& p) {
  std::string out =
      p.require_row_position ? "row_position=true" : "row_position=false";
  out.reserve(256 + (p.ordering.size() * 32) + p.collation.size());
  out += p.wait_for_write_intent ? ", wait_for_write_intent=true, ordering=["
                                 : ", wait_for_write_intent=false, ordering=[";
  for (size_t i = 0; i < p.ordering.size(); ++i) {
    out += (i > 0 ? "," : "") + p.ordering[i].ToString();
    if (i < p.sort_ascending.size()) {
      out += p.sort_ascending[i] ? " ASC" : " DESC";
    }
    if (i < p.sort_nulls_first.size()) {
      if (const auto nf = p.sort_nulls_first[i]; nf.has_value()) {
        out += *nf ? " NULLS FIRST" : " NULLS LAST";
      }
    }
    if (i < p.sort_collations.size() && !p.sort_collations[i].empty()) {
      out.append(" COLLATE ").append(p.sort_collations[i]);
    }
  }
  out += "], limit_hint=";
  if (p.limit_hint == kMaxSize) {
    out += "unlimited";
  } else {
    AppendInteger(out, p.limit_hint);
  }
  out += ", access_method=";
  AppendInteger(out, static_cast<int>(p.access_method));
  if (!p.collation.empty()) {
    out.append(", collation=").append(p.collation);
  }
  return out;
}
std::string PhysOpName(const Plan& plan) {
  if (!plan) {
    return "unknown";
  }
  const std::string t = plan->ToString();
  const size_t b = t.find_first_not_of(" \t\r\n");
  if (b == std::string::npos) {
    return "unknown";
  }
  const size_t e = t.find_first_of(": \t\r\n", b);
  return t.substr(b, e == std::string::npos ? e : e - b);
}
std::vector<std::string> MemoColsCollations(const Memo& m, GroupId cg,
                                            const std::vector<Col>& cols) {
  const auto& schemas = m.GetTableSchemas();
  const auto is_ci = [&](const std::string& rel, const std::string& name) {
    const Column* c = FindCol(schemas, rel, name);
    return c && c->GetCollation() ==
                    static_cast<uint8_t>(Collation::kCaseInsensitive);
  };
  std::vector<std::string> out;
  out.reserve(cols.size());
  for (const Col& col : cols) {
    const bool hit =
        !col.schema.empty()
            ? is_ci(col.schema, col.name)
            : (cg < m.GroupCount() &&
               rg::any_of(
                   m.Get(cg).relations,
                   [&](const std::string& r) { return is_ci(r, col.name); }));
    out.emplace_back(hit ? CollationName(Collation::kCaseInsensitive) : "");
  }
  return out;
}
std::string SummaryCollation(const std::vector<std::string>& per_key) {
  const bool any_ci = rg::any_of(per_key, [](const std::string& s) {
    return CollationFromName(s) == Collation::kCaseInsensitive;
  });
  return any_ci ? std::string(CollationName(Collation::kCaseInsensitive))
                : std::string{};
}
constexpr size_t kMaxOrderCands = 8;

void TrimOrderProps(PP& p, size_t n) {
  p.ordering.resize(n);
  if (p.sort_ascending.size() > n) {
    p.sort_ascending.resize(n);
  }
  if (p.sort_nulls_first.size() > n) {
    p.sort_nulls_first.resize(n);
  }
  if (p.sort_collations.size() > n) {
    p.sort_collations.resize(n);
  }
  p.collation = SummaryCollation(p.sort_collations);
}

// Returns the longest prefix length [0, cols.size()] of `cols` that a physical
// source in `cg` (index with optional pinned constant leading keys, clustered
// order, EC-equivalent indexed columns, DerivedPlan, Sort/TopN, StreamAgg,
// UnionAll, or order-preserving unary wrappers) can plausibly deliver without
// sorting. Returns 0 when every column in `cols` is already constant (no extra
// soft-order subproblem needed).
size_t GroupMaxOrderPrefix(  // NOLINT(misc-no-recursion)
    const Memo& m, GroupId cg, const std::vector<Col>& cols,
    const RuleContext& ctx, int depth = 0) {
  if (depth > 4 || cg >= m.GroupCount() || cols.empty()) {
    return 0;
  }
  cg = m.FindGroup(cg);
  const Group& grp = m.Get(cg);
  const LogicalProperties& lp = grp.logical_properties;
  const auto resolve_col_id =
      [&](const Col& c) -> std::optional<plan_ir::ColumnId> {
    if (auto cid = ResolveScopedOrSyntheticColumnId(m, c, &grp.relations)) {
      return cid;
    }
    if (c.schema.empty() && grp.relations.size() == 1) {
      return m.ResolveColumnId(Col(grp.relations.front(), c.name),
                               &grp.relations);
    }
    return std::nullopt;
  };
  const auto is_const_col = [&](const Col& c) -> bool {
    const auto cid = resolve_col_id(c);
    return cid.has_value() && lp.constant_column_ids.Test(cid->value);
  };
  if (rg::all_of(cols, is_const_col)) {
    return 0;
  }
  const auto cols_equiv = [&](const Col& idx_col, const Col& req_col,
                              const std::string& rel) -> bool {
    const bool direct_rel_ok = req_col.schema.empty()
                                   ? (grp.relations.size() == 1)
                                   : IdentifierEquals(req_col.schema, rel);
    if (direct_rel_ok && IdentifierEquals(idx_col.name, req_col.name)) {
      return true;
    }
    const auto aid = resolve_col_id(idx_col);
    const auto bid = resolve_col_id(req_col);
    if (!aid.has_value() || !bid.has_value()) {
      return false;
    }
    if (*aid == *bid) {
      return true;
    }
    return rg::any_of(lp.typed_equivalence_classes, [&](const auto& tec) {
      return Has(tec.column_ids, *aid) && Has(tec.column_ids, *bid);
    });
  };

  size_t best = 0;
  for (const std::string& rel : grp.relations) {
    if (best == cols.size()) {
      break;
    }
    const auto tit = ctx.tables.find(rel);
    if (tit == ctx.tables.end() || tit->second == nullptr) {
      if (ctx.implementation_rules == nullptr) {
        return cols.size();
      }
      continue;
    }
    const Table& tbl = *tit->second;
    const Schema& tsc = tbl.GetSchema();
    for (size_t i = 0; i < tbl.IndexCount() && best < cols.size(); ++i) {
      const Index& idx = tbl.GetIndex(i);
      size_t k = 0;
      size_t ik = 0;
      size_t real_matches = 0;
      while (k < cols.size()) {
        if (is_const_col(cols[k])) {
          ++k;
          continue;
        }
        bool matched_k = false;
        while (ik < idx.sc_.key_.size()) {
          const slot_t slot = idx.sc_.key_[ik];
          if (slot >= tsc.ColumnCount()) {
            ik = idx.sc_.key_.size();
            break;
          }
          const Col icol(rel, tsc.GetColumn(slot).Name().name);
          if (cols_equiv(icol, cols[k], rel)) {
            ++ik;
            ++k;
            ++real_matches;
            matched_k = true;
            break;
          }
          if (is_const_col(icol)) {
            ++ik;
            continue;
          }
          break;
        }
        if (!matched_k) {
          break;
        }
      }
      if (real_matches > 0) {
        best = std::max(best, k);
      }
    }
    if (best < cols.size()) {
      if (const auto sit = ctx.statistics.find(rel);
          sit != ctx.statistics.end() && sit->second != nullptr) {
        const slot_t cslot = ClusteredOrderColumn(tbl, *sit->second);
        if (cslot != kNoClusteredColumn && cslot < tsc.ColumnCount()) {
          const Col ccol(rel, tsc.GetColumn(cslot).Name().name);
          size_t k = 0;
          while (k < cols.size() && is_const_col(cols[k])) {
            ++k;
          }
          if (k < cols.size() && cols_equiv(ccol, cols[k], rel)) {
            ++k;
            while (k < cols.size() && is_const_col(cols[k])) {
              ++k;
            }
            best = std::max(best, k);
          }
        }
      }
    }
  }
  if (best < cols.size()) {
    for (const LE& ge : grp.expressions) {
      if (ge.operation == LO::kDerivedPlan && ge.derived_plan != nullptr) {
        size_t matched = 0;
        for (size_t k = 1; k <= cols.size(); ++k) {
          std::vector<Expr> pfx;
          pfx.reserve(k);
          for (size_t j = 0; j < k; ++j) {
            pfx.push_back(ColumnValueExp(cols[j]));
          }
          if (ge.derived_plan->IsOrderedBy(pfx, std::vector<bool>(k, true)) ||
              ge.derived_plan->IsOrderedBy(pfx, std::vector<bool>(k, false))) {
            matched = k;
          } else {
            break;
          }
        }
        best = std::max(best, matched);
      } else if (ge.operation == LO::kVectorSearch) {
        const Col& c0 = cols[0];
        if (IdentifierEquals(c0.name, "distance") &&
            (c0.schema.empty() || Has(grp.relations, c0.schema) ||
             (!ge.table.empty() && IdentifierEquals(c0.schema, ge.table)))) {
          best = std::max<size_t>(best, 1);
        }
      } else if (OneOf(ge.operation, LO::kSort, LO::kTopN)) {
        size_t matched = 0;
        const size_t limit = std::min(ge.target_list.size(), cols.size());
        for (size_t k = 0; k < limit; ++k) {
          const Expr& tk = ge.target_list[k].expression;
          if (!IsCol(tk) || !IdentifierEquals(ColOf(tk).name, cols[k].name)) {
            break;
          }
          ++matched;
        }
        best = std::max(best, matched);
      } else if (ge.operation == LO::kAggregation) {
        const auto& ak =
            ge.grouping_sets.empty() ? ge.partition_by : ge.grouping_sets;
        size_t matched = 0;
        for (size_t k = 0; k < cols.size(); ++k) {
          const bool found = rg::any_of(ak, [&](const Expr& ke) {
            return IsCol(ke) && IdentifierEquals(ColOf(ke).name, cols[k].name);
          });
          if (!found) {
            break;
          }
          ++matched;
        }
        best = std::max(best, matched);
      } else if (ge.operation == LO::kDistinct) {
        size_t matched = 0;
        if (ge.target_list.empty()) {
          matched = cols.size();
        } else {
          const size_t limit = std::min(ge.target_list.size(), cols.size());
          for (size_t k = 0; k < limit; ++k) {
            const Expr& tk = ge.target_list[k].expression;
            const bool name_hit =
                !ge.target_list[k].name.empty() &&
                IdentifierEquals(ge.target_list[k].name, cols[k].name);
            const bool col_hit =
                IsCol(tk) && IdentifierEquals(ColOf(tk).name, cols[k].name);
            if (!name_hit && !col_hit) {
              break;
            }
            ++matched;
          }
          if (matched == 0 && ge.children.size() == 1 && ge.children[0] != cg &&
              depth < 4) {
            matched =
                GroupMaxOrderPrefix(m, ge.children[0], cols, ctx, depth + 1);
          }
        }
        best = std::max(best, matched);
      } else if (ge.operation == LO::kUnionAll) {
        // ImplSetOp supports MergeAppend only for UNION ALL.
        best = cols.size();
      } else if (ge.operation == LO::kProjection && ge.children.size() == 1 &&
                 ge.children[0] != cg && depth < 4) {
        std::vector<Col> mapped;
        mapped.reserve(cols.size());
        for (const Col& req_c : cols) {
          const NE* hit = nullptr;
          for (const NE& out : ge.target_list) {
            if (!IsCol(out.expression)) {
              continue;
            }
            const Col& src = ColOf(out.expression);
            if (IdentifierEquals(out.name, req_c.name) ||
                (!req_c.schema.empty() && src == req_c)) {
              hit = &out;
              break;
            }
          }
          if (hit == nullptr) {
            break;
          }
          mapped.push_back(ColOf(hit->expression));
        }
        if (!mapped.empty()) {
          best = std::max(best, GroupMaxOrderPrefix(m, ge.children[0], mapped,
                                                    ctx, depth + 1));
        }
      } else if (OneOf(ge.operation, LO::kSelection, LO::kLimit) &&
                 ge.children.size() == 1 && ge.children[0] != cg && depth < 4) {
        best = std::max(
            best, GroupMaxOrderPrefix(m, ge.children[0], cols, ctx, depth + 1));
      } else if (ge.operation == LO::kCteAnchor && ge.children.size() == 2 &&
                 ge.children[1] != cg && depth < 4) {
        best = std::max(
            best, GroupMaxOrderPrefix(m, ge.children[1], cols, ctx, depth + 1));
      } else if (ge.operation == LO::kCteConsumer && ge.children.size() == 1 &&
                 ge.children[0] != cg && depth < 4) {
        std::vector<Col> mapped = cols;
        if (!ge.table.empty()) {
          for (Col& mc : mapped) {
            if (IdentifierEquals(mc.schema, ge.table)) {
              mc.schema.clear();
            }
          }
        }
        best = std::max(best, GroupMaxOrderPrefix(m, ge.children[0], mapped,
                                                  ctx, depth + 1));
      }
      if (best == cols.size()) {
        break;
      }
    }
  }
  return best;
}

struct SetOpChildCol {
  Col col{};
  Collation collation{Collation::kNone};
};

// Resolves a SetOp child group's ordered output columns and collations without
// walking cycles so CandidateChildProps matches ImplSetOp's per-slot contract.
std::optional<std::vector<SetOpChildCol>>
TryResolveSetOpChildCols(  // NOLINT(misc-no-recursion)
    const Memo& m, GroupId gid, const RuleContext& ctx, int depth,
    std::unordered_set<GroupId>* visited) {
  if (depth > 4 || gid >= m.GroupCount()) {
    return std::nullopt;
  }
  gid = m.FindGroup(gid);
  if (gid >= m.GroupCount() || !visited->insert(gid).second) {
    return std::nullopt;
  }
  const auto from_schema =
      [](const Schema& sc) -> std::optional<std::vector<SetOpChildCol>> {
    if (sc.ColumnCount() == 0) {
      return std::nullopt;
    }
    std::vector<SetOpChildCol> cols;
    cols.reserve(sc.ColumnCount());
    for (size_t i = 0; i < sc.ColumnCount(); ++i) {
      const Column& c = sc.GetColumn(i);
      if (sc.Offset(c.Name()) != static_cast<int>(i)) {
        return std::nullopt;
      }
      cols.push_back({c.Name(), static_cast<Collation>(c.GetCollation())});
    }
    return cols;
  };
  const Group& g = m.Get(gid);
  for (const LE& ce : g.expressions) {
    if (ce.operation == LO::kDerivedPlan && ce.derived_plan != nullptr) {
      if (auto cols = from_schema(ce.derived_plan->GetSchema())) {
        return cols;
      }
    }
    if (OneOf(ce.operation, LO::kProjection, LO::kAggregation, LO::kWindow,
              LO::kValues, LO::kDummyScan, LO::kVectorSearch, LO::kUnion,
              LO::kUnionAll, LO::kIntersect, LO::kIntersectAll, LO::kExcept,
              LO::kExceptAll) &&
        ce.output_schema.ColumnCount() > 0) {
      if (auto cols = from_schema(ce.output_schema)) {
        return cols;
      }
    }
    if (ce.operation == LO::kCteConsumer) {
      if (ce.output_schema.ColumnCount() > 0) {
        if (auto cols = from_schema(ce.output_schema)) {
          return cols;
        }
      }
      if (ce.cte_id != plan_ir::kInvalidCteId) {
        if (const auto* meta = m.Ctes().Find(ce.cte_id);
            meta != nullptr && meta->output_schema.ColumnCount() > 0) {
          if (auto cols = from_schema(meta->output_schema)) {
            return cols;
          }
        }
      }
    }
    if (ce.operation == LO::kScan && !ce.table.empty()) {
      // Match ScanAlternatives / EstimateLogicalLeafCardinality: an aliased
      // scan's group relation differs from `ce.table` even when that alias
      // also names another entry in `ctx.tables` (e.g. a CTE-inlined copy).
      const std::string& out_rel =
          (g.relations.size() == 1 && !g.relations[0].empty() &&
           g.relations[0] != ce.table)
              ? g.relations[0]
              : ce.table;
      const Schema* base = nullptr;
      if (const auto tit = ctx.tables.find(ce.table);
          tit != ctx.tables.end() && tit->second != nullptr) {
        base = &tit->second->GetSchema();
      } else if (const auto sit = m.GetTableSchemas().find(ce.table);
                 sit != m.GetTableSchemas().end()) {
        base = &sit->second;
      }
      if (const auto pit = ctx.scan_projections.find(ce.table);
          out_rel == ce.table && pit != ctx.scan_projections.end() &&
          !pit->second.empty() && !g.tag.starts_with("self_join_win_base:")) {
        std::optional<Schema> qualified_owned;
        std::vector<SetOpChildCol> cols;
        cols.reserve(pit->second.size());
        bool ok = true;
        for (const NE& ne : pit->second) {
          if (!IsCol(ne.expression)) {
            ok = false;
            break;
          }
          const Col& cn = ColOf(ne.expression);
          // Match BuildFullScanAlt + RenameToRelation: scan_projections stores
          // physical-table-qualified names evaluated against `*base` before
          // renaming outputs to `ce.table`.
          Col out_col =
              (!ne.name.empty() || cn.schema.empty() ||
               (base != nullptr && IdentifierEquals(cn.schema, base->Name())))
                  ? Col(ce.table, !ne.name.empty() ? ne.name : cn.name)
                  : cn;
          Collation coll = Collation::kNone;
          if (base != nullptr) {
            if (base->Name() != ce.table && base->Offset(cn) < 0) {
              if (!qualified_owned.has_value()) {
                qualified_owned.emplace(base->WithName(ce.table));
              }
              coll = CollationOfExpression(ne.expression, *qualified_owned);
            } else {
              coll = CollationOfExpression(ne.expression, *base);
            }
          } else {
            coll = CollationOfExpression(ne.expression);
          }
          cols.push_back({std::move(out_col), coll});
        }
        if (ok) {
          for (size_t i = 0; i < cols.size() && ok; ++i) {
            for (size_t j = i + 1; j < cols.size(); ++j) {
              if (cols[i].col == cols[j].col) {
                ok = false;
                break;
              }
            }
          }
          if (ok) {
            return cols;
          }
        }
        continue;
      }
      if (base != nullptr && base->ColumnCount() > 0) {
        if (auto cols = from_schema(
                base->Name() == out_rel ? *base : base->WithName(out_rel))) {
          return cols;
        }
      }
    }
    if (OneOf(ce.operation, LO::kSelection, LO::kSort, LO::kTopN, LO::kLimit,
              LO::kDistinct, LO::kEmpty) &&
        ce.children.size() == 1 && ce.children[0] != gid) {
      if (auto cols = TryResolveSetOpChildCols(m, ce.children[0], ctx,
                                               depth + 1, visited)) {
        return cols;
      }
    }
  }
  return std::nullopt;
}

std::vector<std::vector<PP>> CandidateChildProps(const Memo& m, GroupId grp_id,
                                                 const LE& e,
                                                 std::vector<PP> base,
                                                 const RuleContext& ctx,
                                                 const PP& props) {
  if (ctx.distribution && OneOf(e.operation, LO::kAggregation, LO::kTopN) &&
      base.size() == 1) {
    // Allow ordering / limit-hint exploration to proceed jointly below, while
    // keeping distribution unconstrained (D::kAny) for the reduction input.
    base[0].distribution = Distribution::kAny;
    base[0].distribution_key = 0;
    base[0].transfer = TransferMode::kOff;
    base[0].bag = BagForm::kRows;
  }
  if (e.operation == LO::kCteAnchor && base.size() == 2 &&
      e.cte_id != plan_ir::kInvalidCteId) {
    constexpr size_t kMaxActiveCteChoices = 6;
    std::vector<std::vector<PP>> cte_sets;
    cte_sets.push_back(base);
    const auto* meta = m.Ctes().Find(e.cte_id);
    const bool can_inline =
        (meta != nullptr && meta->CanInline()) &&
        static_cast<bool>(m.CteInlineCallback()) &&
        !rg::binary_search(props.forced_inline_ctes, e.cte_id) &&
        props.forced_inline_ctes.size() < kMaxActiveCteChoices;
    if (can_inline) {
      std::vector<PP> inl = base;
      auto& scope_forced = inl[1].forced_inline_ctes;
      auto pos = rg::lower_bound(scope_forced, e.cte_id);
      if (pos == scope_forced.end() || *pos != e.cte_id) {
        scope_forced.insert(pos, e.cte_id);
      }
      cte_sets.push_back(std::move(inl));
    }
    return cte_sets;
  }
  const auto fill_coll = [&](GroupId cg, PP& p) {
    auto inferred = MemoColsCollations(m, cg, p.ordering);
    if (p.sort_collations.size() < inferred.size()) {
      p.sort_collations.resize(inferred.size());
    }
    for (size_t i = 0; i < inferred.size(); ++i) {
      if (p.sort_collations[i].empty()) {
        p.sort_collations[i] = std::move(inferred[i]);
      }
    }
    p.collation = SummaryCollation(p.sort_collations);
  };
  const auto normalize_nulls_first = [](PP& p) {
    if (p.sort_nulls_first.size() < p.sort_ascending.size()) {
      p.sort_nulls_first.resize(p.sort_ascending.size());
    }
    for (size_t i = 0; i < p.sort_ascending.size(); ++i) {
      if (!p.sort_nulls_first[i].has_value()) {
        p.sort_nulls_first[i] = p.sort_ascending[i];
      }
    }
  };
  const auto make_soft_ord =
      [&](GroupId cg, const std::vector<Col>& cols, std::vector<bool> asc,
          std::vector<std::optional<bool>> nf, std::vector<std::string> colls,
          const PP& tmpl) {
        PP p = tmpl;
        p.ordering = cols;
        p.sort_ascending = std::move(asc);
        p.sort_nulls_first = std::move(nf);
        // Normalize SQL default NULLS ordering so `:a:?` and `:a:f` share one
        // memo key (ASC -> NULLS FIRST, DESC -> NULLS LAST).
        normalize_nulls_first(p);
        p.sort_collations = std::move(colls);
        p.ordering_required = false;
        fill_coll(cg, p);
        return p;
      };
  const auto group_max_order_prefix = [&](GroupId cg,
                                          const std::vector<Col>& cols) {
    return GroupMaxOrderPrefix(m, cg, cols, ctx);
  };
  const auto uniform_dir_prefix = [](const std::vector<bool>& asc,
                                     size_t max_pfx) {
    if (max_pfx < 2 || asc.size() < 2) {
      return max_pfx;
    }
    size_t u = 1;
    while (u < max_pfx && u < asc.size() && asc[u] == asc[0]) {
      ++u;
    }
    return u;
  };
  const auto group_may_deliver_order = [&](GroupId cg, const Col& lead_col) {
    return group_max_order_prefix(cg, {lead_col}) > 0;
  };
  const bool is_topn1 = e.operation == LO::kTopN && base.size() == 1;
  if (is_topn1 && !base[0].ordering.empty()) {
    normalize_nulls_first(base[0]);
    fill_coll(e.children[0], base[0]);
  }
  std::vector<std::vector<PP>> sets;
  const auto add_cand = [&](std::vector<PP> cand) {
    if (sets.size() < kMaxOrderCands && !Has(sets, cand)) {
      sets.push_back(std::move(cand));
    }
  };
  if (is_topn1 && !base[0].ordering.empty() && !base[0].ordering_required) {
    // Always offer unordered input so TopN compares OocTopNSink heap against
    // an ordered child (e.g. IndexScan + Limit), and only spawn the longest
    // deliverable prefix (plus the uniform-direction prefix for mixed ASC/DESC
    // keys so IncrementalSort can reuse a single-direction index scan).
    PP unord = base[0];
    ClearOrdering(unord);
    // An unordered child of a keyed TopN must be consumed in full.
    unord.limit_hint = kMaxSize;
    add_cand({std::move(unord)});
    const size_t max_pfx =
        group_max_order_prefix(e.children[0], base[0].ordering);
    if (max_pfx > 0) {
      auto part = base;
      if (max_pfx < part[0].ordering.size()) {
        TrimOrderProps(part[0], max_pfx);
      }
      add_cand(std::move(part));
      const size_t upfx = uniform_dir_prefix(base[0].sort_ascending, max_pfx);
      if (upfx > 0 && upfx < max_pfx) {
        auto u_part = base;
        TrimOrderProps(u_part[0], upfx);
        add_cand(std::move(u_part));
      }
    }
  } else {
    sets.push_back(base);
    if (is_topn1 && !base[0].ordering.empty()) {
      const size_t max_pfx =
          group_max_order_prefix(e.children[0], base[0].ordering);
      if (max_pfx > 0 && max_pfx < base[0].ordering.size()) {
        auto part = base;
        TrimOrderProps(part[0], max_pfx);
        add_cand(std::move(part));
      }
      const size_t upfx = uniform_dir_prefix(base[0].sort_ascending, max_pfx);
      if (upfx > 0 && upfx < max_pfx) {
        auto u_part = base;
        TrimOrderProps(u_part[0], upfx);
        add_cand(std::move(u_part));
      }
    }
  }
  if (e.children.size() == 1 &&
      OneOf(e.operation, LO::kAggregation, LO::kSort)) {
    const bool is_sort = e.operation == LO::kSort;
    const auto& ak = e.grouping_sets.empty() ? e.partition_by : e.grouping_sets;
    const size_t n = is_sort ? e.target_list.size() : ak.size();
    std::vector<Col> cols;
    std::vector<std::string> colls;
    bool all_cols = (n > 0);
    for (size_t k = 0; k < n; ++k) {
      const Expr& key = is_sort ? e.target_list[k].expression : ak[k];
      const Collation kc = CollationOfExpression(key);
      const ExpressionBase* u = kc != Collation::kNone
                                    ? plan_detail::UnwrapCollateKey(key)
                                    : key.get();
      if (!u || u->Type() != TT::kColumnValue) {
        all_cols = false;
        break;
      }
      cols.push_back(u->AsColumnValue().GetColumnName());
      colls.emplace_back(CollationName(kc));
    }
    if (all_cols) {
      auto asc = is_sort ? e.sort_ascending : std::vector<bool>(n, true);
      auto nf = is_sort ? e.sort_nulls_first
                        : std::vector<std::optional<bool>>(n, true);
      const size_t max_pfx = group_max_order_prefix(e.children[0], cols);
      if (is_sort) {
        if (max_pfx > 0) {
          PP ord = make_soft_ord(e.children[0], cols, asc, nf, colls, base[0]);
          if (max_pfx < cols.size()) {
            TrimOrderProps(ord, max_pfx);
          }
          add_cand({std::move(ord)});
          const size_t upfx = uniform_dir_prefix(asc, max_pfx);
          if (upfx > 0 && upfx < max_pfx) {
            PP uord =
                make_soft_ord(e.children[0], cols, asc, nf, colls, base[0]);
            TrimOrderProps(uord, upfx);
            add_cand({std::move(uord)});
          }
        }
      } else {
        if (max_pfx == cols.size()) {
          add_cand(
              {make_soft_ord(e.children[0], cols, asc, nf, colls, base[0])});
        } else if (cols.size() >= 2 && cols.size() <= 4) {
          // GROUP BY key reordering (#groupkeys): request any permutation of
          // grouping keys that the child can deliver via an index.
          std::vector<size_t> pidx(cols.size());
          for (size_t pi = 0; pi < pidx.size(); ++pi) {
            pidx[pi] = pi;
          }
          while (std::next_permutation(pidx.begin(), pidx.end())) {
            std::vector<Col> perm;
            std::vector<std::string> pcolls;
            perm.reserve(cols.size());
            pcolls.reserve(cols.size());
            for (size_t idx_k : pidx) {
              perm.push_back(cols[idx_k]);
              pcolls.push_back(colls[idx_k]);
            }
            if (group_max_order_prefix(e.children[0], perm) == perm.size()) {
              add_cand({make_soft_ord(
                  e.children[0], std::move(perm),
                  std::vector<bool>(cols.size(), true),
                  std::vector<std::optional<bool>>(cols.size(), true),
                  std::move(pcolls), base[0])});
              break;
            }
          }
        }
        if (!props.ordering.empty() && cols.size() >= 2) {
          // StreamAgg may group in parent-required key permutation if it covers
          // the exact same group-key set.
          std::vector<Col> perm;
          std::vector<std::string> pcolls;
          for (const Col& req_c : props.ordering) {
            const auto it = rg::find(cols, req_c);
            if (it == cols.end()) {
              perm.clear();
              break;
            }
            perm.push_back(*it);
            pcolls.push_back(colls[static_cast<size_t>(it - cols.begin())]);
          }
          if (perm.size() == cols.size() &&
              group_max_order_prefix(e.children[0], perm) == perm.size()) {
            add_cand({make_soft_ord(
                e.children[0], std::move(perm),
                std::vector<bool>(cols.size(), true),
                std::vector<std::optional<bool>>(cols.size(), true),
                std::move(pcolls), base[0])});
          }
        }
      }
    }
  } else if (e.children.size() == 1 && e.operation == LO::kDistinct) {
    if (!props.ordering.empty() &&
        group_max_order_prefix(e.children[0], props.ordering) ==
            props.ordering.size()) {
      add_cand({make_soft_ord(e.children[0], props.ordering,
                              props.sort_ascending, props.sort_nulls_first,
                              props.sort_collations, base[0])});
    }
    std::vector<Col> dcols;
    std::vector<std::string> dcolls;
    const auto collect_dcols = [&](const std::vector<NE>& tl) {
      dcols.clear();
      dcolls.clear();
      for (const NE& ne : tl) {
        if (!IsCol(ne.expression)) {
          dcols.clear();
          dcolls.clear();
          return;
        }
        dcols.push_back(ColOf(ne.expression));
        dcolls.emplace_back(
            CollationName(CollationOfExpression(ne.expression)));
      }
    };
    if (!e.target_list.empty()) {
      collect_dcols(e.target_list);
    } else if (e.children[0] < m.GroupCount()) {
      const Group& cg = m.Get(m.FindGroup(e.children[0]));
      for (const LE& ce : cg.expressions) {
        if (ce.operation == LO::kProjection && !ce.target_list.empty()) {
          collect_dcols(ce.target_list);
          if (!dcols.empty()) {
            break;
          }
        }
      }
    }
    if (!dcols.empty()) {
      if (group_max_order_prefix(e.children[0], dcols) == dcols.size()) {
        add_cand({make_soft_ord(
            e.children[0], dcols, std::vector<bool>(dcols.size(), true),
            std::vector<std::optional<bool>>(dcols.size(), true), dcolls,
            base[0])});
      } else if (dcols.size() >= 2 && dcols.size() <= 4) {
        // DISTINCT key reordering (#distinctkeys): request any permutation of
        // the distinct columns that an index can deliver.
        std::vector<size_t> pidx(dcols.size());
        for (size_t pi = 0; pi < pidx.size(); ++pi) {
          pidx[pi] = pi;
        }
        while (std::next_permutation(pidx.begin(), pidx.end())) {
          std::vector<Col> perm;
          std::vector<std::string> pcolls;
          perm.reserve(dcols.size());
          pcolls.reserve(dcols.size());
          for (size_t idx_k : pidx) {
            perm.push_back(dcols[idx_k]);
            pcolls.push_back(dcolls[idx_k]);
          }
          if (group_max_order_prefix(e.children[0], perm) == perm.size()) {
            add_cand({make_soft_ord(
                e.children[0], std::move(perm),
                std::vector<bool>(dcols.size(), true),
                std::vector<std::optional<bool>>(dcols.size(), true),
                std::move(pcolls), base[0])});
            break;
          }
        }
      }
    }
  } else if (e.children.size() == 1 && e.operation == LO::kWindow &&
             !e.target_list.empty()) {
    // Emit parent ordering first so >= 7 window specs cannot starve it at
    // kMaxOrderCands (8).
    if (!props.ordering.empty() &&
        group_max_order_prefix(e.children[0], props.ordering) ==
            props.ordering.size()) {
      add_cand({make_soft_ord(e.children[0], props.ordering,
                              props.sort_ascending, props.sort_nulls_first,
                              props.sort_collations, base[0])});
    }
    for (const NE& ne : e.target_list) {
      if (sets.size() >= kMaxOrderCands) {
        break;
      }
      if (!ne.expression || ne.expression->Type() != TT::kWindowFunctionExp) {
        continue;
      }
      const auto& wf = ne.expression->AsWindowFunctionCallExpression();
      std::vector<Col> wcols;
      std::vector<bool> wasc;
      std::vector<std::optional<bool>> wnf;
      std::vector<std::string> wcolls;
      bool ok = true;
      for (const Expr& pe : wf.partition_by) {
        const Collation kc = CollationOfExpression(pe);
        const ExpressionBase* u = kc != Collation::kNone
                                      ? plan_detail::UnwrapCollateKey(pe)
                                      : pe.get();
        if (!u || u->Type() != TT::kColumnValue) {
          ok = false;
          break;
        }
        wcols.push_back(u->AsColumnValue().GetColumnName());
        wasc.push_back(true);
        wnf.push_back(true);
        wcolls.emplace_back(CollationName(kc));
      }
      if (!ok) {
        continue;
      }
      for (const WindowOrderTerm& term : wf.order_by) {
        const Expr& oe = term.expression;
        const Collation kc = CollationOfExpression(oe);
        const ExpressionBase* u = kc != Collation::kNone
                                      ? plan_detail::UnwrapCollateKey(oe)
                                      : oe.get();
        if (!u || u->Type() != TT::kColumnValue) {
          break;
        }
        wcols.push_back(u->AsColumnValue().GetColumnName());
        wasc.push_back(term.ascending);
        wnf.push_back(term.nulls_first);
        wcolls.emplace_back(CollationName(kc));
      }
      if (!wcols.empty() &&
          group_max_order_prefix(e.children[0], wcols) == wcols.size()) {
        add_cand(
            {make_soft_ord(e.children[0], std::move(wcols), std::move(wasc),
                           std::move(wnf), std::move(wcolls), base[0])});
      }
    }
  } else if (e.children.size() == 2 &&
             OneOf(e.operation, LO::kJoin, LO::kOuterJoin, LO::kSemiJoin,
                   LO::kAntiJoin) &&
             base.size() == 2) {
    const bool has_children =
        e.children[0] < m.GroupCount() && e.children[1] < m.GroupCount();
    // Preserve probe-side order only when the join preserves left order and
    // every requested column (or a compatible EC partner) lives in the left
    // child's relation set.
    if (!props.ordering.empty() && has_children &&
        (e.operation != LO::kOuterJoin || e.join_type == 0)) {
      const auto& lrels = m.Get(e.children[0]).relations;
      const auto* grp_tecs =
          grp_id < m.GroupCount()
              ? &m.Get(grp_id).logical_properties.typed_equivalence_classes
              : nullptr;
      const Collation fb_coll = CollationFromName(props.collation);
      std::vector<Col> left_cols;
      left_cols.reserve(props.ordering.size());
      bool all_in_left = true;
      for (size_t oi = 0; oi < props.ordering.size(); ++oi) {
        const Col& c = props.ordering[oi];
        if (!c.schema.empty() ? Has(lrels, c.schema) : lrels.size() == 1) {
          left_cols.push_back(c);
          continue;
        }
        std::optional<Col> mapped;
        if (grp_tecs != nullptr) {
          const Collation rc = detail::CanonicalEqCollation(
              oi < props.sort_collations.size()
                  ? CollationFromName(props.sort_collations[oi])
                  : fb_coll);
          const std::string cs = c.ToString();
          for (const auto& tec : *grp_tecs) {
            const Collation tc = detail::CanonicalEqCollation(
                static_cast<Collation>(tec.collation));
            if ((tc != Collation::kBinary && rc == Collation::kBinary) ||
                !Has(tec.columns, cs)) {
              continue;
            }
            for (const std::string& mem : tec.columns) {
              const auto dot = mem.find('.');
              if (dot != std::string::npos && Has(lrels, mem.substr(0, dot))) {
                mapped = Col(mem.substr(0, dot), mem.substr(dot + 1));
                break;
              }
            }
            if (mapped.has_value()) {
              break;
            }
          }
        }
        if (!mapped.has_value()) {
          all_in_left = false;
          break;
        }
        left_cols.push_back(std::move(*mapped));
      }
      if (all_in_left && !left_cols.empty() &&
          (props.ordering_required ||
           group_may_deliver_order(e.children[0], left_cols[0]))) {
        std::vector<PP> left_ord = base;
        left_ord[0] = make_soft_ord(
            e.children[0], std::move(left_cols), props.sort_ascending,
            props.sort_nulls_first, props.sort_collations, base[0]);
        add_cand(std::move(left_ord));
      }
    }
    // Equi-join / band-join key interesting orders for MergeJoin / BandJoin.
    // Deduplicate repeated and EC-redundant columns so multi-way equivalence
    // classes do not explode `best_` with identical key permutations.
    if (e.predicate && *e.predicate && has_children) {
      const Group& lg = m.Get(e.children[0]);
      const Group& rg = m.Get(e.children[1]);
      const auto& lrels = lg.relations;
      const auto& rrels = rg.relations;
      const auto same_in_group = [](const Group& grp, const Col& a,
                                    const Col& b) {
        if (a == b) {
          return true;
        }
        const std::string sa = a.ToString();
        const std::string sb = b.ToString();
        return rg::any_of(grp.logical_properties.typed_equivalence_classes,
                          [&](const auto& tec) {
                            return Has(tec.columns, sa) && Has(tec.columns, sb);
                          });
      };
      std::vector<Col> lkeys, rkeys;
      std::vector<Col> eq_lcols, eq_rcols;
      std::vector<std::string> kcolls;
      for (const Expr& conj : SplitConjuncts(*e.predicate)) {
        if (!conj || conj->Type() != TT::kBinaryExp) {
          continue;
        }
        const auto& b = conj->AsBinaryExpression();
        if (!OneOf(b.Op(), BinaryOperation::kEquals,
                   BinaryOperation::kIsNotDistinctFrom,
                   BinaryOperation::kLessThan, BinaryOperation::kLessThanEquals,
                   BinaryOperation::kGreaterThan,
                   BinaryOperation::kGreaterThanEquals) ||
            !IsCol(b.Left()) || !IsCol(b.Right())) {
          continue;
        }
        const Col& c1 = ColOf(b.Left());
        const Col& c2 = ColOf(b.Right());
        Col lc, rc;
        std::string kc;
        if (Has(lrels, c1.schema) && Has(rrels, c2.schema)) {
          lc = c1;
          rc = c2;
          kc = CollationName(CollationOfExpression(b.Left()));
        } else if (Has(rrels, c1.schema) && Has(lrels, c2.schema)) {
          lc = c2;
          rc = c1;
          kc = CollationName(CollationOfExpression(b.Right()));
        } else {
          continue;
        }
        if (b.Op() == BinaryOperation::kEquals) {
          eq_lcols.push_back(lc);
          eq_rcols.push_back(rc);
        }
        // Skip duplicate/EC-equivalent keys already represented on either side.
        bool dup = false;
        for (size_t i = 0; i < lkeys.size(); ++i) {
          if (same_in_group(lg, lkeys[i], lc) ||
              same_in_group(rg, rkeys[i], rc)) {
            dup = true;
            break;
          }
        }
        if (dup) {
          continue;
        }
        lkeys.push_back(std::move(lc));
        rkeys.push_back(std::move(rc));
        kcolls.push_back(std::move(kc));
      }
      if (!lkeys.empty()) {
        const bool l_may = group_may_deliver_order(e.children[0], lkeys[0]);
        const bool r_may = group_may_deliver_order(e.children[1], rkeys[0]);
        if (l_may || r_may) {
          std::vector<bool> asc(lkeys.size(), true);
          std::vector<std::optional<bool>> nf(lkeys.size(), true);
          const bool preserves_left =
              e.operation != LO::kOuterJoin || e.join_type == 0;
          if (preserves_left && !props.ordering.empty()) {
            const size_t n = std::min(props.ordering.size(), lkeys.size());
            bool prefix_match = true;
            for (size_t i = 0; i < n; ++i) {
              if (!same_in_group(lg, lkeys[i], props.ordering[i])) {
                prefix_match = false;
                break;
              }
            }
            if (prefix_match) {
              for (size_t i = 0; i < n; ++i) {
                const bool a = i < props.sort_ascending.size()
                                   ? props.sort_ascending[i]
                                   : true;
                asc[i] = a;
                nf[i] = a;
              }
            }
          }
          std::vector<PP> mj = base;
          if (l_may) {
            mj[0] =
                make_soft_ord(e.children[0], lkeys, asc, nf, kcolls, base[0]);
          }
          if (r_may) {
            mj[1] =
                make_soft_ord(e.children[1], rkeys, asc, nf, kcolls, base[1]);
          }
          add_cand(std::move(mj));
        }
      }
      // IndexJoin probe-key ordering: actively explore ordered probe inputs on
      // the outer (left) side matching each right-table index key prefix so
      // IndexJoin's ordered-probe discount (`kOrderedLookupProbeFactor`) is
      // discovered by search rather than accidental.
      const bool ij_eligible_op =
          !props.require_row_position && !eq_lcols.empty() &&
          rrels.size() == 1 &&
          (e.operation != LO::kOuterJoin || e.join_type == 0) &&
          (e.operation != LO::kAntiJoin ||
           e.join_type != static_cast<uint8_t>(JoinKind::kNullAwareAnti)) &&
          (e.operation != LO::kJoin ||
           (e.join_type != static_cast<uint8_t>(JoinKind::kMark) &&
            e.join_type != static_cast<uint8_t>(JoinKind::kSingle)));
      if (ij_eligible_op) {
        const std::string& rrel = rrels[0];
        const auto [rst, rtbl] = ResolveStatsAndTable(ctx, rrel);
        (void)rst;
        if (rtbl != nullptr && rtbl->IndexCount() > 0) {
          const Schema& phys = rtbl->GetSchema();
          std::vector<Col> rphys;
          rphys.reserve(eq_rcols.size());
          for (const Col& rc : eq_rcols) {
            rphys.push_back((rc.schema == rrel && rrel != phys.Name())
                                ? Col(phys.Name(), rc.name)
                                : rc);
          }
          for (size_t ii = 0; ii < rtbl->IndexCount(); ++ii) {
            const Index& idx = rtbl->GetIndex(ii);
            if (idx.sc_.IsSearch()) {
              continue;
            }
            const auto probe =
                tinylamb::DeriveLookupSeek(idx, phys, rphys, eq_lcols);
            if (!probe || probe->left_columns.empty() ||
                !group_may_deliver_order(e.children[0],
                                         probe->left_columns[0])) {
              continue;
            }
            const size_t plen = probe->left_columns.size();
            std::vector<std::string> probe_colls;
            probe_colls.reserve(plen);
            for (size_t k = 0; k < plen; ++k) {
              const Column* rcol = rule_detail::LookupSchemaCol(
                  phys, probe->right_columns[k].name);
              const bool ci =
                  idx.sc_.KeyCollation(k) == Collation::kCaseInsensitive ||
                  (rcol != nullptr &&
                   rcol->GetCollation() ==
                       static_cast<uint8_t>(Collation::kCaseInsensitive));
              probe_colls.emplace_back(CollationName(
                  ci ? Collation::kCaseInsensitive : Collation::kNone));
            }
            std::vector<PP> ij = base;
            ij[0] = make_soft_ord(e.children[0], probe->left_columns,
                                  std::vector<bool>(plen, true),
                                  std::vector<std::optional<bool>>(plen, true),
                                  std::move(probe_colls), base[0]);
            // Skip emitting a duplicate left-ordered candidate when MergeJoin
            // or an earlier candidate already explores the exact same left
            // probe properties (IndexJoin bypasses the right child via
            // child_cost_override and already sees that ordered left child).
            if (!rg::any_of(sets, [&](const std::vector<PP>& existing) {
                  return !existing.empty() && existing[0] == ij[0];
                })) {
              add_cand(std::move(ij));
            }
          }
        }
      }
    }
  } else if (e.operation == LO::kUnionAll && !props.ordering.empty() &&
             base.size() == e.children.size()) {
    std::vector<PP> setop = base;
    for (size_t i = 0; i < setop.size(); ++i) {
      setop[i] =
          make_soft_ord(e.children[i], props.ordering, props.sort_ascending,
                        props.sort_nulls_first, props.sort_collations, base[i]);
    }
    add_cand(std::move(setop));
  } else if (OneOf(e.operation, LO::kUnion, LO::kIntersect, LO::kIntersectAll,
                   LO::kExcept, LO::kExceptAll) &&
             e.children.size() >= 2 && base.size() == e.children.size()) {
    std::vector<std::vector<SetOpChildCol>> child_cols;
    child_cols.reserve(e.children.size());
    bool all_ok = true;
    size_t width = 0;
    for (size_t i = 0; i < e.children.size(); ++i) {
      std::unordered_set<GroupId> visited;
      auto cols = TryResolveSetOpChildCols(m, e.children[i], ctx, 0, &visited);
      if (!cols || cols->empty() || (i > 0 && cols->size() != width)) {
        all_ok = false;
        break;
      }
      width = cols->size();
      child_cols.push_back(std::move(*cols));
    }
    if (all_ok) {
      struct CandOrder {
        std::vector<size_t> slots;
        std::vector<bool> asc;
        std::vector<std::optional<bool>> nf;
      };
      std::vector<CandOrder> cands;
      const auto push_cand = [&](CandOrder co) {
        if (!rg::any_of(cands, [&](const CandOrder& ex) {
              return ex.slots == co.slots && ex.asc == co.asc && ex.nf == co.nf;
            })) {
          cands.push_back(std::move(co));
        }
      };
      if (props.ordering.size() == width) {
        CandOrder req_co;
        req_co.slots.reserve(width);
        req_co.asc.reserve(width);
        req_co.nf.reserve(width);
        std::vector<bool> seen(width, false);
        bool perm_ok = true;
        const Collation fb_coll = CollationFromName(props.collation);
        for (size_t i = 0; i < width; ++i) {
          const Col& rc = props.ordering[i];
          int off = -1;
          for (size_t j = 0; j < width; ++j) {
            const Col& fc = child_cols[0][j].col;
            if (!rc.schema.empty() ? (fc == rc)
                                   : IdentifierEquals(fc.name, rc.name)) {
              if (off >= 0) {
                off = -1;
                break;
              }
              off = static_cast<int>(j);
            }
          }
          if (off < 0 || seen[static_cast<size_t>(off)]) {
            perm_ok = false;
            break;
          }
          seen[static_cast<size_t>(off)] = true;
          const bool asc_i =
              i < props.sort_ascending.size() ? props.sort_ascending[i] : true;
          const std::optional<bool> nf_i = i < props.sort_nulls_first.size()
                                               ? props.sort_nulls_first[i]
                                               : std::optional<bool>(asc_i);
          const Collation want_coll =
              i < props.sort_collations.size()
                  ? CollationFromName(props.sort_collations[i])
                  : fb_coll;
          const Collation col_coll =
              child_cols[0][static_cast<size_t>(off)].collation;
          if ((want_coll == Collation::kCaseInsensitive) !=
              (col_coll == Collation::kCaseInsensitive)) {
            perm_ok = false;
            break;
          }
          req_co.slots.push_back(static_cast<size_t>(off));
          req_co.asc.push_back(asc_i);
          req_co.nf.push_back(nf_i);
        }
        if (perm_ok) {
          push_cand(std::move(req_co));
        }
      }
      for (bool dir : {true, false}) {
        CandOrder nat;
        nat.slots.reserve(width);
        for (size_t c = 0; c < width; ++c) {
          nat.slots.push_back(c);
        }
        nat.asc.assign(width, dir);
        nat.nf.assign(width, dir);
        push_cand(std::move(nat));
      }
      for (const CandOrder& co : cands) {
        std::vector<PP> setop = base;
        bool all_deliverable = true;
        for (size_t bi = 0; bi < e.children.size(); ++bi) {
          std::vector<Col> ccols;
          std::vector<std::string> ccolls;
          ccols.reserve(width);
          ccolls.reserve(width);
          for (size_t j = 0; j < width; ++j) {
            const SetOpChildCol& scc = child_cols[bi][co.slots[j]];
            ccols.push_back(scc.col);
            ccolls.emplace_back(CollationName(scc.collation));
          }
          if (group_max_order_prefix(e.children[bi], ccols) != width) {
            all_deliverable = false;
            break;
          }
          setop[bi] = make_soft_ord(e.children[bi], std::move(ccols), co.asc,
                                    co.nf, std::move(ccolls), base[bi]);
        }
        if (all_deliverable) {
          add_cand(std::move(setop));
        }
      }
    }
  }
  if (ctx.distribution &&
      OneOf(e.operation, LO::kJoin, LO::kOuterJoin, LO::kCrossJoin,
            LO::kSemiJoin, LO::kAntiJoin) &&
      base.size() == 2) {
    auto dsets = DistributedJoinRequirements(m, e, props, *ctx.distribution);
    std::vector<std::vector<PP>> joint;
    joint.reserve(dsets.size() * 2);
    auto add_joint = [&](std::vector<PP> cand) {
      if (!Has(joint, cand)) {
        joint.push_back(std::move(cand));
      }
    };
    for (auto& ds : dsets) {
      if (!props.forced_inline_ctes.empty()) {
        for (PP& dp : ds) {
          dp.forced_inline_ctes = props.forced_inline_ctes;
        }
      }
      add_joint(ds);
    }
    // Compose distribution requirements with ordering / limit-hint candidates
    // discovered above so distribution and ordering are explored jointly in the
    // main Memo (bounded by kMaxOrderCands extra combinations).
    const size_t joint_cap = dsets.size() + kMaxOrderCands;
    for (const auto& ord_cand : sets) {
      if (ord_cand.size() != 2 ||
          (ord_cand[0].ordering.empty() && ord_cand[1].ordering.empty() &&
           ord_cand[0].limit_hint == kMaxSize &&
           ord_cand[1].limit_hint == kMaxSize)) {
        continue;
      }
      for (const auto& ds : dsets) {
        if (joint.size() >= joint_cap) {
          break;
        }
        std::vector<PP> merged = ds;
        for (size_t side = 0; side < 2; ++side) {
          if (!props.forced_inline_ctes.empty()) {
            merged[side].forced_inline_ctes = props.forced_inline_ctes;
          }
          if (!ord_cand[side].ordering.empty()) {
            merged[side].ordering = ord_cand[side].ordering;
            merged[side].ordering_required = ord_cand[side].ordering_required;
            merged[side].sort_ascending = ord_cand[side].sort_ascending;
            merged[side].sort_nulls_first = ord_cand[side].sort_nulls_first;
            merged[side].sort_collations = ord_cand[side].sort_collations;
            merged[side].collation = ord_cand[side].collation;
          }
          if (ord_cand[side].limit_hint != kMaxSize) {
            merged[side].limit_hint = ord_cand[side].limit_hint;
          }
        }
        add_joint(std::move(merged));
      }
      if (joint.size() >= joint_cap) {
        break;
      }
    }
    return joint;
  }
  return sets;
}

bool OrderSatisfiedByPlan(const Memo& memo, const Group& grp, const Plan& plan,
                          const PP& props, const std::vector<Expr>& req_ord,
                          const std::vector<bool>& req_asc) {
  if (!plan) {
    return false;
  }
  if (plan->NodeKind() == PlanKind::kEmpty) {
    return true;
  }
  if (OrderCollationFastPathSafe(*plan) &&
      plan->IsOrderedBy(req_ord, req_asc, props.sort_nulls_first) &&
      SatisfiesOrderingCollation(plan, props)) {
    return true;
  }
  const LogicalProperties& lp = grp.logical_properties;
  std::vector<ColumnOrderKeySpec> req_specs;
  req_specs.reserve(props.ordering.size());
  const Collation fb_coll = CollationFromName(props.collation);
  for (size_t i = 0; i < props.ordering.size(); ++i) {
    const auto cid = ResolveScopedOrSyntheticColumnId(memo, props.ordering[i],
                                                      &grp.relations);
    if (!cid.has_value() || !SearchEngine::PlanPreservesColumnIdentity(
                                memo, grp, *plan, props.ordering[i], *cid)) {
      return false;
    }
    const bool asc_k = i < req_asc.size() ? req_asc[i] : true;
    const std::optional<bool> nf_k = i < props.sort_nulls_first.size()
                                         ? props.sort_nulls_first[i]
                                         : std::nullopt;
    const Collation coll_k = CanonicalOrderCollation(
        i < props.sort_collations.size()
            ? CollationFromName(props.sort_collations[i])
            : fb_coll);
    req_specs.push_back(ColumnOrderKeySpec{*cid, asc_k, nf_k, coll_k});
  }
  std::vector<OrderAtom> prov_atoms;
  (void)ExtractProvidedOrderAtoms(memo, grp, *plan, &prov_atoms);
  std::vector<ColumnOrderKeySpec> prov_specs;
  prov_specs.reserve(prov_atoms.size());
  for (const OrderAtom& pa : prov_atoms) {
    prov_specs.push_back(ColumnOrderKeySpec{pa.column, pa.ascending,
                                            pa.nulls_first, pa.collation});
  }
  ColumnOrderingEquivalenceSet oeq;
  lp.constant_column_ids.ForEachBit([&](size_t bit) {
    oeq.AddConstant(plan_ir::ColumnId{static_cast<uint32_t>(bit)},
                    Collation::kBinary);
  });
  for (const TypedEquivalenceClass& tec : lp.typed_equivalence_classes) {
    if (tec.column_ids.size() < 2) {
      continue;
    }
    const Collation tc = static_cast<Collation>(tec.collation);
    for (size_t i = 1; i < tec.column_ids.size(); ++i) {
      oeq.AddEquivalence(tec.column_ids[0], tec.column_ids[i], tc);
    }
  }
  for (const FunctionalDependency& fd : lp.functional_dependencies) {
    if (fd.determinant_ids.empty() || fd.dependent_ids.empty() ||
        fd.determinant_ids.size() != fd.determinant.size() ||
        fd.dependent_ids.size() != fd.dependent.size()) {
      continue;
    }
    const auto [det_c, dep_c] =
        ResolveFdCollations(memo, grp, &plan->GetSchema(), fd);
    oeq.AddFunctionalDep(ColumnFunctionalDep{
        .determinant = fd.determinant_ids,
        .dependent = fd.dependent_ids,
        .det_collation = det_c,
        .dep_collation = dep_c,
    });
  }
  return oeq.Satisfies(prov_specs, req_specs, lp.not_null_column_ids);
}

std::vector<SortKey> BuildEnforcerKeys(const std::vector<Expr>& req_ord,
                                       const std::vector<bool>& req_asc,
                                       const PP& props) {
  std::vector<SortKey> enforcer_keys;
  enforcer_keys.reserve(req_ord.size());
  const Collation fb_coll = CollationFromName(props.collation);
  for (size_t ki = 0; ki < req_ord.size(); ++ki) {
    const bool asc_k = ki < req_asc.size() ? req_asc[ki] : true;
    const std::optional<bool> nf_k = ki < props.sort_nulls_first.size()
                                         ? props.sort_nulls_first[ki]
                                         : std::nullopt;
    const Collation ck = ki < props.sort_collations.size()
                             ? CollationFromName(props.sort_collations[ki])
                             : fb_coll;
    enforcer_keys.push_back(SortKey{req_ord[ki], asc_k, nf_k, ck});
  }
  return enforcer_keys;
}

bool AllSortKeysResolvable(const Schema& psc,
                           const std::vector<Expr>& req_ord) {
  return rg::all_of(req_ord, [&](const Expr& oe) {
    return oe && oe->Type() == TT::kColumnValue &&
           psc.Offset(oe->AsColumnValue().GetColumnName()) >= 0;
  });
}
template <typename LabelT, typename Fn>
bool RunGuarded(const char* kind, const LabelT& label, size_t* fails, Fn&& fn) {
  try {
    fn();
    return true;
  } catch (const std::bad_alloc&) {
    throw;
  } catch (const std::exception& ex) {
    ++(*fails);
    LOG(WARN) << "Cascades " << kind << " '" << label
              << "' threw: " << ex.what();
  } catch (...) {
    ++(*fails);
    LOG(WARN) << "Cascades " << kind << " '" << label
              << "' threw a non-standard exception";
  }
  return false;
}

}  // namespace

bool LogicalProperties::AreEqual(const std::string& a,
                                 const std::string& b) const {
  return MatchPropCol(a, b, single_relation) ||
         rg::any_of(equivalence_classes, [&](const auto& ec) {
           return SetMatches(ec, a, single_relation) &&
                  SetMatches(ec, b, single_relation);
         });
}
bool LogicalProperties::IsNotNull(const std::string& col) const {
  return SetMatches(not_null_columns, col, single_relation) ||
         rg::any_of(equivalence_classes, [&](const auto& ec) {
           return SetMatches(ec, col, single_relation) &&
                  rg::any_of(ec, [&](const std::string& c) {
                    return SetMatches(not_null_columns, c, single_relation);
                  });
         });
}
bool LogicalProperties::IsConstant(const std::string& col) const {
  return SetMatches(constant_columns, col, single_relation) ||
         rg::any_of(equivalence_classes, [&](const auto& ec) {
           return SetMatches(ec, col, single_relation) &&
                  rg::any_of(ec, [&](const std::string& c) {
                    return SetMatches(constant_columns, c, single_relation);
                  });
         });
}
bool LogicalProperties::IsUniqueOn(const StrSet& columns) const {
  return IsUniqueOn(columns, /*null_rejecting=*/false);
}
bool LogicalProperties::IsUniqueOn(const StrSet& columns,
                                   bool null_rejecting) const {
  if (max_1_row || is_empty) {
    return true;
  }
  const auto in_cols = [&](const std::string& k) {
    return rg::any_of(columns,
                      [&](const std::string& c) { return AreEqual(k, c); });
  };
  const auto covers_ck = [&](const StrSet& ck) {
    return !ck.empty() && rg::all_of(ck, [&](const std::string& k) {
      return IsConstant(k) || in_cols(k);
    });
  };
  if (rg::any_of(candidate_keys, covers_ck)) {
    return true;
  }
  // Nullable UNIQUE permits multiple SQL NULLs: stripped constant key columns
  // must also be NOT NULL, and non-constant key columns require either a
  // null-rejecting context (e.g. `=` equi-join) or proven NOT NULL.
  const auto covers_nck = [&](const StrSet& ck) {
    return !ck.empty() && rg::all_of(ck, [&](const std::string& k) {
      if (IsConstant(k) && IsNotNull(k)) {
        return true;
      }
      return (null_rejecting || IsNotNull(k)) && in_cols(k);
    });
  };
  return rg::any_of(nullable_candidate_keys, covers_nck);
}
bool LogicalProperties::Determines(const StrSet& determinant,
                                   const StrSet& dependent) const {
  if (dependent.empty()) {
    return true;
  }
  StrSet closure = determinant;
  auto contains_eq = [&](const std::string& target) {
    return rg::any_of(closure, [&](const std::string& have) {
      return AreEqual(have, target);
    });
  };
  // Constant columns are determined by every set.
  for (const std::string& c : constant_columns) {
    closure.insert(c);
  }
  bool changed = true;
  while (changed) {
    changed = false;
    for (const auto& fd : functional_dependencies) {
      if (rg::all_of(fd.determinant, contains_eq)) {
        for (const std::string& d : fd.dependent) {
          if (!contains_eq(d)) {
            closure.insert(d);
            changed = true;
          }
        }
      }
    }
  }
  return rg::all_of(dependent, contains_eq);
}

void Memo::RefreshLogicalProperties() {
  for (Group& g : groups_) {
    g.logical_properties_expression_count.reset();
    g.logical_properties_stale = true;
  }
  std::vector<uint8_t> state(groups_.size(), 0);
  for (size_t root = 0; root < groups_.size(); ++root) {
    if (state[root] != 0) {
      continue;
    }
    std::vector<std::pair<GroupId, bool>> st{
        {static_cast<GroupId>(root), false}};
    while (!st.empty()) {
      const auto [g, queued] = st.back();
      if (g >= groups_.size() || state[g] == 2 || queued) {
        if (g < groups_.size() && state[g] != 2) {
          DeriveLogicalProperties(g);
          state[g] = 2;
        }
        st.pop_back();
        continue;
      }
      state[g] = 1;
      st.back().second = true;
      const auto& ex = groups_[g].expressions;
      for (size_t i = ex.size(); i > 0; --i) {
        const auto& kids = ex[i - 1].children;
        for (size_t j = kids.size(); j > 0; --j) {
          if (kids[j - 1] < groups_.size() && state[kids[j - 1]] == 0) {
            st.emplace_back(kids[j - 1], false);
          }
        }
      }
    }
  }
  // Re-derive any groups invalidated during the pass (e.g. a 0-child
  // kCteConsumer whose kCteProducer was visited later in group-id order).
  for (size_t g = 0; g < groups_.size(); ++g) {
    if (groups_[g].logical_properties_stale) {
      EnsureLogicalProperties(static_cast<GroupId>(g));
    }
  }
}

void Memo::InvalidateLogicalPropertyDependents(GroupId g) {
  if (g >= groups_.size()) {
    return;
  }
  std::vector<GroupId> pending;
  for (;;) {
    for (GroupId raw_dep : groups_[g].logical_property_dependents) {
      if (raw_dep >= groups_.size()) {
        continue;
      }
      const GroupId dep = FindGroupCompress(raw_dep);
      if (dep < groups_.size() && !groups_[dep].logical_properties_stale) {
        groups_[dep].logical_properties_stale = true;
        pending.push_back(dep);
      }
    }
    if (pending.empty()) {
      return;
    }
    g = pending.back();
    pending.pop_back();
  }
}

void Memo::EnsureLogicalProperties(GroupId root) {
  if (root >= groups_.size()) {
    return;
  }
  root = FindGroupCompress(root);
  if (logical_prop_in_progress_.contains(root) ||
      !groups_[root].logical_properties_stale) {
    return;
  }
  std::unordered_map<GroupId, uint8_t> state;
  std::vector<std::pair<GroupId, bool>> st{{root, false}};
  while (!st.empty()) {
    const auto [g, queued] = st.back();
    if (g >= groups_.size() || logical_prop_in_progress_.contains(g) ||
        !groups_[g].logical_properties_stale) {
      st.pop_back();
      continue;
    }
    uint8_t& s = state[g];
    if (s == 2) {
      st.pop_back();
      continue;
    }
    if (queued) {
      DeriveLogicalProperties(g);
      s = 2;
      st.pop_back();
      continue;
    }
    if (s == 1) {
      st.pop_back();
      continue;
    }
    s = 1;
    st.back().second = true;
    const auto& ex = groups_[g].expressions;
    for (const LE& e : ex) {
      for (GroupId raw_c : e.children) {
        if (raw_c >= groups_.size()) {
          continue;
        }
        const GroupId c = FindGroupCompress(raw_c);
        if (c < groups_.size() && groups_[c].logical_properties_stale &&
            !logical_prop_in_progress_.contains(c) && !state.contains(c)) {
          st.emplace_back(c, false);
        }
      }
    }
  }
}

namespace {

template <typename ExprAtFn, typename ChildCountFn, typename ChildAtFn,
          typename CteProducerAtFn>
bool AccumulateLogicalProperties(
    const Memo& ctx_memo, GroupId self_group, const StrVec& relations,
    const Expr& filter, size_t first_expr, size_t expr_count, bool rebuild,
    ExprAtFn&& expr_at, ChildCountFn&& child_count, ChildAtFn&& child_at,
    CteProducerAtFn&& cte_producer_at, LogicalProperties& props) {
  const auto& table_schemas = ctx_memo.GetTableSchemas();
  const auto& table_unique_keys = ctx_memo.GetTableUniqueKeys();
  const auto& column_registry = ctx_memo.Columns();
  bool changed = false;
  const auto set_flag = [&](bool& dst, bool val) {
    if (val && !dst) {
      dst = true;
      changed = true;
    }
  };
  const auto set_bit = [&](plan_ir::IdBitSet& dst, plan_ir::ColumnId id) {
    if (id.Valid() && !dst.Test(id.value)) {
      dst.Set(id.value);
      changed = true;
    }
  };
  const auto or_bits = [&](plan_ir::IdBitSet& dst,
                           const plan_ir::IdBitSet& src) {
    if (dst.OrWith(src)) {
      changed = true;
    }
  };
  StrSet seen_ec, seen_ck, seen_nck, seen_fd;
  if (!rebuild) {
    for (const auto& ec : props.equivalence_classes) {
      seen_ec.insert(SetKey(ec));
    }
    for (const auto& ck : props.candidate_keys) {
      seen_ck.insert(SetKey(ck));
    }
    for (const auto& ck : props.nullable_candidate_keys) {
      seen_nck.insert(SetKey(ck));
    }
    for (const auto& fd : props.functional_dependencies) {
      seen_fd.insert(SetKey(fd.determinant) + "->" + SetKey(fd.dependent));
    }
  }
  const bool single_rel = (relations.size() == 1);
  if (props.single_relation != single_rel) {
    props.single_relation = single_rel;
    changed = true;
  }
  auto resolve_col_id = [&](const std::string& cname) {
    const auto dot = cname.find('.');
    if (dot != std::string::npos) {
      return ctx_memo.ResolveColumnId(
          Col(cname.substr(0, dot), cname.substr(dot + 1)), &relations);
    }
    return ResolveScopedOrSyntheticColumnId(ctx_memo, Col("", cname),
                                            &relations);
  };
  auto resolve_col_meta = [&](const Col& c) -> const Column* {
    if (!c.schema.empty()) {
      return FindCol(table_schemas, c.schema, c.name);
    }
    const Column* hit = nullptr;
    for (const auto& rel : relations) {
      if (!table_schemas.contains(rel)) {
        return nullptr;
      }
      if (const Column* col = FindCol(table_schemas, rel, c.name)) {
        if (hit != nullptr) {
          return nullptr;
        }
        hit = col;
      }
    }
    return hit;
  };
  auto resolve_col_domain =
      [&](const Col& c) -> std::optional<plan_ir::ColumnMeta> {
    if (const auto cid = ctx_memo.ResolveColumnId(c, &relations)) {
      if (const auto* info = column_registry.LookupColumn(*cid);
          info != nullptr && info->meta.type != VT::kNull) {
        return info->meta;
      }
    }
    if (const Column* col = resolve_col_meta(c)) {
      return plan_ir::ColumnMeta::FromColumn(*col);
    }
    return std::nullopt;
  };
  auto mark_not_null = [&](const std::string& cname, bool bind_col_id = true) {
    if (props.not_null_columns.insert(cname).second) {
      changed = true;
    }
    if (bind_col_id) {
      if (const auto cid = resolve_col_id(cname)) {
        set_bit(props.not_null_column_ids, *cid);
      }
    }
  };
  auto mark_constant = [&](const std::string& cname,
                           const std::string& val_key = {},
                           bool bind_col_id = true) {
    if (props.constant_columns.insert(cname).second) {
      changed = true;
    }
    if (!val_key.empty() &&
        props.constant_value_keys.try_emplace(cname, val_key).second) {
      changed = true;
    }
    if (bind_col_id) {
      if (const auto cid = resolve_col_id(cname)) {
        set_bit(props.constant_column_ids, *cid);
      }
    }
  };
  auto push_fd = [&](FunctionalDependency fd) {
    if (fd.dependent.empty()) {
      return;
    }
    const std::string key =
        SetKey(fd.determinant) + "->" + SetKey(fd.dependent);
    if (!seen_fd.insert(key).second) {
      return;
    }
    if (fd.determinant_ids.empty()) {
      for (const std::string& d : fd.determinant) {
        if (const auto cid = resolve_col_id(d)) {
          fd.determinant_ids.push_back(*cid);
        }
      }
    }
    if (fd.dependent_ids.empty()) {
      for (const std::string& d : fd.dependent) {
        if (const auto cid = resolve_col_id(d)) {
          fd.dependent_ids.push_back(*cid);
        }
      }
    }
    rg::sort(fd.determinant_ids);
    rg::sort(fd.dependent_ids);
    props.functional_dependencies.push_back(std::move(fd));
    changed = true;
  };
  const auto push_typed_ec = [&](const TypedEquivalenceClass& incoming) {
    if (incoming.columns.size() < 2) {
      return;
    }
    // Check all overlapping classes first (fail closed if ANY overlap has
    // mismatched type/signedness/collation/scale). Fast-path when `incoming`
    // is already contained in a single compatible class or disjoint from all.
    size_t overlap_count = 0;
    bool all_in_first = true;
    for (const auto& ex : props.typed_equivalence_classes) {
      const bool overlaps = rg::any_of(
          incoming.columns,
          [&](const std::string& col) { return Has(ex.columns, col); });
      if (!overlaps) {
        continue;
      }
      if (ex.type != incoming.type || ex.is_unsigned != incoming.is_unsigned ||
          ex.collation != incoming.collation ||
          ex.numeric_scale != incoming.numeric_scale) {
        return;
      }
      if (overlap_count == 0) {
        all_in_first =
            rg::all_of(
                incoming.columns,
                [&](const std::string& c) { return Has(ex.columns, c); }) &&
            rg::all_of(incoming.column_ids, [&](plan_ir::ColumnId id) {
              return Has(ex.column_ids, id);
            });
      }
      ++overlap_count;
    }
    if (overlap_count == 1 && all_in_first) {
      return;
    }
    if (overlap_count == 0) {
      TypedEquivalenceClass added = incoming;
      rg::sort(added.columns);
      rg::sort(added.column_ids);
      props.typed_equivalence_classes.push_back(std::move(added));
      changed = true;
      return;
    }
    // Compute the full transitive overlap set and validate compatibility
    // BEFORE moving any entry out of `props.typed_equivalence_classes`, so a
    // mismatched overlap can never leave unrelated classes moved-from.
    const size_t n = props.typed_equivalence_classes.size();
    std::vector<uint8_t> to_merge(n, 0);
    TypedEquivalenceClass merged = incoming;
    size_t merged_count = 0;
    bool grew = true;
    while (grew) {
      grew = false;
      for (size_t i = 0; i < n; ++i) {
        if (to_merge[i] != 0) {
          continue;
        }
        const auto& ex = props.typed_equivalence_classes[i];
        const bool overlaps = rg::any_of(
            merged.columns,
            [&](const std::string& col) { return Has(ex.columns, col); });
        if (!overlaps) {
          continue;
        }
        if (ex.type != merged.type || ex.is_unsigned != merged.is_unsigned ||
            ex.collation != merged.collation ||
            ex.numeric_scale != merged.numeric_scale) {
          return;
        }
        to_merge[i] = 1;
        ++merged_count;
        for (const std::string& c : ex.columns) {
          if (!Has(merged.columns, c)) {
            merged.columns.push_back(c);
            grew = true;
          }
        }
        for (plan_ir::ColumnId id : ex.column_ids) {
          if (!Has(merged.column_ids, id)) {
            merged.column_ids.push_back(id);
          }
        }
      }
    }
    std::vector<TypedEquivalenceClass> kept;
    kept.reserve(n - merged_count + 1);
    for (size_t i = 0; i < n; ++i) {
      if (to_merge[i] == 0) {
        kept.push_back(std::move(props.typed_equivalence_classes[i]));
      }
    }
    rg::sort(merged.columns);
    rg::sort(merged.column_ids);
    kept.push_back(std::move(merged));
    props.typed_equivalence_classes = std::move(kept);
    changed = true;
  };
  const auto push_ec = [&](StrSet s) {
    if (s.size() < 2) {
      return;
    }
    size_t overlap_count = 0;
    size_t first_overlap = 0;
    for (size_t i = 0; i < props.equivalence_classes.size(); ++i) {
      const auto& existing = props.equivalence_classes[i];
      const bool overlaps = rg::any_of(
          s, [&](const std::string& col) { return existing.contains(col); });
      if (!overlaps) {
        continue;
      }
      if (overlap_count == 0) {
        first_overlap = i;
      }
      ++overlap_count;
    }
    if (overlap_count == 0) {
      if (PushUnique(props.equivalence_classes, seen_ec, std::move(s), 2)) {
        changed = true;
      }
      return;
    }
    if (overlap_count == 1) {
      auto& existing = props.equivalence_classes[first_overlap];
      if (s.size() <= existing.size() &&
          rg::all_of(s, [&](const std::string& col) {
            return existing.contains(col);
          })) {
        return;
      }
    }
    std::vector<StrSet> kept;
    kept.reserve(props.equivalence_classes.size() - overlap_count + 1);
    for (auto& existing : props.equivalence_classes) {
      const bool overlaps = rg::any_of(
          s, [&](const std::string& col) { return existing.contains(col); });
      if (overlaps) {
        s.insert(existing.begin(), existing.end());
      } else {
        kept.push_back(std::move(existing));
      }
    }
    props.equivalence_classes = std::move(kept);
    seen_ec.clear();
    for (const auto& ec : props.equivalence_classes) {
      seen_ec.insert(SetKey(ec));
    }
    (void)PushUnique(props.equivalence_classes, seen_ec, std::move(s), 2);
    changed = true;
  };
  // True when `name` is an ambiguous synthetic alias or one owned by another
  // group, so it must not name this group's output properties.
  const auto foreign_alias = [&](const std::string& name) {
    const auto owner = ctx_memo.SyntheticAliasOwner(name);
    return owner.has_value() &&
           (*owner == kInvalidGroup || *owner != self_group);
  };
  const auto push_ck = [&](StrSet s) {
    if (PushUnique(props.candidate_keys, seen_ck, std::move(s), 1)) {
      changed = true;
    }
  };
  const auto push_nck = [&](StrSet s) {
    if (PushUnique(props.nullable_candidate_keys, seen_nck, std::move(s), 1)) {
      changed = true;
    }
  };
  const auto copy_cks = [&](const LogicalProperties& s) {
    rg::for_each(s.candidate_keys, push_ck);
    rg::for_each(s.nullable_candidate_keys, push_nck);
  };
  const auto is_qualified = [](const std::string& col) {
    return col.find('.') != std::string::npos;
  };
  const auto all_qualified = [&](const StrSet& key) {
    return rg::all_of(key, is_qualified);
  };
  const auto table_bound = [&](plan_ir::ColumnId id) {
    const auto* info = column_registry.LookupColumn(id);
    return info != nullptr && info->table_occ.Valid();
  };
  const auto or_table_bound_bits = [&](plan_ir::IdBitSet& dst,
                                       const plan_ir::IdBitSet& src) {
    src.ForEachBit([&](size_t bit) {
      const plan_ir::ColumnId id{static_cast<uint32_t>(bit)};
      if (table_bound(id)) {
        set_bit(dst, id);
      }
    });
  };
  // Two-child joins expose both sides' columns, so a bare output alias such as
  // `k` may also name an unrelated column of the other side. The
  // `copy_qualified_*` helpers let only `relation.column` names and
  // table-bound ColumnIds cross such a join; the plain `copy_*` helpers are for
  // operators that expose a single child's columns.
  const auto copy_qualified_cks = [&](const LogicalProperties& s) {
    rg::for_each(rg::views::filter(s.candidate_keys, all_qualified), push_ck);
    rg::for_each(rg::views::filter(s.nullable_candidate_keys, all_qualified),
                 push_nck);
  };
  const auto copy_qualified_nn = [&](const LogicalProperties& s) {
    for (const std::string& col : s.not_null_columns) {
      if (is_qualified(col)) {
        mark_not_null(col, /*bind_col_id=*/false);
      }
    }
    or_table_bound_bits(props.not_null_column_ids, s.not_null_column_ids);
  };
  const auto copy_qualified_consts = [&](const LogicalProperties& s) {
    for (const std::string& col : s.constant_columns) {
      if (is_qualified(col)) {
        const auto vit = s.constant_value_keys.find(col);
        mark_constant(col,
                      vit != s.constant_value_keys.end() ? vit->second : "",
                      /*bind_col_id=*/false);
      }
    }
    or_table_bound_bits(props.constant_column_ids, s.constant_column_ids);
  };
  const auto copy_qualified_fds = [&](const LogicalProperties& s) {
    for (const auto& fd : s.functional_dependencies) {
      if (!all_qualified(fd.determinant)) {
        continue;
      }
      if (all_qualified(fd.dependent) &&
          rg::all_of(fd.determinant_ids, table_bound) &&
          rg::all_of(fd.dependent_ids, table_bound)) {
        push_fd(fd);
        continue;
      }
      // `X -> {r.y, a}` still implies `X -> {r.y}`; push_fd() re-resolves the
      // ColumnIds of the surviving names.
      FunctionalDependency kept{.determinant = fd.determinant};
      rg::copy_if(fd.dependent,
                  std::inserter(kept.dependent, kept.dependent.end()),
                  is_qualified);
      push_fd(std::move(kept));
    }
  };
  const auto copy_qualified_ecs = [&](const LogicalProperties& s) {
    for (const StrSet& ec : s.equivalence_classes) {
      StrSet kept;
      rg::copy_if(ec, std::inserter(kept, kept.end()), is_qualified);
      push_ec(std::move(kept));
    }
    for (const TypedEquivalenceClass& tec : s.typed_equivalence_classes) {
      TypedEquivalenceClass kept = tec;
      if (std::erase_if(kept.columns, [&](const std::string& col) {
            return !is_qualified(col);
          }) != 0) {
        kept.column_ids.clear();
        for (const std::string& col : kept.columns) {
          if (const auto cid = resolve_col_id(col);
              cid && !Has(kept.column_ids, *cid)) {
            kept.column_ids.push_back(*cid);
          }
        }
      }
      std::erase_if(kept.column_ids,
                    [&](plan_ir::ColumnId id) { return !table_bound(id); });
      push_typed_ec(kept);
    }
  };
  const auto copy_qualified_ec_nn = [&](const LogicalProperties& s) {
    copy_qualified_ecs(s);
    copy_qualified_nn(s);
    copy_qualified_consts(s);
    copy_qualified_fds(s);
  };
  const auto copy_nn = [&](const LogicalProperties& s) {
    const size_t before = props.not_null_columns.size();
    props.not_null_columns.insert(s.not_null_columns.begin(),
                                  s.not_null_columns.end());
    if (props.not_null_columns.size() != before) {
      changed = true;
    }
    or_bits(props.not_null_column_ids, s.not_null_column_ids);
  };
  const auto copy_consts = [&](const LogicalProperties& s) {
    const size_t before = props.constant_columns.size();
    props.constant_columns.insert(s.constant_columns.begin(),
                                  s.constant_columns.end());
    if (props.constant_columns.size() != before) {
      changed = true;
    }
    or_bits(props.constant_column_ids, s.constant_column_ids);
    for (const auto& [k, v] : s.constant_value_keys) {
      if (props.constant_value_keys.try_emplace(k, v).second) {
        changed = true;
      }
    }
  };
  const auto copy_fds = [&](const LogicalProperties& s) {
    for (const auto& fd : s.functional_dependencies) {
      push_fd(fd);
    }
  };
  const auto emit_key_to_side_fds = [&](const StrSet& det,
                                        const StrVec& target_rels) {
    if (det.empty() || target_rels.empty() || !all_qualified(det)) {
      return;
    }
    for (const std::string& d : det) {
      const auto dot = d.rfind('.');
      const Col dc = dot == std::string::npos
                         ? Col("", d)
                         : Col(d.substr(0, dot), d.substr(dot + 1));
      const auto dom = resolve_col_domain(dc);
      if (!dom) {
        if (!table_schemas.empty()) {
          return;
        }
        continue;
      }
      if (OneOf(dom->type, VT::kNull, VT::kDouble, VT::kArray, VT::kStruct) ||
          (dom->type == VT::kNumeric &&
           dom->numeric_scale == Column::kUnspecifiedNumericScale)) {
        return;
      }
    }
    StrSet dep_bin;
    StrSet dep_ci;
    constexpr uint8_t kCiByte =
        static_cast<uint8_t>(Collation::kCaseInsensitive);
    for (const std::string& rel : target_rels) {
      const auto sit = table_schemas.find(rel);
      if (sit == table_schemas.end()) {
        continue;
      }
      const Schema& sc = sit->second;
      for (size_t i = 0; i < sc.ColumnCount(); ++i) {
        const Column& col = sc.GetColumn(i);
        if (col.Name().name.empty()) {
          continue;
        }
        std::string qname = rel + "." + col.Name().name;
        if (det.contains(qname)) {
          continue;
        }
        if (col.Type() == VT::kNull || col.GetCollation() == kCiByte) {
          dep_ci.insert(std::move(qname));
        } else {
          dep_bin.insert(std::move(qname));
        }
      }
    }
    if (!dep_bin.empty()) {
      push_fd(FunctionalDependency{.determinant = det,
                                   .dependent = std::move(dep_bin)});
    }
    if (!dep_ci.empty()) {
      push_fd(FunctionalDependency{.determinant = det,
                                   .dependent = std::move(dep_ci)});
    }
  };
  const auto copy_ec_nn = [&](const LogicalProperties& s) {
    rg::for_each(s.equivalence_classes, push_ec);
    rg::for_each(s.typed_equivalence_classes, push_typed_ec);
    copy_nn(s);
    copy_consts(s);
    copy_fds(s);
  };
  // Fail-closed type/signedness/collation/scale EC compatibility check.
  const auto ec_compatible = [&](const Col& c1, const Col& c2,
                                 TypedEquivalenceClass* typed_out) -> bool {
    const auto a = resolve_col_domain(c1);
    const auto b = resolve_col_domain(c2);
    if (!a || !b) {
      return table_schemas.empty();
    }
    if (OneOf(a->type, VT::kNull, VT::kArray, VT::kStruct) ||
        a->type != b->type || a->is_unsigned != b->is_unsigned ||
        a->collation != b->collation || a->numeric_scale != b->numeric_scale) {
      return false;
    }
    if (typed_out != nullptr) {
      typed_out->type = a->type;
      typed_out->is_unsigned = a->is_unsigned;
      typed_out->collation = a->collation;
      typed_out->numeric_scale = a->numeric_scale;
      typed_out->columns = {c1.ToString(), c2.ToString()};
      if (const auto id1 = ctx_memo.ResolveColumnId(c1, &relations)) {
        typed_out->column_ids.push_back(*id1);
      }
      if (const auto id2 = ctx_memo.ResolveColumnId(c2, &relations)) {
        typed_out->column_ids.push_back(*id2);
      }
    }
    return true;
  };
  const auto apply_filter = [&](const Expr& pred,
                                const StrVec* allowed_rels = nullptr,
                                const StrVec* forbidden_rels = nullptr) {
    if (!pred) {
      return;
    }
    const auto col_allowed = [&](const Col& col) -> bool {
      if (allowed_rels != nullptr) {
        return !col.schema.empty() && Has(*allowed_rels, col.schema) &&
               (forbidden_rels == nullptr || !Has(*forbidden_rels, col.schema));
      }
      return col.schema.empty() || relations.empty() ||
             Has(relations, col.schema);
    };
    const auto nn_col_allowed = [&](const Col& col) -> bool {
      if (allowed_rels != nullptr) {
        return col_allowed(col);
      }
      if (col.schema.empty()) {
        return relations.size() == 1;
      }
      return relations.empty() || Has(relations, col.schema);
    };
    for (const Expr& c : SplitConjuncts(pred)) {
      if (!c) {
        continue;
      }
      if (const auto* b = AsEq(c)) {
        if (IsCol(b->Left()) && IsCol(b->Right())) {
          const Col& c1 = ColOf(b->Left());
          const Col& c2 = ColOf(b->Right());
          if (col_allowed(c1) && col_allowed(c2)) {
            TypedEquivalenceClass tec;
            if (ec_compatible(c1, c2, &tec)) {
              push_ec({c1.ToString(), c2.ToString()});
              push_typed_ec(tec);
            }
          }
        } else {
          const auto check_const = [&](const Expr& ce, const Expr& ve) {
            if (!IsCol(ce) || ve->Type() != TT::kConstantValue ||
                ContainsParameterSlot(ve)) {
              return;
            }
            const Col& col = ColOf(ce);
            if (!col_allowed(col)) {
              return;
            }
            const Value& cv = ve->AsConstantValue().GetValue();
            if (cv.IsNull()) {
              return;
            }
            const auto meta = resolve_col_domain(col);
            if (meta &&
                (meta->type != cv.type ||
                 meta->is_unsigned != cv.IsUnsigned() ||
                 meta->collation != cv.Collation() || meta->collation != 0)) {
              return;
            }
            if (!meta && !table_schemas.empty()) {
              return;
            }
            const bool is_neg_zero =
                cv.type == VT::kDouble && (cv.value.double_value == 0.0 ||
                                           std::isnan(cv.value.double_value));
            if (is_neg_zero || cv.Collation() != 0) {
              return;
            }
            mark_constant(col.ToString(), rule_detail::ExpressionIdentity(ve));
            mark_not_null(col.ToString());
          };
          check_const(b->Left(), b->Right());
          check_const(b->Right(), b->Left());
        }
      } else if (c->Type() == TT::kUnaryExp &&
                 c->AsUnaryExpression().Op() == UnaryOperation::kIsNotNull &&
                 IsCol(c->AsUnaryExpression().Child())) {
        const Col& col = ColOf(c->AsUnaryExpression().Child());
        if (col_allowed(col)) {
          mark_not_null(col.ToString());
        }
      }
      for (const Col& tc : c->TouchedColumns()) {
        if (!nn_col_allowed(tc)) {
          continue;
        }
        const std::string tname = tc.ToString();
        if (props.not_null_columns.contains(tname)) {
          continue;
        }
        if (ExpressionRejectsNullsWhere(
                c, [&](const Col& cand) { return cand == tc; },
                /*bare_column_rejects_null=*/false)) {
          mark_not_null(tname);
        }
      }
    }
  };
  if (rebuild && filter) {
    apply_filter(filter);
  }
  const auto valid_child = [](const LogicalChildView& cv) noexcept {
    return cv.props != nullptr && cv.relations != nullptr;
  };
  for (size_t idx = first_expr; idx < expr_count; ++idx) {
    const LE& e = expr_at(idx);
    const LO op = e.operation;
    const size_t nkids = child_count(e);
    if (op == LO::kScan) {
      const auto it = table_schemas.find(e.table);
      const Schema* sc = e.output_schema.ColumnCount() != 0 ? &e.output_schema
                         : it != table_schemas.end()        ? &it->second
                                                            : nullptr;
      if (sc == nullptr) {
        continue;
      }
      const auto seed_key_fd = [&](const StrSet& key) {
        if (key.empty() || sc->ColumnCount() <= key.size()) {
          return;
        }
        for (const std::string& k : key) {
          std::string bare = k;
          if (!e.table.empty() && k.size() > e.table.size() + 1 &&
              k.starts_with(e.table) && k[e.table.size()] == '.') {
            bare = k.substr(e.table.size() + 1);
          } else if (const auto dot = k.rfind('.'); dot != std::string::npos) {
            bare = k.substr(dot + 1);
          }
          const Column* kc = rule_detail::LookupSchemaCol(*sc, bare);
          if (kc == nullptr || kc->Type() == VT::kDouble ||
              kc->GetCollation() ==
                  static_cast<uint8_t>(Collation::kCaseInsensitive)) {
            return;
          }
        }
        // Keep binary and und:ci dependents in separate FDs so a single
        // und:ci dependent does not downgrade binary ordering determination.
        StrSet dep_bin;
        StrSet dep_ci;
        for (size_t i = 0; i < sc->ColumnCount(); ++i) {
          const Column& col = sc->GetColumn(i);
          const std::string name = !e.table.empty()
                                       ? e.table + "." + col.Name().name
                                       : col.Name().ToString();
          if (key.contains(name)) {
            continue;
          }
          if (col.GetCollation() ==
              static_cast<uint8_t>(Collation::kCaseInsensitive)) {
            dep_ci.insert(name);
          } else {
            dep_bin.insert(name);
          }
        }
        if (!dep_bin.empty()) {
          push_fd(FunctionalDependency{.determinant = key,
                                       .dependent = std::move(dep_bin)});
        }
        if (!dep_ci.empty()) {
          push_fd(FunctionalDependency{.determinant = key,
                                       .dependent = std::move(dep_ci)});
        }
      };
      StrSet pk;
      for (size_t i = 0; i < sc->ColumnCount(); ++i) {
        const Column& col = sc->GetColumn(i);
        const std::string name = !e.table.empty()
                                     ? e.table + "." + col.Name().name
                                     : col.Name().ToString();
        if (col.GetConstraint().ctype == Constraint::kPrimaryKey) {
          pk.insert(name);
        } else if (col.GetConstraint().ctype == Constraint::kUnique) {
          if (col.IsNotNull()) {
            StrSet uk{name};
            seed_key_fd(uk);
            push_ck(std::move(uk));
          } else {
            // Nullable UNIQUE permits multiple NULLs in SQL (unsafe for
            // DISTINCT elision), but guarantees <= 1 match on null-rejecting
            // equi-joins.
            push_nck(StrSet{name});
          }
        }
        if (col.IsNotNull()) {
          mark_not_null(name);
        }
      }
      if (!pk.empty()) {
        seed_key_fd(pk);
        push_ck(std::move(pk));
      }
      if (const auto ukit = table_unique_keys.find(e.table);
          ukit != table_unique_keys.end()) {
        for (const auto& key_cols : ukit->second) {
          StrSet ck;
          bool all_not_null = true;
          for (const std::string& cname : key_cols) {
            const std::string qname = e.table + "." + cname;
            const Column* meta = FindCol(table_schemas, e.table, cname);
            if (meta == nullptr) {
              meta = rule_detail::LookupSchemaCol(*sc, cname);
            }
            if ((meta == nullptr && !table_schemas.empty()) ||
                (meta != nullptr && !meta->IsNotNull() &&
                 meta->GetConstraint().ctype != Constraint::kPrimaryKey)) {
              all_not_null = false;
            }
            ck.insert(qname);
          }
          if (all_not_null) {
            seed_key_fd(ck);
            push_ck(std::move(ck));
          } else {
            push_nck(std::move(ck));
          }
        }
      }
    } else if (op == LO::kProjection) {
      if (nkids != 1) {
        continue;
      }
      const LogicalChildView c0 = child_at(e, 0);
      if (!valid_child(c0)) {
        continue;
      }
      const auto& cp = *c0.props;
      set_flag(props.max_1_row, cp.max_1_row);
      set_flag(props.min_1_row, cp.min_1_row);
      set_flag(props.is_empty, cp.is_empty);
      or_bits(props.free_variables, cp.free_variables);
      std::vector<std::pair<std::string, std::string>> cols;
      std::vector<std::pair<size_t, std::string>> computed;
      const auto bare_lower = [](std::string_view s) {
        const size_t dot = s.rfind('.');
        if (dot != std::string_view::npos) {
          s.remove_prefix(dot + 1);
        }
        return AsciiToLower(s);
      };
      // Check whether `name` / `bare` collides with a base-table column (which
      // would also pollute `single_relation` string matching and ColumnId bits)
      // or with any registered column (including shared synthetic entries).
      const auto shadows_table_col = [&](const std::string& name,
                                         std::string_view bare) {
        if (const auto cid = resolve_col_id(name)) {
          const auto* info = column_registry.LookupColumn(*cid);
          if (info == nullptr || info->table_occ.Valid()) {
            return true;
          }
        }
        for (const auto& [rel, sc] : table_schemas) {
          (void)rel;
          for (size_t ci = 0; ci < sc.ColumnCount(); ++ci) {
            if (IdentifierEquals(sc.GetColumn(ci).Name().name, bare)) {
              return true;
            }
          }
        }
        for (size_t ci = 0; ci < column_registry.ColumnCount(); ++ci) {
          const auto* info = column_registry.LookupColumn(
              plan_ir::ColumnId{static_cast<uint32_t>(ci)});
          if (info != nullptr && info->table_occ.Valid() &&
              IdentifierEquals(info->name, bare)) {
            return true;
          }
        }
        return false;
      };
      // Until projection outputs receive distinct synthetic ColumnIds,
      // skip computed/renamed properties whose alias matches any base or
      // registered column (including other Memo tables, since copy_fds
      // re-resolves empty *_ids in parent joins).
      const auto shadows_base_col = [&](const std::string& name,
                                        std::string_view bare) {
        if (resolve_col_id(name).has_value() || shadows_table_col(name, bare)) {
          return true;
        }
        for (size_t ci = 0; ci < column_registry.ColumnCount(); ++ci) {
          const auto* info = column_registry.LookupColumn(
              plan_ir::ColumnId{static_cast<uint32_t>(ci)});
          if (info != nullptr && IdentifierEquals(info->name, bare)) {
            return true;
          }
        }
        return false;
      };
      std::unordered_map<std::string, size_t> out_counts;
      out_counts.reserve(e.target_list.size());
      for (size_t i = 0; i < e.target_list.size(); ++i) {
        const NE& t = e.target_list[i];
        const std::string out =
            i < e.output_schema.ColumnCount()
                ? e.output_schema.GetColumn(i).Name().ToString()
            : !t.name.empty()     ? t.name
            : IsCol(t.expression) ? ColOf(t.expression).ToString()
                                  : std::string{};
        if (!out.empty()) {
          ++out_counts[bare_lower(out)];
        }
      }
      const auto safe_passthrough_col =
          [&](const std::pair<std::string, std::string>& c) {
            const std::string dst_bare = bare_lower(c.second);
            if (out_counts[dst_bare] != 1) {
              return false;
            }
            if (c.second == c.first) {
              return true;
            }
            if (dst_bare == bare_lower(c.first)) {
              return true;
            }
            const auto dst_id = resolve_col_id(c.second);
            if (dst_id.has_value() && dst_id != resolve_col_id(c.first)) {
              return false;
            }
            return dst_bare == bare_lower(c.first) ||
                   !shadows_base_col(c.second, dst_bare);
          };
      for (size_t i = 0; i < e.target_list.size(); ++i) {
        const NE& t = e.target_list[i];
        if (!IsCol(t.expression)) {
          const std::string out =
              i < e.output_schema.ColumnCount()
                  ? e.output_schema.GetColumn(i).Name().ToString()
                  : t.name;
          if (t.expression && t.expression->Type() == TT::kConstantValue &&
              !ContainsParameterSlot(t.expression) &&
              !t.expression->AsConstantValue().GetValue().IsNull()) {
            const Value& cv = t.expression->AsConstantValue().GetValue();
            const bool unsafe_double =
                cv.type == VT::kDouble && (cv.value.double_value == 0.0 ||
                                           std::isnan(cv.value.double_value));
            if (!unsafe_double && cv.Collation() == 0 && !out.empty()) {
              const std::string out_bare = bare_lower(out);
              if (!out_bare.empty() && out_counts[out_bare] == 1 &&
                  !shadows_table_col(out, out_bare)) {
                const bool bind_id = !shadows_base_col(out, out_bare);
                mark_constant(out,
                              rule_detail::ExpressionIdentity(t.expression),
                              bind_id);
                mark_not_null(out, bind_id);
              }
            }
          } else if (t.expression && !out.empty()) {
            computed.emplace_back(i, out);
          }
          continue;
        }
        const std::string src = ColOf(t.expression).ToString();
        const std::string out =
            i < e.output_schema.ColumnCount()
                ? e.output_schema.GetColumn(i).Name().ToString()
            : t.name.empty() ? src
                             : t.name;
        cols.emplace_back(src, out);
        const bool safe_pt = safe_passthrough_col(cols.back());
        const std::string out_bare = bare_lower(out);
        const bool can_mark =
            safe_pt || (!out_bare.empty() && out_counts[out_bare] == 1 &&
                        !shadows_table_col(out, out_bare));
        if (can_mark) {
          if (cp.IsNotNull(src)) {
            mark_not_null(out, /*bind_col_id=*/safe_pt);
          }
          if (cp.IsConstant(src)) {
            const auto vit = cp.constant_value_keys.find(src);
            mark_constant(
                out, vit != cp.constant_value_keys.end() ? vit->second : "",
                /*bind_col_id=*/safe_pt);
          }
        }
      }
      if (!cols.empty() &&
          (!computed.empty() || !cp.functional_dependencies.empty())) {
        for (const auto& fd : cp.functional_dependencies) {
          StrSet mapped_det;
          bool det_ok = !fd.determinant.empty();
          for (const auto& d : fd.determinant) {
            const auto it = rg::find_if(cols, [&](const auto& c) {
              return cp.AreEqual(d, c.first) && safe_passthrough_col(c);
            });
            if (it == cols.end()) {
              det_ok = false;
              break;
            }
            mapped_det.insert(it->second);
          }
          if (!det_ok || mapped_det.empty()) {
            continue;
          }
          StrSet mapped_dep;
          for (const auto& dep : fd.dependent) {
            for (const auto& c : cols) {
              if (cp.AreEqual(dep, c.first) && safe_passthrough_col(c) &&
                  !mapped_det.contains(c.second)) {
                mapped_dep.insert(c.second);
              }
            }
          }
          if (!mapped_dep.empty()) {
            push_fd(FunctionalDependency{.determinant = std::move(mapped_det),
                                         .dependent = std::move(mapped_dep)});
          }
        }
        for (const auto& [ti, out] : computed) {
          const Expr& te = e.target_list[ti].expression;
          const std::string out_bare = bare_lower(out);
          if (out_counts[out_bare] != 1 || shadows_base_col(out, out_bare) ||
              !IsPureScalarExpression(te)) {
            continue;
          }
          const auto touched = te->TouchedColumns();
          if (touched.empty()) {
            continue;
          }
          StrSet det;
          bool ok = true;
          for (const Col& tc : touched) {
            const auto dom = resolve_col_domain(tc);
            if (!dom ||
                OneOf(dom->type, VT::kNull, VT::kDouble, VT::kArray,
                      VT::kStruct) ||
                (dom->type == VT::kNumeric &&
                 dom->numeric_scale == Column::kUnspecifiedNumericScale) ||
                dom->collation ==
                    static_cast<uint8_t>(Collation::kCaseInsensitive)) {
              ok = false;
              break;
            }
            const std::string tname = tc.ToString();
            const auto it = rg::find_if(cols, [&](const auto& c) {
              return cp.AreEqual(tname, c.first) && safe_passthrough_col(c);
            });
            if (it == cols.end() || bare_lower(it->second) == out_bare) {
              ok = false;
              break;
            }
            det.insert(it->second);
          }
          if (ok && !det.empty()) {
            push_fd(FunctionalDependency{.determinant = std::move(det),
                                         .dependent = StrSet{out}});
          }
        }
      }
      for (const auto& key : cp.candidate_keys) {
        StrSet mapped;
        for (const auto& m : key) {
          const auto it = rg::find_if(cols, [&](const auto& c) {
            return cp.AreEqual(m, c.first) && safe_passthrough_col(c);
          });
          if (it == cols.end()) {
            mapped.clear();
            break;
          }
          mapped.insert(it->second);
        }
        push_ck(std::move(mapped));
      }
      for (const auto& key : cp.nullable_candidate_keys) {
        StrSet mapped;
        for (const auto& m : key) {
          const auto it = rg::find_if(cols, [&](const auto& c) {
            return cp.AreEqual(m, c.first) && safe_passthrough_col(c);
          });
          if (it == cols.end()) {
            mapped.clear();
            break;
          }
          mapped.insert(it->second);
        }
        push_nck(std::move(mapped));
      }
      std::vector<bool> done(cols.size(), false);
      for (size_t i = 0; i < cols.size(); ++i) {
        if (done[i] || !safe_passthrough_col(cols[i])) {
          continue;
        }
        StrSet ec{cols[i].second};
        done[i] = true;
        for (size_t j = i + 1; j < cols.size(); ++j) {
          if (!done[j] && safe_passthrough_col(cols[j]) &&
              cp.AreEqual(cols[i].first, cols[j].first)) {
            ec.insert(cols[j].second);
            done[j] = true;
          }
        }
        push_ec(std::move(ec));
      }
      for (const TypedEquivalenceClass& tec : cp.typed_equivalence_classes) {
        TypedEquivalenceClass mtec;
        mtec.type = tec.type;
        mtec.is_unsigned = tec.is_unsigned;
        mtec.collation = tec.collation;
        mtec.numeric_scale = tec.numeric_scale;
        for (const auto& c : cols) {
          if (!safe_passthrough_col(c)) {
            continue;
          }
          const bool in_tec =
              rg::any_of(tec.columns, [&](const std::string& m) {
                return MatchPropCol(m, c.first, cp.single_relation);
              });
          if (!in_tec || Has(mtec.columns, c.second)) {
            continue;
          }
          mtec.columns.push_back(c.second);
          if (const auto cid = resolve_col_id(c.second);
              cid && !Has(mtec.column_ids, *cid)) {
            mtec.column_ids.push_back(*cid);
          }
        }
        push_typed_ec(mtec);
      }
    } else if (op == LO::kAggregation) {
      // Note: LogicalExpression::grouping_sets is the flat list of GROUP BY
      // keys for a single grouping set (multi-set GROUPING SETS/ROLLUP/CUBE
      // are expanded to UNION ALL before Cascades, where kUnionAll does not
      // propagate FDs). Guard against inconsistent grouping_sets/partition_by.
      const bool has_mismatched_grouping =
          !e.grouping_sets.empty() && !e.partition_by.empty() &&
          (e.grouping_sets.size() != e.partition_by.size() ||
           !std::equal(e.grouping_sets.begin(), e.grouping_sets.end(),
                       e.partition_by.begin(), ExprStructEquals));
      const auto& gsets =
          e.grouping_sets.empty() ? e.partition_by : e.grouping_sets;
      std::unordered_map<std::string, size_t> out_counts;
      out_counts.reserve(e.target_list.size());
      for (const NE& t : e.target_list) {
        if (!t.name.empty()) {
          ++out_counts[AsciiToLower(t.name)];
        } else if (t.expression && IsCol(t.expression)) {
          ++out_counts[AsciiToLower(ColOf(t.expression).name)];
        }
      }
      if (gsets.empty()) {
        if (nkids > 0) {
          const LogicalChildView c0 = child_at(e, 0);
          if (valid_child(c0)) {
            or_bits(props.free_variables, c0.props->free_variables);
          }
        }
        set_flag(props.max_1_row, true);
        if (!rule_detail::HasPred(e)) {
          set_flag(props.min_1_row, true);
        }
        // Ungrouped scalar aggregation produces at most 1 row, so every
        // unambiguous, non-shadowing output alias is constant (without marking
        // NOT NULL, since e.g. SUM/MIN/MAX may be NULL).
        for (const NE& t : e.target_list) {
          if (t.name.empty() || t.name.find('.') != std::string::npos ||
              (t.expression && IsCol(t.expression))) {
            continue;
          }
          if (out_counts[AsciiToLower(t.name)] == 1 &&
              !NameShadowsTableColumn(table_schemas, column_registry, t.name)) {
            mark_constant(t.name, /*val_key=*/"", /*bind_col_id=*/true);
          }
        }
      } else {
        const LogicalProperties* child_props = nullptr;
        if (nkids > 0) {
          const LogicalChildView c0 = child_at(e, 0);
          if (valid_child(c0)) {
            child_props = c0.props;
            set_flag(props.is_empty, child_props->is_empty);
            if (!rule_detail::HasPred(e)) {
              set_flag(props.min_1_row, child_props->min_1_row);
            }
            or_bits(props.free_variables, child_props->free_variables);
          }
        }
        // Grouping keys form a candidate key on the aggregation's output only
        // when every grouping key is safely projected in target_list.
        StrSet gk;
        StrSet aliased_gk;
        bool any_aliased = false;
        bool all_keys_projected = true;
        bool emit_key_ok = true;
        bool gk_has_double = false;
        std::vector<bool> target_is_key(e.target_list.size(), false);
        struct ProjectedBareKey {
          std::string raw_name;
          std::string out_name;
          size_t target_idx{0};
          bool has_target{false};
          bool is_double{false};
          bool key_aliased{false};
        };
        std::vector<ProjectedBareKey> projected_bare_keys;
        const bool has_agg_target =
            rg::any_of(e.target_list, [](const NE& t) {
              return t.expression && rule_detail::ContainsAggregate(t.expression);
            });
        std::unordered_map<std::string, size_t> gkey_bare_counts;
        for (const Expr& g : gsets) {
          if (g && IsCol(g)) {
            ++gkey_bare_counts[AsciiToLower(ColOf(g).name)];
          }
        }
        for (const Expr& g : gsets) {
          if (!g) {
            all_keys_projected = false;
            continue;
          }
          if (IsCol(g)) {
            const Col& gc = ColOf(g);
            const bool is_double = [&] {
              const auto dom = resolve_col_domain(gc);
              return dom && dom->type == VT::kDouble;
            }();
            if (is_double) {
              gk_has_double = true;
            }
            const std::string raw_name = gc.ToString();
            gk.insert(raw_name);
            std::string out_name = raw_name;
            std::string bare_out = gc.name;
            bool key_aliased = false;
            bool found_target = e.target_list.empty();
            bool implicit_gkey = false;
            size_t match_ti = e.target_list.size();
            for (size_t ti = 0; ti < e.target_list.size(); ++ti) {
              const NE& t = e.target_list[ti];
              if (IsCol(t.expression) &&
                  (ColOf(t.expression) == gc ||
                   (ColOf(t.expression).schema.empty() &&
                    ColOf(t.expression).name == gc.name))) {
                found_target = true;
                match_ti = ti;
                target_is_key[ti] = true;
                if (!t.name.empty() && !IdentifierEquals(t.name, gc.name)) {
                  out_name = t.name;
                  bare_out = t.name;
                  any_aliased = true;
                  key_aliased = true;
                }
                break;
              }
            }
            if (!found_target && has_agg_target && !gc.name.empty() &&
                (e.output_schema.ColumnCount() == 0 ||
                 e.output_schema.Offset(gc) >= 0 ||
                 e.output_schema.Offset(Col("", gc.name)) >= 0) &&
                out_counts[AsciiToLower(gc.name)] == 0 &&
                gkey_bare_counts[AsciiToLower(gc.name)] == 1) {
              found_target = true;
              implicit_gkey = true;
            }
            if (!found_target) {
              all_keys_projected = false;
              continue;
            }
            bool bare_ok = true;
            if (!e.target_list.empty() && !implicit_gkey) {
              if (bare_out.empty() || out_counts[AsciiToLower(bare_out)] != 1) {
                emit_key_ok = false;
                bare_ok = false;
              }
              if (key_aliased &&
                  (out_name.find('.') != std::string::npos ||
                   NameShadowsTableColumn(table_schemas, column_registry,
                                          out_name) ||
                   foreign_alias(out_name))) {
                emit_key_ok = false;
                bare_ok = false;
              }
            }
            if (bare_ok) {
              projected_bare_keys.push_back(ProjectedBareKey{
                  .raw_name = raw_name,
                  .out_name = out_name,
                  .target_idx = match_ti,
                  .has_target = match_ti < e.target_list.size(),
                  .is_double = is_double,
                  .key_aliased = key_aliased});
            }
            aliased_gk.insert(std::move(out_name));
          } else {
            any_aliased = true;
            if (e.target_list.empty() || !IsPureScalarExpression(g)) {
              all_keys_projected = false;
              continue;
            }
            size_t match_ti = e.target_list.size();
            for (size_t ti = 0; ti < e.target_list.size(); ++ti) {
              const NE& t = e.target_list[ti];
              if (t.expression && ExprStructEquals(t.expression, g)) {
                match_ti = ti;
                break;
              }
            }
            if (match_ti == e.target_list.size()) {
              all_keys_projected = false;
              continue;
            }
            target_is_key[match_ti] = true;
            const std::string& out_name = e.target_list[match_ti].name;
            if (out_name.empty() || out_name.find('.') != std::string::npos ||
                out_counts[AsciiToLower(out_name)] != 1 ||
                NameShadowsTableColumn(table_schemas, column_registry,
                                       out_name) ||
                foreign_alias(out_name)) {
              emit_key_ok = false;
              continue;
            }
            const plan_ir::ColumnMeta meta = InferOutputAliasMeta(
                e, match_ti, out_name, ctx_memo, relations);
            if (meta.type == VT::kNull || meta.type == VT::kDouble) {
              gk_has_double = true;
            }
            aliased_gk.insert(out_name);
          }
        }
        const auto emit_key_fds = [&](const StrSet& det_key,
                                      bool det_has_double,
                                      const std::vector<bool>& skip_targets) {
          if (has_mismatched_grouping || det_has_double) {
            return;
          }
          // Split binary and und:ci/unknown dependents into separate FDs so a
          // single und:ci aggregate does not downgrade binary determination.
          StrSet dep_bin;
          StrSet dep_ci;
          constexpr uint8_t kCiByte =
              static_cast<uint8_t>(Collation::kCaseInsensitive);
          for (size_t ti = 0; ti < e.target_list.size(); ++ti) {
            const NE& t = e.target_list[ti];
            if (t.name.empty() ||
                (ti < skip_targets.size() && skip_targets[ti])) {
              continue;
            }
            if (t.expression && IsCol(t.expression)) {
              const Col& sc = ColOf(t.expression);
              if (det_key.contains(t.name)) {
                continue;
              }
              if (!IdentifierEquals(t.name, sc.name) &&
                  (out_counts[AsciiToLower(t.name)] != 1 ||
                   NameShadowsTableColumn(table_schemas, column_registry,
                                          t.name))) {
                continue;
              }
              const auto dom = resolve_col_domain(sc);
              if (!dom || dom->type == VT::kNull || dom->collation == kCiByte) {
                dep_ci.insert(t.name);
              } else {
                dep_bin.insert(t.name);
              }
            } else {
              if (det_key.contains(t.name) ||
                  t.name.find('.') != std::string::npos ||
                  out_counts[AsciiToLower(t.name)] != 1 ||
                  NameShadowsTableColumn(table_schemas, column_registry,
                                         t.name)) {
                continue;
              }
              const plan_ir::ColumnMeta meta =
                  InferOutputAliasMeta(e, ti, t.name, ctx_memo, relations);
              if (meta.type == VT::kNull || meta.collation == kCiByte) {
                dep_ci.insert(t.name);
              } else {
                dep_bin.insert(t.name);
              }
            }
          }
          if (!dep_bin.empty()) {
            push_fd(FunctionalDependency{.determinant = det_key,
                                         .dependent = std::move(dep_bin)});
          }
          if (!dep_ci.empty()) {
            push_fd(FunctionalDependency{.determinant = det_key,
                                         .dependent = std::move(dep_ci)});
          }
        };
        // Never leak raw `gk` once any group key is emitted under a different
        // alias or non-column expression; downstream consumers (e.g.
        // kCteConsumer) could otherwise bind the dropped name to an unrelated
        // aggregate output such as `SUM(x) AS k`.
        StrSet& out_gk = any_aliased ? aliased_gk : gk;
        const bool can_emit_key = all_keys_projected && emit_key_ok &&
                                  out_gk.size() == gsets.size() &&
                                  !out_gk.empty();
        if (can_emit_key) {
          emit_key_fds(out_gk, gk_has_double, target_is_key);
          push_ck(std::move(out_gk));
        } else if (child_props != nullptr && !projected_bare_keys.empty()) {
          // Even when a non-column GROUP BY expression is unprojected, any
          // non-null input candidate key formed by projected bare-column group
          // keys still identifies each output group uniquely.
          for (const StrSet& ck : child_props->candidate_keys) {
            if (ck.empty()) {
              continue;
            }
            StrSet mapped_ck;
            std::vector<bool> skip_ck_targets(e.target_list.size(), false);
            bool ck_has_double = false;
            bool ck_ok = true;
            for (const std::string& k : ck) {
              const auto it = rg::find_if(
                  projected_bare_keys, [&](const ProjectedBareKey& pb) {
                    return MatchPropCol(k, pb.raw_name,
                                        child_props->single_relation);
                  });
              if (it == projected_bare_keys.end()) {
                ck_ok = false;
                break;
              }
              mapped_ck.insert(it->out_name);
              if (it->has_target) {
                skip_ck_targets[it->target_idx] = true;
              }
              if (it->is_double) {
                ck_has_double = true;
              }
            }
            if (ck_ok && !mapped_ck.empty()) {
              emit_key_fds(mapped_ck, ck_has_double, skip_ck_targets);
              push_ck(std::move(mapped_ck));
            }
          }
        }
        // Single-grouping-set aggregation emits each output group from at least
        // one matching input row, preserving strict column equalities among
        // distinct projected bare-column grouping keys (e.g. eager pre-agg over
        // an inner equi-join).
        if (!has_mismatched_grouping && child_props != nullptr &&
            projected_bare_keys.size() >= 2 &&
            (!e.target_list.empty() || e.output_schema.ColumnCount() == 0)) {
          const auto ec_key_usable = [&](const ProjectedBareKey& pb) {
            return !(pb.has_target && e.output_schema.ColumnCount() > 0 &&
                     !SchemaAliasOfTarget(e, pb.target_idx).empty());
          };
          for (const StrSet& cec : child_props->equivalence_classes) {
            StrSet mapped;
            std::vector<std::string_view> seen_raw;
            for (const ProjectedBareKey& pb : projected_bare_keys) {
              if (!ec_key_usable(pb) ||
                  !SetMatches(cec, pb.raw_name, child_props->single_relation)) {
                continue;
              }
              if (rg::none_of(seen_raw, [&](std::string_view prev) {
                    return MatchPropCol(prev, pb.raw_name,
                                        child_props->single_relation);
                  })) {
                seen_raw.push_back(pb.raw_name);
              }
              mapped.insert(pb.out_name);
            }
            if (seen_raw.size() >= 2) {
              push_ec(std::move(mapped));
            }
          }
          for (const TypedEquivalenceClass& tec :
               child_props->typed_equivalence_classes) {
            TypedEquivalenceClass mtec;
            mtec.type = tec.type;
            mtec.is_unsigned = tec.is_unsigned;
            mtec.collation = tec.collation;
            mtec.numeric_scale = tec.numeric_scale;
            std::vector<std::string_view> seen_raw;
            for (const ProjectedBareKey& pb : projected_bare_keys) {
              if (!ec_key_usable(pb)) {
                continue;
              }
              const bool in_tec =
                  rg::any_of(tec.columns, [&](const std::string& tc_col) {
                    return MatchPropCol(tc_col, pb.raw_name,
                                        child_props->single_relation);
                  });
              if (!in_tec || Has(mtec.columns, pb.out_name)) {
                continue;
              }
              if (rg::none_of(seen_raw, [&](std::string_view prev) {
                    return MatchPropCol(prev, pb.raw_name,
                                        child_props->single_relation);
                  })) {
                seen_raw.push_back(pb.raw_name);
              }
              mtec.columns.push_back(pb.out_name);
              if (!pb.key_aliased) {
                if (const auto cid = resolve_col_id(pb.out_name);
                    cid && !Has(mtec.column_ids, *cid)) {
                  mtec.column_ids.push_back(*cid);
                }
              }
            }
            if (seen_raw.size() >= 2) {
              push_typed_ec(mtec);
            }
          }
        }
      }
    } else if (op == LO::kEmpty) {
      set_flag(props.max_1_row, true);
      set_flag(props.is_empty, true);
    } else if (op == LO::kDummyScan) {
      set_flag(props.max_1_row, true);
      set_flag(props.min_1_row, true);
    } else if (op == LO::kValues) {
      const size_t nrows = e.ValuesRows().size();
      set_flag(props.max_1_row, nrows <= 1);
      set_flag(props.min_1_row, nrows >= 1);
      set_flag(props.is_empty, nrows == 0);
    } else if (op == LO::kVectorSearch) {
      const std::string_view rel =
          (relations.size() == 1 && !relations[0].empty())
              ? std::string_view(relations[0])
              : (!e.table.empty()
                     ? std::string_view(e.table)
                     : (!relations.empty() ? std::string_view(relations[0])
                                           : std::string_view{}));
      const std::string dist_name = !rel.empty()
                                        ? (std::string(rel) + ".distance")
                                        : std::string("distance");
      mark_not_null(dist_name);
      if (const auto cid = column_registry.FindColumn(rel, "distance")) {
        set_bit(props.not_null_column_ids, *cid);
      } else if (!rel.empty()) {
        if (const auto bare_cid =
                ctx_memo.ResolveColumnId(Col("", "distance"), &relations)) {
          set_bit(props.not_null_column_ids, *bare_cid);
        }
      }
      if (e.output_schema.ColumnCount() > 0) {
        const Column& last =
            e.output_schema.GetColumn(e.output_schema.ColumnCount() - 1);
        if (IdentifierEquals(last.Name().name, "distance")) {
          mark_not_null(last.Name().ToString());
          if (const auto lcid =
                  ctx_memo.ResolveColumnId(last.Name(), &relations)) {
            set_bit(props.not_null_column_ids, *lcid);
          }
        }
      }
    } else if (op == LO::kUnnest) {
      // Unnest can multiply or drop rows; preserve only free_variables.
      if (nkids > 0) {
        if (const LogicalChildView c0 = child_at(e, 0); valid_child(c0)) {
          or_bits(props.free_variables, c0.props->free_variables);
        }
      }
    } else if (op == LO::kCteAnchor) {
      if (nkids >= 2) {
        if (const LogicalChildView c1 = child_at(e, 1); valid_child(c1)) {
          const auto& cp = *c1.props;
          copy_cks(cp);
          copy_ec_nn(cp);
          set_flag(props.max_1_row, cp.max_1_row);
          set_flag(props.min_1_row, cp.min_1_row);
          set_flag(props.is_empty, cp.is_empty);
          or_bits(props.free_variables, cp.free_variables);
        }
        if (const LogicalChildView c0 = child_at(e, 0); valid_child(c0)) {
          or_bits(props.free_variables, c0.props->free_variables);
        }
      }
    } else if (op == LO::kCteProducer) {
      if (nkids >= 1) {
        if (const LogicalChildView c0 = child_at(e, 0); valid_child(c0)) {
          const auto& cp = *c0.props;
          copy_cks(cp);
          copy_ec_nn(cp);
          set_flag(props.max_1_row, cp.max_1_row);
          set_flag(props.min_1_row, cp.min_1_row);
          set_flag(props.is_empty, cp.is_empty);
          or_bits(props.free_variables, cp.free_variables);
        }
      }
    } else if (op == LO::kCteConsumer) {
      const plan_ir::CteMeta* meta = e.cte_id != plan_ir::kInvalidCteId
                                         ? ctx_memo.Ctes().Find(e.cte_id)
                                         : nullptr;
      const bool is_recursive = meta != nullptr && meta->is_recursive;
      if (!is_recursive) {
        LogicalChildView src{};
        if (nkids == 1) {
          src = child_at(e, 0);
        } else if (nkids == 0 && e.cte_id != plan_ir::kInvalidCteId) {
          src = cte_producer_at(e.cte_id);
        }
        if (valid_child(src)) {
          const auto& sp = *src.props;
          const auto& srels = *src.relations;
          set_flag(props.max_1_row, sp.max_1_row);
          set_flag(props.min_1_row, sp.min_1_row);
          set_flag(props.is_empty, sp.is_empty);
          if (nkids == 1) {
            or_bits(props.free_variables, sp.free_variables);
          }
          const std::string alias =
              !e.table.empty()
                  ? e.table
                  : (relations.size() == 1 ? relations[0] : e.cte_name);
          if (!alias.empty()) {
            const Schema* cons_sc = nullptr;
            if (e.output_schema.ColumnCount() > 0) {
              cons_sc = &e.output_schema;
            } else if (const auto sit = table_schemas.find(alias);
                       sit != table_schemas.end() &&
                       sit->second.ColumnCount() > 0) {
              cons_sc = &sit->second;
            } else if (meta != nullptr &&
                       meta->output_schema.ColumnCount() > 0) {
              cons_sc = &meta->output_schema;
            }
            std::unordered_map<std::string, std::string> cons_bare;
            std::unordered_map<std::string, size_t> cons_counts;
            if (cons_sc != nullptr) {
              for (size_t ci = 0; ci < cons_sc->ColumnCount(); ++ci) {
                const std::string& cn = cons_sc->GetColumn(ci).Name().name;
                if (cn.empty()) {
                  continue;
                }
                const std::string low = AsciiToLower(cn);
                ++cons_counts[low];
                cons_bare.try_emplace(low, cn);
              }
            }
            std::unordered_map<std::string, size_t> single_src_counts;
            if (cons_sc == nullptr && srels.size() == 1) {
              if (const auto sit = table_schemas.find(srels[0]);
                  sit != table_schemas.end()) {
                for (size_t ci = 0; ci < sit->second.ColumnCount(); ++ci) {
                  const std::string& cn = sit->second.GetColumn(ci).Name().name;
                  if (!cn.empty()) {
                    ++single_src_counts[AsciiToLower(cn)];
                  }
                }
              }
            }
            const auto split_col = [](std::string_view s)
                -> std::pair<std::string_view, std::string_view> {
              const size_t dot = s.rfind('.');
              return dot == std::string_view::npos
                         ? std::pair{std::string_view{}, s}
                         : std::pair{s.substr(0, dot), s.substr(dot + 1)};
            };
            // Track distinct normalized source qualifiers per case-folded bare
            // name so ambiguous multi-relation producer columns (e.g. a.id and
            // b.id) never merge onto one consumer column alias.id.
            std::unordered_map<std::string, std::string> src_qual;
            std::unordered_map<std::string, std::string> src_case;
            StrSet ambiguous_bare;
            const std::string single_rel_low =
                srels.size() == 1 ? AsciiToLower(srels[0]) : std::string{};
            // Relations differing only in ASCII case (e.g. {"A", "a"}) must
            // keep distinct qualifiers.
            const bool fold_quals =
                rg::none_of(srels, [&](const std::string& a) {
                  return rg::any_of(srels, [&](const std::string& b) {
                    return a != b && IdentifierEquals(a, b);
                  });
                });
            const auto record_src = [&](const std::string& s) {
              const auto [qual, bare] = split_col(s);
              if (bare.empty()) {
                return;
              }
              const std::string low = AsciiToLower(bare);
              const std::string nqual = qual.empty() ? single_rel_low
                                        : fold_quals ? AsciiToLower(qual)
                                                     : std::string(qual);
              const auto [qit, qins] = src_qual.try_emplace(low, nqual);
              if (!qins && qit->second != nqual) {
                ambiguous_bare.insert(low);
              }
              if (cons_sc == nullptr) {
                const auto [cit, cins] =
                    src_case.try_emplace(low, std::string(bare));
                if (!cins && cit->second != bare) {
                  ambiguous_bare.insert(low);
                }
              }
            };
            rg::for_each(sp.not_null_columns, record_src);
            rg::for_each(sp.constant_columns, record_src);
            for (const auto& ck : sp.candidate_keys) {
              rg::for_each(ck, record_src);
            }
            for (const auto& nck : sp.nullable_candidate_keys) {
              rg::for_each(nck, record_src);
            }
            for (const auto& ec : sp.equivalence_classes) {
              rg::for_each(ec, record_src);
            }
            for (const auto& tec : sp.typed_equivalence_classes) {
              rg::for_each(tec.columns, record_src);
            }
            for (const auto& fd : sp.functional_dependencies) {
              rg::for_each(fd.determinant, record_src);
              rg::for_each(fd.dependent, record_src);
            }
            // A source relation without a known schema (absent or an empty
            // placeholder) may hide a column that makes any bare name
            // ambiguous, so nothing can be remapped. A single source relation
            // only matters when no consumer schema proves names unique.
            bool unknown_src_schema = false;
            if (srels.size() > 1 || (cons_sc == nullptr && srels.size() == 1)) {
              for (const std::string& srel : srels) {
                const auto sit = table_schemas.find(srel);
                if (sit == table_schemas.end() ||
                    sit->second.ColumnCount() == 0) {
                  unknown_src_schema = true;
                  break;
                }
                if (srels.size() == 1) {
                  break;
                }
                for (size_t ci = 0; ci < sit->second.ColumnCount(); ++ci) {
                  const std::string& cn = sit->second.GetColumn(ci).Name().name;
                  if (!cn.empty()) {
                    record_src(srel + "." + cn);
                  }
                }
              }
            }
            const auto remap_bare =
                [&](const std::string& s) -> std::optional<std::string> {
              const auto [qual, bare] = split_col(s);
              // A bare producer name over several relations does not say which
              // side's column it is.
              if (bare.empty() || unknown_src_schema ||
                  (qual.empty() && srels.size() > 1)) {
                return std::nullopt;
              }
              const std::string low = AsciiToLower(bare);
              if (ambiguous_bare.contains(low)) {
                return std::nullopt;
              }
              if (cons_sc != nullptr) {
                const auto cit = cons_counts.find(low);
                if (cit == cons_counts.end() || cit->second != 1) {
                  return std::nullopt;
                }
                return cons_bare.at(low);
              }
              if (srels.size() != 1) {
                return std::nullopt;
              }
              if (const auto scit = single_src_counts.find(low);
                  scit != single_src_counts.end() && scit->second > 1) {
                return std::nullopt;
              }
              return std::string(bare);
            };
            const auto qualify_alias = [&](const std::string& bare) {
              return alias + "." + bare;
            };
            for (const std::string& col : sp.not_null_columns) {
              if (const auto bare = remap_bare(col)) {
                mark_not_null(qualify_alias(*bare));
              }
            }
            for (const std::string& col : sp.constant_columns) {
              if (const auto bare = remap_bare(col)) {
                const auto vit = sp.constant_value_keys.find(col);
                mark_constant(
                    qualify_alias(*bare),
                    vit != sp.constant_value_keys.end() ? vit->second : "");
              }
            }
            const auto remap_keys = [&](const std::vector<StrSet>& keys,
                                        auto&& push_fn) {
              for (const StrSet& key : keys) {
                if (key.empty()) {
                  continue;
                }
                StrSet mapped;
                bool ok = true;
                for (const std::string& col : key) {
                  const auto bare = remap_bare(col);
                  if (!bare) {
                    ok = false;
                    break;
                  }
                  mapped.insert(qualify_alias(*bare));
                }
                if (ok) {
                  push_fn(std::move(mapped));
                }
              }
            };
            remap_keys(sp.candidate_keys, push_ck);
            remap_keys(sp.nullable_candidate_keys, push_nck);
            for (const StrSet& ec : sp.equivalence_classes) {
              StrSet mapped;
              for (const std::string& col : ec) {
                if (const auto bare = remap_bare(col)) {
                  mapped.insert(qualify_alias(*bare));
                }
              }
              push_ec(std::move(mapped));
            }
            for (const TypedEquivalenceClass& tec :
                 sp.typed_equivalence_classes) {
              TypedEquivalenceClass mtec;
              mtec.type = tec.type;
              mtec.is_unsigned = tec.is_unsigned;
              mtec.collation = tec.collation;
              mtec.numeric_scale = tec.numeric_scale;
              for (const std::string& col : tec.columns) {
                const auto bare = remap_bare(col);
                if (!bare) {
                  continue;
                }
                const std::string qname = qualify_alias(*bare);
                if (Has(mtec.columns, qname)) {
                  continue;
                }
                if (const auto dm = resolve_col_domain(Col(alias, *bare));
                    dm && (dm->type != tec.type ||
                           dm->is_unsigned != tec.is_unsigned ||
                           dm->collation != tec.collation ||
                           dm->numeric_scale != tec.numeric_scale)) {
                  continue;
                }
                mtec.columns.push_back(qname);
                if (const auto cid =
                        ctx_memo.ResolveColumnId(Col(alias, *bare), &relations);
                    cid && !Has(mtec.column_ids, *cid)) {
                  mtec.column_ids.push_back(*cid);
                }
              }
              push_typed_ec(mtec);
            }
            for (const FunctionalDependency& fd : sp.functional_dependencies) {
              StrSet mdet;
              bool ok = !fd.determinant.empty();
              for (const std::string& col : fd.determinant) {
                const auto bare = remap_bare(col);
                if (!bare) {
                  ok = false;
                  break;
                }
                mdet.insert(qualify_alias(*bare));
              }
              if (!ok || mdet.empty()) {
                continue;
              }
              StrSet mdep;
              for (const std::string& col : fd.dependent) {
                if (const auto bare = remap_bare(col)) {
                  std::string qname = qualify_alias(*bare);
                  if (!mdet.contains(qname)) {
                    mdep.insert(std::move(qname));
                  }
                }
              }
              if (!mdep.empty()) {
                push_fd(FunctionalDependency{.determinant = std::move(mdet),
                                             .dependent = std::move(mdep)});
              }
            }
          }
        }
      }
      if (filter != nullptr) {
        apply_filter(filter);
      }
    } else if (op == LO::kRecursiveCte) {
      // Conservative top element across fixpoint recursion.
      for (size_t ci = 0; ci < nkids; ++ci) {
        if (const LogicalChildView cv = child_at(e, ci); valid_child(cv)) {
          or_bits(props.free_variables, cv.props->free_variables);
        }
      }
    } else if (OneOf(op, LO::kUnion, LO::kUnionAll, LO::kIntersect,
                     LO::kIntersectAll, LO::kExcept, LO::kExceptAll)) {
      if (nkids > 0) {
        bool all_empty = true;
        bool any_min1 = false;
        bool any_empty = false;
        for (size_t ci = 0; ci < nkids; ++ci) {
          const LogicalChildView cv = child_at(e, ci);
          if (!valid_child(cv)) {
            all_empty = false;
            continue;
          }
          const auto& cp = *cv.props;
          all_empty = all_empty && cp.is_empty;
          any_min1 = any_min1 || cp.min_1_row;
          any_empty = any_empty || cp.is_empty;
          or_bits(props.free_variables, cp.free_variables);
        }
        const LogicalChildView c0 = child_at(e, 0);
        if (OneOf(op, LO::kUnion, LO::kUnionAll)) {
          set_flag(props.is_empty, all_empty);
          set_flag(props.min_1_row, any_min1);
        } else if (OneOf(op, LO::kIntersect, LO::kIntersectAll)) {
          set_flag(props.is_empty, any_empty);
          if (valid_child(c0)) {
            copy_cks(*c0.props);
          }
        } else if (valid_child(c0)) {
          set_flag(props.is_empty, c0.props->is_empty);
          copy_cks(*c0.props);
        }
        if (op == LO::kUnion && e.output_schema.ColumnCount() > 0) {
          StrSet all_cols;
          for (size_t i = 0; i < e.output_schema.ColumnCount(); ++i) {
            all_cols.insert(e.output_schema.GetColumn(i).Name().ToString());
          }
          push_ck(std::move(all_cols));
        }
      }
    } else if (op == LO::kApply) {
      const LogicalChildView c0 =
          nkids > 0 ? child_at(e, 0) : LogicalChildView{};
      if (valid_child(c0)) {
        const auto& lp = *c0.props;
        // kApply join_type uses common/join_kind.hpp JoinKind directly.
        if (e.join_type < kJoinKindCount) {
          const auto jk = static_cast<JoinKind>(e.join_type);
          const bool left_nullable =
              jk == JoinKind::kRightOuter || jk == JoinKind::kFullOuter;
          if (!left_nullable) {
            copy_qualified_nn(lp);
            copy_qualified_consts(lp);
            copy_qualified_fds(lp);
            set_flag(props.is_empty, lp.is_empty);
          }
          // INNER and LEFT/RIGHT/FULL OUTER can expand an outer row 1:N, so
          // only semi/anti/mark/single preserve left keys and max_1_row.
          if (IsSemiOrAntiJoinKind(jk) || IsMarkOrSingleJoinKind(jk)) {
            copy_qualified_cks(lp);
            set_flag(props.max_1_row, lp.max_1_row);
          }
          if (jk == JoinKind::kLeftOuter || jk == JoinKind::kFullOuter ||
              IsMarkOrSingleJoinKind(jk)) {
            set_flag(props.min_1_row, lp.min_1_row);
          }
        }
        or_bits(props.free_variables, lp.free_variables);
      }
      if (nkids == 2) {
        if (const LogicalChildView c1 = child_at(e, 1); valid_child(c1)) {
          if (valid_child(c0) &&
              e.join_type == static_cast<uint8_t>(JoinKind::kSingle)) {
            for (const StrSet& ck : c0.props->candidate_keys) {
              emit_key_to_side_fds(ck, *c1.relations);
            }
          }
          c1.props->free_variables.ForEachBit([&](size_t bit) {
            const plan_ir::ColumnId fv{static_cast<uint32_t>(bit)};
            const auto* info = column_registry.LookupColumn(fv);
            bool bound_by_outer = false;
            if (info != nullptr && valid_child(c0)) {
              const auto* tbl = column_registry.LookupTable(info->table_occ);
              bound_by_outer =
                  (tbl != nullptr && Has(*c0.relations, tbl->alias)) ||
                  Has(e.correlated_columns, info->ToColumnName());
            }
            if (!bound_by_outer) {
              set_bit(props.free_variables, fv);
            }
          });
        }
      }
    } else if (op == LO::kCrossJoin && nkids == 2) {
      const LogicalChildView c0 = child_at(e, 0);
      const LogicalChildView c1 = child_at(e, 1);
      if (!valid_child(c0) || !valid_child(c1)) {
        continue;
      }
      const auto& lp = *c0.props;
      const auto& rp = *c1.props;
      copy_qualified_nn(lp);
      copy_qualified_nn(rp);
      copy_qualified_consts(lp);
      copy_qualified_consts(rp);
      copy_qualified_fds(lp);
      copy_qualified_fds(rp);
      set_flag(props.max_1_row, lp.max_1_row && rp.max_1_row);
      set_flag(props.min_1_row, lp.min_1_row && rp.min_1_row);
      set_flag(props.is_empty, lp.is_empty || rp.is_empty);
      or_bits(props.free_variables, lp.free_variables);
      or_bits(props.free_variables, rp.free_variables);
      if (rp.max_1_row) {
        copy_qualified_cks(lp);
      }
      if (lp.max_1_row) {
        copy_qualified_cks(rp);
      }
      if (!rp.max_1_row && !lp.max_1_row) {
        constexpr size_t kMaxCrossJoinCks = 16;
        for (const StrSet& lck : lp.candidate_keys) {
          if (lck.empty() || !all_qualified(lck) ||
              props.candidate_keys.size() >= kMaxCrossJoinCks) {
            continue;
          }
          for (const StrSet& rck : rp.candidate_keys) {
            if (rck.empty() || !all_qualified(rck)) {
              continue;
            }
            if (props.candidate_keys.size() >= kMaxCrossJoinCks) {
              break;
            }
            StrSet combined = lck;
            combined.insert(rck.begin(), rck.end());
            if (combined.size() != lck.size() + rck.size()) {
              continue;
            }
            push_ck(std::move(combined));
          }
        }
      }
    } else if (OneOf(op, LO::kLimit, LO::kSelection, LO::kSemiJoin,
                     LO::kAntiJoin, LO::kDistinct, LO::kSort, LO::kTopN,
                     LO::kWindow, LO::kSample)) {
      set_flag(
          props.max_1_row,
          OneOf(op, LO::kLimit, LO::kTopN) && e.limit_count.has_value() &&
              (*e.limit_count == 0 || (*e.limit_count == 1 && !e.with_ties)));
      set_flag(props.is_empty, OneOf(op, LO::kLimit, LO::kTopN) &&
                                   e.limit_count.has_value() &&
                                   *e.limit_count == 0);
      const LogicalChildView c0 =
          nkids > 0 ? child_at(e, 0) : LogicalChildView{};
      if (valid_child(c0)) {
        const auto& cp = *c0.props;
        copy_cks(cp);
        copy_ec_nn(cp);
        set_flag(props.max_1_row, cp.max_1_row);
        set_flag(props.is_empty, cp.is_empty);
        or_bits(props.free_variables, cp.free_variables);
        if (OneOf(op, LO::kSort, LO::kDistinct, LO::kWindow)) {
          set_flag(props.min_1_row, cp.min_1_row);
        }
      }
      const LogicalChildView c1 =
          (OneOf(op, LO::kSemiJoin, LO::kAntiJoin) && nkids > 1)
              ? child_at(e, 1)
              : LogicalChildView{};
      if (valid_child(c1)) {
        or_bits(props.free_variables, c1.props->free_variables);
        if (op == LO::kSemiJoin) {
          set_flag(props.is_empty, c1.props->is_empty);
        }
      }
      if (op == LO::kSelection && e.predicate) {
        apply_filter(*e.predicate);
      } else if (op == LO::kSemiJoin && e.predicate && *e.predicate &&
                 valid_child(c0)) {
        apply_filter(*e.predicate, c0.relations,
                     valid_child(c1) ? c1.relations : nullptr);
      }
    } else if (OneOf(op, LO::kJoin, LO::kOuterJoin) && nkids == 2) {
      const LogicalChildView c0 = child_at(e, 0);
      const LogicalChildView c1 = child_at(e, 1);
      if (!valid_child(c0) || !valid_child(c1)) {
        continue;
      }
      const auto& lp = *c0.props;
      const auto& rp = *c1.props;
      const auto& lr = *c0.relations;
      const auto& rr = *c1.relations;
      or_bits(props.free_variables, lp.free_variables);
      or_bits(props.free_variables, rp.free_variables);
      if (op == LO::kJoin && e.join_type == 0) {
        copy_qualified_ec_nn(lp);
        copy_qualified_ec_nn(rp);
        set_flag(props.max_1_row, lp.max_1_row && rp.max_1_row);
        set_flag(props.is_empty, lp.is_empty || rp.is_empty);
        StrSet lc, rc;
        if (e.predicate && *e.predicate) {
          apply_filter(*e.predicate);
          for (const Expr& c : SplitConjuncts(*e.predicate)) {
            const auto* b = AsEq(c);
            if (b == nullptr || !IsCol(b->Left()) || !IsCol(b->Right())) {
              continue;
            }
            const Col& c1_col = ColOf(b->Left());
            const Col& c2_col = ColOf(b->Right());
            if (!ec_compatible(c1_col, c2_col, nullptr)) {
              continue;
            }
            if (Has(lr, c1_col.schema) && Has(rr, c2_col.schema)) {
              lc.insert(c1_col.ToString());
              rc.insert(c2_col.ToString());
            } else if (Has(rr, c1_col.schema) && Has(lr, c2_col.schema)) {
              rc.insert(c1_col.ToString());
              lc.insert(c2_col.ToString());
            }
          }
        }
        // Standard `=` is null-rejecting so nullable UNIQUE keys guarantee <= 1
        // match per outer row.
        if (rp.max_1_row ||
            (!rc.empty() && rp.IsUniqueOn(rc, /*null_rejecting=*/true))) {
          copy_qualified_cks(lp);
          set_flag(props.max_1_row, lp.max_1_row);
        }
        if (lp.max_1_row ||
            (!lc.empty() && lp.IsUniqueOn(lc, /*null_rejecting=*/true))) {
          copy_qualified_cks(rp);
          set_flag(props.max_1_row, rp.max_1_row);
        }
      } else if (op == LO::kJoin) {
        // kMark / kSingle preserve the left side; do not propagate right-side
        // properties or inner-join equivalence classes.
        copy_qualified_ec_nn(lp);
        copy_qualified_cks(lp);
        set_flag(props.max_1_row, lp.max_1_row);
        set_flag(props.min_1_row, lp.min_1_row);
        set_flag(props.is_empty, lp.is_empty);
        if (e.join_type == static_cast<uint8_t>(JoinKind::kSingle)) {
          for (const StrSet& ck : lp.candidate_keys) {
            emit_key_to_side_fds(ck, rr);
          }
        }
      } else if (e.join_type == 0 || e.join_type == 1) {
        const auto derive_one_sided_outer = [&](const LogicalProperties& pres_p,
                                                const StrVec& pres_r,
                                                const LogicalProperties& null_p,
                                                const StrVec& null_r) {
          copy_qualified_ec_nn(pres_p);
          set_flag(props.min_1_row, pres_p.min_1_row);
          set_flag(props.is_empty, pres_p.is_empty);
          const auto same_bool_domain = [&](const Col& a, const Col& b) {
            const auto da = resolve_col_domain(a);
            const auto db = resolve_col_domain(b);
            return !da || !db || da->is_bool == db->is_bool;
          };
          const auto binds_eq = [&](const Col& ncol, const Expr& other,
                                    bool* is_pres_col) -> bool {
            *is_pres_col = false;
            if (other->Type() == TT::kConstantValue) {
              const Value& cv = other->AsConstantValue().GetValue();
              if (ContainsParameterSlot(other) || cv.IsNull() ||
                  cv.Collation() != 0) {
                return false;
              }
              const auto nc = resolve_col_domain(ncol);
              if (!nc) {
                return table_schemas.empty();
              }
              if (nc->type != cv.type || nc->is_unsigned != cv.IsUnsigned() ||
                  nc->collation != 0) {
                return false;
              }
              if (nc->is_bool && cv.value.int_value != 0 &&
                  cv.value.int_value != 1) {
                return false;
              }
              return true;
            }
            if (IsCol(other) && !ColOf(other).schema.empty() &&
                Has(pres_r, ColOf(other).schema) &&
                ec_compatible(ncol, ColOf(other), nullptr) &&
                same_bool_domain(ncol, ColOf(other))) {
              *is_pres_col = true;
              return true;
            }
            return false;
          };
          const auto binds_ns = [&](const Col& ncol,
                                    const Expr& other) -> bool {
            return IsCol(other) && !ColOf(other).schema.empty() &&
                   Has(pres_r, ColOf(other).schema) &&
                   ec_compatible(ncol, ColOf(other), nullptr) &&
                   same_bool_domain(ncol, ColOf(other));
          };
          StrSet null_eq_cols;
          StrSet null_all_cols;
          StrSet pres_eq_cols;
          bool has_residual = false;
          if (e.predicate && *e.predicate) {
            for (const Expr& c : SplitConjuncts(*e.predicate)) {
              if (!c) {
                continue;
              }
              if (c->Type() == TT::kConstantValue &&
                  !ContainsParameterSlot(c)) {
                const Value& cv = c->AsConstantValue().GetValue();
                if (!cv.IsNull() && cv.Truthy()) {
                  continue;
                }
                has_residual = true;
                continue;
              }
              bool matched = false;
              if (const auto* b = AsEq(c)) {
                for (const auto& [x, o] :
                     std::array<std::pair<const Expr&, const Expr&>, 2>{
                         {{b->Left(), b->Right()}, {b->Right(), b->Left()}}}) {
                  bool is_pres_col = false;
                  if (IsCol(x) && !ColOf(x).schema.empty() &&
                      Has(null_r, ColOf(x).schema) &&
                      binds_eq(ColOf(x), o, &is_pres_col)) {
                    const std::string ns = ColOf(x).ToString();
                    null_eq_cols.insert(ns);
                    null_all_cols.insert(ns);
                    if (is_pres_col) {
                      pres_eq_cols.insert(ColOf(o).ToString());
                    }
                    matched = true;
                    break;
                  }
                }
              } else if (c->Type() == TT::kBinaryExp &&
                         c->AsBinaryExpression().Op() ==
                             BinaryOperation::kIsNotDistinctFrom &&
                         c->AsBinaryExpression().Left() &&
                         c->AsBinaryExpression().Right()) {
                const auto& nb = c->AsBinaryExpression();
                for (const auto& [x, o] :
                     std::array<std::pair<const Expr&, const Expr&>, 2>{
                         {{nb.Left(), nb.Right()}, {nb.Right(), nb.Left()}}}) {
                  if (IsCol(x) && !ColOf(x).schema.empty() &&
                      Has(null_r, ColOf(x).schema) && binds_ns(ColOf(x), o)) {
                    null_all_cols.insert(ColOf(x).ToString());
                    pres_eq_cols.insert(ColOf(o).ToString());
                    matched = true;
                    break;
                  }
                }
              }
              if (!matched) {
                has_residual = true;
              }
            }
          }
          // Standard `=` is null-rejecting so nullable UNIQUE guarantees
          // <= 1 match; IS NOT DISTINCT FROM requires a non-nullable CK.
          const bool at_most_one =
              null_p.max_1_row || null_p.is_empty ||
              (!null_eq_cols.empty() &&
               null_p.IsUniqueOn(null_eq_cols, /*null_rejecting=*/true)) ||
              (!null_all_cols.empty() &&
               null_p.IsUniqueOn(null_all_cols, /*null_rejecting=*/false));
          if (at_most_one) {
            copy_qualified_cks(pres_p);
            set_flag(props.max_1_row, pres_p.max_1_row);
            for (const StrSet& ck : pres_p.candidate_keys) {
              emit_key_to_side_fds(ck, null_r);
            }
            // Gate `pres.join_keys -> null.*` on empty residual because a
            // residual can turn one of two equal-key rows into NULL-pad.
            if (!has_residual && !pres_eq_cols.empty()) {
              emit_key_to_side_fds(pres_eq_cols, null_r);
            }
          }
        };
        if (e.join_type == 0) {
          derive_one_sided_outer(lp, lr, rp, rr);
        } else {
          derive_one_sided_outer(rp, rr, lp, lr);
        }
      } else if (e.join_type == 2) {
        set_flag(props.min_1_row, lp.min_1_row || rp.min_1_row);
        set_flag(props.is_empty, lp.is_empty && rp.is_empty);
      }
    }
  }
  if (!props.max_1_row && !props.constant_columns.empty()) {
    const bool ck_const =
        rg::any_of(props.candidate_keys, [&](const StrSet& ck) {
          return !ck.empty() && rg::all_of(ck, [&](const std::string& k) {
            return props.IsConstant(k);
          });
        });
    const bool nck_const =
        !ck_const &&
        rg::any_of(props.nullable_candidate_keys, [&](const StrSet& ck) {
          return !ck.empty() && rg::all_of(ck, [&](const std::string& k) {
            return props.IsConstant(k) && props.IsNotNull(k);
          });
        });
    if (ck_const || nck_const) {
      set_flag(props.max_1_row, true);
    }
  }
  return changed;
}

}  // namespace

LogicalProperties DeriveNodeLogicalProperties(
    const Memo& ctx_memo, const StrVec& relations, const Expr& filter,
    const LE& expr, const std::vector<LogicalChildView>& children) {
  LogicalProperties props;
  (void)AccumulateLogicalProperties(
      ctx_memo, /*self_group=*/kInvalidGroup, relations, filter,
      /*first_expr=*/0, /*expr_count=*/1,
      /*rebuild=*/true, [&](size_t) -> const LE& { return expr; },
      [&](const LE&) -> size_t { return children.size(); },
      [&](const LE&, size_t ci) -> LogicalChildView {
        return ci < children.size() ? children[ci] : LogicalChildView{};
      },
      [](plan_ir::CteId) -> LogicalChildView { return {}; }, props);
  return props;
}

std::optional<GroupId> Memo::SyntheticAliasOwner(std::string_view name) const {
  const auto it = synthetic_alias_owner_.find(AsciiToLower(name));
  if (it == synthetic_alias_owner_.end()) {
    return std::nullopt;
  }
  return it->second < groups_.size() ? FindGroup(it->second) : kInvalidGroup;
}

// Claims every bare output alias that `group`'s expressions from `first_expr`
// on define themselves (see CollectOwnAliases()). The first owner of a
// kAggregation alias gets a synthetic ColumnId (idempotent across rebuilds) so
// `k -> agg_alias` FDs and ungrouped scalar constants carry ColumnIds for
// OrderDfsa without shadowing base columns; every other operator's aliases only
// use an id that is already registered. A second owner makes the alias
// ambiguous for good, so no group can bind another group's ColumnId.
void Memo::ClaimSyntheticAliases(GroupId group, size_t first_expr) {
  const Group& grp = groups_[group];
  for (size_t i = first_expr; i < grp.expressions.size(); ++i) {
    const LE& e = grp.expressions[i];
    for (const OwnAlias& a : CollectOwnAliases(e, ctes_)) {
      const auto meta = [&] {
        return a.target == OwnAlias::kNoTarget
                   ? a.meta
                   : InferOutputAliasMeta(e, a.target, a.name, *this,
                                          grp.relations);
      };
      const std::string low = AsciiToLower(a.name);
      const auto owner_it = synthetic_alias_owner_.find(low);
      const bool owned = owner_it != synthetic_alias_owner_.end();
      if (owned && owner_it->second == kInvalidGroup) {
        continue;
      }
      if (NameShadowsTableColumn(table_schemas_, column_registry_, a.name)) {
        continue;
      }
      const GroupId prev_owner =
          owned ? FindGroupCompress(owner_it->second) : group;
      const bool has_id = column_registry_.FindColumn("", a.name).has_value();
      if (prev_owner != group || a.duplicate) {
        // Allocate a separate synthetic entry so `bare_col_to_id_` turns
        // ambiguous, and drop the previous owner's stale ColumnId everywhere.
        synthetic_alias_owner_[low] = kInvalidGroup;
        if (has_id) {
          (void)column_registry_.RegisterSynthetic(a.name, "", meta());
        }
        if (owned) {
          InvalidateSyntheticAliasOwner(prev_owner);
        }
        continue;
      }
      if (!has_id) {
        bool ambiguous = false;
        for (size_t ci = 0; ci < column_registry_.ColumnCount(); ++ci) {
          const auto* info = column_registry_.LookupColumn(
              plan_ir::ColumnId{static_cast<uint32_t>(ci)});
          if (info != nullptr && !info->table_occ.Valid() &&
              info->qualifier.empty() && IdentifierEquals(info->name, a.name)) {
            ambiguous = true;
            break;
          }
        }
        if (ambiguous) {
          synthetic_alias_owner_[low] = kInvalidGroup;
          continue;
        }
        if (e.operation == LO::kAggregation &&
            a.target != OwnAlias::kNoTarget &&
            !e.target_list[a.target].name.empty()) {
          (void)column_registry_.RegisterSynthetic(a.name, "", meta());
        }
      }
      synthetic_alias_owner_[low] = group;
    }
  }
}

// `owner`'s alias became ambiguous: its properties, and those of every group
// that transitively derives from them, may still carry the stale ColumnId.
// Bumps `revision_` / `merge_epoch` so order contexts keyed on them rebuild,
// reports the groups as invalidated so the search drops cached plans and
// re-queues tasks holding the old epoch, and schedules the re-derivation.
void Memo::InvalidateSyntheticAliasOwner(GroupId owner) {
  std::vector<GroupId> stale{owner};
  std::unordered_set<GroupId> seen{owner};
  for (size_t i = 0; i < stale.size(); ++i) {
    Group& grp = groups_[stale[i]];
    grp.logical_properties_stale = true;
    ++grp.merge_epoch;
    for (GroupId raw_dep : grp.logical_property_dependents) {
      if (raw_dep >= groups_.size()) {
        continue;
      }
      const GroupId dep = FindGroupCompress(raw_dep);
      if (seen.insert(dep).second) {
        stale.push_back(dep);
      }
    }
  }
  ++revision_;
  invalidated_groups_.insert(invalidated_groups_.end(), stale.begin(),
                             stale.end());
  alias_rederive_queue_.insert(alias_rederive_queue_.end(), stale.begin(),
                               stale.end());
}

void Memo::DeriveLogicalProperties(GroupId group) {
  DeriveGroupProperties(group);
  // Re-derive groups invalidated by alias collisions once no derivation is on
  // the stack, so readers without EnsureLogicalProperties() never see them
  // stale. Every alias turns ambiguous at most once, so the queue drains.
  if (draining_alias_rederive_ || !logical_prop_in_progress_.empty() ||
      alias_rederive_queue_.empty()) {
    return;
  }
  struct DrainGuard {
    bool& draining;
    std::vector<GroupId>& queue;
    ~DrainGuard() {
      draining = false;
      queue.clear();
    }
  } guard{draining_alias_rederive_, alias_rederive_queue_};
  draining_alias_rederive_ = true;
  for (size_t i = 0; i < alias_rederive_queue_.size(); ++i) {
    EnsureLogicalProperties(alias_rederive_queue_[i]);
  }
}

void Memo::DeriveGroupProperties(GroupId group) {
  if (group >= groups_.size()) {
    return;
  }
  group = FindGroupCompress(group);
  if (logical_prop_in_progress_.contains(group)) {
    return;
  }
  struct InProgressGuard {
    std::unordered_set<GroupId>& set;
    GroupId id;
    ~InProgressGuard() { set.erase(id); }
  };
  logical_prop_in_progress_.insert(group);
  InProgressGuard guard{logical_prop_in_progress_, group};
  auto find_unique_cte_producer =
      [&](plan_ir::CteId cid) -> std::optional<GroupId> {
    if (cid == plan_ir::kInvalidCteId) {
      return std::nullopt;
    }
    if (const auto* meta = ctes_.Find(cid);
        meta != nullptr && meta->is_recursive) {
      return std::nullopt;
    }
    GroupId found = kInvalidGroup;
    for (size_t raw_g = 0; raw_g < groups_.size(); ++raw_g) {
      const GroupId cg = FindGroup(static_cast<GroupId>(raw_g));
      if (cg != raw_g || cg == group) {
        continue;
      }
      const bool is_prod =
          rg::any_of(groups_[cg].expressions, [&](const LE& pe) {
            return pe.operation == LO::kCteProducer && pe.cte_id == cid;
          });
      if (!is_prod) {
        continue;
      }
      if (found != kInvalidGroup && found != cg) {
        return std::nullopt;
      }
      found = cg;
    }
    if (found == kInvalidGroup || logical_prop_in_progress_.contains(found) ||
        rg::any_of(groups_[found].expressions, [](const LE& pe) {
          return pe.operation == LO::kRecursiveCte;
        })) {
      return std::nullopt;
    }
    return found;
  };
  // Claim aliases before reading any child: a collision may invalidate a
  // descendant whose properties are about to be consumed.
  {
    const Group& cg = groups_[group];
    const auto& cnt = cg.logical_properties_expression_count;
    ClaimSyntheticAliases(group, (!cnt || *cnt > cg.expressions.size() ||
                                  cg.logical_properties_stale)
                                     ? 0
                                     : *cnt);
  }
  // Resolve stale children and unique non-recursive CTE producers BEFORE
  // clearing `logical_properties_stale` or starting derivation (skipping any
  // group already on the active stack so cycles never overflow).
  std::vector<GroupId> stale_children;
  std::unordered_map<plan_ir::CteId, GroupId> cte_producers;
  for (const LE& e : groups_[group].expressions) {
    for (GroupId raw_ch : e.children) {
      if (raw_ch >= groups_.size()) {
        continue;
      }
      const GroupId ch = FindGroupCompress(raw_ch);
      if (ch != group && !logical_prop_in_progress_.contains(ch) &&
          groups_[ch].logical_properties_stale && !Has(stale_children, ch)) {
        stale_children.push_back(ch);
      }
    }
    if (e.operation == LO::kCteConsumer && e.children.empty() &&
        e.cte_id != plan_ir::kInvalidCteId &&
        !cte_producers.contains(e.cte_id)) {
      if (const auto pg = find_unique_cte_producer(e.cte_id)) {
        cte_producers.emplace(e.cte_id, *pg);
        if (!Has(groups_[*pg].logical_property_dependents, group)) {
          groups_[*pg].logical_property_dependents.push_back(group);
        }
        if (groups_[*pg].logical_properties_stale &&
            !Has(stale_children, *pg)) {
          stale_children.push_back(*pg);
        }
      }
    }
  }
  for (GroupId ch : stale_children) {
    EnsureLogicalProperties(ch);
  }
  Group& grp = groups_[group];
  LogicalProperties& props = grp.logical_properties;
  const auto& prev_cnt = grp.logical_properties_expression_count;
  const bool rebuild = !prev_cnt || *prev_cnt > grp.expressions.size() ||
                       grp.logical_properties_stale;
  if (!rebuild && prev_cnt == grp.expressions.size()) {
    return;
  }
  // Clear stale flag before deriving so any re-entrant invalidation flips it
  // back to true instead of being overwritten at exit.
  grp.logical_properties_stale = false;
  const size_t first = rebuild ? 0 : *prev_cnt;
  LogicalProperties prev_props =
      rebuild ? std::exchange(props, LogicalProperties{}) : LogicalProperties{};
  const bool inc_changed = AccumulateLogicalProperties(
      *this, group, grp.relations, grp.filter, first, grp.expressions.size(),
      rebuild, [&](size_t i) -> const LE& { return grp.expressions[i]; },
      [](const LE& e) -> size_t { return e.children.size(); },
      [&](const LE& e, size_t ci) -> LogicalChildView {
        const GroupId raw = e.children[ci];
        if (raw >= groups_.size()) {
          return {};
        }
        const GroupId cg = FindGroup(raw);
        return LogicalChildView{.props = &groups_[cg].logical_properties,
                                .relations = &groups_[cg].relations};
      },
      [&](plan_ir::CteId cid) -> LogicalChildView {
        const auto it = cte_producers.find(cid);
        if (it == cte_producers.end()) {
          return {};
        }
        const GroupId pg = FindGroup(it->second);
        if (pg >= groups_.size() || pg == group ||
            logical_prop_in_progress_.contains(pg)) {
          return {};
        }
        return LogicalChildView{.props = &groups_[pg].logical_properties,
                                .relations = &groups_[pg].relations};
      },
      props);
  grp.logical_properties_expression_count = grp.expressions.size();
  const bool did_change = rebuild ? !(props == prev_props) : inc_changed;
  if (did_change) {
    for (const LE& pe : grp.expressions) {
      if (pe.operation != LO::kCteProducer ||
          pe.cte_id == plan_ir::kInvalidCteId) {
        continue;
      }
      if (const auto* meta = ctes_.Find(pe.cte_id);
          meta != nullptr && meta->is_recursive) {
        continue;
      }
      for (size_t raw_g = 0; raw_g < groups_.size(); ++raw_g) {
        const GroupId cg = FindGroup(static_cast<GroupId>(raw_g));
        if (cg != raw_g || cg == group) {
          continue;
        }
        const bool consumes =
            rg::any_of(groups_[cg].expressions, [&](const LE& ce) {
              return ce.operation == LO::kCteConsumer && ce.children.empty() &&
                     ce.cte_id == pe.cte_id;
            });
        if (consumes && !Has(grp.logical_property_dependents, cg)) {
          grp.logical_property_dependents.push_back(cg);
        }
      }
    }
    InvalidateLogicalPropertyDependents(group);
  }
}

Pattern Pattern::Any(std::string capture) {
  Pattern p;
  p.capture_ = std::move(capture);
  return p;
}
Pattern Pattern::Op(LO op, std::vector<Pattern> children, std::string capture) {
  Pattern p;
  p.operation_ = op;
  p.children_ = std::move(children);
  p.capture_ = std::move(capture);
  return p;
}
Pattern Pattern::Op(LO op, std::vector<Pattern> children, std::string capture,
                    PayloadConstraint payload) {
  Pattern p = Op(op, std::move(children), std::move(capture));
  p.payload_ = payload;
  return p;
}
bool Pattern::Capture(GroupId g, Bindings* b, CaptureLog* ins) const {
  if (capture_.empty()) {
    return true;
  }
  auto [it, added] = b->emplace(capture_, g);
  if (added) {
    ins->push_back(&capture_);
  }
  return it->second == g;
}
bool Pattern::MatchGroup(const Memo& m, GroupId g, Bindings* b,
                         CaptureLog* ins) const {
  DepthGuard guard;
  if (!guard.entered) {
    return false;
  }
  return !operation_ ? Capture(g, b, ins)
                     : rg::any_of(m.Get(g).expressions, [&](const LE& e) {
                         return MatchExpression(m, g, e, b, ins);
                       });
}
bool Pattern::MatchPayload(const Memo& m, const LE& e,
                           [[maybe_unused]] const Bindings& b) const {
  if ((payload_.requires_predicate && !e.predicate) ||
      (payload_.outer_join_type &&
       (e.operation != LO::kOuterJoin ||
        e.join_type != *payload_.outer_join_type))) {
    return false;
  }
  if (!payload_.predicate_within_child) {
    return true;
  }
  const size_t idx = *payload_.predicate_within_child;
  if (!e.predicate || idx >= e.children.size()) {
    return false;
  }
  const auto& rels = m.Get(e.children[idx]).relations;
  return rg::all_of((*e.predicate)->TouchedColumns(), [&](const Col& c) {
    return !c.schema.empty() && Has(rels, c.schema);
  });
}
bool Pattern::Match(const Memo& m, GroupId g,  // NOLINT(misc-no-recursion)
                    const LE& e, Bindings* b) const {
  CaptureLog ins;
  return MatchExpression(m, g, e, b, &ins);
}
bool Pattern::MatchExpression(const Memo& m, GroupId g, const LE& e,
                              Bindings* b, CaptureLog* ins) const {
  if ((operation_ && e.operation != *operation_) ||
      (!children_.empty() && children_.size() != e.children.size())) {
    return false;
  }
  const size_t cp = ins->size();
  if (!Capture(g, b, ins)) {
    return false;
  }
  bool ok = true;
  for (size_t i = 0; ok && i < children_.size(); ++i) {
    ok = children_[i].MatchGroup(m, e.children[i], b, ins);
  }
  if (ok && MatchPayload(m, e, *b)) {
    return true;
  }
  while (ins->size() > cp) {
    b->erase(*ins->back());
    ins->pop_back();
  }
  return false;
}

bool Pattern::HasNestedOp() const {
  return rg::any_of(children_, [](const Pattern& c) {
    return c.operation_.has_value() || c.HasNestedOp();
  });
}

std::vector<Bindings> Pattern::MatchAll(const Memo& m, GroupId g, const LE& e,
                                        size_t max_bindings,
                                        bool* truncated) const {
  std::vector<Bindings> results;
  if (max_bindings == 0) {
    return results;
  }
  std::unordered_set<std::string> seen;
  const auto emit_binding = [&](const Bindings& b) {
    std::vector<std::pair<std::string, GroupId>> pairs(b.begin(), b.end());
    rg::sort(pairs);
    std::string sig;
    for (const auto& [k, gid] : pairs) {
      sig.append(k).push_back('=');
      AppendInteger(sig, gid);
      sig.push_back(';');
    }
    if (seen.contains(sig)) {
      return;
    }
    if (results.size() >= max_bindings) {
      SetFlag(truncated);
      return;
    }
    seen.insert(std::move(sig));
    results.push_back(b);
  };
  const std::function<void(const Pattern&, GroupId, const LE&, Bindings*,
                           CaptureLog*, const std::function<void()>&)>
      match_expr = [&](const Pattern& pat, GroupId grp, const LE& expr,
                       Bindings* b, CaptureLog* ins,
                       const std::function<void()>& cont) {
        if (results.size() >= max_bindings) {
          SetFlag(truncated);
          return;
        }
        if ((pat.operation_ && expr.operation != *pat.operation_) ||
            (!pat.children_.empty() &&
             pat.children_.size() != expr.children.size())) {
          return;
        }
        const size_t cp = ins->size();
        if (!pat.Capture(grp, b, ins)) {
          return;
        }
        const std::function<void(size_t)> match_child = [&](size_t ci) {
          if (results.size() >= max_bindings) {
            SetFlag(truncated);
            return;
          }
          if (ci == pat.children_.size()) {
            if (pat.MatchPayload(m, expr, *b)) {
              cont();
            }
            return;
          }
          const Pattern& cp_pat = pat.children_[ci];
          const GroupId cg = expr.children[ci];
          if (!cp_pat.operation_) {
            const size_t cp2 = ins->size();
            if (cp_pat.Capture(cg, b, ins)) {
              match_child(ci + 1);
            }
            while (ins->size() > cp2) {
              b->erase(*ins->back());
              ins->pop_back();
            }
            return;
          }
          for (const LE& ce : m.Get(cg).expressions) {
            if (results.size() >= max_bindings) {
              SetFlag(truncated);
              break;
            }
            match_expr(cp_pat, cg, ce, b, ins, [&] { match_child(ci + 1); });
          }
        };
        match_child(0);
        while (ins->size() > cp) {
          b->erase(*ins->back());
          ins->pop_back();
        }
      };
  Bindings b;
  CaptureLog ins;
  match_expr(*this, g, e, &b, &ins, [&] { emit_binding(b); });
  return results;
}

bool Rule::Apply(Memo& m, GroupId g, const LE& e) const {
  if (!MayApply(e.operation)) {
    return false;
  }
  const size_t e0 = m.ExpressionCount(g), r0 = m.Revision();
  if (pattern_.HasNestedOp()) {
    bool truncated = false;
    const auto all_bindings = pattern_.MatchAll(m, g, e, 64, &truncated);
    if (truncated) {
      m.MarkPatternMatchTruncated();
    }
    if (all_bindings.empty()) {
      return false;
    }
    // Snapshot e: transform_ may append to g.expressions and reallocate.
    const LE expr_copy = e;
    m.EnsureLogicalProperties(g);
    for (GroupId c : expr_copy.children) {
      m.EnsureLogicalProperties(c);
    }
    for (const Bindings& b : all_bindings) {
      for (const auto& [_, cid] : b) {
        m.EnsureLogicalProperties(cid);
      }
      transform_(b, m, g, expr_copy);
    }
  } else {
    Bindings b;
    if (!pattern_.Match(m, g, e, &b)) {
      return false;
    }
    const LE expr_copy = e;
    m.EnsureLogicalProperties(g);
    for (GroupId c : expr_copy.children) {
      m.EnsureLogicalProperties(c);
    }
    for (const auto& [_, cid] : b) {
      m.EnsureLogicalProperties(cid);
    }
    transform_(b, m, g, expr_copy);
  }
  return m.ExpressionCount(g) != e0 || m.Revision() != r0;
}

RuleSet& RuleSet::Add(Rule r) {
  AddRule(rules_, by_op_, all_indices_, std::move(r));
  return *this;
}
bool RuleSet::Remove(std::string_view name) {
  return RemoveRule(rules_, by_op_, all_indices_, name);
}
void RuleSet::RebuildIndex() { RebuildIdx(rules_, by_op_, all_indices_); }
bool RuleSet::Contains(std::string_view name) const {
  return rg::any_of(rules_, [&](const Rule& r) { return r.Name() == name; });
}
StrVec RuleSet::Names() const {
  StrVec out;
  out.reserve(rules_.size());
  for (const Rule& r : rules_) {
    out.push_back(r.Name());
  }
  return out;
}

std::string PhysicalProperties::Key() const {
  std::string k = require_row_position ? "rowpos:1" : "rowpos:0";
  k.reserve(64 + (ordering.size() * 32) + collation.size());
  const auto esc = [&](std::string_view s) {
    for (char c : s) {
      if (OneOf(c, '\\', '|', ':', ',', '.')) {
        k.push_back('\\');
      }
      k.push_back(c);
    }
  };
  const auto canon_coll = [](std::string_view s) -> std::string_view {
    if (s.empty()) {
      return {};
    }
    if (const auto parsed = CollationOfSpec(s)) {
      return *parsed == Collation::kBinary ? std::string_view{}
                                           : CollationName(*parsed);
    }
    // Preserve unknown/locale strings (e.g. "en_US") verbatim.
    return s;
  };
  k += wait_for_write_intent ? "|wait:1" : "|wait:0";
  const std::string_view fallback_coll = canon_coll(collation);
  std::string_view summary_coll =
      ordering.empty() ? fallback_coll : std::string_view{};
  for (size_t i = 0; i < ordering.size(); ++i) {
    // Prefix ordering entries with "|o:" so a column named "col" (or any other
    // tag name) can never collide with "|col:<collation>" etc.
    k += "|o:";
    if (!ordering[i].schema.empty()) {
      esc(ordering[i].schema);
      k += '.';
    }
    esc(ordering[i].name);
    const bool asc = i >= sort_ascending.size() || sort_ascending[i];
    // Canonicalize missing / nullopt / explicit SQL-default NULLS placement
    // (ASC -> NULLS FIRST, DESC -> NULLS LAST) to one memo key.
    const bool nf =
        (i < sort_nulls_first.size() && sort_nulls_first[i].has_value())
            ? *sort_nulls_first[i]
            : asc;
    k += ':';
    k += asc ? 'a' : 'd';
    k += ':';
    k += nf ? 'f' : 'l';
    // Match SatisfiesOrderingCollation: an explicit sort_collations[i] (even
    // "") overrides `collation`; only missing entries fall back to `collation`.
    const std::string_view kc = i < sort_collations.size()
                                    ? canon_coll(sort_collations[i])
                                    : fallback_coll;
    if (!kc.empty()) {
      k += ':';
      esc(kc);
      if (summary_coll.empty()) {
        summary_coll = kc;
      }
    }
  }
  for (size_t i = ordering.size(); i < sort_collations.size(); ++i) {
    if (const std::string_view kc = canon_coll(sort_collations[i]);
        !kc.empty()) {
      k += "|sc:";
      AppendInteger(k, i);
      k += ':';
      esc(kc);
    }
  }
  if (!summary_coll.empty()) {
    k += "|col:";
    esc(summary_coll);
  }
  if (ordering_required) {
    k += "|ordreq:1";
  }
  k += "|lim:";
  AppendInteger(k, limit_hint);
  k += "|am:";
  AppendInteger(k, static_cast<int>(access_method));
  if (bag != BagForm::kRows) {
    k += "|bag:";
    AppendInteger(k, static_cast<int>(bag));
  }
  if (transfer != TransferMode::kOff) {
    k += "|transfer:";
    AppendInteger(k, static_cast<int>(transfer));
  }
  if (distribution != Distribution::kAny) {
    k += "|distribution:";
    AppendInteger(k, static_cast<int>(distribution));
    k += "/";
    AppendInteger(k, distribution_key);
  }
  if (!forced_inline_ctes.empty()) {
    k += "|fic:";
    for (size_t i = 0; i < forced_inline_ctes.size(); ++i) {
      if (i > 0) {
        k += ',';
      }
      AppendInteger(k, forced_inline_ctes[i]);
    }
  }
  return k;
}

double EstimateEquijoinSelectivity(
    const std::vector<double>& key_selectivities) {
  if (key_selectivities.empty()) {
    return 1.0;
  }
  std::vector<double> ord;
  ord.reserve(key_selectivities.size());
  for (double s : key_selectivities) {
    // Sanitize NaN/Inf before sorting to preserve strict weak ordering.
    ord.push_back(std::isnan(s) ? 1.0 : std::clamp(s, 0.0, 1.0));
  }
  rg::sort(ord);
  double sel = 1.0, w = 1.0;
  for (double s : ord) {
    sel *= std::pow(s, w);
    w *= 0.5;
  }
  return std::clamp(sel, 0.0, 1.0);
}

double EstimateMemorySpillCost(OperatorCostKind kind, double rows,
                               const MemoryBudget& b) {
  constexpr double kPen = 1e18;
  if (!std::isfinite(rows)) {
    return kPen;
  }
  if (rows <= 0.0) {
    return 0.0;
  }
  if (!std::isfinite(b.row_size_bytes) ||
      !std::isfinite(b.io_spill_cost_multiplier)) {
    return kPen;
  }
  if (b.row_size_bytes <= 0.0 || b.io_spill_cost_multiplier <= 0.0) {
    return 0.0;
  }
  if (!std::isfinite(b.max_memory_bytes)) {
    return b.max_memory_bytes > 0.0 ? 0.0 : kPen;
  }
  if (b.max_memory_bytes <= 0.0) {
    return kPen;
  }
  const double bytes = rows * b.row_size_bytes;
  if (!std::isfinite(bytes)) {
    return kPen;
  }
  if (bytes <= b.max_memory_bytes) {
    return 0.0;
  }
  const double fan = std::clamp(b.max_memory_bytes / 65536.0, 2.0, 32.0);
  const double spilled_bytes = std::max(0.0, bytes - b.max_memory_bytes);
  const double passes = std::log(bytes / b.max_memory_bytes) / std::log(fan);
  const double mult = cost_model::kDefaultWeights.spill_byte_factor *
                      (b.io_spill_cost_multiplier / 3.5) *
                      (kind == OperatorCostKind::kHashJoin ? 2.0 : 1.0);
  const double cost = spilled_bytes * (1.0 + passes) * mult;
  return std::isfinite(cost) ? cost : kPen;
}

namespace {

double ScoreForLimitProps(double total_cost, double startup_cost,
                          double est_rows, const PP& props) noexcept {
  if (props.limit_hint == kMaxSize || props.limit_hint == 0 ||
      !std::isfinite(est_rows) || est_rows <= 0.0) {
    return total_cost;
  }
  const double lim = static_cast<double>(props.limit_hint);
  if (lim >= est_rows) {
    return total_cost;
  }
  return cost_model::PlanCost{.startup = startup_cost, .total = total_cost}
      .ScoreForLimit(lim / est_rows);
}

double ComputeCombinedStartup(const LE& e, const PlanAlternative& alt,
                              const std::vector<BestPlan>& kids,
                              double total_cost) {
  if (total_cost <= 0.0) {
    return 0.0;
  }
  if (alt.has_startup_cost && std::isfinite(alt.startup_cost)) {
    return std::clamp(alt.startup_cost, 0.0, total_cost);
  }
  if (kids.empty()) {
    const PlanKind pk = alt.plan ? alt.plan->NodeKind() : PlanKind::kOther;
    if (pk == PlanKind::kEmpty || pk == PlanKind::kDummyScan) {
      return 0.0;
    }
    return std::min(total_cost, 16.0);
  }
  const PlanBase* unwrapped = alt.plan.get();
  while (unwrapped != nullptr &&
         (unwrapped->NodeKind() == PlanKind::kSelection ||
          unwrapped->NodeKind() == PlanKind::kRelationRename)) {
    unwrapped = unwrapped->NodeKind() == PlanKind::kSelection
                    ? static_cast<const SelectionPlan*>(unwrapped)->Src().get()
                    : static_cast<const RelationRenamePlan*>(unwrapped)
                          ->GetSource()
                          .get();
  }
  const PlanKind pk =
      unwrapped != nullptr ? unwrapped->NodeKind() : PlanKind::kOther;
  if (pk == PlanKind::kEmpty) {
    return 0.0;
  }
  if (kids.size() == 1) {
    const double child_total = alt.child_cost_override.value_or(kids[0].cost);
    const double child_startup = std::min(kids[0].startup_cost, child_total);
    const bool is_blocking_agg =
        pk == PlanKind::kAggregation &&
        (static_cast<const AggregationPlan*>(unwrapped)->Strategy() !=
             AggregationStrategy::kStream ||
         static_cast<const AggregationPlan*>(unwrapped)->GroupKeys().empty());
    const bool is_blocking_sample =
        pk == PlanKind::kSample &&
        static_cast<const SamplePlan*>(unwrapped)->Spec().method ==
            TableSampleMethod::kReservoir;
    const bool is_blocking_sort_distinct =
        pk == PlanKind::kSortDistinct &&
        static_cast<const SortDistinctPlan*>(unwrapped)->Child() != nullptr &&
        static_cast<const SortDistinctPlan*>(unwrapped)->Child()->NodeKind() ==
            PlanKind::kSort;
    if (OneOf(pk, PlanKind::kSort, PlanKind::kTopN, PlanKind::kWindow,
              PlanKind::kDistinct, PlanKind::kRecursiveCte) ||
        is_blocking_agg || is_blocking_sample || is_blocking_sort_distinct) {
      return std::min(total_cost,
                      cost_model::CombineBlocking(
                          {.startup = child_startup, .total = child_total},
                          {.startup = alt.local_cost, .total = alt.local_cost})
                          .startup);
    }
    return std::min(total_cost,
                    cost_model::CombinePipelined(
                        {.startup = child_startup, .total = child_total},
                        {.startup = 0.0, .total = alt.local_cost})
                        .startup);
  }
  if (kids.size() == 2 && pk == PlanKind::kProduct &&
      !alt.child_cost_override.has_value()) {
    const auto* prod = static_cast<const ProductPlan*>(unwrapped);
    if (!prod->PrefersBatchNestedLoop()) {
      const bool bl = prod->BuildLeft();
      const BestPlan& build_bp = bl ? kids[0] : kids[1];
      const BestPlan& probe_bp = bl ? kids[1] : kids[0];
      return std::min(
          total_cost,
          cost_model::CombineBlocking(
              {.startup = build_bp.startup_cost, .total = build_bp.cost},
              {.startup = alt.local_cost, .total = alt.local_cost},
              {.startup = probe_bp.startup_cost, .total = probe_bp.cost})
              .startup);
    }
  }
  if (pk == PlanKind::kFreeJoin) {
    return total_cost;
  }
  if (alt.child_cost_override.has_value()) {
    return std::min(total_cost, kids[0].startup_cost);
  }
  double sum_startup = 0.0;
  for (const BestPlan& kp : kids) {
    sum_startup += kp.startup_cost;
  }
  (void)e;
  return std::min(total_cost, sum_startup);
}

std::pair<const TableStatistics*, const Table*> ResolveStatsAndTable(
    const RuleContext& context, const std::string& rel) {
  if (rel.empty()) {
    return {nullptr, nullptr};
  }
  const auto lookup_pair = [&](const std::string& key)
      -> std::pair<const TableStatistics*, const Table*> {
    const TableStatistics* st = nullptr;
    const Table* tbl = nullptr;
    if (const auto sit = context.statistics.find(key);
        sit != context.statistics.end() && sit->second != nullptr) {
      st = sit->second.get();
    }
    if (const auto tit = context.tables.find(key);
        tit != context.tables.end() && tit->second != nullptr) {
      tbl = tit->second.get();
    }
    return {st, tbl};
  };
  auto [st, tbl] = lookup_pair(rel);
  if (st != nullptr && tbl != nullptr) {
    return {st, tbl};
  }
  // Forward alias lookup: schema carries query alias (e.g. "a"), while
  // statistics/tables may be keyed by physical table name (e.g. "fact").
  if (context.query != nullptr) {
    if (const auto ait = context.query->aliases_.find(rel);
        ait != context.query->aliases_.end() && ait->second != rel) {
      const auto [ast, atbl] = lookup_pair(ait->second);
      if (st == nullptr) {
        st = ast;
      }
      if (tbl == nullptr) {
        tbl = atbl;
      }
      if (st != nullptr && tbl != nullptr) {
        return {st, tbl};
      }
    }
    // Reverse alias lookup: schema carries physical table name (e.g. from
    // FullScanPlan), while statistics/tables are keyed by query alias.
    // Pick the lexicographically smallest matching alias for determinism.
    std::string best_key;
    for (const auto& [alias, phys] : context.query->aliases_) {
      if (!IdentifierEquals(phys, rel) ||
          (!best_key.empty() && alias >= best_key)) {
        continue;
      }
      const auto [ast, atbl] = lookup_pair(alias);
      if (ast != nullptr && atbl != nullptr) {
        best_key = alias;
        st = ast;
        tbl = atbl;
      }
    }
    if (!best_key.empty()) {
      return {st, tbl};
    }
  }
  // Fallback when query context is absent (e.g. direct unit-test RuleContext):
  // match an aliased entry in context.tables by physical table schema name.
  std::string best_key;
  for (const auto& [key, tptr] : context.tables) {
    if (tptr == nullptr || !IdentifierEquals(tptr->GetSchema().Name(), rel) ||
        (!best_key.empty() && key >= best_key)) {
      continue;
    }
    const auto sit = context.statistics.find(key);
    if (sit != context.statistics.end() && sit->second != nullptr) {
      best_key = key;
      st = sit->second.get();
      tbl = tptr.get();
    }
  }
  return {st, tbl};
}

size_t EstimateRowBytesForSchema(const RuleContext& context,
                                 const Schema& schema,
                                 std::string_view default_rel,
                                 size_t floor_bytes, bool* any_measured) {
  if (any_measured != nullptr) {
    *any_measured = false;
  }
  if (schema.ColumnCount() == 0) {
    return floor_bytes;
  }
  if (context.statistics.empty()) {
    return plan_detail::EstimatePlanRowBytes(schema, nullptr, floor_bytes);
  }
  std::string cached_rel;
  const TableStatistics* cached_st = nullptr;
  const Table* cached_tbl = nullptr;
  return plan_detail::EstimatePlanRowBytesWith(
      schema,
      [&](size_t i) -> const ColumnStats* {
        const Column& c = schema.GetColumn(i);
        const std::string_view rel(!c.Name().schema.empty()
                                       ? std::string_view(c.Name().schema)
                                       : default_rel);
        if (rel != cached_rel) {
          cached_rel.assign(rel);
          std::tie(cached_st, cached_tbl) =
              ResolveStatsAndTable(context, cached_rel);
        }
        if (cached_st != nullptr && cached_tbl != nullptr) {
          const int off =
              cached_tbl->GetSchema().Offset(ColumnName(c.Name().name));
          if (off >= 0 && static_cast<size_t>(off) < cached_st->Columns()) {
            return &cached_st->Column(static_cast<size_t>(off));
          }
        }
        return nullptr;
      },
      floor_bytes, any_measured);
}

bool SearchCanceledOrExpired(int64_t deadline_ns,
                             const TransactionContext* tx) noexcept {
  if (const std::atomic<bool>* cancel = ThreadStatementCancelFlag();
      cancel != nullptr && cancel->load(std::memory_order_relaxed)) {
    return true;
  }
  int64_t eff_dl = deadline_ns;
  if (tx != nullptr) {
    if (tx->txn_.IsCanceled()) {
      return true;
    }
    const int64_t tx_dl = tx->txn_.StatementDeadlineNs();
    if (tx_dl > 0 && (eff_dl <= 0 || tx_dl < eff_dl)) {
      eff_dl = tx_dl;
    }
  }
  if (eff_dl <= 0) {
    return false;
  }
  const int64_t now_ns =
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now().time_since_epoch())
          .count();
  return now_ns >= eff_dl;
}

}  // namespace

size_t EstimateSchemaRowBytes(const Schema& schema, size_t floor_bytes) {
  return plan_detail::EstimatePlanRowBytes(schema, nullptr, floor_bytes);
}

size_t EffectiveEstimatedRowBytes(const RuleContext& context,
                                  const Schema& schema,
                                  size_t default_row_bytes) {
  if (schema.ColumnCount() == 0 ||
      (context.statistics.empty() &&
       context.operator_memory_budget_bytes == 0)) {
    return default_row_bytes;
  }
  bool any_measured = false;
  const size_t est = EstimateRowBytesForSchema(
      context, schema, schema.Name(), default_row_bytes, &any_measured);
  if (any_measured || context.operator_memory_budget_bytes > 0) {
    return est;
  }
  return default_row_bytes;
}

size_t EffectivePlannerDop(const RuleContext& context, double rows,
                           bool allow_parallel) {
  if (!allow_parallel) {
    return 1;
  }
  if (context.effective_dop > 0) {
    return context.effective_dop;
  }
  const size_t work =
      std::isfinite(rows) && rows > 0.0
          ? (rows >= 1e15
                 ? std::numeric_limits<size_t>::max()
                 : std::max<size_t>(
                       1, static_cast<size_t>((rows + 16383.0) / 16384.0)))
          : size_t{1};
  return ParallelWorkerCount(work);
}

cost_model::PlanCost EstimateSortPlanCost(double rows, const Schema& schema,
                                          const RuleContext& context,
                                          const MemoryBudget& budget) {
  if (!std::isfinite(rows)) {
    constexpr double kPen = 1e18;
    return {.startup = kPen, .total = kPen, .spill_io = kPen};
  }
  if (rows <= 0.0) {
    return {};
  }
  const double rb =
      static_cast<double>(EffectiveEstimatedRowBytes(context, schema, 64));
  const double wscale = std::sqrt(std::max(1.0, rb / 128.0));
  const size_t dop = EffectivePlannerDop(context, rows, rows >= 1024.0);
  const double dfac =
      dop <= 1 ? 1.0 : (1.0 / cost_model::ParallelSpeedup(dop, 0.75));
  const double cpu = rows * std::log2(std::max(2.0, rows)) *
                     cost_model::kDefaultWeights.sort_compare * wscale * dfac;
  const double mem_bw =
      rows * cost_model::kDefaultWeights.seq_row_scan * wscale * dfac;
  // External spill I/O is disk-bound and intentionally NOT scaled by DOP.
  const double spill_io =
      EstimateMemorySpillCost(OperatorCostKind::kSort, rows, budget);
  const double total = cpu + mem_bw + spill_io;
  return cost_model::PlanCost{.startup = total,
                              .total = total,
                              .cpu = cpu,
                              .mem_bw = mem_bw,
                              .spill_io = spill_io};
}

}  // namespace tinylamb::cascades

namespace tinylamb {

cost_model::PlanCost EstimateIncrementalSortPlanCost(
    double rows, double groups, const Schema& schema,
    const cascades::RuleContext& context,
    const cascades::MemoryBudget& budget) {
  if (!std::isfinite(rows)) {
    constexpr double kPen = 1e18;
    return {.startup = kPen, .total = kPen, .spill_io = kPen};
  }
  if (rows <= 0.0) {
    return {};
  }
  const double g = (std::isfinite(groups) && groups > 1.0)
                       ? std::min(groups, std::max(1.0, rows))
                       : 1.0;
  const double gr = std::max(1.0, rows / g);
  const double rb = static_cast<double>(
      cascades::EffectiveEstimatedRowBytes(context, schema, 64));
  const double wscale = std::sqrt(std::max(1.0, rb / 128.0));
  const double inc_cpu = rows * std::log2(std::max(2.0, gr)) *
                         cost_model::kDefaultWeights.sort_compare * wscale;
  const double inc_mem = rows * cost_model::kDefaultWeights.seq_row_scan *
                         wscale * (0.5 + (0.5 / g));
  const double inc_spill =
      g * cascades::EstimateMemorySpillCost(cascades::OperatorCostKind::kSort,
                                            gr, budget);
  const double total = inc_cpu + inc_mem + inc_spill;
  return cost_model::PlanCost{.startup = total / g,
                              .total = total,
                              .cpu = inc_cpu,
                              .mem_bw = inc_mem,
                              .spill_io = inc_spill};
}

}  // namespace tinylamb

namespace tinylamb::cascades {

size_t DefaultPlannerOperatorMemoryBudgetBytes(
    size_t concurrent_blocking_ops) noexcept {
  const size_t ops = std::max<size_t>(1, concurrent_blocking_ops);
  const auto& pb = ProcessMemoryBudget::Global();
  const size_t ov = pb.OpMemoryOverrideBytes();
  if (pb.AlwaysSpillEnabled()) {
    constexpr size_t kSpill = size_t{256} << 10;
    return ov > 0 ? std::min(ov, kSpill) : kSpill;
  }
  if (ov > 0) {
    return ov;
  }
  const size_t qlim = QueryMemoryBudget::Global().Limit();
  if (qlim > 0) {
    return std::max<size_t>(size_t{256} << 10, qlim / ops);
  }
  const size_t coord_lim = QueryMemoryCoordinator::Global().MaxGrantFromEnv();
  const size_t pool_lim =
      coord_lim > 0 ? coord_lim
                    : pb.EffectivePoolMaxBytes(MemoryPoolKind::kQuery);
  const size_t base_lim = pool_lim > 0 ? pool_lim : (size_t{64} << 20);
  return std::max<size_t>(size_t{256} << 10, base_lim / ops);
}

const RuleContext& RuleContext::Empty() {
  static const RuleContext empty;
  return empty;
}

std::vector<PlanAlternative> ImplementationRule::Apply(
    const Memo& m, GroupId g, const LE& e,
    const std::vector<BestPlan>& children, const PP& properties,
    const RuleContext& context) const {
  Bindings b;
  return MayApply(e.operation) && pattern_.Match(m, g, e, &b)
             ? implement_(g, m, b, e, children, properties, context)
             : std::vector<PlanAlternative>{};
}
ImplementationRuleSet& ImplementationRuleSet::Add(ImplementationRule r) {
  AddRule(rules_, by_op_, all_indices_, std::move(r));
  return *this;
}
bool ImplementationRuleSet::Remove(std::string_view name) {
  return RemoveRule(rules_, by_op_, all_indices_, name);
}
void ImplementationRuleSet::RebuildIndex() {
  RebuildIdx(rules_, by_op_, all_indices_);
}
bool ImplementationRuleSet::Contains(std::string_view name) const {
  return rg::any_of(rules_, [&](const auto& r) { return r.Name() == name; });
}

bool SatisfiesOrderingCollation(const Plan& plan, const PP& req) {
  if (plan == nullptr) {
    return false;
  }
  const bool fallback_ci =
      CollationFromName(req.collation) == Collation::kCaseInsensitive;
  const size_t skip =
      req.ordering.empty()
          ? 0
          : std::min(req.ordering.size(),
                     plan->PinnedOrderSkip(OrderingExprs(req.ordering)));
  if (!req.sort_collations.empty()) {
    const size_t n = std::max(req.ordering.size(), req.sort_collations.size());
    for (size_t i = skip; i < n; ++i) {
      const bool want_ci = i < req.sort_collations.size()
                               ? (CollationFromName(req.sort_collations[i]) ==
                                  Collation::kCaseInsensitive)
                               : fallback_ci;
      if ((plan->OrderCollationAt(i - skip) == Collation::kCaseInsensitive) !=
          want_ci) {
        return false;
      }
    }
    return true;
  }
  if (!req.ordering.empty()) {
    for (size_t i = skip; i < req.ordering.size(); ++i) {
      if ((plan->OrderCollationAt(i - skip) == Collation::kCaseInsensitive) !=
          fallback_ci) {
        return false;
      }
    }
    return true;
  }
  return (plan->OrderCollation() == Collation::kCaseInsensitive) == fallback_ci;
}

void AttachPlanExplainInfo(PlanAlternative& alt, const PP& req,
                           [[maybe_unused]] const RuleContext& context) {
  PlanBase* const plan = alt.plan.get();
  if (plan == nullptr) {
    return;
  }
  alt.required_properties = req;
  PP prov = req;
  const auto req_e = OrderingExprs(req.ordering);
  const std::vector<bool> asc = req.sort_ascending.empty()
                                    ? std::vector<bool>(req_e.size(), true)
                                    : req.sort_ascending;
  if (prov.ordering.empty() ||
      !plan->IsOrderedBy(req_e, asc, req.sort_nulls_first) ||
      !SatisfiesOrderingCollation(alt.plan, req)) {
    ClearOrdering(prov);
  }
  alt.provided_properties = std::move(prov);
  plan->SetExplainInfo(PlanExplainInfo{
      .rule_name = alt.rule_name.empty() ? "implementation" : alt.rule_name,
      .physical_operator = PhysOpName(alt.plan),
      .required_properties = FormatProps(alt.required_properties),
      .provided_properties = FormatProps(alt.provided_properties)});
}

void SearchEngine::ResetSearchState() {
  best_.clear();
  group_best_keys_.clear();
  group_min_lb_.clear();
  group_min_startup_lb_.clear();
  group_explored_.clear();
  group_card_.clear();
  group_card_revision_ = memo_.Revision();
  order_dfsa_.Clear();
  group_order_ctx_.clear();
  extra_prop_keys_.clear();
  cte_prop_keys_.clear();
  optimizing_.clear();
  next_expression_.clear();
  dirty_children_.clear();
  applied_rules_.clear();
  steps_ = 0;
  optimize_steps_ = 0;
  pruned_branches_ = 0;
  budget_exhausted_ = false;
  explore_limit_reached_ = false;
  optimize_limit_reached_ = false;
  rule_failure_count_ = 0;
  (void)memo_.DrainTouchedGroups();
  (void)memo_.DrainInvalidatedGroups();
  rule_stats_ = ::tinylamb::platform::GetEnv("TINYLAMB_RULE_STATS") != nullptr;
  rule_attempt_counts_.clear();
  rule_attempt_nanos_.clear();
}

void SearchEngine::ExploreForTest(GroupId root) {
  ResetSearchState();
  (void)RunColumbiaEngine(root, nullptr, nullptr, nullptr);
  if (::tinylamb::platform::GetEnv("TINYLAMB_DEBUG_DUMP_MEMO") != nullptr) {
    memo_.Dump(std::cerr);
  }
}

std::string SearchEngine::TruncationReason() const {
  std::string out;
  auto add = [&](std::string_view tag) {
    if (!out.empty()) {
      out.push_back(',');
    }
    out.append(tag);
  };
  if (budget_exhausted_) {
    add("step_budget_exhausted");
  }
  if (explore_limit_reached_) {
    add("explore_limit_reached");
  }
  if (optimize_limit_reached_) {
    add("optimize_limit_reached");
  }
  if (memo_.Degraded()) {
    add("memo_degraded");
  }
  if (memo_.LimitReached()) {
    add("memo_limit_reached");
  }
  if (memo_.JoinEnumerationDegraded()) {
    add("join_enum_degraded");
  }
  if (memo_.PatternMatchTruncations() > 0) {
    add("pattern_match_truncated");
  }
  return out;
}

std::optional<BestPlan> SearchEngine::Optimize(GroupId root,
                                               const PP& properties,
                                               const Implement& impl,
                                               const RuleContext& context) {
  if (context.transaction != nullptr &&
      context.transaction->txn_.IsCanceled()) {
    explore_limit_reached_ = true;
    optimize_limit_reached_ = true;
    return std::nullopt;
  }
  const ScopedStatementDeadline tx_deadline_guard(
      context.transaction != nullptr
          ? context.transaction->txn_.StatementDeadlineNs()
          : 0);
  branch_and_bound_active_ = branch_and_bound_override_.value_or(false);
  const size_t rels = memo_.RelationCount();
  size_t join_ops = 0;
  size_t complex_ops = 0;
  size_t apply_ops = 0;
  size_t max_apply_depth = 0;
  // Iterative post-order DFS for apply_depth (safe for N = 100+ deep trees).
  std::vector<int> depth_memo(memo_.GroupCount(), -1);
  std::vector<uint8_t> state(memo_.GroupCount(), 0);
  if (root < memo_.GroupCount()) {
    std::vector<std::pair<GroupId, bool>> dfs{{root, false}};
    while (!dfs.empty()) {
      const auto [gid, expanded] = dfs.back();
      if (expanded) {
        dfs.pop_back();
        size_t best_d = 0;
        for (const LE& expr : memo_.Get(gid).expressions) {
          size_t sub = 0;
          for (GroupId ch : expr.children) {
            if (ch < depth_memo.size() && depth_memo[ch] >= 0) {
              sub = std::max(sub, static_cast<size_t>(depth_memo[ch]));
            }
          }
          best_d =
              std::max(best_d, sub + (expr.operation == LO::kApply ? 1U : 0U));
        }
        depth_memo[gid] = static_cast<int>(best_d);
        state[gid] = 2;
        continue;
      }
      if (gid >= memo_.GroupCount() || state[gid] != 0) {
        dfs.pop_back();
        continue;
      }
      state[gid] = 1;
      dfs.back().second = true;
      for (const LE& expr : memo_.Get(gid).expressions) {
        for (GroupId ch : expr.children) {
          if (ch < memo_.GroupCount() && state[ch] == 0) {
            dfs.emplace_back(ch, false);
          }
        }
      }
    }
    if (depth_memo[root] >= 0) {
      max_apply_depth = static_cast<size_t>(depth_memo[root]);
    }
  }
  for (GroupId gid = 0; gid < memo_.GroupCount(); ++gid) {
    if (memo_.IsMergedAway(gid)) {
      continue;
    }
    for (const LE& expr : memo_.Get(gid).expressions) {
      if (expr.operation == LO::kJoin || expr.operation == LO::kCrossJoin) {
        ++join_ops;
      }
      if (expr.operation == LO::kApply) {
        ++apply_ops;
      }
      if (OneOf(expr.operation, LO::kAggregation, LO::kWindow, LO::kSort,
                LO::kTopN, LO::kOuterJoin, LO::kSemiJoin, LO::kAntiJoin,
                LO::kUnion, LO::kUnionAll, LO::kIntersect, LO::kIntersectAll,
                LO::kExcept, LO::kExceptAll, LO::kApply)) {
        ++complex_ops;
      }
    }
  }
  const size_t ordering_keys = properties.ordering.size();
  query_complexity_score_ = rels + join_ops + (complex_ops * 2) +
                            (apply_ops * 3) + (max_apply_depth * 4) +
                            ordering_keys;
  if (step_budget_ != 0) {
    effective_step_budget_ = step_budget_;
  } else {
    // 2C complexity-proportional search budget: small queries get a compact
    // budget; multi-join/agg/window/correlated queries scale monotonically up
    // to kMaxExploreRuleSteps, and physical evaluation scales under the same
    // policy while preserving headroom.
    constexpr size_t kMediumExploreRuleSteps = 32768;
    static_assert(kMediumExploreRuleSteps < kMaxExploreRuleSteps);
    size_t dyn = 4096;
    if (rels >= 5 || query_complexity_score_ >= 12) {
      dyn = kMaxExploreRuleSteps;
    } else if (rels >= 3 || query_complexity_score_ >= 6) {
      dyn = kMediumExploreRuleSteps;
    } else if (rels == 2 || query_complexity_score_ >= 3) {
      dyn = 16384;
    }
    effective_step_budget_ = std::min(dyn, kMaxExploreRuleSteps);
  }
  if (!explicit_optimize_limit_) {
    // Unify physical optimization budget with the complexity-derived explore
    // budget, reserving headroom for physical candidate evaluation.
    const size_t phys_floor = 4096;
    const size_t scaled = effective_step_budget_ <= kMaxSize / 2
                              ? effective_step_budget_ * 2
                              : kDefaultMaxOptSteps;
    optimize_step_limit_ = std::clamp(scaled, phys_floor, kDefaultMaxOptSteps);
  }
  const bool prof =
      ::tinylamb::platform::GetEnv("TINYLAMB_PLAN_PROFILE") != nullptr;
  const auto t0 = std::chrono::steady_clock::now();
  ResetSearchState();
  std::optional<BestPlan> res;
  {
    struct ActiveTxnGuard {
      TransactionContext*& slot;
      TransactionContext* prev;
      ~ActiveTxnGuard() { slot = prev; }
    } txn_guard{active_txn_, active_txn_};
    active_txn_ = context.transaction;
    res =
        RunColumbiaEngine(memo_.FindGroup(root), &properties, &impl, &context);
  }
  if (::tinylamb::platform::GetEnv("TINYLAMB_DEBUG_DUMP_MEMO") != nullptr) {
    memo_.Dump(std::cerr);
  }
  if (BudgetExhausted()) {
    LOG(WARN) << "Cascades search step budget exhausted ("
              << EffectiveStepBudget()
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
  if (OptimizeLimitReached()) {
    LOG(WARN) << "Cascades optimization step limit reached; returning best "
                 "plan from the explored subset";
  }
  if (prof) {
    const cost_model::PlanCost bd =
        res ? res->cost_breakdown : cost_model::PlanCost{};
    LOG(INFO) << "plan-profile: total=" << MsSince(t0)
              << "ms groups=" << memo_.GroupCount()
              << " pruned=" << pruned_branches_ << " cpu=" << bd.cpu
              << " seq_io=" << bd.seq_io << " rand_io=" << bd.rand_io
              << " mem_bw=" << bd.mem_bw << " spill_io=" << bd.spill_io;
  }
  return res;
}

std::optional<BestPlan> SearchEngine::Optimize(
    GroupId root, const PP& properties,
    const ImplementationRuleSet& implementation_rules,
    const RuleContext& context) {
  std::optional<RuleContext> bound;
  if (context.implementation_rules != &implementation_rules) {
    bound = context;
    bound->implementation_rules = &implementation_rules;
  }
  struct Restore {  // NOLINT(cppcoreguidelines-special-member-functions)
    std::optional<bool>* slot{nullptr};
    std::optional<bool> prev;
    ~Restore() { *slot = prev; }
  } restore{.slot = &branch_and_bound_override_,
            .prev = branch_and_bound_override_};
  if (!branch_and_bound_override_) {
    branch_and_bound_override_ = true;
  }
  const auto& rules = implementation_rules.Rules();
  return Optimize(
      root, properties,
      [&](GroupId g, const Memo&, const LE& e,
          const std::vector<BestPlan>& kids, const PP& req,
          const RuleContext& rctx) {
        std::vector<PlanAlternative> alts;
        alts.reserve(4);
        for (size_t idx : implementation_rules.IndicesFor(e.operation)) {
          auto gen = rules[idx].Apply(memo_, g, e, kids, req, rctx);
          for (auto& a : gen) {
            a.rule_name = rules[idx].Name();
          }
          alts.insert(alts.end(), std::make_move_iterator(gen.begin()),
                      std::make_move_iterator(gen.end()));
        }
        return alts;
      },
      bound ? *bound : context);
}

std::optional<BestPlan> SearchEngine::Optimize(
    GroupId root, const PP& properties,
    const ImplementationRuleSet& implementation_rules) {
  return Optimize(root, properties, implementation_rules, RuleContext::Empty());
}

std::vector<PP> SearchEngine::RequiredChildProperties(const LE& e,
                                                      const PP& req) {
  const LO op = e.operation;
  const auto unbounded = [&] {
    PP c = req;
    c.limit_hint = kMaxSize;
    return std::vector<PP>{std::move(c)};
  };
  const auto base_child = [&] {
    PP c;
    c.wait_for_write_intent = req.wait_for_write_intent;
    c.access_method = req.access_method;
    c.forced_inline_ctes = req.forced_inline_ctes;
    return c;
  };
  if (OneOf(op, LO::kScan, LO::kValues, LO::kDummyScan, LO::kDerivedPlan,
            LO::kVectorSearch) ||
      (op == LO::kRecursiveCte && e.children.empty()) ||
      (op == LO::kCteConsumer && e.children.empty())) {
    return {};
  }
  if (op == LO::kCteAnchor) {
    return e.children.size() == 2 ? std::vector<PP>{base_child(), req}
                                  : std::vector<PP>{};
  }
  if (op == LO::kCteProducer) {
    return e.children.size() == 1 ? std::vector<PP>{base_child()}
                                  : std::vector<PP>{};
  }
  if (op == LO::kCteConsumer && e.children.size() == 1) {
    PP c = req;
    const std::string& alias = e.table;
    if (!alias.empty()) {
      for (Col& col : c.ordering) {
        if (IdentifierEquals(col.schema, alias)) {
          col.schema.clear();
        }
      }
    }
    return {std::move(c)};
  }
  if (OneOf(op, LO::kSemiJoin, LO::kAntiJoin, LO::kApply)) {
    if (e.children.size() == 1) {
      return unbounded();
    }
    PP left_req = base_child();
    left_req.require_row_position = req.require_row_position;
    const auto ak = static_cast<JoinKind>(e.join_type);
    const bool left_preserving_apply =
        op == LO::kApply && (ak == JoinKind::kLeftOuter ||
                             ak == JoinKind::kSingle || ak == JoinKind::kMark);
    left_req.limit_hint =
        left_preserving_apply
            ? req.limit_hint
            : AttenuateLimitHint(req.limit_hint, kDefaultJoinLimitSelectivity,
                                 kDefaultJoinLimitSelectivity);
    return {std::move(left_req), base_child()};
  }
  if (op == LO::kRecursiveCte) {
    return e.children.size() == 1 ? unbounded()
                                  : std::vector<PP>(2, base_child());
  }
  if (OneOf(op, LO::kJoin, LO::kOuterJoin, LO::kCrossJoin)) {
    if (e.children.size() == 1) {
      return unbounded();
    }
    PP left_req = base_child();
    PP right_req = base_child();
    if (op == LO::kCrossJoin || (op == LO::kOuterJoin && e.join_type == 0)) {
      left_req.limit_hint = req.limit_hint;
    } else if (op == LO::kOuterJoin && e.join_type == 1) {
      right_req.limit_hint = req.limit_hint;
    } else if (op == LO::kOuterJoin && e.join_type == 2) {
      // FULL OUTER JOIN must fully materialize its build side and drain
      // unmatched rows, so never propagate a non-zero finite limit_hint.
      if (req.limit_hint == 0) {
        left_req.limit_hint = 0;
        right_req.limit_hint = 0;
      }
    } else if (op == LO::kJoin) {
      const auto jk = static_cast<JoinKind>(e.join_type);
      left_req.limit_hint =
          (jk == JoinKind::kMark || jk == JoinKind::kSingle)
              ? req.limit_hint
              : AttenuateLimitHint(req.limit_hint, kDefaultJoinLimitSelectivity,
                                   kDefaultJoinLimitSelectivity);
    }
    return {std::move(left_req), std::move(right_req)};
  }
  if (op == LO::kAggregation) {
    return {base_child()};
  }
  if (op == LO::kEmpty) {
    return {req};
  }
  if (op == LO::kSelection) {
    PP c = req;
    const bool const_true =
        !e.predicate || !*e.predicate ||
        ((*e.predicate)->Type() == TT::kConstantValue &&
         (*e.predicate)->AsConstantValue().GetValue().Truthy());
    c.limit_hint = const_true
                       ? req.limit_hint
                       : AttenuateLimitHint(req.limit_hint,
                                            kDefaultSelectionLimitSelectivity,
                                            kDefaultSelectionLimitSelectivity);
    return {std::move(c)};
  }
  if (OneOf(op, LO::kDistinct, LO::kWindow, LO::kUnnest, LO::kSample)) {
    return {base_child()};
  }
  if (OneOf(op, LO::kUnion, LO::kUnionAll, LO::kIntersect, LO::kIntersectAll,
            LO::kExcept, LO::kExceptAll)) {
    PP child = base_child();
    if (op == LO::kUnionAll && (req.ordering.empty() || req.limit_hint == 0)) {
      child.limit_hint = req.limit_hint;
    }
    return std::vector<PP>(e.children.size(), std::move(child));
  }
  if (op == LO::kLimit) {
    PP c = req;
    c.limit_hint =
        !e.limit_count.has_value()
            ? kMaxSize
            : (*e.limit_count == 0 ? size_t{0}
                                   : CappedLimit(e.limit_offset, *e.limit_count,
                                                 req.limit_hint));
    return {std::move(c)};
  }
  if (op == LO::kSort) {
    PP c = req;
    ClearOrdering(c);
    c.limit_hint = kMaxSize;
    return {std::move(c)};
  }
  if (op == LO::kProjection) {
    PP c = req;
    if (!c.ordering.empty()) {
      std::vector<Col> tr;
      tr.reserve(c.ordering.size());
      for (const Col& col : c.ordering) {
        // Two-stage lookup: output alias first, then source column name.
        const NE* match = nullptr;
        bool ambig = false;
        for (int st = 0; st < 2 && !ambig && match == nullptr; ++st) {
          for (size_t oi = 0; oi < e.target_list.size(); ++oi) {
            const NE& out = e.target_list[oi];
            if (!IsCol(out.expression)) {
              if (st == 0 && col.schema.empty()) {
                const std::string_view oname =
                    oi < e.output_schema.ColumnCount()
                        ? std::string_view(
                              e.output_schema.GetColumn(oi).Name().name)
                        : std::string_view(out.name);
                if (!oname.empty() && IdentifierEquals(oname, col.name)) {
                  ambig = true;
                  break;
                }
              }
              continue;
            }
            const Col& src = ColOf(out.expression);
            const bool nok =
                IdentifierEquals(st == 0 ? out.name : src.name, col.name);
            if (!col.schema.empty() ? (src != col || (st == 0 && !nok))
                                    : !nok) {
              continue;
            }
            if (match == nullptr) {
              match = &out;
            } else if (ColOf(match->expression) != src) {
              ambig = true;
              break;
            }
          }
        }
        if (ambig || match == nullptr) {
          tr.clear();
          ClearOrdering(c);
          break;
        }
        tr.push_back(ColOf(match->expression));
      }
      if (!tr.empty()) {
        c.ordering = std::move(tr);
      }
    }
    return {std::move(c)};
  }
  if (op == LO::kTopN) {
    PP c;
    c.require_row_position = req.require_row_position;
    c.wait_for_write_intent = req.wait_for_write_intent;
    c.access_method = req.access_method;
    c.forced_inline_ctes = req.forced_inline_ctes;
    if (!e.target_list.empty() &&
        e.target_list.size() == e.sort_ascending.size()) {
      Collation res = Collation::kNone;
      const bool all_cols = rg::all_of(e.target_list, [&](const NE& key) {
        const Collation kc = CollationOfExpression(key.expression);
        res = ResolveCollation(res, kc);
        const ExpressionBase* u =
            kc != Collation::kNone
                ? plan_detail::UnwrapCollateKey(key.expression)
                : key.expression.get();
        if (!u || u->Type() != TT::kColumnValue) {
          return false;
        }
        c.ordering.push_back(u->AsColumnValue().GetColumnName());
        c.sort_collations.emplace_back(CollationName(kc));
        return true;
      });
      if (all_cols) {
        c.sort_ascending = e.sort_ascending;
        c.sort_nulls_first = e.sort_nulls_first;
        c.collation = std::string(CollationName(res));
      } else {
        ClearOrdering(c);
      }
    }
    if (!e.limit_count.has_value()) {
      c.limit_hint = kMaxSize;
    } else if (*e.limit_count == 0) {
      c.limit_hint = 0;
    } else if (c.ordering.empty() && !e.target_list.empty()) {
      // Non-column ORDER BY keys cannot be satisfied by child ordering, so
      // TopN must read the entire child before selecting the top-K rows.
      c.limit_hint = kMaxSize;
    } else {
      c.limit_hint =
          CappedLimit(e.limit_offset, *e.limit_count, req.limit_hint);
    }
    return {std::move(c)};
  }
  return {};
}

namespace {

bool IsCardTargetOp(const LE& e, const Group& mg) noexcept {
  return OneOf(e.operation, LO::kScan, LO::kJoin, LO::kOuterJoin,
               LO::kCrossJoin, LO::kSemiJoin, LO::kAntiJoin, LO::kDerivedPlan,
               LO::kVectorSearch) ||
         (e.operation == LO::kSelection && mg.tag != "having" &&
          mg.tag != "qualify");
}

double ClampLogicalRows(double rows, const Group& mg,
                        bool overridden) noexcept {
  if (std::isnan(rows) || rows < 0.0) {
    return 0.0;
  }
  if (!overridden && mg.logical_properties.max_1_row) {
    return std::min(rows, 1.0);
  }
  return rows;
}

std::optional<JoinKind> DecodeFeedbackJoinKind(const LE& e) noexcept {
  if (e.operation == LO::kOuterJoin) {
    if (e.join_type == 0) return JoinKind::kLeftOuter;
    if (e.join_type == 1) return JoinKind::kRightOuter;
    if (e.join_type == 2) return JoinKind::kFullOuter;
    return std::nullopt;
  }
  if (e.operation == LO::kSemiJoin) {
    return JoinKind::kSemi;
  }
  if (e.operation == LO::kAntiJoin) {
    return e.join_type == 0 ? JoinKind::kAnti : JoinKind::kNullAwareAnti;
  }
  return std::nullopt;
}

void InspectFeedbackAggExpr(const Expr& expr, size_t* agg_count,
                            bool* has_partial) {  // NOLINT(misc-no-recursion)
  if (!expr || *has_partial) {
    return;
  }
  if (expr->Type() == TT::kAggregateExp) {
    const auto pm = expr->AsAggregateExpression().GetPartialMode();
    if (pm == PartialAggMode::kPartial || pm == PartialAggMode::kCombine) {
      *has_partial = true;
      return;
    }
    ++(*agg_count);
    return;
  }
  for (const Expr& ch : ExpressionChildren(expr)) {
    InspectFeedbackAggExpr(ch, agg_count, has_partial);
  }
}

bool ExtractFeedbackAggKeys(const LE& e, std::vector<Expr>* gkeys_out) {
  if (e.operation != LO::kAggregation || e.children.size() != 1) {
    return false;
  }
  if (e.predicate.has_value() && *e.predicate) {
    return false;
  }
  if (!e.grouping_sets.empty() && !e.partition_by.empty() &&
      (e.grouping_sets.size() != e.partition_by.size() ||
       !std::equal(e.grouping_sets.begin(), e.grouping_sets.end(),
                   e.partition_by.begin(), ExprStructEquals))) {
    return false;
  }
  size_t agg_count = 0;
  bool has_partial = false;
  for (const NE& t : e.target_list) {
    if (t.name.starts_with("$pre_agg_")) {
      return false;
    }
    InspectFeedbackAggExpr(t.expression, &agg_count, &has_partial);
    if (has_partial) {
      return false;
    }
  }
  if (agg_count == 0) {
    return false;
  }
  const auto& gkeys =
      e.grouping_sets.empty() ? e.partition_by : e.grouping_sets;
  if (rg::any_of(gkeys, [](const Expr& k) { return !k; })) {
    return false;
  }
  if (gkeys_out != nullptr) {
    *gkeys_out = gkeys;
  }
  return true;
}

using FeedbackColRenameMap = std::unordered_map<std::string, Col>;

struct FeedbackGroupNode {
  std::shared_ptr<const feedback::FeedbackNode> node;
  // Maps lowercased projected bare output column name -> underlying source
  // column when traversing a column-only renaming kProjection (e.g.
  // `b.nk AS __sq_0` inserted for IN / NOT IN subqueries).
  FeedbackColRenameMap col_renames;
};

Expr SubstituteFeedbackColRenames(const Expr& expr,
                                  const FeedbackColRenameMap& renames,
                                  bool* ok_out) {  // NOLINT(misc-no-recursion)
  if (!expr || renames.empty()) {
    return expr;
  }
  if (expr->Type() == TT::kColumnValue) {
    const Col& cn = expr->AsColumnValue().GetColumnName();
    if (cn.schema.empty()) {
      if (const auto it = renames.find(AsciiToLower(cn.name));
          it != renames.end()) {
        if (it->second.name.empty()) {
          if (ok_out != nullptr) *ok_out = false;
          return expr;
        }
        return ColumnValueExp(it->second);
      }
    }
    return expr;
  }
  auto kids = ExpressionChildren(expr);
  if (kids.empty()) {
    return expr;
  }
  bool changed = false;
  for (Expr& k : kids) {
    Expr nk = SubstituteFeedbackColRenames(k, renames, ok_out);
    if (nk.get() != k.get()) {
      k = std::move(nk);
      changed = true;
    }
  }
  return changed ? WithExpressionChildren(expr, kids) : expr;
}

bool TryComposeProjectionColRenames(const std::vector<NE>& targets,
                                    const FeedbackColRenameMap& child_renames,
                                    FeedbackColRenameMap* out_renames) {
  if (targets.empty()) {
    return false;
  }
  bool all_identity = true;
  FeedbackColRenameMap composed;
  composed.reserve(targets.size());
  for (const NE& t : targets) {
    if (!IsCol(t.expression)) {
      return false;
    }
    Col src = ColOf(t.expression);
    if (src.name.empty() || src.name == "*") {
      return false;
    }
    const std::string_view out_name =
        t.name.empty() ? std::string_view(src.name) : std::string_view(t.name);
    if (out_name.empty() || out_name == "*") {
      return false;
    }
    if (!t.name.empty() && !IdentifierEquals(t.name, src.name)) {
      all_identity = false;
    }
    if (src.schema.empty() && !child_renames.empty()) {
      if (const auto it = child_renames.find(AsciiToLower(src.name));
          it != child_renames.end()) {
        if (it->second.name.empty()) {
          return false;
        }
        src = it->second;
      }
    }
    if (!composed.emplace(AsciiToLower(out_name), std::move(src)).second) {
      return false;
    }
  }
  *out_renames = all_identity && child_renames.empty() ? FeedbackColRenameMap{}
                                                       : std::move(composed);
  return true;
}

FeedbackColRenameMap MergeFeedbackColRenames(
    const FeedbackColRenameMap& left, const FeedbackColRenameMap& right) {
  if (left.empty()) return right;
  if (right.empty()) return left;
  FeedbackColRenameMap merged = left;
  for (const auto& [k, v] : right) {
    auto [it, inserted] = merged.emplace(k, v);
    if (!inserted) {
      it->second = Col{};
    }
  }
  return merged;
}

void CollectExposedFeedbackRels(const feedback::FeedbackNode& node,
                                std::vector<feedback::RelationInstance>*
                                    out) {  // NOLINT(misc-no-recursion)
  if (node.kind == feedback::FeedbackNode::Kind::kLeafSpj) {
    for (const auto& inst : node.instances) {
      out->push_back(inst);
    }
    return;
  }
  if (node.kind == feedback::FeedbackNode::Kind::kKindedJoin) {
    if (node.left) {
      CollectExposedFeedbackRels(*node.left, out);
    }
    if (node.right && !IsSemiOrAntiJoinKind(node.join_kind)) {
      CollectExposedFeedbackRels(*node.right, out);
    }
  }
}

std::optional<feedback::RelationInstance> BuildFeedbackRelInstance(
    const std::string& alias, std::string_view fallback_table,
    const RuleContext& ctx) {
  auto tit = ctx.tables.find(alias);
  if ((tit == ctx.tables.end() || tit->second == nullptr) &&
      !fallback_table.empty()) {
    tit = ctx.tables.find(std::string(fallback_table));
  }
  if (tit == ctx.tables.end() || tit->second == nullptr) {
    return std::nullopt;
  }
  const Table& tbl = *tit->second;
  return feedback::RelationInstance{
      .alias = alias,
      .physical_table = std::string(tbl.GetSchema().Name()),
      .layout_generation = ctx.transaction != nullptr
                               ? ctx.transaction->TableLayoutEpoch(tbl)
                               : tbl.LayoutGeneration(),
  };
}

Expr QualifyFeedbackExpr(const Expr& expr,
                         const std::vector<feedback::RelationInstance>& rels,
                         const RuleContext& ctx) {  // NOLINT(misc-no-recursion)
  if (!expr) {
    return expr;
  }
  if (expr->Type() == TT::kColumnValue) {
    const Col& cn = expr->AsColumnValue().GetColumnName();
    if (cn.schema.empty() && rels.size() > 1) {
      std::string matched;
      size_t hits = 0;
      for (const auto& r : rels) {
        auto tit = ctx.tables.find(r.alias);
        if (tit == ctx.tables.end() || tit->second == nullptr) {
          tit = ctx.tables.find(r.physical_table);
        }
        if (tit != ctx.tables.end() && tit->second != nullptr &&
            tit->second->GetSchema().Offset(Col("", cn.name)) >= 0) {
          matched = r.alias;
          if (++hits > 1) {
            break;
          }
        }
      }
      if (hits == 1) {
        return ColumnValueExp(Col(std::move(matched), cn.name));
      }
    } else if (!cn.schema.empty()) {
      const bool matches_alias = rg::any_of(rels, [&](const auto& r) {
        return IdentifierEquals(r.alias, cn.schema);
      });
      if (!matches_alias) {
        std::string matched;
        size_t hits = 0;
        for (const auto& r : rels) {
          if (IdentifierEquals(r.physical_table, cn.schema)) {
            matched = r.alias;
            if (++hits > 1) {
              break;
            }
          }
        }
        if (hits == 1) {
          return ColumnValueExp(Col(std::move(matched), cn.name));
        }
      }
    }
    return expr;
  }
  auto kids = ExpressionChildren(expr);
  if (kids.empty()) {
    return expr;
  }
  bool changed = false;
  for (Expr& k : kids) {
    Expr nk = QualifyFeedbackExpr(k, rels, ctx);
    if (nk.get() != k.get()) {
      k = std::move(nk);
      changed = true;
    }
  }
  return changed ? WithExpressionChildren(expr, kids) : expr;
}

std::vector<Expr> SplitNonNullConjuncts(const std::vector<Expr>& preds) {
  std::vector<Expr> out;
  for (const Expr& p : preds) {
    if (!p) {
      continue;
    }
    for (const Expr& c : SplitConjuncts(p)) {
      if (c) {
        out.push_back(c);
      }
    }
  }
  return out;
}

// Per-lookup memoization of canonical FeedbackGroupNode keyed by
// (canonical GroupId << 32) | depth. Entries whose subtree truncated on a cycle
// are excluded so stack-dependent results never poison other call paths.
using FeedbackGroupCache =
    std::unordered_map<uint64_t, std::optional<FeedbackGroupNode>>;

std::optional<FeedbackGroupNode> TryBuildFeedbackNodeForGroup(
    const Memo& memo, GroupId gid, const RuleContext& ctx, uint32_t depth,
    std::vector<GroupId>* on_stack, FeedbackGroupCache* cache = nullptr,
    bool* hit_cycle_out = nullptr);

std::optional<FeedbackGroupNode> TryBuildFeedbackNodeForExpr(
    const Memo& memo, const LE& e, const RuleContext& ctx, uint32_t depth,
    std::vector<GroupId>* on_stack, bool allow_agg_root,
    bool* is_empty_agg_out = nullptr, FeedbackGroupCache* cache = nullptr,
    bool* hit_cycle_out = nullptr) {  // NOLINT(misc-no-recursion)
  if (is_empty_agg_out != nullptr) {
    *is_empty_agg_out = false;
  }
  if (depth > feedback::detail::kMaxFeedbackTreeDepth) {
    return std::nullopt;
  }
  if (const auto jk = DecodeFeedbackJoinKind(e);
      jk.has_value() && e.children.size() == 2) {
    auto left = TryBuildFeedbackNodeForGroup(
        memo, e.children[0], ctx, depth + 1, on_stack, cache, hit_cycle_out);
    auto right = TryBuildFeedbackNodeForGroup(
        memo, e.children[1], ctx, depth + 1, on_stack, cache, hit_cycle_out);
    if (!left || !right || !left->node || !right->node ||
        left->node->kind == feedback::FeedbackNode::Kind::kAggregation ||
        right->node->kind == feedback::FeedbackNode::Kind::kAggregation) {
      return std::nullopt;
    }
    std::vector<feedback::RelationInstance> both_rels;
    CollectExposedFeedbackRels(*left->node, &both_rels);
    CollectExposedFeedbackRels(*right->node, &both_rels);
    FeedbackColRenameMap merged_renames =
        MergeFeedbackColRenames(left->col_renames, right->col_renames);
    std::vector<Expr> on_conjs;
    if (e.predicate.has_value() && *e.predicate) {
      for (const Expr& c : SplitConjuncts(*e.predicate)) {
        if (!c) continue;
        bool sub_ok = true;
        Expr sub = SubstituteFeedbackColRenames(c, merged_renames, &sub_ok);
        if (!sub_ok) {
          return std::nullopt;
        }
        on_conjs.push_back(QualifyFeedbackExpr(sub, both_rels, ctx));
      }
    }
    FeedbackColRenameMap out_renames = IsSemiOrAntiJoinKind(*jk)
                                           ? std::move(left->col_renames)
                                           : std::move(merged_renames);
    return FeedbackGroupNode{.node = feedback::FeedbackNode::KindedJoin(
                                 *jk, std::move(left->node),
                                 std::move(right->node), std::move(on_conjs)),
                             .col_renames = std::move(out_renames)};
  }
  if (allow_agg_root && e.operation == LO::kAggregation) {
    std::vector<Expr> gkeys;
    if (!ExtractFeedbackAggKeys(e, &gkeys)) {
      return std::nullopt;
    }
    auto child = TryBuildFeedbackNodeForGroup(
        memo, e.children[0], ctx, depth + 1, on_stack, cache, hit_cycle_out);
    if (!child || !child->node ||
        child->node->kind == feedback::FeedbackNode::Kind::kAggregation) {
      return std::nullopt;
    }
    std::vector<feedback::RelationInstance> child_rels;
    CollectExposedFeedbackRels(*child->node, &child_rels);
    for (Expr& gk : gkeys) {
      bool sub_ok = true;
      Expr sub = SubstituteFeedbackColRenames(gk, child->col_renames, &sub_ok);
      if (!sub_ok) {
        return std::nullopt;
      }
      gk = QualifyFeedbackExpr(sub, child_rels, ctx);
    }
    if (is_empty_agg_out != nullptr) {
      *is_empty_agg_out = gkeys.empty();
    }
    return FeedbackGroupNode{.node = feedback::FeedbackNode::Aggregation(
                                 std::move(child->node), std::move(gkeys)),
                             .col_renames = {}};
  }
  return std::nullopt;
}

std::optional<FeedbackGroupNode> TryBuildFeedbackNodeForGroup(
    const Memo& memo, GroupId gid, const RuleContext& ctx, uint32_t depth,
    std::vector<GroupId>* on_stack, FeedbackGroupCache* cache,
    bool* hit_cycle_out) {  // NOLINT(misc-no-recursion)
  if (depth > feedback::detail::kMaxFeedbackTreeDepth ||
      gid >= memo.GroupCount()) {
    return std::nullopt;
  }
  gid = memo.FindGroup(gid);
  if (rg::find(*on_stack, gid) != on_stack->end()) {
    if (hit_cycle_out != nullptr) {
      *hit_cycle_out = true;
    }
    return std::nullopt;
  }
  const uint64_t cache_key =
      (static_cast<uint64_t>(gid) << 32) | static_cast<uint64_t>(depth);
  if (cache != nullptr) {
    if (const auto it = cache->find(cache_key); it != cache->end()) {
      return it->second;
    }
  }
  const Group& g = memo.Get(gid);
  if (g.sample_barrier || g.relations.empty()) {
    return std::nullopt;
  }
  const bool has_opaque_leaf = rg::any_of(g.expressions, [](const LE& e) {
    return OneOf(e.operation, LO::kDerivedPlan, LO::kCteConsumer, LO::kValues,
                 LO::kDummyScan, LO::kVectorSearch, LO::kSample, LO::kEmpty,
                 LO::kUnnest, LO::kRecursiveCte, LO::kApply, LO::kLimit,
                 LO::kTopN, LO::kDistinct, LO::kWindow, LO::kUnion,
                 LO::kUnionAll, LO::kIntersect, LO::kIntersectAll, LO::kExcept,
                 LO::kExceptAll);
  });
  if (g.HasBaseCardinality() && !has_opaque_leaf) {
    const bool is_scan =
        g.relations.size() == 1 && rg::any_of(g.expressions, [](const LE& e) {
          return e.operation == LO::kScan;
        });
    const bool is_join =
        g.relations.size() >= 2 && rg::any_of(g.expressions, [](const LE& e) {
          return e.operation == LO::kJoin && e.join_type == 0;
        });
    if (is_scan || is_join) {
      std::vector<feedback::RelationInstance> insts;
      insts.reserve(g.relations.size());
      std::string_view scan_tbl;
      if (is_scan) {
        for (const LE& e : g.expressions) {
          if (e.operation == LO::kScan && !e.table.empty()) {
            scan_tbl = e.table;
            break;
          }
        }
      }
      for (const std::string& rel : g.relations) {
        auto inst = BuildFeedbackRelInstance(rel, is_scan ? scan_tbl : "", ctx);
        if (!inst.has_value()) {
          return std::nullopt;
        }
        insts.push_back(std::move(*inst));
      }
      std::vector<Expr> conjs =
          is_scan ? SplitNonNullConjuncts({g.filter})
                  : SplitNonNullConjuncts(memo.ConjunctsWithin(g.rel_bits));
      return FeedbackGroupNode{.node = feedback::FeedbackNode::Spj(
                                   std::move(insts), std::move(conjs)),
                               .col_renames = {}};
    }
  }
  on_stack->push_back(gid);
  const auto pop_guard = [&]() { on_stack->pop_back(); };
  bool sub_hit_cycle = false;
  struct Candidate {
    int rank{0};
    uint64_t sig{0};
    FeedbackGroupNode val;
  };
  std::optional<Candidate> best;
  auto consider = [&](int rank, std::optional<FeedbackGroupNode> cand) {
    if (!cand || !cand->node) {
      return;
    }
    const auto key = feedback::BuildCanonicalFeedbackTreeKey(*cand->node);
    if (!key.has_value()) {
      return;
    }
    if (!best.has_value() || rank < best->rank ||
        (rank == best->rank && key->plan_signature < best->sig)) {
      best = Candidate{
          .rank = rank, .sig = key->plan_signature, .val = std::move(*cand)};
    }
  };
  for (const LE& e : g.expressions) {
    if (e.operation == LO::kScan && g.relations.size() == 1 &&
        !has_opaque_leaf) {
      auto inst = BuildFeedbackRelInstance(g.relations[0], e.table, ctx);
      if (inst.has_value()) {
        consider(0, FeedbackGroupNode{.node = feedback::FeedbackNode::Spj(
                                          {std::move(*inst)},
                                          SplitNonNullConjuncts({g.filter})),
                                      .col_renames = {}});
      }
    } else if (e.operation == LO::kSelection && e.children.size() == 1 &&
               g.tag != "having" && g.tag != "qualify") {
      auto ch = TryBuildFeedbackNodeForGroup(
          memo, e.children[0], ctx, depth + 1, on_stack, cache, &sub_hit_cycle);
      if (ch && ch->node &&
          ch->node->kind == feedback::FeedbackNode::Kind::kLeafSpj) {
        std::vector<Expr> conjs = ch->node->conjuncts;
        bool sub_ok = true;
        if (e.predicate.has_value() && *e.predicate) {
          for (const Expr& c : SplitConjuncts(*e.predicate)) {
            if (!c) continue;
            Expr sub =
                SubstituteFeedbackColRenames(c, ch->col_renames, &sub_ok);
            if (!sub_ok) break;
            conjs.push_back(QualifyFeedbackExpr(sub, ch->node->instances, ctx));
          }
        }
        if (sub_ok) {
          if (ch->node->instances.size() >= 3) {
            SchemaMap sm;
            for (const auto& r : ch->node->instances) {
              const auto tit = ctx.tables.find(r.alias);
              if (tit != ctx.tables.end() && tit->second != nullptr) {
                sm.try_emplace(r.alias, tit->second->GetSchema());
              }
            }
            if (sm.size() == ch->node->instances.size()) {
              for (Expr& eq : normalize::TransitiveEquiJoinClosure(conjs, sm)) {
                conjs.push_back(std::move(eq));
              }
            }
          }
          consider(
              1, FeedbackGroupNode{.node = feedback::FeedbackNode::Spj(
                                       ch->node->instances, std::move(conjs)),
                                   .col_renames = std::move(ch->col_renames)});
        }
      }
    } else if (e.operation == LO::kJoin && e.join_type == 0 &&
               e.children.size() == 2) {
      auto l = TryBuildFeedbackNodeForGroup(memo, e.children[0], ctx, depth + 1,
                                            on_stack, cache, &sub_hit_cycle);
      auto r = TryBuildFeedbackNodeForGroup(memo, e.children[1], ctx, depth + 1,
                                            on_stack, cache, &sub_hit_cycle);
      if (l && r && l->node && r->node &&
          l->node->kind == feedback::FeedbackNode::Kind::kLeafSpj &&
          r->node->kind == feedback::FeedbackNode::Kind::kLeafSpj) {
        std::vector<feedback::RelationInstance> insts;
        insts.reserve(l->node->instances.size() + r->node->instances.size());
        insts.insert(insts.end(), l->node->instances.begin(),
                     l->node->instances.end());
        insts.insert(insts.end(), r->node->instances.begin(),
                     r->node->instances.end());
        std::vector<Expr> conjs;
        conjs.reserve(l->node->conjuncts.size() + r->node->conjuncts.size() +
                      2);
        conjs.insert(conjs.end(), l->node->conjuncts.begin(),
                     l->node->conjuncts.end());
        conjs.insert(conjs.end(), r->node->conjuncts.begin(),
                     r->node->conjuncts.end());
        FeedbackColRenameMap merged_renames =
            MergeFeedbackColRenames(l->col_renames, r->col_renames);
        bool sub_ok = true;
        if (e.predicate.has_value() && *e.predicate) {
          for (const Expr& c : SplitConjuncts(*e.predicate)) {
            if (!c) continue;
            Expr sub = SubstituteFeedbackColRenames(c, merged_renames, &sub_ok);
            if (!sub_ok) break;
            conjs.push_back(QualifyFeedbackExpr(sub, insts, ctx));
          }
        }
        if (sub_ok) {
          if (insts.size() >= 3) {
            SchemaMap sm;
            for (const auto& ri : insts) {
              const auto tit = ctx.tables.find(ri.alias);
              if (tit != ctx.tables.end() && tit->second != nullptr) {
                sm.try_emplace(ri.alias, tit->second->GetSchema());
              }
            }
            if (sm.size() == insts.size()) {
              for (Expr& eq : normalize::TransitiveEquiJoinClosure(conjs, sm)) {
                conjs.push_back(std::move(eq));
              }
            }
          }
          consider(1,
                   FeedbackGroupNode{.node = feedback::FeedbackNode::Spj(
                                         std::move(insts), std::move(conjs)),
                                     .col_renames = std::move(merged_renames)});
        }
      }
    } else if (e.operation == LO::kProjection && e.children.size() == 1) {
      auto ch = TryBuildFeedbackNodeForGroup(
          memo, e.children[0], ctx, depth + 1, on_stack, cache, &sub_hit_cycle);
      FeedbackColRenameMap composed;
      if (ch && ch->node &&
          TryComposeProjectionColRenames(e.target_list, ch->col_renames,
                                         &composed)) {
        consider(composed.empty() ? 2 : 3,
                 FeedbackGroupNode{.node = std::move(ch->node),
                                   .col_renames = std::move(composed)});
      }
    } else if (e.operation == LO::kSort && e.children.size() == 1) {
      consider(2,
               TryBuildFeedbackNodeForGroup(memo, e.children[0], ctx, depth + 1,
                                            on_stack, cache, &sub_hit_cycle));
    } else if (OneOf(e.operation, LO::kOuterJoin, LO::kSemiJoin,
                     LO::kAntiJoin) &&
               e.children.size() == 2) {
      consider(1, TryBuildFeedbackNodeForExpr(
                      memo, e, ctx, depth, on_stack, /*allow_agg_root=*/false,
                      /*is_empty_agg_out=*/nullptr, cache, &sub_hit_cycle));
    }
  }
  pop_guard();
  std::optional<FeedbackGroupNode> result =
      best.has_value() ? std::optional<FeedbackGroupNode>(std::move(best->val))
                       : std::nullopt;
  if (sub_hit_cycle) {
    if (hit_cycle_out != nullptr) {
      *hit_cycle_out = true;
    }
  } else if (cache != nullptr) {
    cache->emplace(cache_key, result);
  }
  return result;
}

std::optional<double> LookupExternalCardinalityOverride(
    const Memo& memo, const Group& mg, const RuleContext& ctx) {
  if (ctx.cardinality_oracle) {
    if (rg::any_of(mg.expressions,
                   [&](const LE& e) { return IsCardTargetOp(e, mg); })) {
      if (const auto ov = ctx.cardinality_oracle(mg.relations);
          ov && std::isfinite(*ov) && *ov >= 0.0) {
        return *ov;
      }
    }
    return std::nullopt;
  }
  if (ctx.ce_feedback == nullptr || ctx.ce_feedback->Size() == 0 ||
      mg.sample_barrier || mg.relations.empty()) {
    return std::nullopt;
  }
  const bool base_card = mg.HasBaseCardinality();
  bool has_scan = false, has_join = false;
  std::vector<const LE*> sels;
  std::vector<const LE*> ext_exprs;
  for (const LE& e : mg.expressions) {
    if (e.operation == LO::kScan && base_card && mg.relations.size() == 1) {
      has_scan = true;
    } else if (e.operation == LO::kJoin && base_card && e.join_type == 0) {
      has_join = true;
    } else if (e.operation == LO::kSelection && mg.tag != "having" &&
               mg.tag != "qualify") {
      sels.push_back(&e);
    } else if ((OneOf(e.operation, LO::kOuterJoin, LO::kSemiJoin,
                      LO::kAntiJoin) &&
                e.children.size() == 2) ||
               (e.operation == LO::kAggregation && e.children.size() == 1)) {
      ext_exprs.push_back(&e);
    }
  }
  if (!has_scan && !has_join && sels.empty() && ext_exprs.empty()) {
    return std::nullopt;
  }
  if (has_scan || has_join || !sels.empty()) {
    std::vector<feedback::RelationInstance> instances;
    instances.reserve(mg.relations.size());
    bool all_found = true;
    for (const std::string& rel : mg.relations) {
      const auto tit = ctx.tables.find(rel);
      if (tit == ctx.tables.end() || tit->second == nullptr) {
        all_found = false;
        break;
      }
      instances.push_back(feedback::RelationInstance{
          .alias = rel,
          .physical_table = std::string(tit->second->GetSchema().Name()),
          .layout_generation =
              ctx.transaction != nullptr
                  ? ctx.transaction->TableLayoutEpoch(*tit->second)
                  : tit->second->LayoutGeneration(),
      });
    }
    if (all_found) {
      const auto lookup =
          [&](LO op, const std::vector<Expr>& preds) -> std::optional<double> {
        const auto conjs = SplitNonNullConjuncts(preds);
        const auto key = feedback::BuildCanonicalFeedbackKey(
            static_cast<uint8_t>(op), instances, conjs);
        if (!key.has_value()) {
          return std::nullopt;
        }
        if (const auto obs = ctx.ce_feedback->Lookup(*key);
            obs.has_value() && std::isfinite(obs->observed_rows) &&
            obs->observed_rows >= 0.0) {
          return obs->observed_rows;
        }
        return std::nullopt;
      };
      if (has_scan) {
        if (const auto hit = lookup(LO::kScan, {mg.filter})) {
          return hit;
        }
      }
      if (has_join) {
        if (const auto hit =
                lookup(LO::kJoin, memo.ConjunctsWithin(mg.rel_bits))) {
          return hit;
        }
      }
      if (!sels.empty()) {
        std::vector<std::pair<feedback::FeedbackKey, double>> sel_hits;
        for (const LE* se : sels) {
          std::vector<Expr> conjs =
              (se->predicate.has_value() && *se->predicate)
                  ? SplitNonNullConjuncts({*se->predicate})
                  : std::vector<Expr>{};
          const auto key = feedback::BuildCanonicalFeedbackKey(
              static_cast<uint8_t>(LO::kSelection), instances, conjs);
          if (key.has_value()) {
            if (const auto obs = ctx.ce_feedback->Lookup(*key);
                obs.has_value() && std::isfinite(obs->observed_rows) &&
                obs->observed_rows >= 0.0) {
              sel_hits.emplace_back(*key, obs->observed_rows);
            }
          }
        }
        if (!sel_hits.empty()) {
          rg::sort(sel_hits, [](const auto& a, const auto& b) {
            return a.first.plan_signature < b.first.plan_signature;
          });
          return sel_hits.front().second;
        }
      }
    }
  }
  if (!ext_exprs.empty()) {
    std::vector<std::pair<feedback::FeedbackKey, double>> ext_hits;
    std::vector<GroupId> on_stack;
    FeedbackGroupCache cache;
    if (mg.id != kInvalidGroup && mg.id < memo.GroupCount()) {
      on_stack.push_back(memo.FindGroup(mg.id));
    }
    for (const LE* ee : ext_exprs) {
      auto built = TryBuildFeedbackNodeForExpr(
          memo, *ee, ctx, 0, &on_stack, /*allow_agg_root=*/true,
          /*is_empty_agg_out=*/nullptr, &cache);
      if (!built || !built->node) {
        continue;
      }
      const auto key = feedback::BuildCanonicalFeedbackTreeKey(*built->node);
      if (key.has_value()) {
        if (const auto obs = ctx.ce_feedback->Lookup(*key);
            obs.has_value() && std::isfinite(obs->observed_rows) &&
            obs->observed_rows >= 0.0) {
          ext_hits.emplace_back(*key, obs->observed_rows);
        }
      }
    }
    if (!ext_hits.empty()) {
      rg::sort(ext_hits, [](const auto& a, const auto& b) {
        return a.first.plan_signature < b.first.plan_signature;
      });
      return ext_hits.front().second;
    }
  }
  return std::nullopt;
}

std::optional<double> LookupExternalTemplateMultiplier(const Memo& memo,
                                                       const Group& mg,
                                                       const RuleContext& ctx) {
  if (ctx.cardinality_oracle || ctx.ce_feedback == nullptr ||
      ctx.ce_feedback->TemplateSize() == 0 || mg.sample_barrier ||
      mg.relations.empty()) {
    return std::nullopt;
  }
  const bool base_card = mg.HasBaseCardinality();
  bool has_scan = false, has_join = false;
  std::vector<const LE*> sels;
  std::vector<const LE*> ext_exprs;
  for (const LE& e : mg.expressions) {
    if (e.operation == LO::kScan && base_card && mg.relations.size() == 1) {
      has_scan = true;
    } else if (e.operation == LO::kJoin && base_card && e.join_type == 0) {
      has_join = true;
    } else if (e.operation == LO::kSelection && mg.tag != "having" &&
               mg.tag != "qualify") {
      sels.push_back(&e);
    } else if ((OneOf(e.operation, LO::kOuterJoin, LO::kSemiJoin,
                      LO::kAntiJoin) &&
                e.children.size() == 2) ||
               (e.operation == LO::kAggregation && e.children.size() == 1)) {
      ext_exprs.push_back(&e);
    }
  }
  if (!has_scan && !has_join && sels.empty() && ext_exprs.empty()) {
    return std::nullopt;
  }
  if (has_scan || has_join || !sels.empty()) {
    std::vector<feedback::RelationInstance> instances;
    instances.reserve(mg.relations.size());
    bool all_found = true;
    for (const std::string& rel : mg.relations) {
      const auto tit = ctx.tables.find(rel);
      if (tit == ctx.tables.end() || tit->second == nullptr) {
        all_found = false;
        break;
      }
      instances.push_back(feedback::RelationInstance{
          .alias = rel,
          .physical_table = std::string(tit->second->GetSchema().Name()),
          .layout_generation =
              ctx.transaction != nullptr
                  ? ctx.transaction->TableLayoutEpoch(*tit->second)
                  : tit->second->LayoutGeneration(),
      });
    }
    if (all_found) {
      const auto lookup =
          [&](LO op, const std::vector<Expr>& preds) -> std::optional<double> {
        const auto conjs = SplitNonNullConjuncts(preds);
        const auto tkey = feedback::BuildTemplateFeedbackKey(
            static_cast<uint8_t>(op), instances, conjs);
        if (!tkey.has_value()) {
          return std::nullopt;
        }
        return ctx.ce_feedback->LookupTemplateMultiplier(*tkey);
      };
      if (has_scan) {
        if (const auto hit = lookup(LO::kScan, {mg.filter})) {
          return hit;
        }
      }
      if (has_join) {
        if (const auto hit =
                lookup(LO::kJoin, memo.ConjunctsWithin(mg.rel_bits))) {
          return hit;
        }
      }
      if (!sels.empty()) {
        std::vector<std::pair<feedback::FeedbackKey, double>> sel_hits;
        for (const LE* se : sels) {
          std::vector<Expr> conjs =
              (se->predicate.has_value() && *se->predicate)
                  ? SplitNonNullConjuncts({*se->predicate})
                  : std::vector<Expr>{};
          const auto tkey = feedback::BuildTemplateFeedbackKey(
              static_cast<uint8_t>(LO::kSelection), instances, conjs);
          if (tkey.has_value()) {
            if (const auto mult =
                    ctx.ce_feedback->LookupTemplateMultiplier(*tkey);
                mult.has_value() && std::isfinite(*mult) && *mult > 0.0) {
              sel_hits.emplace_back(*tkey, *mult);
            }
          }
        }
        if (!sel_hits.empty()) {
          rg::sort(sel_hits, [](const auto& a, const auto& b) {
            return a.first.plan_signature < b.first.plan_signature;
          });
          return sel_hits.front().second;
        }
      }
    }
  }
  if (!ext_exprs.empty()) {
    std::vector<std::pair<feedback::FeedbackKey, double>> ext_hits;
    std::vector<GroupId> on_stack;
    FeedbackGroupCache cache;
    if (mg.id != kInvalidGroup && mg.id < memo.GroupCount()) {
      on_stack.push_back(memo.FindGroup(mg.id));
    }
    for (const LE* ee : ext_exprs) {
      bool is_empty_agg = false;
      auto built = TryBuildFeedbackNodeForExpr(memo, *ee, ctx, 0, &on_stack,
                                               /*allow_agg_root=*/true,
                                               &is_empty_agg, &cache);
      // Ungrouped scalar aggregation without HAVING always yields 1 row.
      if (!built || !built->node || is_empty_agg) {
        continue;
      }
      const auto tkey = feedback::BuildTemplateFeedbackTreeKey(*built->node);
      if (tkey.has_value()) {
        if (const auto mult = ctx.ce_feedback->LookupTemplateMultiplier(*tkey);
            mult.has_value() && std::isfinite(*mult) && *mult > 0.0) {
          ext_hits.emplace_back(*tkey, *mult);
        }
      }
    }
    if (!ext_hits.empty()) {
      rg::sort(ext_hits, [](const auto& a, const auto& b) {
        return a.first.plan_signature < b.first.plan_signature;
      });
      return ext_hits.front().second;
    }
  }
  return std::nullopt;
}

// GroupId-independent canonical expression rank so GroupCardinality is
// deterministic regardless of rule exploration or insertion order (e.g.
// (A ⋈ B) ⋈ C vs A ⋈ (B ⋈ C)).
int CanonicalExprRank(const LE& e) noexcept {
  switch (e.operation) {
    case LO::kEmpty:
      return 0;
    case LO::kValues:
    case LO::kDummyScan:
      return 1;
    case LO::kScan:
    case LO::kVectorSearch:
      return 2;
    case LO::kCteConsumer:
      return e.children.size() == 1 ? 2 : 3;
    case LO::kCteProducer:
    case LO::kCteAnchor:
      return 3;
    case LO::kDerivedPlan:
      return 3;
    case LO::kJoin:
    case LO::kOuterJoin:
    case LO::kSemiJoin:
    case LO::kAntiJoin:
      return (e.predicate && *e.predicate) ? 4 : 6;
    case LO::kSelection:
      return 5;
    case LO::kCrossJoin:
      return 6;
    default:
      return 7;
  }
}

int CountMeasuredPredicateCols(const LE& e, const RuleContext& ctx) {
  if (!e.predicate || !*e.predicate || ctx.statistics.empty()) {
    return 0;
  }
  int count = 0;
  for (const Col& col : (*e.predicate)->TouchedColumns()) {
    if (col.schema.empty()) {
      continue;
    }
    const auto tit = ctx.tables.find(col.schema);
    const auto sit = ctx.statistics.find(col.schema);
    if (tit == ctx.tables.end() || !tit->second ||
        sit == ctx.statistics.end() || !sit->second) {
      continue;
    }
    const int off = tit->second->GetSchema().Offset(Col("", col.name));
    if (off >= 0 && static_cast<size_t>(off) < sit->second->Columns() &&
        sit->second->Column(static_cast<size_t>(off)).IsMeasured()) {
      ++count;
    }
  }
  return count;
}

std::string CanonicalExprShapeKey(const Memo& memo, const LE& e) {
  std::string key;
  for (const GroupId cid : e.children) {
    if (cid < memo.GroupCount()) {
      const Group& cg = memo.Get(cid);
      for (size_t i = 0; i < cg.relations.size(); ++i) {
        if (i > 0) {
          key.push_back(',');
        }
        key.append(cg.relations[i]);
      }
      key.push_back('#');
      key.append(cg.tag);
    }
    key.push_back(';');
  }
  key.append(IntegerToString(static_cast<unsigned>(e.operation)));
  key.push_back(':');
  key.append(IntegerToString(e.join_type));
  if (e.predicate && *e.predicate) {
    std::vector<std::string> parts;
    for (const Expr& c : SplitConjuncts(*e.predicate)) {
      if (c) {
        parts.push_back(c->ToString());
      }
    }
    rg::sort(parts);
    for (const std::string& p : parts) {
      key.push_back('\x1f');
      key.append(p);
    }
  }
  return key;
}

size_t PickCanonicalExprIndex(const Memo& memo, GroupId g, const Group& mg,
                              const RuleContext& ctx) {
  if (mg.expressions.size() <= 1) {
    return 0;
  }
  size_t best_idx = 0;
  bool have_best = false;
  int best_rank = 99;
  int best_neg_meas = 0;
  size_t best_left_rels = 0;
  std::string best_shape;
  for (size_t i = 0; i < mg.expressions.size(); ++i) {
    const LE& e = mg.expressions[i];
    if (rg::find(e.children, g) != e.children.end()) {
      continue;
    }
    const int rank = CanonicalExprRank(e);
    if (have_best && rank > best_rank) {
      continue;
    }
    const int neg_meas = rank == 4 ? -CountMeasuredPredicateCols(e, ctx) : 0;
    if (have_best && rank == best_rank && neg_meas > best_neg_meas) {
      continue;
    }
    // Prefer left-deep join trees (still GroupId-independent) to align with
    // Memo::Build's initial shape and keep branch-and-bound bounds tight.
    const size_t left_rels =
        (e.children.size() == 2 && e.children[0] < memo.GroupCount())
            ? memo.Get(e.children[0]).relations.size()
            : 0;
    if (have_best && rank == best_rank && neg_meas == best_neg_meas &&
        left_rels < best_left_rels) {
      continue;
    }
    std::string shape = CanonicalExprShapeKey(memo, e);
    if (!have_best || rank < best_rank || neg_meas < best_neg_meas ||
        left_rels > best_left_rels || shape < best_shape) {
      have_best = true;
      best_idx = i;
      best_rank = rank;
      best_neg_meas = neg_meas;
      best_left_rels = left_rels;
      best_shape = std::move(shape);
    }
  }
  return best_idx;
}

std::optional<Schema> TryResolveEmptyGroupSchema(  // NOLINT(misc-no-recursion)
    const Memo& memo, GroupId gid, const RuleContext& ctx, int depth,
    std::unordered_set<GroupId>* visited) {
  if (depth > 16 || gid >= memo.GroupCount()) {
    return std::nullopt;
  }
  gid = memo.FindGroup(gid);
  if (gid >= memo.GroupCount() || !visited->insert(gid).second) {
    return std::nullopt;
  }
  const Group& g = memo.Get(gid);
  for (const LE& ce : g.expressions) {
    if (ce.operation == LO::kDerivedPlan && ce.derived_plan != nullptr &&
        ce.derived_plan->GetSchema().ColumnCount() > 0) {
      return ce.derived_plan->GetSchema();
    }
    if (OneOf(ce.operation, LO::kValues, LO::kDummyScan, LO::kProjection,
              LO::kVectorSearch) &&
        ce.output_schema.ColumnCount() > 0) {
      return ce.output_schema;
    }
    if (ce.operation == LO::kScan && !ce.table.empty() &&
        !ctx.scan_projections.contains(ce.table)) {
      const Schema* base = nullptr;
      if (const auto tit = ctx.tables.find(ce.table);
          tit != ctx.tables.end() && tit->second != nullptr) {
        base = &tit->second->GetSchema();
      } else if (const auto sit = memo.GetTableSchemas().find(ce.table);
                 sit != memo.GetTableSchemas().end()) {
        base = &sit->second;
      }
      if (base != nullptr && base->ColumnCount() > 0) {
        return base->Name() == ce.table ? *base : base->WithName(ce.table);
      }
    }
    if (OneOf(ce.operation, LO::kSelection, LO::kSort, LO::kTopN, LO::kLimit,
              LO::kDistinct, LO::kEmpty) &&
        ce.children.size() == 1 && ce.children[0] != gid) {
      if (auto sub = TryResolveEmptyGroupSchema(memo, ce.children[0], ctx,
                                                depth + 1, visited)) {
        return sub;
      }
    }
    if (ce.operation == LO::kJoin && ce.join_type == 0 &&
        ce.children.size() == 2 && ce.children[0] != gid &&
        ce.children[1] != gid) {
      auto ls = TryResolveEmptyGroupSchema(memo, ce.children[0], ctx, depth + 1,
                                           visited);
      auto rs = ls ? TryResolveEmptyGroupSchema(memo, ce.children[1], ctx,
                                                depth + 1, visited)
                   : std::nullopt;
      if (ls && rs) {
        return *ls + *rs;
      }
    }
  }
  return std::nullopt;
}

// Higher promise pops first from the LIFO task stack; ties preserve
// registration order (smaller rule index pops first).
int RulePromise(std::string_view name) noexcept {
  if (name == "matview_match") {
    return 100;
  }
  if (name == "unique_semi_to_inner" ||
      name == "inner_join_to_semijoin_idempotent_aggs" ||
      name == "push_projection_through_join" ||
      name == "setop_to_existence_join" || name == "cte_inline_consumer") {
    return 80;
  }
  if (name == "eager_aggregation_over_join" ||
      name == "eager_distinct_below_join" ||
      name == "eager_distinct_agg_below_join" ||
      name == "lazy_aggregation_over_unique_join" ||
      name == "aggregate_union_transpose" ||
      name == "split_multi_distinct_aggregate" ||
      name == "self_join_agg_to_window" ||
      name == "union_to_union_all_plus_distinct") {
    return 60;
  }
  if (name == "in_list_to_semi_join" || name == "or_to_union" ||
      name == "join_disjunction_to_union_all" ||
      name == "full_outer_join_decomposition") {
    return 40;
  }
  if (name == "join_enumeration" || name == "join_commutativity") {
    return 20;
  }
  return 50;
}

}  // namespace

std::optional<GroupCardinality> SearchEngine::LookupCachedGroupCardinality(
    GroupId group) const {
  if (group_card_revision_ != memo_.Revision() || group >= memo_.GroupCount()) {
    return std::nullopt;
  }
  group = memo_.FindGroup(group);
  if (group >= group_card_.size() || !group_card_[group].has_value()) {
    return std::nullopt;
  }
  if (group_card_[group]->filter_version != memo_.Get(group).filter_version) {
    return std::nullopt;
  }
  return group_card_[group];
}

void SearchEngine::StoreGroupCardinality(GroupId group, GroupCardinality card) {
  if (group >= memo_.GroupCount()) {
    return;
  }
  group = memo_.FindGroup(group);
  if (group_card_revision_ != memo_.Revision()) {
    group_card_.clear();
    group_card_revision_ = memo_.Revision();
  }
  if (group_card_.size() < memo_.GroupCount()) {
    group_card_.resize(memo_.GroupCount());
  }
  group_card_[group] = card;
}

bool SearchEngine::EraseGroupBestEntries(GroupId group) {
  bool cleared = false;
  if (auto it = group_best_keys_.find(group); it != group_best_keys_.end()) {
    for (const GroupPropKey& key : it->second) {
      cleared = (best_.erase(key) > 0) || cleared;
    }
    group_best_keys_.erase(it);
  }
  return cleared;
}

void SearchEngine::PutBest(const GroupPropKey& key, MemoizedBest value) {
  if (auto it = best_.find(key); it != best_.end()) {
    it->second = std::move(value);
    return;
  }
  best_.emplace(key, std::move(value));
  group_best_keys_[key.group].push_back(key);
}

void SearchEngine::InvalidateGroupCaches(GroupId inv) {
  (void)EraseGroupBestEntries(inv);
  if (inv < group_min_lb_.size()) {
    group_min_lb_[inv] = 0.0;
  }
  if (inv < group_min_startup_lb_.size()) {
    group_min_startup_lb_[inv] = 0.0;
  }
  if (inv < group_explored_.size()) {
    group_explored_[inv] = 0;
  }
  if (inv < group_card_.size()) {
    group_card_[inv].reset();
  }
  if (inv < group_order_ctx_.size()) {
    group_order_ctx_[inv].populated = false;
  }
}

OrderDfsa::GroupContext& SearchEngine::EnsureGroupOrderContext(GroupId group) {
  group = memo_.FindGroup(group);
  memo_.EnsureLogicalProperties(group);
  if (group >= group_order_ctx_.size()) {
    group_order_ctx_.resize(static_cast<size_t>(group) + 1);
  }
  const Group& grp = memo_.Get(group);
  CachedGroupOrderCtx& slot = group_order_ctx_[group];
  if (slot.populated && slot.revision == memo_.Revision() &&
      slot.filter_version == grp.filter_version) {
    return slot.ctx;
  }
  slot.ctx = OrderDfsa::GroupContext{};
  PopulateOrderDfsaGroupContext(memo_, grp, /*plan_sc=*/nullptr, &slot.ctx);
  slot.revision = memo_.Revision();
  slot.filter_version = grp.filter_version;
  slot.populated = true;
  return slot.ctx;
}

uint32_t SearchEngine::InternExtraPropKey(const PP& properties) {
  const std::string raw = properties.Key();
  if (const auto it = extra_prop_keys_.find(raw);
      it != extra_prop_keys_.end()) {
    return it->second;
  }
  const uint32_t next_id = static_cast<uint32_t>(extra_prop_keys_.size() + 1U);
  extra_prop_keys_.emplace(raw, next_id);
  return next_id;
}

uint32_t SearchEngine::InternCtePropKey(
    const std::vector<plan_ir::CteId>& forced_inline_ctes) {
  if (forced_inline_ctes.empty()) {
    return 0;
  }
  std::string raw;
  raw.reserve(forced_inline_ctes.size() * 6U);
  for (size_t i = 0; i < forced_inline_ctes.size(); ++i) {
    if (i > 0) {
      raw.push_back(',');
    }
    AppendInteger(raw, forced_inline_ctes[i]);
  }
  if (const auto it = cte_prop_keys_.find(raw); it != cte_prop_keys_.end()) {
    return it->second;
  }
  const uint32_t next_id = static_cast<uint32_t>(cte_prop_keys_.size() + 1U);
  cte_prop_keys_.emplace(std::move(raw), next_id);
  return next_id;
}

SearchEngine::GroupPropKey SearchEngine::MakeGroupPropKey(
    GroupId group, const PP& props, uint32_t* raw_order_state,
    uint32_t* reduced_order_state) {
  group = memo_.FindGroup(group);
  uint32_t flags = 0;
  if (props.require_row_position) {
    flags |= 1U << 0U;
  }
  if (props.wait_for_write_intent) {
    flags |= 1U << 1U;
  }
  if (props.ordering_required) {
    flags |= 1U << 2U;
  }
  flags |= (static_cast<uint32_t>(props.access_method) & 0x3U) << 3U;
  flags |= (static_cast<uint32_t>(props.distribution) & 0x7U) << 5U;
  flags |= (static_cast<uint32_t>(props.transfer) & 0x3U) << 8U;
  flags |= (static_cast<uint32_t>(props.bag) & 0x3U) << 10U;

  GroupPropKey key{
      .group = group,
      .order_state = OrderDfsa::kAnyOrder,
      .extra_key_id = 0,
      .flags = flags,
      .cte_key_id = InternCtePropKey(props.forced_inline_ctes),
      .limit_hint = props.limit_hint,
      .distribution_key = props.distribution_key,
  };
  auto set_outs = [&](uint32_t raw_s, uint32_t red_s) {
    if (raw_order_state != nullptr) {
      *raw_order_state = raw_s;
    }
    if (reduced_order_state != nullptr) {
      *reduced_order_state = red_s;
    }
  };
  const auto parse_known_coll =
      [](std::string_view s) -> std::optional<Collation> {
    if (s.empty()) {
      return Collation::kBinary;
    }
    if (const auto parsed = CollationOfSpec(s)) {
      return CanonicalOrderCollation(*parsed);
    }
    return std::nullopt;
  };
  const auto fb_coll = parse_known_coll(props.collation);
  bool fallback = !fb_coll.has_value();
  if (!fallback) {
    for (size_t i = props.ordering.size(); i < props.sort_collations.size();
         ++i) {
      const auto tc = parse_known_coll(props.sort_collations[i]);
      if (!tc.has_value() || *tc != Collation::kBinary) {
        fallback = true;
        break;
      }
    }
  }
  if (!fallback && props.ordering.empty()) {
    if (*fb_coll != Collation::kBinary) {
      fallback = true;
    } else {
      set_outs(OrderDfsa::kAnyOrder, OrderDfsa::kAnyOrder);
      return key;
    }
  }
  if (!fallback && group < memo_.GroupCount()) {
    const Group& grp = memo_.Get(group);
    OrderAtom stack_buf[8];
    std::vector<OrderAtom> heap_buf;
    OrderAtom* dst = stack_buf;
    if (props.ordering.size() > std::size(stack_buf)) {
      heap_buf.resize(props.ordering.size());
      dst = heap_buf.data();
    }
    for (size_t i = 0; i < props.ordering.size(); ++i) {
      const auto cid = ResolveScopedOrSyntheticColumnId(
          memo_, props.ordering[i], &grp.relations);
      if (!cid.has_value()) {
        fallback = true;
        break;
      }
      const auto kc = i < props.sort_collations.size()
                          ? parse_known_coll(props.sort_collations[i])
                          : fb_coll;
      if (!kc.has_value()) {
        fallback = true;
        break;
      }
      const bool asc =
          i >= props.sort_ascending.size() || props.sort_ascending[i];
      const bool nf = (i < props.sort_nulls_first.size() &&
                       props.sort_nulls_first[i].has_value())
                          ? *props.sort_nulls_first[i]
                          : asc;
      dst[i] = OrderAtom{*cid, asc, nf, *kc};
    }
    if (!fallback) {
      const uint32_t raw_s = order_dfsa_.Intern(
          std::span<const OrderAtom>(dst, props.ordering.size()));
      if (raw_s == OrderDfsa::kOverflowState) {
        fallback = true;
      } else {
        auto& octx = EnsureGroupOrderContext(group);
        const uint32_t red_s = order_dfsa_.ReduceRequired(octx, raw_s);
        // Share/reduce cache entries via `red_s` (including `red_s ==
        // kAnyOrder` when `raw_s != kAnyOrder`) only when every projection in
        // the group keeps unambiguous identity pass-through columns for raw and
        // reduced keys, preserving exact collation, direction, and NULL-order
        // polarity. Unqualified requests also require the shadow walk even when
        // `red_s == raw_s` (except on pure leaf scans) so a shadowed bare name
        // like `Col("", "a")` cannot collide with `Col("t1", "a")` on `raw_s`.
        const bool same_state = (red_s == raw_s);
        const bool has_unqualified = rg::any_of(
            props.ordering, [](const Col& c) { return c.schema.empty(); });
        const bool all_plain_leaves =
            !grp.expressions.empty() &&
            rg::all_of(grp.expressions, [](const LE& e) {
              return e.operation == LO::kScan || e.operation == LO::kEmpty ||
                     e.operation == LO::kDummyScan;
            });
        bool share_hard = same_state && (!has_unqualified || all_plain_leaves);
        bool shadowed = false;
        if (!share_hard) {
          const auto raw_span =
              std::span<const OrderAtom>(dst, props.ordering.size());
          const auto red_span = order_dfsa_.Keys(red_s);
          std::vector<plan_ir::ColumnId> init_cids;
          std::vector<std::string_view> init_names;
          std::vector<std::string_view> init_quals;
          uint64_t init_unqual_mask = 0;
          bool init_ok = true;
          const auto add_init_cid = [&](plan_ir::ColumnId cid,
                                        bool unqualified) {
            if (!cid.Valid()) {
              init_ok = false;
              return;
            }
            for (size_t i = 0; i < init_cids.size(); ++i) {
              if (init_cids[i] == cid) {
                if (unqualified) {
                  init_unqual_mask |= (uint64_t{1} << i);
                }
                return;
              }
            }
            if (init_cids.size() >= 64U) {
              init_ok = false;
              return;
            }
            const auto* info = memo_.Columns().LookupColumn(cid);
            if (info == nullptr || info->name.empty()) {
              init_ok = false;
              return;
            }
            const size_t bit = init_cids.size();
            init_cids.push_back(cid);
            init_names.emplace_back(info->name);
            init_quals.emplace_back(info->qualifier);
            if (unqualified) {
              init_unqual_mask |= (uint64_t{1} << bit);
            }
          };
          for (size_t i = 0; i < raw_span.size() && init_ok; ++i) {
            add_init_cid(raw_span[i].column, props.ordering[i].schema.empty());
          }
          if (!same_state) {
            for (size_t i = 0; i < red_span.size() && init_ok; ++i) {
              add_init_cid(red_span[i].column, /*unqualified=*/true);
            }
          }
          if (init_ok && !init_cids.empty()) {
            const uint64_t init_mask =
                init_cids.size() == 64U
                    ? ~uint64_t{0}
                    : ((uint64_t{1} << init_cids.size()) - uint64_t{1});
            constexpr size_t kMaxWrapperDepth = 16;
            struct WalkFrame {
              GroupId g;
              size_t depth;
              uint64_t mask;
              uint64_t sibling_mask;
            };
            struct SeenMasks {
              uint64_t mask{0};
              uint64_t sibling_mask{0};
            };
            std::vector<WalkFrame> stack{{group, 0, init_mask, 0}};
            std::unordered_map<GroupId, SeenMasks> visited;
            visited.emplace(group, SeenMasks{init_mask, 0});
            const auto push_child = [&](GroupId raw_cg, size_t next_depth,
                                        uint64_t cmask, uint64_t csib) -> bool {
              if (cmask == 0 && csib == 0) {
                return true;
              }
              if (raw_cg >= memo_.GroupCount() ||
                  next_depth > kMaxWrapperDepth) {
                return false;
              }
              const GroupId cg = memo_.FindGroup(raw_cg);
              SeenMasks& sm = visited[cg];
              const uint64_t new_m = cmask & ~sm.mask;
              const uint64_t new_s = csib & ~sm.sibling_mask;
              if (new_m != 0 || new_s != 0) {
                sm.mask |= new_m;
                sm.sibling_mask |= new_s;
                stack.push_back(WalkFrame{cg, next_depth, new_m, new_s});
              }
              return true;
            };
            const auto cid_in_relations = [&](size_t bit,
                                              const StrVec& rels) -> bool {
              if (!init_quals[bit].empty()) {
                return Has(rels, init_quals[bit]);
              }
              const auto resolved = memo_.ResolveColumnId(
                  Col("", std::string(init_names[bit])), &rels);
              return resolved.has_value() && *resolved == init_cids[bit];
            };
            const auto name_hits_mask = [&](std::string_view name,
                                            uint64_t mask) -> bool {
              if (name.empty() || mask == 0) {
                return false;
              }
              for (uint64_t m = mask; m != 0; m &= (m - 1)) {
                const size_t bit = static_cast<size_t>(__builtin_ctzll(m));
                if (IdentifierEquals(name, init_names[bit])) {
                  return true;
                }
              }
              return false;
            };
            const auto all_bits = [&](uint64_t mask, auto&& pred) -> bool {
              for (uint64_t m = mask; m != 0; m &= (m - 1)) {
                const size_t bit = static_cast<size_t>(__builtin_ctzll(m));
                if (!pred(bit)) {
                  return false;
                }
              }
              return true;
            };
            share_hard = true;
            while (!stack.empty() && share_hard) {
              const WalkFrame wf = stack.back();
              stack.pop_back();
              const Group& cur_grp = memo_.Get(wf.g);
              for (const LE& e : cur_grp.expressions) {
                if (!share_hard) {
                  break;
                }
                const auto out_name_at = [&](size_t idx) -> std::string_view {
                  const NE& item = e.target_list[idx];
                  if (!item.name.empty()) {
                    return item.name;
                  }
                  if (idx < e.output_schema.ColumnCount() &&
                      !e.output_schema.GetColumn(idx).Name().name.empty()) {
                    return e.output_schema.GetColumn(idx).Name().name;
                  }
                  return IsCol(item.expression)
                             ? std::string_view(ColOf(item.expression).name)
                             : std::string_view{};
                };
                const auto target_preserves_id =
                    [&](plan_ir::ColumnId target_cid) -> bool {
                  for (size_t oi = 0; oi < e.target_list.size(); ++oi) {
                    const NE& out = e.target_list[oi];
                    if (!IsCol(out.expression)) {
                      continue;
                    }
                    const Col& src = ColOf(out.expression);
                    const std::string_view oname = out_name_at(oi);
                    if (!oname.empty() && !IdentifierEquals(oname, src.name)) {
                      continue;
                    }
                    const auto scid = ResolveScopedOrSyntheticColumnId(
                        memo_, src, &cur_grp.relations);
                    if (!scid.has_value() || *scid != target_cid) {
                      continue;
                    }
                    size_t name_hits = 0;
                    for (size_t oj = 0; oj < e.target_list.size(); ++oj) {
                      if (IdentifierEquals(out_name_at(oj), src.name)) {
                        ++name_hits;
                      }
                    }
                    if (name_hits == 1) {
                      return true;
                    }
                  }
                  return false;
                };
                const auto target_shadows_sibling = [&]() -> bool {
                  if (wf.sibling_mask == 0) {
                    return false;
                  }
                  for (size_t oi = 0; oi < e.target_list.size(); ++oi) {
                    if (name_hits_mask(out_name_at(oi), wf.sibling_mask)) {
                      shadowed = true;
                      return true;
                    }
                  }
                  return false;
                };
                const auto walk_left_only_join =
                    [&](GroupId raw_left, bool has_mark,
                        const Col& mark_col) -> bool {
                  if (raw_left >= memo_.GroupCount()) {
                    return false;
                  }
                  if (has_mark) {
                    const std::string_view mname =
                        mark_col.name.empty() ? std::string_view("__mark")
                                              : std::string_view(mark_col.name);
                    if (name_hits_mask(mname, wf.mask | wf.sibling_mask)) {
                      shadowed = true;
                      return false;
                    }
                  }
                  const Group& lgrp = memo_.Get(memo_.FindGroup(raw_left));
                  if (!all_bits(wf.mask, [&](size_t bit) {
                        return cid_in_relations(bit, lgrp.relations);
                      })) {
                    return false;
                  }
                  return push_child(raw_left, wf.depth + 1, wf.mask,
                                    wf.sibling_mask);
                };
                const auto walk_two_sided_join =
                    [&](GroupId raw_left, GroupId raw_right) -> bool {
                  if (raw_left >= memo_.GroupCount() ||
                      raw_right >= memo_.GroupCount()) {
                    return false;
                  }
                  const Group& lgrp = memo_.Get(memo_.FindGroup(raw_left));
                  const Group& rgrp = memo_.Get(memo_.FindGroup(raw_right));
                  uint64_t l_mask = 0;
                  uint64_t r_mask = 0;
                  if (!all_bits(wf.mask, [&](size_t bit) {
                        const bool in_l = cid_in_relations(bit, lgrp.relations);
                        const bool in_r = cid_in_relations(bit, rgrp.relations);
                        if (in_l == in_r) {
                          return false;
                        }
                        if (in_l) {
                          l_mask |= (uint64_t{1} << bit);
                        } else {
                          r_mask |= (uint64_t{1} << bit);
                        }
                        return true;
                      })) {
                    return false;
                  }
                  const uint64_t l_sib =
                      wf.sibling_mask | (r_mask & init_unqual_mask);
                  const uint64_t r_sib =
                      wf.sibling_mask | (l_mask & init_unqual_mask);
                  return push_child(raw_left, wf.depth + 1, l_mask, l_sib) &&
                         push_child(raw_right, wf.depth + 1, r_mask, r_sib);
                };
                switch (e.operation) {
                  case LO::kScan:
                  case LO::kEmpty:
                  case LO::kDummyScan:
                  case LO::kValues:
                  case LO::kVectorSearch:
                    break;
                  case LO::kProjection:
                    if (target_shadows_sibling() ||
                        !all_bits(wf.mask,
                                  [&](size_t bit) {
                                    return target_preserves_id(init_cids[bit]);
                                  }) ||
                        e.children.size() != 1 ||
                        !push_child(e.children[0], wf.depth + 1, wf.mask,
                                    wf.sibling_mask)) {
                      share_hard = false;
                    }
                    break;
                  case LO::kAggregation: {
                    if (e.children.size() != 1) {
                      share_hard = false;
                      break;
                    }
                    const auto& gkeys = e.grouping_sets.empty()
                                            ? e.partition_by
                                            : e.grouping_sets;
                    const bool has_any_agg =
                        rg::any_of(e.target_list, [](const NE& t) {
                          return rule_detail::ContainsAggregate(t.expression);
                        });
                    uint64_t child_mask = 0;
                    const bool agg_ok = all_bits(wf.mask, [&](size_t bit) {
                      const plan_ir::ColumnId target_cid = init_cids[bit];
                      if (const auto* tinfo =
                              memo_.Columns().LookupColumn(target_cid);
                          tinfo != nullptr && !tinfo->table_occ.Valid() &&
                          tinfo->qualifier.empty()) {
                        size_t hits = 0;
                        bool is_non_key = false;
                        for (size_t oi = 0; oi < e.target_list.size(); ++oi) {
                          const std::string_view oname = out_name_at(oi);
                          if (!oname.empty() &&
                              IdentifierEquals(oname, tinfo->name)) {
                            ++hits;
                            is_non_key = !(e.target_list[oi].expression &&
                                           IsCol(e.target_list[oi].expression));
                          }
                        }
                        if (hits != 1 || !is_non_key) {
                          return false;
                        }
                        if (rg::any_of(gkeys, [&](const Expr& gk) {
                              return IsCol(gk) &&
                                     IdentifierEquals(ColOf(gk).name,
                                                      tinfo->name);
                            })) {
                          return false;
                        }
                        if (e.output_schema.ColumnCount() > 0) {
                          size_t os_hits = 0;
                          for (size_t si = 0;
                               si < e.output_schema.ColumnCount(); ++si) {
                            if (IdentifierEquals(
                                    e.output_schema.GetColumn(si).Name().name,
                                    tinfo->name)) {
                              ++os_hits;
                            }
                          }
                          if (os_hits != 1) {
                            return false;
                          }
                        }
                        return true;
                      }
                      child_mask |= (uint64_t{1} << bit);
                      size_t gk_hits = 0;
                      std::string_view key_name;
                      for (const Expr& gk : gkeys) {
                        if (!IsCol(gk)) {
                          continue;
                        }
                        const Col& gcol = ColOf(gk);
                        const auto gcid =
                            memo_.ResolveColumnId(gcol, &cur_grp.relations);
                        if (gcid.has_value() && *gcid == target_cid) {
                          ++gk_hits;
                          key_name = gcol.name;
                        }
                      }
                      if (gk_hits != 1 || key_name.empty()) {
                        return false;
                      }
                      size_t gk_name_hits = 0;
                      for (const Expr& gk : gkeys) {
                        if (IsCol(gk) &&
                            IdentifierEquals(ColOf(gk).name, key_name)) {
                          ++gk_name_hits;
                        }
                      }
                      if (gk_name_hits != 1) {
                        return false;
                      }
                      if (!e.target_list.empty() && !has_any_agg) {
                        if (!target_preserves_id(target_cid)) {
                          return false;
                        }
                      } else {
                        size_t same_cid_hits = 0;
                        for (size_t oi = 0; oi < e.target_list.size(); ++oi) {
                          const NE& out = e.target_list[oi];
                          const std::string_view oname = out_name_at(oi);
                          if (IsCol(out.expression)) {
                            const Col& src = ColOf(out.expression);
                            const auto scid =
                                memo_.ResolveColumnId(src, &cur_grp.relations);
                            if (scid.has_value() && *scid == target_cid) {
                              if ((!oname.empty() &&
                                   !IdentifierEquals(oname, src.name)) ||
                                  ++same_cid_hits > 1) {
                                return false;
                              }
                              continue;
                            }
                          }
                          if (!oname.empty() &&
                              IdentifierEquals(oname, key_name)) {
                            return false;
                          }
                        }
                      }
                      if (e.output_schema.ColumnCount() > 0) {
                        size_t os_hits = 0;
                        for (size_t si = 0; si < e.output_schema.ColumnCount();
                             ++si) {
                          if (IdentifierEquals(
                                  e.output_schema.GetColumn(si).Name().name,
                                  key_name)) {
                            ++os_hits;
                          }
                        }
                        if (os_hits != 1) {
                          return false;
                        }
                      }
                      return true;
                    });
                    const bool gk_shadows_sibling =
                        wf.sibling_mask != 0 &&
                        rg::any_of(gkeys, [&](const Expr& gk) {
                          return IsCol(gk) && name_hits_mask(ColOf(gk).name,
                                                             wf.sibling_mask);
                        });
                    if (gk_shadows_sibling) {
                      shadowed = true;
                    }
                    if (target_shadows_sibling() || gk_shadows_sibling ||
                        !agg_ok ||
                        !push_child(e.children[0], wf.depth + 1, child_mask,
                                    wf.sibling_mask)) {
                      share_hard = false;
                    }
                    break;
                  }
                  case LO::kDistinct:
                    if ((!e.target_list.empty() &&
                         (target_shadows_sibling() ||
                          !all_bits(wf.mask,
                                    [&](size_t bit) {
                                      return target_preserves_id(
                                          init_cids[bit]);
                                    }))) ||
                        e.children.size() != 1 ||
                        !push_child(e.children[0], wf.depth + 1, wf.mask,
                                    wf.sibling_mask)) {
                      share_hard = false;
                    }
                    break;
                  case LO::kWindow: {
                    const bool win_collides =
                        rg::any_of(e.target_list, [&](const NE& out) {
                          return name_hits_mask(out.name,
                                                wf.mask | wf.sibling_mask);
                        });
                    if (win_collides) {
                      shadowed = true;
                    }
                    if (win_collides || e.children.size() != 1 ||
                        !push_child(e.children[0], wf.depth + 1, wf.mask,
                                    wf.sibling_mask)) {
                      share_hard = false;
                    }
                    break;
                  }
                  case LO::kSelection:
                  case LO::kLimit:
                  case LO::kSort:
                  case LO::kTopN:
                  case LO::kSample:
                  case LO::kCteProducer:
                    if (e.children.size() != 1 ||
                        !push_child(e.children[0], wf.depth + 1, wf.mask,
                                    wf.sibling_mask)) {
                      share_hard = false;
                    }
                    break;
                  case LO::kCteAnchor:
                    if (e.children.size() != 2 ||
                        !push_child(e.children[1], wf.depth + 1, wf.mask,
                                    wf.sibling_mask)) {
                      share_hard = false;
                    }
                    break;
                  case LO::kCteConsumer:
                    if (e.children.size() == 1) {
                      if (!e.table.empty() &&
                          e.children[0] < memo_.GroupCount()) {
                        const Group& pgrp =
                            memo_.Get(memo_.FindGroup(e.children[0]));
                        if (!all_bits(wf.mask, [&](size_t bit) {
                              return cid_in_relations(bit, pgrp.relations);
                            })) {
                          share_hard = false;
                          break;
                        }
                      }
                      if (!push_child(e.children[0], wf.depth + 1, wf.mask,
                                      wf.sibling_mask)) {
                        share_hard = false;
                      }
                    } else if (!e.children.empty()) {
                      share_hard = false;
                    }
                    break;
                  case LO::kSemiJoin:
                  case LO::kAntiJoin:
                    if (e.children.size() != 2 ||
                        !walk_left_only_join(e.children[0], /*has_mark=*/false,
                                             Col{})) {
                      share_hard = false;
                    }
                    break;
                  case LO::kJoin: {
                    if (e.children.size() != 2) {
                      share_hard = false;
                      break;
                    }
                    const bool is_left_only =
                        e.join_type < kJoinKindCount &&
                        (IsSemiOrAntiJoinKind(
                             static_cast<JoinKind>(e.join_type)) ||
                         static_cast<JoinKind>(e.join_type) == JoinKind::kMark);
                    if (is_left_only) {
                      share_hard = walk_left_only_join(
                          e.children[0],
                          static_cast<JoinKind>(e.join_type) == JoinKind::kMark,
                          e.mark_column);
                    } else {
                      share_hard =
                          walk_two_sided_join(e.children[0], e.children[1]);
                    }
                    break;
                  }
                  case LO::kOuterJoin:
                  case LO::kCrossJoin:
                    if (e.children.size() != 2 ||
                        !walk_two_sided_join(e.children[0], e.children[1])) {
                      share_hard = false;
                    }
                    break;
                  case LO::kApply: {
                    if (e.join_type >= kJoinKindCount || e.children.empty() ||
                        e.children.size() > 2) {
                      share_hard = false;
                      break;
                    }
                    const auto jk = static_cast<JoinKind>(e.join_type);
                    if (IsSemiOrAntiJoinKind(jk) || jk == JoinKind::kMark) {
                      share_hard = walk_left_only_join(
                          e.children[0], jk == JoinKind::kMark, e.mark_column);
                    } else if (e.children.size() == 2) {
                      share_hard =
                          walk_two_sided_join(e.children[0], e.children[1]);
                    } else {
                      share_hard = false;
                    }
                    break;
                  }
                  case LO::kUnion:
                  case LO::kUnionAll:
                  case LO::kIntersect:
                  case LO::kIntersectAll:
                  case LO::kExcept:
                  case LO::kExceptAll:
                  case LO::kUnnest:
                  case LO::kRecursiveCte:
                  case LO::kDerivedPlan:
                    share_hard = false;
                    break;
                }
              }
            }
          }
        }
        if (share_hard) {
          key.order_state = red_s;
          set_outs(raw_s, red_s);
          return key;
        }
        if (!has_unqualified && !shadowed) {
          key.order_state = raw_s;
          set_outs(raw_s, raw_s);
          return key;
        }
      }
    }
  }
  key.order_state = OrderDfsa::kOverflowState;
  key.extra_key_id = InternExtraPropKey(props);
  set_outs(OrderDfsa::kOverflowState, OrderDfsa::kOverflowState);
  return key;
}

bool SearchEngine::OrderSatisfiedByPlanCached(GroupId group, const Plan& plan,
                                              const PP& props,
                                              const std::vector<Expr>& req_ord,
                                              const std::vector<bool>& req_asc,
                                              uint32_t req_state) {
  if (!plan) {
    return false;
  }
  if (plan->NodeKind() == PlanKind::kEmpty) {
    return true;
  }
  if (OrderCollationFastPathSafe(*plan) &&
      plan->IsOrderedBy(req_ord, req_asc, props.sort_nulls_first) &&
      SatisfiesOrderingCollation(plan, props)) {
    return true;
  }
  group = memo_.FindGroup(group);
  const Group& grp = memo_.Get(group);
  const auto plan_preserves_req_cols = [&]() {
    for (const Col& col : props.ordering) {
      const auto cid =
          ResolveScopedOrSyntheticColumnId(memo_, col, &grp.relations);
      if (!cid.has_value() ||
          !PlanPreservesColumnIdentity(memo_, grp, *plan, col, *cid)) {
        return false;
      }
    }
    return true;
  };
  if (req_state == OrderDfsa::kAnyOrder) {
    return props.ordering.empty() || plan_preserves_req_cols();
  }
  if (req_state != OrderDfsa::kOverflowState) {
    if (!plan_preserves_req_cols()) {
      return false;
    }
    std::vector<OrderAtom> prov_atoms;
    (void)ExtractProvidedOrderAtoms(memo_, grp, *plan, &prov_atoms);
    const uint32_t prov_state = order_dfsa_.Intern(prov_atoms);
    if (prov_state != OrderDfsa::kOverflowState) {
      return order_dfsa_.Satisfies(EnsureGroupOrderContext(group), prov_state,
                                   req_state);
    }
  }
  return OrderSatisfiedByPlan(memo_, grp, plan, props, req_ord, req_asc);
}

size_t SearchEngine::LongestSatisfiedPrefixCached(
    GroupId group, const Plan& plan, const PP& props,
    const std::vector<Expr>& req_ord, const std::vector<bool>& req_asc,
    uint32_t req_state) {
  if (!plan || req_ord.empty()) {
    return 0;
  }
  group = memo_.FindGroup(group);
  const Group& grp = memo_.Get(group);
  size_t best_pfx = 0;
  bool dfsa_overflow = (req_state == OrderDfsa::kOverflowState);
  if (req_state != OrderDfsa::kOverflowState &&
      req_state != OrderDfsa::kAnyOrder) {
    std::vector<OrderAtom> prov_atoms;
    (void)ExtractProvidedOrderAtoms(memo_, grp, *plan, &prov_atoms);
    const uint32_t prov_state = order_dfsa_.Intern(prov_atoms);
    if (prov_state != OrderDfsa::kOverflowState) {
      best_pfx = order_dfsa_.LongestPrefix(EnsureGroupOrderContext(group),
                                           prov_state, req_state);
      for (size_t i = 0; i < best_pfx && i < props.ordering.size(); ++i) {
        const auto cid = ResolveScopedOrSyntheticColumnId(
            memo_, props.ordering[i], &grp.relations);
        if (!cid.has_value() ||
            !PlanPreservesColumnIdentity(memo_, grp, *plan, props.ordering[i],
                                         *cid)) {
          best_pfx = i;
          break;
        }
      }
    } else {
      dfsa_overflow = true;
    }
  }
  if (best_pfx < req_ord.size() && OrderCollationFastPathSafe(*plan)) {
    for (size_t k = req_ord.size(); k > best_pfx; --k) {
      PP pfx_props = props;
      TrimOrderProps(pfx_props, k);
      std::vector<Expr> pe(req_ord.begin(),
                           req_ord.begin() + static_cast<std::ptrdiff_t>(k));
      std::vector<bool> pa(req_asc.begin(),
                           req_asc.begin() + static_cast<std::ptrdiff_t>(k));
      if (plan->IsOrderedBy(pe, pa, pfx_props.sort_nulls_first) &&
          SatisfiesOrderingCollation(plan, pfx_props)) {
        best_pfx = k;
        break;
      }
    }
  } else if (dfsa_overflow) {
    for (size_t k = req_ord.size(); k > best_pfx; --k) {
      PP pfx_props = props;
      TrimOrderProps(pfx_props, k);
      std::vector<Expr> pe(req_ord.begin(),
                           req_ord.begin() + static_cast<std::ptrdiff_t>(k));
      std::vector<bool> pa(req_asc.begin(),
                           req_asc.begin() + static_cast<std::ptrdiff_t>(k));
      if (OrderSatisfiedByPlan(memo_, grp, plan, pfx_props, pe, pa)) {
        best_pfx = k;
        break;
      }
    }
  }
  return best_pfx;
}

std::optional<BestPlan> SearchEngine::RunColumbiaEngine(
    GroupId root_g, const PP* root_properties, const Implement* impl_ptr,
    const RuleContext* context_ptr) {
  constexpr double kInf = std::numeric_limits<double>::infinity();
  constexpr size_t kNoParent = std::numeric_limits<size_t>::max();
  const bool optimizing_mode = root_properties != nullptr &&
                               impl_ptr != nullptr && context_ptr != nullptr;
  RuleContext ctx =
      context_ptr != nullptr ? *context_ptr : RuleContext::Empty();
  std::unordered_map<plan_ir::CteId, ActiveCteState> active_ctes;
  if (ctx.active_ctes != nullptr) {
    active_ctes = *ctx.active_ctes;
  }
  ctx.active_ctes = &active_ctes;
  ::tinylamb::ScopedOrderDfsaCache scoped_order_dfsa(
      &ctx.stats_filter_cache, &order_dfsa_, &memo_, this,
      +[](void* self, GroupId gid) -> OrderDfsa::GroupContext& {
        return static_cast<SearchEngine*>(self)->EnsureGroupOrderContext(gid);
      });
  struct
      ScopedMemoRuleCtx {  // NOLINT(cppcoreguidelines-special-member-functions)
    Memo& m;
    RuleContext* prev;
    ~ScopedMemoRuleCtx() { m.SetActiveRuleContext(prev); }
  } scoped_memo_rc{memo_, memo_.ActiveRuleContext()};
  memo_.SetActiveRuleContext(&ctx);
  const int64_t deadline_ns = ThreadStatementDeadlineNs();

  const auto& all_rules = rules_->Rules();
  std::optional<size_t> comm_idx;
  for (size_t i = 0; i < all_rules.size(); ++i) {
    if (all_rules[i].Name() == "join_commutativity") {
      comm_idx = i;
      break;
    }
  }

  enum class TaskKind : uint8_t {
    kExploreGroup,
    kExploreExpr,
    kApplyRule,
    kOptimizeGroup,
    kOptimizeExpr,
    kOptimizeInputs,
  };
  struct SearchTask {
    TaskKind kind{TaskKind::kExploreGroup};
    GroupId group{kInvalidGroup};
    size_t idx{0};
    size_t rule_idx{0};
    uint64_t merge_epoch{0};
    bool is_dirty{false};
  };

  struct OptResult {
    std::optional<BestPlan> best;
    bool hit_cycle{false};
    bool pruned{false};
    double pruned_lb{0.0};
  };
  struct TaskItem {
    size_t expr_idx{0};
    std::vector<PP> child_props{};
    int promise{3};
    size_t left_rels{0};
    bool is_canon{false};
  };
  enum class Stage : uint8_t {
    kInit,
    kNextTask,
    kNextChild,
    kAfterEnforcerUnord,
    kAfterEnforcerPrefix,
    kFinalize,
  };
  struct OptFrame {
    GroupId g{kInvalidGroup};
    PP props{};
    double ub{kInf};
    bool is_root{false};
    size_t parent_idx{kNoParent};
    Stage stage{Stage::kInit};
    GroupPropKey key{};
    uint32_t req_order_state{OrderDfsa::kAnyOrder};
    uint32_t red_order_state{OrderDfsa::kAnyOrder};
    bool need_ord{false};
    std::vector<Expr> req_ord{};
    std::vector<bool> req_asc{};
    std::optional<BestPlan> best{};
    std::optional<PlanAlternative> best_alt{};
    bool best_alt_passthrough{false};
    double best_score{kInf};
    std::optional<BestPlan> over_ub_best{};
    double over_ub_score{kInf};
    double min_alt_startup{kInf};
    bool any_cycle{false};
    bool any_pruned{false};
    double min_pruned_lb{kInf};
    double min_skipped_lb{kInf};
    bool short_circuit_empty{false};
    bool enforcer_phase_done{false};
    std::vector<size_t> enforcer_prefix_lens{};
    size_t enforcer_prefix_idx{0};
    std::optional<GroupCardinality> gc{};
    std::vector<TaskItem> tasks{};
    size_t task_idx{0};
    size_t enqueued_expr_count{0};
    uint64_t observed_merge_epoch{0};
    bool needs_full_rebuild{false};
    size_t child_idx{0};
    LE active_expr{};
    std::vector<BestPlan> kids{};
    double ccost{0.0};
    double ccost_non_overridden{0.0};
    double cstartup_non_overridden{0.0};
    bool has_child_res{false};
    OptResult last_child_res{};
    bool cte_bound{false};
    plan_ir::CteId bound_cte_id{plan_ir::kInvalidCteId};
    std::optional<ActiveCteState> prev_cte_state{};
  };

  auto try_reduce_order_props = [&](GroupId g, const PP& src,
                                    uint32_t red_state, PP* out) -> bool {
    if (red_state == OrderDfsa::kOverflowState) {
      return false;
    }
    *out = src;
    if (red_state == OrderDfsa::kAnyOrder) {
      ClearOrdering(*out);
      return true;
    }
    const auto rkeys = order_dfsa_.Keys(red_state);
    const Group& rg_cur = memo_.Get(g);
    out->ordering.clear();
    out->sort_ascending.clear();
    out->sort_nulls_first.clear();
    out->sort_collations.clear();
    for (const OrderAtom& atom : rkeys) {
      bool matched = false;
      for (size_t oi = 0; oi < src.ordering.size(); ++oi) {
        const auto cid = ResolveScopedOrSyntheticColumnId(
            memo_, src.ordering[oi], &rg_cur.relations);
        if (cid.has_value() && *cid == atom.column) {
          out->ordering.push_back(src.ordering[oi]);
          out->sort_ascending.push_back(atom.ascending);
          out->sort_nulls_first.push_back(atom.nulls_first);
          out->sort_collations.emplace_back(
              atom.collation == Collation::kCaseInsensitive
                  ? CollationName(Collation::kCaseInsensitive)
                  : std::string_view{});
          matched = true;
          break;
        }
      }
      if (!matched) {
        return false;
      }
    }
    if (out->ordering.empty()) {
      return false;
    }
    out->collation = SummaryCollation(out->sort_collations);
    return true;
  };

  auto is_unconstrained_any_props = [](const PP& p) noexcept -> bool {
    return p.ordering.empty() && !p.ordering_required &&
           p.sort_collations.empty() && p.limit_hint == kMaxSize &&
           !p.require_row_position && p.access_method == AccessMethod::kAny &&
           p.distribution == Distribution::kAny &&
           p.transfer == TransferMode::kOff && p.bag == BagForm::kRows &&
           p.forced_inline_ctes.empty() &&
           (p.collation.empty() ||
            CollationOfSpec(p.collation) == Collation::kBinary);
  };

  auto is_unconstrained_any_ignoring_limit = [](const PP& p) noexcept -> bool {
    return p.ordering.empty() && !p.ordering_required &&
           p.sort_collations.empty() && !p.require_row_position &&
           p.access_method == AccessMethod::kAny &&
           p.distribution == Distribution::kAny &&
           p.transfer == TransferMode::kOff && p.bag == BagForm::kRows &&
           p.forced_inline_ctes.empty() &&
           (p.collation.empty() ||
            CollationOfSpec(p.collation) == Collation::kBinary);
  };

  auto is_leaf_group = [&](GroupId gid) -> bool {
    if (ctx.implementation_rules == nullptr || gid >= memo_.GroupCount()) {
      return false;
    }
    const Group& cg = memo_.Get(gid);
    return !cg.expressions.empty() &&
           rg::all_of(cg.expressions, [](const LE& ce) {
             return ce.children.empty() && ce.operation != LO::kCteConsumer;
           });
  };

  auto is_uncond_blocking_group = [&](GroupId gid) -> bool {
    if (ctx.implementation_rules == nullptr || gid >= memo_.GroupCount()) {
      return false;
    }
    const Group& cg = memo_.Get(gid);
    return !cg.expressions.empty() &&
           rg::all_of(cg.expressions, [](const LE& ce) {
             return ce.operation == LO::kWindow ||
                    (ce.operation == LO::kAggregation &&
                     ce.children.size() == 1 && ce.grouping_sets.empty() &&
                     ce.partition_by.empty() &&
                     (ce.predicate.has_value() || ce.target_list.size() != 1));
           });
  };

  auto lookup_child_startup_lb = [&](GroupId ch_g,
                                     const PP& ch_props) -> double {
    ch_g = memo_.FindGroup(ch_g);
    double lb = 0.0;
    const GroupPropKey ck = MakeGroupPropKey(ch_g, ch_props);
    if (const auto it = best_.find(ck);
        it != best_.end() && it->second.exact && it->second.best &&
        std::isfinite(it->second.best->startup_cost)) {
      lb = std::max(lb, it->second.best->startup_cost);
    }
    if (is_unconstrained_any_props(ch_props) &&
        ch_g < group_min_startup_lb_.size() &&
        std::isfinite(group_min_startup_lb_[ch_g])) {
      lb = std::max(lb, group_min_startup_lb_[ch_g]);
    } else if (ch_props.limit_hint != kMaxSize && ch_props.limit_hint != 0 &&
               is_unconstrained_any_ignoring_limit(ch_props)) {
      // Only reuse the unbounded startup LB on leaf groups (where child choice
      // cannot shift from a high-startup to a low-startup plan under LIMIT);
      // for unconditionally blocking groups (Window / keyless Agg without
      // MinMax override), every plan pays full child total cost before output.
      if (is_leaf_group(ch_g) && ch_g < group_min_startup_lb_.size() &&
          std::isfinite(group_min_startup_lb_[ch_g])) {
        lb = std::max(lb, group_min_startup_lb_[ch_g]);
      } else if (is_uncond_blocking_group(ch_g) &&
                 ch_g < group_min_lb_.size() &&
                 std::isfinite(group_min_lb_[ch_g])) {
        lb = std::max(lb, group_min_lb_[ch_g]);
      }
    }
    return std::max(0.0, lb);
  };

  auto lookup_child_lb = [&](GroupId ch_g, const PP& ch_props,
                             bool can_use_uncond_lb) -> double {
    ch_g = memo_.FindGroup(ch_g);
    if (ch_props.limit_hint != kMaxSize && ch_props.limit_hint != 0) {
      return can_use_uncond_lb ? lookup_child_startup_lb(ch_g, ch_props) : 0.0;
    }
    double lb = 0.0;
    bool found_exact_ordered = false;
    if (ch_props.limit_hint == kMaxSize) {
      const GroupPropKey ck = MakeGroupPropKey(ch_g, ch_props);
      if (const auto it = best_.find(ck); it != best_.end()) {
        const MemoizedBest& en = it->second;
        if (en.exact && en.best && std::isfinite(en.best->cost)) {
          lb = std::max(lb, en.best->cost);
          found_exact_ordered = !ch_props.ordering.empty();
        } else if (!en.exact &&
                   (ch_props.ordering.empty() || ch_props.ordering_required) &&
                   std::isfinite(en.failed_lower_bound)) {
          lb = std::max(lb, en.failed_lower_bound);
        }
      }
    }
    if (!found_exact_ordered && can_use_uncond_lb &&
        ch_props.limit_hint == kMaxSize &&
        ch_props.distribution == Distribution::kAny &&
        ch_props.transfer == TransferMode::kOff &&
        ch_props.bag == BagForm::kRows && ch_g < group_min_lb_.size() &&
        std::isfinite(group_min_lb_[ch_g])) {
      lb = std::max(lb, group_min_lb_[ch_g]);
    }
    return std::max(0.0, lb);
  };

  auto task_promise = [&](const LE& e,
                          const PP& req) -> std::pair<int, size_t> {
    size_t lrels = (!e.children.empty() && e.children[0] < memo_.GroupCount())
                       ? memo_.Get(e.children[0]).relations.size()
                       : 0;
    switch (e.operation) {
      case LO::kEmpty:
        return {0, 0};
      case LO::kDummyScan:
      case LO::kValues:
        return {1, 0};
      case LO::kScan:
      case LO::kDerivedPlan:
      case LO::kVectorSearch:
      case LO::kCteConsumer:
        return {req.access_method == AccessMethod::kPreferIndex ? 1 : 2, 0};
      case LO::kCteAnchor:
      case LO::kCteProducer:
      case LO::kLimit:
      case LO::kTopN:
      case LO::kSelection:
      case LO::kProjection:
      case LO::kAggregation:
      case LO::kSort:
      case LO::kDistinct:
      case LO::kWindow:
        return {3, lrels};
      case LO::kJoin:
      case LO::kOuterJoin:
      case LO::kSemiJoin:
      case LO::kAntiJoin: {
        constexpr size_t kJoinRankBias = size_t{1} << 20;
        const size_t inv_lrels = kJoinRankBias - std::min(lrels, kJoinRankBias);
        return {4, (e.predicate && *e.predicate)
                       ? inv_lrels
                       : (inv_lrels + kJoinRankBias + 1U)};
      }
      default:
        return {5, lrels};
    }
  };

  const size_t lim =
      optimize_step_limit_ != 0 ? optimize_step_limit_ : kDefaultMaxOptSteps;
  std::vector<SearchTask> task_stack;
  task_stack.reserve(128);
  std::vector<OptFrame> frames;
  frames.reserve(64);
  OptResult root_res{};

  auto is_group_explored = [&](GroupId g) -> bool {
    g = memo_.FindGroup(g);
    if (g >= group_explored_.size() || group_explored_[g] == 0) {
      return false;
    }
    const auto dit = dirty_children_.find(g);
    if (dit != dirty_children_.end() && !dit->second.empty()) {
      return false;
    }
    const auto nit = next_expression_.find(g);
    const size_t next_e = nit != next_expression_.end() ? nit->second : 0;
    return next_e >= memo_.Get(g).expressions.size();
  };

  auto push_explore_group = [&](GroupId g) {
    if (g == kInvalidGroup || budget_exhausted_ || explore_limit_reached_) {
      return;
    }
    task_stack.push_back(SearchTask{.kind = TaskKind::kExploreGroup,
                                    .group = memo_.FindGroup(g)});
  };

  auto erase_group_best = [&](GroupId gid) -> bool {
    bool cleared = EraseGroupBestEntries(gid);
    if (gid < group_min_lb_.size() && group_min_lb_[gid] > 0.0) {
      group_min_lb_[gid] = 0.0;
      cleared = true;
    }
    if (gid < group_min_startup_lb_.size() &&
        group_min_startup_lb_[gid] > 0.0) {
      group_min_startup_lb_[gid] = 0.0;
      cleared = true;
    }
    return cleared;
  };

  auto mark_active_frames_for_rebuild = [&](GroupId gid,
                                            bool only_if_progressed) {
    for (OptFrame& fr : frames) {
      if (fr.stage == Stage::kInit) {
        continue;
      }
      if (fr.g != gid && memo_.FindGroup(fr.g) != gid) {
        continue;
      }
      if (!only_if_progressed || fr.task_idx > 0 || fr.child_idx > 0 ||
          !fr.kids.empty() || fr.best.has_value() || fr.any_pruned ||
          fr.enforcer_phase_done) {
        fr.needs_full_rebuild = true;
      }
    }
  };

  auto invalidate_ancestors = [&](GroupId seed) {
    if (seed == kInvalidGroup || seed >= memo_.GroupCount()) {
      return;
    }
    std::vector<GroupId> queue;
    std::unordered_set<GroupId> visited;
    visited.insert(seed);
    queue.push_back(seed);
    for (size_t qi = 0; qi < queue.size(); ++qi) {
      const GroupId cur = queue[qi];
      for (GroupId raw_p : memo_.ParentUsers(cur)) {
        const GroupId p = memo_.FindGroup(raw_p);
        if (p == kInvalidGroup || p >= memo_.GroupCount() ||
            !visited.insert(p).second) {
          continue;
        }
        (void)erase_group_best(p);
        mark_active_frames_for_rebuild(p, /*only_if_progressed=*/true);
        queue.push_back(p);
      }
    }
  };

  auto drain_memo_events = [&]() {
    for (GroupId inv : memo_.DrainInvalidatedGroups()) {
      const GroupId cinv = memo_.FindGroup(inv);
      const bool was_explored =
          (inv < group_explored_.size() && group_explored_[inv] != 0) ||
          (cinv < group_explored_.size() && group_explored_[cinv] != 0);
      InvalidateGroupCaches(inv);
      if (cinv != inv) {
        next_expression_.erase(inv);
        dirty_children_.erase(inv);
        (void)erase_group_best(cinv);
      } else {
        next_expression_[cinv] = 0;
        if (!optimizing_mode || was_explored) {
          push_explore_group(cinv);
        }
      }
      mark_active_frames_for_rebuild(inv, /*only_if_progressed=*/false);
      if (cinv != inv) {
        mark_active_frames_for_rebuild(cinv, /*only_if_progressed=*/false);
      }
      invalidate_ancestors(cinv);
      if (cinv != inv) {
        invalidate_ancestors(inv);
      }
    }
    for (GroupId t : memo_.DrainTouchedGroups()) {
      const GroupId ct = memo_.FindGroup(t);
      // Push dependent parents BEFORE `ct` so LIFO explores `ct` first.
      for (GroupId p : memo_.Get(ct).logical_property_dependents) {
        const GroupId cp = memo_.FindGroup(p);
        if (next_expression_[cp] != 0) {
          dirty_children_[cp].insert(ct);
          push_explore_group(cp);
        }
      }
      // In optimizing mode (true top-down demand-driven search), newly created
      // derived groups stay unexplored until kOptimizeGroup actually demands
      // them (and they survive branch-and-bound pruning). Already-explored
      // groups that receive new expressions are re-queued so rules fire on the
      // new expressions, stale cached best_/lower-bounds for `ct` and all its
      // ancestors are invalidated, and any active frame for `ct` enqueues the
      // newly appended expressions before finalizing.
      if (!optimizing_mode) {
        push_explore_group(ct);
      } else if (ct < group_explored_.size() && group_explored_[ct] != 0) {
        const auto nit = next_expression_.find(ct);
        const size_t next_e = nit != next_expression_.end() ? nit->second : 0;
        if (next_e < memo_.Get(ct).expressions.size()) {
          (void)erase_group_best(ct);
          invalidate_ancestors(ct);
          push_explore_group(ct);
        }
      }
    }
  };

  auto stamp_raw_estimated_rows = [&](PlanBase* plan, double raw_rows,
                                      const std::vector<BestPlan>& kids) {
    if (plan == nullptr || !std::isfinite(raw_rows) || raw_rows < 0.0) {
      return;
    }
    plan->SetRawEstimatedRows(raw_rows);
    PlanBase* cur = plan;
    while (cur != nullptr) {
      PlanBase* next = nullptr;
      const PlanKind pk = cur->NodeKind();
      if (pk == PlanKind::kRelationRename) {
        next = static_cast<RelationRenamePlan*>(cur)->GetSource().get();
      } else if (pk == PlanKind::kSelection) {
        next = static_cast<SelectionPlan*>(cur)->Src().get();
      } else {
        break;
      }
      if (next == nullptr || next->RawEstimatedRows().has_value()) {
        break;
      }
      const bool is_kid = rg::any_of(
          kids, [&](const BestPlan& kp) { return kp.plan.get() == next; });
      if (is_kid) {
        break;
      }
      next->SetRawEstimatedRows(raw_rows);
      cur = next;
    }
  };

  auto row_preserving_child_raw =
      [](const LE& expr,
         const std::vector<BestPlan>& kids) -> std::optional<double> {
    const PlanBase* src = nullptr;
    switch (expr.operation) {
      case LO::kProjection:
      case LO::kSort:
      case LO::kCteProducer:
      case LO::kCteConsumer:
        if (kids.size() == 1 && kids[0].plan != nullptr) {
          src = kids[0].plan.get();
        }
        break;
      case LO::kCteAnchor:
        if (kids.size() == 2 && kids[1].plan != nullptr) {
          src = kids[1].plan.get();
        }
        break;
      default:
        break;
    }
    if (src == nullptr) {
      return std::nullopt;
    }
    const auto raw = src->RawEstimatedRows();
    return (raw.has_value() && std::isfinite(*raw) && *raw >= 0.0)
               ? raw
               : std::nullopt;
  };

  auto resolve_frame_group_card = [&](OptFrame& f, const Group& mg) -> size_t {
    f.gc = LookupCachedGroupCardinality(f.g);
    if (!f.gc && mg.preserves_base_cardinality && !mg.tag.empty() &&
        !mg.sample_barrier && !mg.branch_local && !mg.relations.empty()) {
      const GroupId base_g = memo_.FindGroup(mg.relations);
      if (base_g != kInvalidGroup && base_g != f.g) {
        const Group& bg = memo_.Get(base_g);
        const bool same_filter =
            mg.relations.size() > 1 ||
            (static_cast<bool>(mg.filter) == static_cast<bool>(bg.filter) &&
             (!mg.filter || mg.filter->ToString() == bg.filter->ToString()));
        if (same_filter) {
          if (auto bgc = LookupCachedGroupCardinality(base_g)) {
            bgc->filter_version = mg.filter_version;
            f.gc = *bgc;
            StoreGroupCardinality(f.g, *f.gc);
          }
        }
      }
    }
    if (!f.gc && rg::any_of(mg.expressions, [](const LE& e) {
          return e.operation == LO::kEmpty;
        })) {
      f.gc = GroupCardinality{.rows = 0.0,
                              .filter_version = mg.filter_version,
                              .overridden = false,
                              .raw_rows = 0.0};
      StoreGroupCardinality(f.g, *f.gc);
    }
    if (!f.gc) {
      if (const auto ov = LookupExternalCardinalityOverride(memo_, mg, ctx)) {
        std::optional<double> raw_leaf;
        if (ctx.implementation_rules != nullptr && !mg.expressions.empty()) {
          const size_t ov_idx =
              mg.expressions.size() > 1
                  ? PickCanonicalExprIndex(memo_, f.g, mg, ctx)
                  : 0;
          if (auto leaf_gc = ::tinylamb::EstimateLogicalLeafCardinality(
                  memo_, f.g, mg.expressions[ov_idx], ctx);
              leaf_gc && std::isfinite(leaf_gc->rows)) {
            raw_leaf = ClampLogicalRows(leaf_gc->rows, mg, false);
          }
        }
        f.gc = GroupCardinality{.rows = *ov,
                                .filter_version = mg.filter_version,
                                .overridden = true,
                                .raw_rows = raw_leaf};
        StoreGroupCardinality(f.g, *f.gc);
      }
    }
    const size_t canon_idx = (!f.gc && mg.expressions.size() > 1)
                                 ? PickCanonicalExprIndex(memo_, f.g, mg, ctx)
                                 : 0;
    if (!f.gc && ctx.implementation_rules != nullptr &&
        !mg.expressions.empty()) {
      if (auto leaf_gc = ::tinylamb::EstimateLogicalLeafCardinality(
              memo_, f.g, mg.expressions[canon_idx], ctx)) {
        const double raw_leaf = ClampLogicalRows(leaf_gc->rows, mg, false);
        if (const auto mult =
                LookupExternalTemplateMultiplier(memo_, mg, ctx)) {
          double scaled = leaf_gc->rows * *mult;
          if (mg.relations.size() == 1) {
            if (const auto sit = ctx.statistics.find(mg.relations[0]);
                sit != ctx.statistics.end() && sit->second != nullptr &&
                sit->second->IsMeasured()) {
              const size_t live_rows = sit->second->LiveRows();
              if (live_rows > 0) {
                scaled = std::min(scaled, static_cast<double>(live_rows));
              }
            }
          }
          leaf_gc->rows = scaled;
        }
        leaf_gc->rows = ClampLogicalRows(leaf_gc->rows, mg, false);
        leaf_gc->raw_rows = raw_leaf;
        f.gc = *leaf_gc;
        StoreGroupCardinality(f.g, *f.gc);
      }
    }
    return canon_idx;
  };

  auto enqueue_frame_tasks = [&](OptFrame& f, const Group& mg, size_t start_pos,
                                 size_t canon_idx, bool reorder_canon) {
    const size_t sort_begin = reorder_canon ? 0 : f.task_idx;
    const size_t first_idx =
        (reorder_canon && !f.gc.has_value()) ? canon_idx : 0;
    for (size_t pos = start_pos; pos < mg.expressions.size(); ++pos) {
      const size_t idx =
          reorder_canon
              ? ((pos == 0) ? first_idx : (pos <= first_idx ? pos - 1 : pos))
              : pos;
      const LE& e = mg.expressions[idx];
      auto base = RequiredChildProperties(e, f.props);
      if (base.size() != e.children.size()) {
        continue;
      }
      if (f.props.limit_hint != kMaxSize && f.props.limit_hint != 0 &&
          !base.empty()) {
        if (e.operation == LO::kSelection && e.children.size() == 1) {
          const double sel = EstimateSelectionLimitSelectivity(memo_, e, ctx);
          base[0].limit_hint = AttenuateLimitHint(
              f.props.limit_hint, sel, kDefaultSelectionLimitSelectivity);
        } else if (OneOf(e.operation, LO::kJoin, LO::kOuterJoin, LO::kSemiJoin,
                         LO::kAntiJoin) &&
                   e.children.size() == 2) {
          auto lookup_pre_cached_rows =
              [&](GroupId gid, bool allow_ce_cache) -> std::optional<double> {
            gid = memo_.FindGroup(gid);
            if (const auto gc = LookupCachedGroupCardinality(gid);
                gc.has_value()) {
              return (std::isfinite(gc->rows) && gc->rows > 0.0)
                         ? std::optional<double>(gc->rows)
                         : std::nullopt;
            }
            const Group& cg = memo_.Get(gid);
            if (const auto ov =
                    LookupExternalCardinalityOverride(memo_, cg, ctx);
                ov.has_value()) {
              return (std::isfinite(*ov) && *ov > 0.0)
                         ? std::optional<double>(*ov)
                         : std::nullopt;
            }
            if (allow_ce_cache && cg.tag.empty() && cg.relations.size() >= 2 &&
                ctx.ce_cache != nullptr &&
                rg::any_of(cg.expressions, [](const LE& ce) {
                  return ce.operation == LO::kJoin && ce.join_type == 0;
                })) {
              const JoinCeOutcome out = ::tinylamb::EvalCachedJoinCeAndLpBound(
                  *ctx.ce_cache, cg.rel_bits, /*want_ce=*/true,
                  /*want_lp=*/false);
              if (out.ce.source != JoinCeSource::kNone &&
                  std::isfinite(out.ce.rows) && out.ce.rows > 0.0) {
                return ClampLogicalRows(out.ce.rows, cg, false);
              }
            }
            if (cg.relations.size() == 1 &&
                ctx.implementation_rules != nullptr &&
                !cg.expressions.empty()) {
              if (const auto lgc = ::tinylamb::EstimateLogicalLeafCardinality(
                      memo_, gid, cg.expressions[0], ctx);
                  lgc.has_value() && std::isfinite(lgc->rows) &&
                  lgc->rows > 0.0) {
                return ClampLogicalRows(lgc->rows, cg, false);
              }
            }
            return std::nullopt;
          };
          auto estimate_side_row_bytes = [&](GroupId gid) -> double {
            const Group& cg = memo_.Get(memo_.FindGroup(gid));
            const auto& schemas = memo_.GetTableSchemas();
            size_t total = 0;
            bool any = false;
            for (const std::string& rel : cg.relations) {
              if (const auto sit = schemas.find(rel); sit != schemas.end()) {
                const std::string_view def_rel =
                    !rel.empty() ? std::string_view(rel) : sit->second.Name();
                const size_t rel_bytes = EstimateRowBytesForSchema(
                    ctx, sit->second, def_rel, 0, nullptr);
                total = (total > kMaxSize - rel_bytes) ? kMaxSize
                                                       : (total + rel_bytes);
                any = true;
              }
            }
            return static_cast<double>(any ? std::max<size_t>(16, total) : 64U);
          };
          const bool out_is_inner =
              e.operation == LO::kJoin && e.join_type == 0;
          const bool is_left_outer =
              e.operation == LO::kOuterJoin && e.join_type == 0;
          const bool is_right_outer =
              e.operation == LO::kOuterJoin && e.join_type == 1;
          const bool is_existence =
              OneOf(e.operation, LO::kSemiJoin, LO::kAntiJoin);
          const bool is_mark_left_ok =
              e.operation == LO::kJoin &&
              e.join_type == static_cast<uint8_t>(JoinKind::kMark) &&
              !e.mark_null_aware;
          const bool is_non_na_anti =
              e.operation == LO::kAntiJoin &&
              e.join_type != static_cast<uint8_t>(JoinKind::kNullAwareAnti);
          const bool has_pred = e.predicate && *e.predicate;
          if (out_is_inner || is_existence) {
            const std::optional<double> out_rows =
                f.gc.has_value()
                    ? ((std::isfinite(f.gc->rows) && f.gc->rows > 0.0)
                           ? std::optional<double>(f.gc->rows)
                           : std::nullopt)
                    : lookup_pre_cached_rows(f.g, out_is_inner);
            const std::optional<double> left_rows =
                out_rows.has_value()
                    ? lookup_pre_cached_rows(e.children[0],
                                             /*allow_ce_cache=*/true)
                    : std::nullopt;
            if (out_rows.has_value() && left_rows.has_value()) {
              const double sel =
                  QuantizeJoinLimitSelectivity(*out_rows / *left_rows);
              base[0].limit_hint = AttenuateLimitHint(
                  f.props.limit_hint, sel, kDefaultJoinLimitSelectivity);
            }
          }
          // Suppress finite limit_hint on any child that ProductPlan::BuildLeft
          // (or ForcesRightBuild for RIGHT OUTER) may fully consume as the
          // blocking hash-build side.
          if ((out_is_inner || is_left_outer) && has_pred &&
              base[0].limit_hint != kMaxSize) {
            const auto lr = lookup_pre_cached_rows(e.children[0], true);
            const auto rr = lookup_pre_cached_rows(e.children[1], true);
            if (!lr.has_value() || !rr.has_value() ||
                (*lr * estimate_side_row_bytes(e.children[0])) <=
                    (*rr * estimate_side_row_bytes(e.children[1]))) {
              base[0].limit_hint = kMaxSize;
            }
          } else if (is_right_outer && base[1].limit_hint != kMaxSize) {
            if (!has_pred) {
              base[1].limit_hint = kMaxSize;
            } else {
              const auto lr = lookup_pre_cached_rows(e.children[0], true);
              const auto rr = lookup_pre_cached_rows(e.children[1], true);
              if (!lr.has_value() || !rr.has_value() ||
                  (*rr * estimate_side_row_bytes(e.children[1])) <=
                      (*lr * estimate_side_row_bytes(e.children[0]))) {
                base[1].limit_hint = kMaxSize;
              }
            }
          } else if ((e.operation == LO::kSemiJoin || is_non_na_anti ||
                      is_mark_left_ok) &&
                     has_pred && base[0].limit_hint != kMaxSize) {
            const auto lr = lookup_pre_cached_rows(e.children[0], true);
            const auto rr = lookup_pre_cached_rows(e.children[1], true);
            if (lr.has_value() && rr.has_value() &&
                (*lr * 4.0 < *rr && *rr >= 256.0)) {
              base[0].limit_hint = kMaxSize;
            }
          }
        }
      }
      const auto [prom, lrels] = task_promise(e, f.props);
      bool pin_canon = reorder_canon && !f.gc.has_value() && idx == canon_idx;
      for (auto& cp :
           CandidateChildProps(memo_, f.g, e, std::move(base), ctx, f.props)) {
        f.tasks.push_back(TaskItem{.expr_idx = idx,
                                   .child_props = std::move(cp),
                                   .promise = prom,
                                   .left_rels = lrels,
                                   .is_canon = pin_canon});
        pin_canon = false;
      }
    }
    if (sort_begin < f.tasks.size()) {
      std::stable_sort(
          f.tasks.begin() + static_cast<std::ptrdiff_t>(sort_begin),
          f.tasks.end(), [](const TaskItem& a, const TaskItem& b) {
            if (a.is_canon != b.is_canon) {
              return a.is_canon;
            }
            if (a.promise != b.promise) {
              return a.promise < b.promise;
            }
            return a.left_rels < b.left_rels;
          });
    }
    f.enqueued_expr_count = mg.expressions.size();
    f.observed_merge_epoch = mg.merge_epoch;
  };

  // True top-down demand-driven pre-exploration predicate for optimizing_mode:
  // only pre-explore a direct child group `c` of `parent_expr` when a
  // multi-level transformation rule rooted at `parent_expr` inspects rewritten
  // expressions inside `c`. Plain inner/left/right join children of a join are
  // NOT pre-explored so `join_enumeration` fires top-down ONCE on the root of
  // each join component, and derived/pruned subtrees stay unexplored unless
  // demanded by `kOptimizeGroup` under the active upper bound `ub`.
  auto group_has_join_pre_explore_trigger = [&](auto&& self, GroupId gid,
                                                int depth) -> bool {
    gid = memo_.FindGroup(gid);
    if (gid == kInvalidGroup || gid >= memo_.GroupCount() || depth > 6) {
      return false;
    }
    const Group& grp = memo_.Get(gid);
    for (const LE& ce : grp.expressions) {
      if ((ce.operation == LO::kCteConsumer && ce.children.empty() &&
           ce.cte_id != plan_ir::kInvalidCteId) ||
          ce.operation == LO::kSemiJoin ||
          (ce.operation == LO::kOuterJoin && ce.join_type == 2) ||
          ce.operation == LO::kIntersect || ce.operation == LO::kExcept) {
        return true;
      }
      if (OneOf(ce.operation, LO::kJoin, LO::kOuterJoin, LO::kCrossJoin,
                LO::kAntiJoin, LO::kProjection)) {
        for (GroupId sub : ce.children) {
          if (sub != kInvalidGroup && memo_.FindGroup(sub) != gid &&
              self(self, sub, depth + 1)) {
            return true;
          }
        }
      }
    }
    return false;
  };
  auto child_needs_pre_explore = [&](const LE& parent_expr, GroupId c) -> bool {
    if (!optimizing_mode) {
      return true;
    }
    const Group& cg = memo_.Get(c);
    switch (parent_expr.operation) {
      case LO::kAggregation:
      case LO::kDistinct:
        return rg::any_of(cg.expressions, [](const LE& ce) {
          return !OneOf(ce.operation, LO::kValues, LO::kDummyScan, LO::kEmpty,
                        LO::kSort, LO::kLimit, LO::kTopN, LO::kWindow);
        });
      case LO::kProjection:
        return rg::any_of(cg.expressions, [](const LE& ce) {
          return OneOf(ce.operation, LO::kJoin, LO::kOuterJoin, LO::kSemiJoin,
                       LO::kAntiJoin, LO::kCrossJoin, LO::kCteConsumer,
                       LO::kProjection);
        });
      case LO::kJoin:
      case LO::kOuterJoin:
      case LO::kSemiJoin:
      case LO::kAntiJoin:
      case LO::kCrossJoin:
        return group_has_join_pre_explore_trigger(
            group_has_join_pre_explore_trigger, c, 0);
      default:
        return false;
    }
  };

  auto unbind_frame_cte = [&](OptFrame& fr) {
    if (!fr.cte_bound) {
      return;
    }
    if (fr.prev_cte_state.has_value()) {
      active_ctes[fr.bound_cte_id] = std::move(*fr.prev_cte_state);
    } else {
      active_ctes.erase(fr.bound_cte_id);
    }
    fr.cte_bound = false;
    fr.prev_cte_state.reset();
    fr.bound_cte_id = plan_ir::kInvalidCteId;
  };

  auto deliver_and_pop = [&](OptResult res) {
    unbind_frame_cte(frames.back());
    const size_t pidx = frames.back().parent_idx;
    frames.pop_back();
    if (pidx == kNoParent) {
      root_res = std::move(res);
    } else {
      frames[pidx].last_child_res = std::move(res);
      frames[pidx].has_child_res = true;
    }
  };

  auto push_child_opt = [&](size_t parent_fid, TaskKind resume_kind,
                            GroupId ch_g, PP ch_props, double ch_ub) {
    const size_t child_fid = frames.size();
    frames.push_back(OptFrame{.g = ch_g,
                              .props = std::move(ch_props),
                              .ub = ch_ub,
                              .is_root = false,
                              .parent_idx = parent_fid});
    task_stack.push_back(SearchTask{.kind = resume_kind, .idx = parent_fid});
    task_stack.push_back(
        SearchTask{.kind = TaskKind::kOptimizeGroup, .idx = child_fid});
  };

  // Tracks cost_breakdown for plans owned by `best_` so multi-way FreeJoin
  // alternatives can aggregate actual atom breakdowns instead of discarded
  // binary child join breakdowns.
  FlatHashMap<const PlanBase*, cost_model::PlanCost> plan_breakdowns;
  FlatHashMap<GroupId, bool> group_may_be_cyclic_cache;
  size_t cyclic_cache_rev = memo_.Revision();

  if (optimizing_mode) {
    frames.push_back(OptFrame{.g = root_g,
                              .props = *root_properties,
                              .ub = kInf,
                              .is_root = true,
                              .parent_idx = kNoParent});
    task_stack.push_back(
        SearchTask{.kind = TaskKind::kOptimizeGroup, .idx = 0});
  } else {
    push_explore_group(root_g);
  }

  size_t explore_pops = 0;
  size_t total_task_pops = 0;

  while (!task_stack.empty()) {
    if ((total_task_pops & 63U) == 0) {
      const bool canceled = SearchCanceledOrExpired(deadline_ns, active_txn_);
      const auto& pmb = ProcessMemoryBudget::Global();
      const size_t hard = pmb.RssHardLimit();
      const bool oom = hard > 0 && pmb.TotalUsed() >= hard;
      if (canceled || oom) {
        explore_limit_reached_ = true;
        if (optimizing_mode) {
          optimize_limit_reached_ = true;
          optimizing_.clear();
          return std::nullopt;
        }
        break;
      }
    } else if (active_txn_ != nullptr && active_txn_->txn_.IsCanceled()) {
      explore_limit_reached_ = true;
      if (optimizing_mode) {
        optimize_limit_reached_ = true;
        optimizing_.clear();
        return std::nullopt;
      }
      break;
    }
    ++total_task_pops;

    const SearchTask task = task_stack.back();
    task_stack.pop_back();

    switch (task.kind) {
      case TaskKind::kExploreGroup: {
        if (budget_exhausted_ || explore_limit_reached_) {
          break;
        }
        const GroupId raw_g = task.group;
        const GroupId g = memo_.FindGroup(raw_g);
        if (g == kInvalidGroup || g >= memo_.GroupCount()) {
          break;
        }
        std::unordered_set<GroupId> dirty;
        if (auto it = dirty_children_.find(raw_g);
            it != dirty_children_.end()) {
          dirty = std::move(it->second);
          dirty_children_.erase(it);
        }
        if (g != raw_g) {
          if (auto it = dirty_children_.find(g); it != dirty_children_.end()) {
            dirty.insert(it->second.begin(), it->second.end());
            dirty_children_.erase(it);
          }
        }
        const size_t expr_cnt = memo_.Get(g).expressions.size();
        const size_t prev_next = next_expression_[g];
        const bool already_explored =
            g < group_explored_.size() && group_explored_[g] != 0;
        if (already_explored && prev_next >= expr_cnt && dirty.empty()) {
          break;
        }
        if (explore_pops >= kMaxExploreSteps) {
          explore_limit_reached_ = true;
          break;
        }
        ++explore_pops;
        if (g >= group_explored_.size()) {
          group_explored_.resize(static_cast<size_t>(g) + 1, 0);
        }
        group_explored_[g] = 1;
        const uint64_t epoch = memo_.Get(g).merge_epoch;
        const size_t prior = std::min(prev_next, expr_cnt);
        next_expression_[g] = expr_cnt;

        // LIFO order: push own kExploreExpr tasks first, then unexplored
        // child kExploreGroup tasks on top so children are explored bottom-up
        // before multi-level parent rules fire.
        for (size_t i = expr_cnt; i > prior; --i) {
          task_stack.push_back(SearchTask{.kind = TaskKind::kExploreExpr,
                                          .group = g,
                                          .idx = i - 1,
                                          .merge_epoch = epoch,
                                          .is_dirty = false});
        }
        if (!dirty.empty()) {
          for (size_t i = prior; i > 0; --i) {
            const LE& e = memo_.Get(g).expressions[i - 1];
            if (rg::any_of(e.children, [&](GroupId c) {
                  return dirty.contains(c) ||
                         dirty.contains(memo_.FindGroup(c));
                })) {
              task_stack.push_back(SearchTask{.kind = TaskKind::kExploreExpr,
                                              .group = g,
                                              .idx = i - 1,
                                              .merge_epoch = epoch,
                                              .is_dirty = true});
            }
          }
        }
        std::vector<GroupId> child_groups;
        for (size_t ei = prior; ei < expr_cnt; ++ei) {
          const LE& pe = memo_.Get(g).expressions[ei];
          for (GroupId raw_c : pe.children) {
            if (raw_c == kInvalidGroup) {
              continue;
            }
            const GroupId c = memo_.FindGroup(raw_c);
            if (c == g || c >= memo_.GroupCount()) {
              continue;
            }
            if (!is_group_explored(c) && child_needs_pre_explore(pe, c) &&
                !Has(child_groups, c)) {
              child_groups.push_back(c);
            }
          }
        }
        for (size_t ci = child_groups.size(); ci > 0; --ci) {
          push_explore_group(child_groups[ci - 1]);
        }
        break;
      }
      case TaskKind::kExploreExpr: {
        if (budget_exhausted_ || explore_limit_reached_) {
          break;
        }
        const GroupId g = memo_.FindGroup(task.group);
        if (g != task.group || g >= memo_.GroupCount()) {
          break;
        }
        const Group& grp = memo_.Get(g);
        if (grp.merge_epoch != task.merge_epoch ||
            task.idx >= grp.expressions.size()) {
          break;
        }
        const LO op = grp.expressions[task.idx].operation;
        const auto& rule_indices = rules_->IndicesFor(op);
        if (rule_indices.size() <= 1) {
          for (size_t ri : rule_indices) {
            if (!task.is_dirty && memo_.IsRuleApplied(g, task.idx, ri)) {
              continue;
            }
            task_stack.push_back(SearchTask{.kind = TaskKind::kApplyRule,
                                            .group = g,
                                            .idx = task.idx,
                                            .rule_idx = ri,
                                            .merge_epoch = task.merge_epoch,
                                            .is_dirty = task.is_dirty});
          }
          break;
        }
        std::vector<size_t> ordered;
        ordered.reserve(rule_indices.size());
        for (size_t ri : rule_indices) {
          if (!task.is_dirty && memo_.IsRuleApplied(g, task.idx, ri)) {
            continue;
          }
          ordered.push_back(ri);
        }
        // Push lowest promise first so highest promise pops first (LIFO); on
        // equal promise, push larger rule index first so earlier registration
        // order pops first.
        rg::sort(ordered, [&](size_t a, size_t b) {
          const int pa = RulePromise(all_rules[a].Name());
          const int pb = RulePromise(all_rules[b].Name());
          if (pa != pb) {
            return pa < pb;
          }
          return a > b;
        });
        for (size_t ri : ordered) {
          task_stack.push_back(SearchTask{.kind = TaskKind::kApplyRule,
                                          .group = g,
                                          .idx = task.idx,
                                          .rule_idx = ri,
                                          .merge_epoch = task.merge_epoch,
                                          .is_dirty = task.is_dirty});
        }
        break;
      }
      case TaskKind::kApplyRule: {
        if (budget_exhausted_ || explore_limit_reached_) {
          break;
        }
        const GroupId g = memo_.FindGroup(task.group);
        if (g != task.group || g >= memo_.GroupCount()) {
          break;
        }
        const Group& gg = memo_.Get(g);
        if (gg.merge_epoch != task.merge_epoch ||
            task.idx >= gg.expressions.size()) {
          break;
        }
        const size_t ei = task.idx;
        const size_t ri = task.rule_idx;
        if (!task.is_dirty && memo_.IsRuleApplied(g, ei, ri)) {
          break;
        }
        const LE e = gg.expressions[ei];
        const Rule& rule = all_rules[ri];
        const std::string_view rname = rule.Name();
        const bool is_join = e.operation == LO::kJoin;
        const bool is_join_op =
            OneOf(e.operation, LO::kJoin, LO::kOuterJoin, LO::kSemiJoin,
                  LO::kAntiJoin, LO::kCrossJoin);
        if (is_join_op) {
          if (rname == "join_enumeration") {
            if (memo_.JoinEnumerationClaimed(g) || gg.branch_local ||
                gg.sample_barrier || gg.filter != nullptr ||
                gg.tag.starts_with("cdc_sub:") ||
                gg.tag.starts_with("join-project-join:") ||
                (gg.relations.size() < 3 &&
                 !OneOf(e.operation, LO::kSemiJoin, LO::kAntiJoin))) {
              break;
            }
          } else if (is_join) {
            if ((memo_.JoinEnumerationClaimed(g) ||
                 gg.tag.starts_with("join-project-join:")) &&
                rname == "join_commutativity") {
              break;
            }
          }
        }
        const size_t active_budget =
            effective_step_budget_ != 0 ? effective_step_budget_ : step_budget_;
        if (active_budget != 0 && steps_ >= active_budget) {
          budget_exhausted_ = true;
          break;
        }
        if (steps_ >= kMaxExploreRuleSteps) {
          explore_limit_reached_ = true;
          break;
        }
        ++steps_;
        if (rule_stats_) {
          ++rule_attempt_counts_[rule.Name()];
        }
        const size_t rev_before = memo_.Revision();
        const uint64_t merge_before = gg.merge_epoch;
        const size_t e_before = gg.expressions.size();
        const auto t0 = rule_stats_ ? std::chrono::steady_clock::now()
                                    : std::chrono::steady_clock::time_point{};
        const bool ok =
            RunGuarded("rule", rule.Name(), &rule_failure_count_, [&] {
              if (rule.Apply(memo_, g, e)) {
                applied_rules_.insert(rule.Name());
              }
            });
        if (ok && rule_stats_) {
          rule_attempt_nanos_[rule.Name()] += static_cast<uint64_t>(
              std::chrono::duration_cast<std::chrono::nanoseconds>(
                  std::chrono::steady_clock::now() - t0)
                  .count());
        }
        const bool still_valid =
            memo_.FindGroup(g) == g &&
            (memo_.Revision() == rev_before ||
             (ei < memo_.Get(g).expressions.size() &&
              memo_.Get(g).expressions[ei].StructurallyEquals(e)));
        if (ok && still_valid) {
          memo_.MarkRuleApplied(g, ei, ri);
          if (memo_.Get(g).merge_epoch == merge_before) {
            const size_t e_after = memo_.Get(g).expressions.size();
            for (size_t ne = e_before; ne < e_after; ++ne) {
              const LE& ne_expr = memo_.Get(g).expressions[ne];
              if (ne_expr.operation != LO::kJoin) {
                continue;
              }
              if (comm_idx && ri == *comm_idx && ne_expr.children.size() == 2 &&
                  e.children.size() == 2 &&
                  ne_expr.children[0] == e.children[1] &&
                  ne_expr.children[1] == e.children[0]) {
                memo_.MarkRuleApplied(g, ne, *comm_idx);
              }
            }
          }
        }
        drain_memo_events();
        break;
      }
      case TaskKind::kOptimizeGroup: {
        const size_t cur_idx = task.idx;
        const Stage stage = frames[cur_idx].stage;
        if (stage == Stage::kInit) {
          GroupId g = memo_.FindGroup(frames[cur_idx].g);
          frames[cur_idx].g = g;
          if (!budget_exhausted_ && !explore_limit_reached_ &&
              !is_group_explored(g)) {
            task_stack.push_back(
                SearchTask{.kind = TaskKind::kOptimizeGroup, .idx = cur_idx});
            push_explore_group(g);
            break;
          }
          OptFrame& f = frames[cur_idx];
          uint32_t raw_ord_state = OrderDfsa::kAnyOrder;
          uint32_t red_ord_state = OrderDfsa::kAnyOrder;
          f.key =
              MakeGroupPropKey(f.g, f.props, &raw_ord_state, &red_ord_state);
          f.req_order_state = (red_ord_state == OrderDfsa::kAnyOrder &&
                               f.key.order_state == OrderDfsa::kAnyOrder)
                                  ? OrderDfsa::kAnyOrder
                                  : raw_ord_state;
          f.red_order_state = red_ord_state;
          if (!f.props.ordering_required && !f.props.ordering.empty() &&
              red_ord_state != OrderDfsa::kOverflowState &&
              red_ord_state != raw_ord_state) {
            PP canon;
            if (try_reduce_order_props(f.g, f.props, red_ord_state, &canon)) {
              f.props = std::move(canon);
              f.req_order_state = red_ord_state;
            }
          }
          if (const auto it = best_.find(f.key); it != best_.end()) {
            const MemoizedBest& en = it->second;
            if (branch_and_bound_active_ && std::isfinite(f.ub) &&
                (en.exact ? (en.best &&
                             ScoreForLimitProps(
                                 en.best->cost, en.best->startup_cost,
                                 en.best->estimated_rows, f.props) >= f.ub)
                          : f.ub <= en.failed_lower_bound)) {
              ++pruned_branches_;
              const double lb =
                  en.exact
                      ? ScoreForLimitProps(en.best->cost, en.best->startup_cost,
                                           en.best->estimated_rows, f.props)
                      : en.failed_lower_bound;
              deliver_and_pop(OptResult{
                  .best = std::nullopt, .pruned = true, .pruned_lb = lb});
              break;
            }
            if (en.exact) {
              deliver_and_pop(OptResult{.best = en.best});
              break;
            }
          }
          if (branch_and_bound_active_ && std::isfinite(f.ub) &&
              (ctx.implementation_rules != nullptr ||
               f.props.ordering.empty())) {
            const double uncond_lb =
                f.props.limit_hint == kMaxSize
                    ? lookup_child_lb(f.g, f.props,
                                      ctx.implementation_rules != nullptr)
                    : ((ctx.implementation_rules != nullptr &&
                        f.props.limit_hint != 0)
                           ? lookup_child_startup_lb(f.g, f.props)
                           : 0.0);
            if (uncond_lb >= f.ub) {
              ++pruned_branches_;
              deliver_and_pop(OptResult{.best = std::nullopt,
                                        .pruned = true,
                                        .pruned_lb = uncond_lb});
              break;
            }
          }
          if (!optimizing_.emplace(f.key, uint8_t{1}).second) {
            deliver_and_pop(OptResult{.best = std::nullopt, .hit_cycle = true});
            break;
          }
          if (optimize_steps_ >= lim) {
            optimize_limit_reached_ = true;
            optimizing_.erase(f.key);
            deliver_and_pop(OptResult{});
            break;
          }
          ++optimize_steps_;

          f.need_ord = !f.props.ordering.empty();
          f.req_ord = OrderingExprs(f.props.ordering);
          f.req_asc = f.props.sort_ascending.empty()
                          ? std::vector<bool>(f.req_ord.size(), true)
                          : f.props.sort_ascending;
          memo_.EnsureLogicalProperties(f.g);
          const Group& mg = memo_.Get(f.g);
          const size_t canon_idx = resolve_frame_group_card(f, mg);
          enqueue_frame_tasks(f, mg, 0, canon_idx, /*reorder_canon=*/true);
          f.stage = Stage::kNextTask;
          task_stack.push_back(
              SearchTask{.kind = TaskKind::kOptimizeExpr, .idx = cur_idx});
          break;
        }
        auto consider_enforcer = [&](OptFrame& f, const BestPlan& base_bp,
                                     size_t prefix_len) {
          if (!base_bp.plan) {
            return;
          }
          if (base_bp.plan->NodeKind() == PlanKind::kEmpty ||
              OrderSatisfiedByPlanCached(f.g, base_bp.plan, f.props, f.req_ord,
                                         f.req_asc, f.req_order_state)) {
            const double base_score =
                ScoreForLimitProps(base_bp.cost, base_bp.startup_cost,
                                   base_bp.estimated_rows, f.props);
            if (!std::isfinite(base_score)) {
              return;
            }
            if (branch_and_bound_active_ && std::isfinite(f.ub) &&
                base_score >= f.ub) {
              ++pruned_branches_;
              f.any_pruned = true;
              f.min_pruned_lb = std::min(f.min_pruned_lb, base_score);
              return;
            }
            if (!f.best || base_score < f.best_score) {
              f.best_score = base_score;
              f.best = BestPlan{.plan = base_bp.plan,
                                .cost = base_bp.cost,
                                .estimated_rows = base_bp.estimated_rows,
                                .children_cost = base_bp.children_cost,
                                .group = f.g,
                                .expression_index = base_bp.expression_index,
                                .startup_cost = base_bp.startup_cost,
                                .cost_breakdown = base_bp.cost_breakdown};
              if (f.is_root) {
                f.best_alt_passthrough = true;
                f.best_alt =
                    PlanAlternative{.plan = base_bp.plan,
                                    .local_cost = 0.0,
                                    .estimated_rows = base_bp.estimated_rows,
                                    .rule_name = "order_enforcer_elided",
                                    .startup_cost = base_bp.startup_cost,
                                    .has_startup_cost = true};
              }
            }
            return;
          }
          const PP* enf_props = &f.props;
          const std::vector<Expr>* enf_ord = &f.req_ord;
          const std::vector<bool>* enf_asc = &f.req_asc;
          size_t eff_prefix_len = prefix_len;
          PP red_props;
          std::vector<Expr> red_ord;
          std::vector<bool> red_asc;
          if (f.props.ordering_required &&
              f.red_order_state != OrderDfsa::kOverflowState &&
              f.red_order_state != OrderDfsa::kAnyOrder &&
              f.red_order_state != f.req_order_state &&
              try_reduce_order_props(f.g, f.props, f.red_order_state,
                                     &red_props) &&
              red_props.ordering.size() < f.props.ordering.size()) {
            const Group& fgrp = memo_.Get(f.g);
            const auto preserves_all = [&](const std::vector<Col>& cols) {
              return rg::all_of(cols, [&](const Col& c) {
                const auto cid =
                    ResolveScopedOrSyntheticColumnId(memo_, c, &fgrp.relations);
                return cid.has_value() &&
                       PlanPreservesColumnIdentity(memo_, fgrp, *base_bp.plan,
                                                   c, *cid);
              });
            };
            if (preserves_all(f.props.ordering) &&
                preserves_all(red_props.ordering)) {
              red_ord = OrderingExprs(red_props.ordering);
              red_asc = red_props.sort_ascending.empty()
                            ? std::vector<bool>(red_ord.size(), true)
                            : red_props.sort_ascending;
              if (AllSortKeysResolvable(base_bp.plan->GetSchema(), red_ord)) {
                enf_props = &red_props;
                enf_ord = &red_ord;
                enf_asc = &red_asc;
                eff_prefix_len =
                    red_ord.size() >= 2
                        ? std::min(red_ord.size() - 1,
                                   LongestSatisfiedPrefixCached(
                                       f.g, base_bp.plan, red_props, red_ord,
                                       red_asc, f.red_order_state))
                        : 0;
              }
            }
          }
          if (!AllSortKeysResolvable(base_bp.plan->GetSchema(), *enf_ord)) {
            return;
          }
          const double rows = std::isfinite(base_bp.estimated_rows)
                                  ? std::max(0.0, base_bp.estimated_rows)
                                  : 0.0;
          const size_t def_mem = DefaultPlannerOperatorMemoryBudgetBytes(
              ctx.concurrent_blocking_ops);
          const MemoryBudget sb = EffectiveMemoryBudget(
              ctx, base_bp.plan->GetSchema(), def_mem, 64);
          std::vector<SortKey> enforcer_keys =
              BuildEnforcerKeys(*enf_ord, *enf_asc, *enf_props);
          Plan wrapped;
          cost_model::PlanCost sort_bd{};
          double sort_cost = 0.0;
          double enforcer_startup = 0.0;
          bool is_inc_sort = false;
          const char* rule_name = "sort_enforcer";
          std::vector<Expression> pfx_exprs;
          if (eff_prefix_len > 0 && eff_prefix_len < enforcer_keys.size()) {
            pfx_exprs.reserve(eff_prefix_len);
            for (size_t i = 0; i < eff_prefix_len; ++i) {
              pfx_exprs.push_back(enforcer_keys[i].expression);
            }
          }
          if (!pfx_exprs.empty() &&
              lowering_admission::CanLowerIncrementalSortPrefix(
                  base_bp.plan->GetSchema(), pfx_exprs)) {
            std::vector<SortKey> pfx_keys(
                enforcer_keys.begin(),
                enforcer_keys.begin() +
                    static_cast<std::ptrdiff_t>(eff_prefix_len));
            std::vector<SortKey> sfx_keys(
                enforcer_keys.begin() +
                    static_cast<std::ptrdiff_t>(eff_prefix_len),
                enforcer_keys.end());
            PP pfx_props = *enf_props;
            TrimOrderProps(pfx_props, eff_prefix_len);
            std::vector<bool> pfx_asc(
                enf_asc->begin(),
                enf_asc->begin() + static_cast<std::ptrdiff_t>(eff_prefix_len));
            const bool direct_prefix_ok =
                OrderCollationFastPathSafe(*base_bp.plan) &&
                base_bp.plan->IsOrderedBy(pfx_exprs, pfx_asc,
                                          pfx_props.sort_nulls_first) &&
                SatisfiesOrderingCollation(base_bp.plan, pfx_props);
            const bool prefix_proven_by_planner = !direct_prefix_ok;
            const Schema& isc = base_bp.plan->GetSchema();
            const TableStatistics& ist = base_bp.plan->GetStats();
            const double raw_groups =
                ist.Rows() > 0
                    ? plan_detail::EstimateDistinctExprs(ist, isc, pfx_exprs)
                    : 1.0;
            const double groups =
                (std::isfinite(raw_groups) && raw_groups > 0.0)
                    ? std::clamp(raw_groups, 1.0, std::max(1.0, rows))
                    : 1.0;
            sort_bd = ::tinylamb::EstimateIncrementalSortPlanCost(rows, groups,
                                                                  isc, ctx, sb);
            sort_cost = sort_bd.total;
            const double base_run =
                std::max(0.0, base_bp.cost - base_bp.startup_cost);
            enforcer_startup =
                base_bp.startup_cost + (base_run / groups) + sort_bd.startup;
            is_inc_sort = true;
            wrapped = std::make_shared<IncrementalSortPlan>(
                base_bp.plan, std::move(pfx_keys), std::move(sfx_keys),
                prefix_proven_by_planner);
            rule_name = "incremental_sort_enforcer";
          } else {
            sort_bd =
                EstimateSortPlanCost(rows, base_bp.plan->GetSchema(), ctx, sb);
            sort_cost = sort_bd.total;
            SortMemoryPolicy mp;
            mp.memory_budget_bytes =
                EffectiveOperatorMemoryBudgetBytes(ctx, def_mem);
            mp.estimated_row_bytes =
                EffectiveEstimatedRowBytes(ctx, base_bp.plan->GetSchema(), 64);
            wrapped =
                MakeSortPlan(base_bp.plan, std::move(enforcer_keys), rows, mp);
          }
          const double total_cost = base_bp.cost + sort_cost;
          if (!std::isfinite(total_cost)) {
            return;
          }
          if (!is_inc_sort) {
            enforcer_startup = total_cost;
          } else {
            enforcer_startup = std::clamp(enforcer_startup, 0.0, total_cost);
          }
          cost_model::PlanCost enf_bd = base_bp.cost_breakdown + sort_bd;
          enf_bd.startup = enforcer_startup;
          enf_bd.total = total_cost;
          if (!enf_bd.IsFinite()) {
            return;
          }
          const double enforcer_score = ScoreForLimitProps(
              total_cost, enforcer_startup, base_bp.estimated_rows, f.props);
          if (!std::isfinite(enforcer_score)) {
            return;
          }
          if (branch_and_bound_active_ && std::isfinite(f.ub) &&
              enforcer_score >= f.ub) {
            ++pruned_branches_;
            f.any_pruned = true;
            f.min_pruned_lb = std::min(f.min_pruned_lb, enforcer_score);
            return;
          }
          if (!f.best || enforcer_score < f.best_score) {
            f.best_score = enforcer_score;
            if (const auto base_raw = base_bp.plan->RawEstimatedRows()) {
              wrapped->SetRawEstimatedRows(*base_raw);
            } else if (f.gc && f.gc->raw_rows.has_value()) {
              wrapped->SetRawEstimatedRows(*f.gc->raw_rows);
            }
            if (!f.is_root) {
              PlanExplainInfo einfo{
                  .rule_name = rule_name,
                  .physical_operator = PhysOpName(wrapped),
                  .required_properties = FormatProps(f.props),
                  .provided_properties = FormatProps(f.props),
                  .local_cost = sort_cost,
                  .cumulative_cost = total_cost,
                  .estimated_rows = base_bp.estimated_rows,
              };
              wrapped->SetExplainInfo(std::move(einfo));
            }
            f.best = BestPlan{.plan = wrapped,
                              .cost = total_cost,
                              .estimated_rows = base_bp.estimated_rows,
                              .children_cost = base_bp.cost,
                              .group = f.g,
                              .expression_index = base_bp.expression_index,
                              .startup_cost = enforcer_startup,
                              .cost_breakdown = enf_bd};
            if (f.is_root) {
              f.best_alt_passthrough = false;
              f.best_alt =
                  PlanAlternative{.plan = std::move(wrapped),
                                  .local_cost = sort_cost,
                                  .estimated_rows = base_bp.estimated_rows,
                                  .rule_name = rule_name,
                                  .startup_cost = enforcer_startup,
                                  .has_startup_cost = true,
                                  .cost_breakdown = sort_bd};
            }
          }
        };

        if (stage == Stage::kAfterEnforcerUnord) {
          OptFrame& f = frames[cur_idx];
          const GroupId canon_g = memo_.FindGroup(f.g);
          if (!optimize_limit_reached_ &&
              (f.needs_full_rebuild || canon_g != f.g ||
               memo_.Get(canon_g).merge_epoch != f.observed_merge_epoch ||
               (!f.short_circuit_empty &&
                memo_.Get(canon_g).expressions.size() >
                    f.enqueued_expr_count))) {
            f.has_child_res = false;
            f.enforcer_phase_done = false;
            f.enforcer_prefix_lens.clear();
            f.enforcer_prefix_idx = 0;
            f.stage = Stage::kNextTask;
            task_stack.push_back(
                SearchTask{.kind = TaskKind::kOptimizeExpr, .idx = cur_idx});
            break;
          }
          bool unord_pruned_full = false;
          if (f.has_child_res) {
            f.has_child_res = false;
            f.any_cycle |= f.last_child_res.hit_cycle;
            if (f.last_child_res.pruned) {
              f.any_pruned = true;
              const double clb = std::isfinite(f.last_child_res.pruned_lb)
                                     ? f.last_child_res.pruned_lb
                                     : std::min(f.ub, f.best_score);
              f.min_pruned_lb = std::min(f.min_pruned_lb, clb);
              f.min_skipped_lb = std::min(f.min_skipped_lb, clb);
              unord_pruned_full = (f.props.limit_hint == kMaxSize &&
                                   ctx.implementation_rules != nullptr);
            }
            if (f.last_child_res.best) {
              size_t pfx_len = 0;
              if (f.req_ord.size() >= 2 && f.last_child_res.best->plan) {
                pfx_len =
                    std::min(f.req_ord.size() - 1,
                             LongestSatisfiedPrefixCached(
                                 f.g, f.last_child_res.best->plan, f.props,
                                 f.req_ord, f.req_asc, f.req_order_state));
              }
              consider_enforcer(f, *f.last_child_res.best, pfx_len);
            }
          }
          // Proactively collect deliverable strict prefix lengths so
          // IncrementalSort discovery is 100% deterministic and independent of
          // prior best_ cache state.
          if (f.req_ord.size() >= 2 && !unord_pruned_full) {
            const auto add_pfx_len = [&](size_t k) {
              if (k > 0 && k < f.req_ord.size() &&
                  !Has(f.enforcer_prefix_lens, k)) {
                f.enforcer_prefix_lens.push_back(k);
              }
            };
            const size_t max_pfx = std::min(
                f.req_ord.size() - 1,
                GroupMaxOrderPrefix(memo_, f.g, f.props.ordering, ctx));
            add_pfx_len(max_pfx);
            if (max_pfx >= 2 && f.req_asc.size() >= 2) {
              size_t u = 1;
              while (u < max_pfx && u < f.req_asc.size() &&
                     f.req_asc[u] == f.req_asc[0]) {
                ++u;
              }
              if (u < max_pfx) {
                add_pfx_len(u);
              }
            }
            for (size_t k = f.req_ord.size() - 1; k >= 1; --k) {
              PP pfx_props = f.props;
              TrimOrderProps(pfx_props, k);
              pfx_props.ordering_required = false;
              const GroupPropKey pkey = MakeGroupPropKey(f.g, pfx_props);
              if (const auto pit = best_.find(pkey);
                  pit != best_.end() && pit->second.exact && pit->second.best &&
                  pit->second.best->plan) {
                add_pfx_len(k);
              }
            }
          }
          f.enforcer_prefix_idx = 0;
          f.stage = f.enforcer_prefix_lens.empty()
                        ? Stage::kFinalize
                        : Stage::kAfterEnforcerPrefix;
          task_stack.push_back(
              SearchTask{.kind = TaskKind::kOptimizeGroup, .idx = cur_idx});
          break;
        }
        if (stage == Stage::kAfterEnforcerPrefix) {
          OptFrame& f = frames[cur_idx];
          const GroupId canon_g = memo_.FindGroup(f.g);
          if (!optimize_limit_reached_ &&
              (f.needs_full_rebuild || canon_g != f.g ||
               memo_.Get(canon_g).merge_epoch != f.observed_merge_epoch ||
               (!f.short_circuit_empty &&
                memo_.Get(canon_g).expressions.size() >
                    f.enqueued_expr_count))) {
            f.has_child_res = false;
            f.enforcer_phase_done = false;
            f.enforcer_prefix_lens.clear();
            f.enforcer_prefix_idx = 0;
            f.stage = Stage::kNextTask;
            task_stack.push_back(
                SearchTask{.kind = TaskKind::kOptimizeExpr, .idx = cur_idx});
            break;
          }
          if (f.has_child_res) {
            f.has_child_res = false;
            f.any_cycle |= f.last_child_res.hit_cycle;
            if (f.last_child_res.pruned) {
              f.any_pruned = true;
              const double clb = std::isfinite(f.last_child_res.pruned_lb)
                                     ? f.last_child_res.pruned_lb
                                     : std::min(f.ub, f.best_score);
              f.min_pruned_lb = std::min(f.min_pruned_lb, clb);
              f.min_skipped_lb = std::min(f.min_skipped_lb, clb);
            }
            const size_t k = f.enforcer_prefix_lens[f.enforcer_prefix_idx - 1];
            if (f.last_child_res.best && f.last_child_res.best->plan) {
              PP pfx_props = f.props;
              TrimOrderProps(pfx_props, k);
              pfx_props.ordering_required = false;
              uint32_t pfx_raw = OrderDfsa::kAnyOrder;
              uint32_t pfx_red = OrderDfsa::kAnyOrder;
              (void)MakeGroupPropKey(f.g, pfx_props, &pfx_raw, &pfx_red);
              const uint32_t pfx_req_state = pfx_red == OrderDfsa::kAnyOrder
                                                 ? OrderDfsa::kAnyOrder
                                                 : pfx_raw;
              std::vector<Expr> pe(
                  f.req_ord.begin(),
                  f.req_ord.begin() + static_cast<std::ptrdiff_t>(k));
              std::vector<bool> pa(
                  f.req_asc.begin(),
                  f.req_asc.begin() + static_cast<std::ptrdiff_t>(k));
              if (OrderSatisfiedByPlanCached(f.g, f.last_child_res.best->plan,
                                             pfx_props, pe, pa,
                                             pfx_req_state)) {
                consider_enforcer(f, *f.last_child_res.best, k);
              }
            }
          }
          if (f.enforcer_prefix_idx < f.enforcer_prefix_lens.size()) {
            const size_t k = f.enforcer_prefix_lens[f.enforcer_prefix_idx++];
            PP pfx_props = f.props;
            TrimOrderProps(pfx_props, k);
            pfx_props.ordering_required = false;
            const double cur = std::min(f.ub, f.best_score);
            const double pfx_ub =
                (branch_and_bound_active_ && std::isfinite(cur)) ? cur : kInf;
            const GroupId g = f.g;
            f.has_child_res = false;
            push_child_opt(cur_idx, TaskKind::kOptimizeGroup, g,
                           std::move(pfx_props), pfx_ub);
            break;
          }
          f.stage = Stage::kFinalize;
          task_stack.push_back(
              SearchTask{.kind = TaskKind::kOptimizeGroup, .idx = cur_idx});
          break;
        }
        // Stage::kFinalize
        OptFrame& f = frames[cur_idx];
        const GroupId fin_canon_g = memo_.FindGroup(f.g);
        if (!optimize_limit_reached_ &&
            (f.needs_full_rebuild || fin_canon_g != f.g ||
             memo_.Get(fin_canon_g).merge_epoch != f.observed_merge_epoch ||
             (!f.short_circuit_empty &&
              memo_.Get(fin_canon_g).expressions.size() >
                  f.enqueued_expr_count))) {
          f.enforcer_phase_done = false;
          f.enforcer_prefix_lens.clear();
          f.enforcer_prefix_idx = 0;
          f.stage = Stage::kNextTask;
          task_stack.push_back(
              SearchTask{.kind = TaskKind::kOptimizeExpr, .idx = cur_idx});
          break;
        }
        if (f.is_root && f.best_alt) {
          const std::optional<double> prev_local =
              (f.best && f.best->plan) ? f.best->plan->ExplainInfo().local_cost
                                       : std::nullopt;
          AttachPlanExplainInfo(*f.best_alt, f.props, ctx);
          if (f.best && f.best->plan) {
            PlanExplainInfo info = f.best->plan->ExplainInfo();
            info.local_cost = (f.best_alt_passthrough && prev_local.has_value())
                                  ? *prev_local
                                  : f.best_alt->local_cost;
            info.cumulative_cost = f.best->cost;
            info.estimated_rows = f.best->estimated_rows;
            info.memo_groups = memo_.GroupCount();
            info.pruned_branches = pruned_branches_;
            info.consumed_steps = steps_;
            info.step_budget = effective_step_budget_;
            info.query_complexity_score = query_complexity_score_;
            info.truncation_reason = TruncationReason();
            if (info.fallback_reason.empty()) {
              if (memo_.JoinEnumerationDegraded()) {
                info.fallback_reason = "join_enumeration_degraded";
              } else if (memo_.LimitReached()) {
                info.fallback_reason = "memo_limit_reached";
              } else if (memo_.Degraded()) {
                info.fallback_reason = "memo_degraded";
              } else if (memo_.PatternMatchTruncations() > 0) {
                info.fallback_reason = "pattern_match_truncated";
              }
            }
            f.best->plan->SetExplainInfo(std::move(info));
            if (f.gc && f.gc->raw_rows.has_value() &&
                (!f.best_alt_passthrough ||
                 !f.best->plan->RawEstimatedRows().has_value())) {
              stamp_raw_estimated_rows(f.best->plan.get(), *f.gc->raw_rows, {});
            }
            if (budget_exhausted_ || explore_limit_reached_ ||
                optimize_limit_reached_ || memo_.SearchIncomplete()) {
              f.best->plan->MarkSearchIncomplete();
            }
          }
        }
        optimizing_.erase(f.key);
        OptResult out{.best = f.best};
        if (f.any_cycle) {
          out.hit_cycle = true;
        } else if (!optimize_limit_reached_) {
          if (f.best || !f.any_pruned) {
            const bool suppress_reduced_empty =
                !f.best && f.props.ordering_required &&
                f.red_order_state != OrderDfsa::kOverflowState &&
                f.red_order_state != f.req_order_state;
            if (!suppress_reduced_empty) {
              PutBest(f.key, MemoizedBest{.exact = true,
                                          .failed_lower_bound = 0.0,
                                          .best = f.best});
            }
            if (f.best && f.best->plan) {
              plan_breakdowns[f.best->plan.get()] = f.best->cost_breakdown;
            }
          } else {
            out.pruned = true;
            if (!f.need_ord && f.over_ub_best &&
                f.over_ub_score <= f.min_skipped_lb) {
              out.pruned_lb = f.over_ub_score;
              const PlanBase* ov_ptr = f.over_ub_best->plan.get();
              const cost_model::PlanCost ov_bd = f.over_ub_best->cost_breakdown;
              PutBest(f.key, MemoizedBest{.exact = true,
                                          .failed_lower_bound = 0.0,
                                          .best = std::move(f.over_ub_best)});
              if (ov_ptr != nullptr) {
                plan_breakdowns[ov_ptr] = ov_bd;
              }
            } else if (std::isfinite(f.ub)) {
              const double lb = std::isfinite(f.min_pruned_lb)
                                    ? std::max(f.ub, f.min_pruned_lb)
                                    : f.ub;
              out.pruned_lb = lb;
              if (auto it = best_.find(f.key); it != best_.end()) {
                if (!it->second.exact && lb > it->second.failed_lower_bound) {
                  it->second.failed_lower_bound = lb;
                }
              } else {
                best_.emplace(f.key, MemoizedBest{.exact = false,
                                                  .failed_lower_bound = lb,
                                                  .best = std::nullopt});
                group_best_keys_[f.key.group].push_back(f.key);
              }
            }
          }
          if (is_unconstrained_any_props(f.props)) {
            if (f.g >= group_min_lb_.size()) {
              group_min_lb_.resize(static_cast<size_t>(f.g) + 1, 0.0);
            }
            if (f.g >= group_min_startup_lb_.size()) {
              group_min_startup_lb_.resize(static_cast<size_t>(f.g) + 1, 0.0);
            }
            if (f.best && std::isfinite(f.best->cost) && f.best->cost > 0.0) {
              group_min_lb_[f.g] = std::max(group_min_lb_[f.g], f.best->cost);
            } else if (out.pruned && std::isfinite(out.pruned_lb) &&
                       out.pruned_lb > 0.0) {
              group_min_lb_[f.g] = std::max(group_min_lb_[f.g], out.pruned_lb);
            }
            if (!f.any_pruned && std::isfinite(f.min_alt_startup) &&
                f.min_alt_startup > 0.0) {
              group_min_startup_lb_[f.g] =
                  std::max(group_min_startup_lb_[f.g], f.min_alt_startup);
            }
          }
        }
        deliver_and_pop(std::move(out));
        break;
      }
      case TaskKind::kOptimizeExpr: {
        const size_t cur_idx = task.idx;
        OptFrame& f = frames[cur_idx];
        const GroupId canon_g = memo_.FindGroup(f.g);
        if (!optimize_limit_reached_) {
          if (!budget_exhausted_ && !explore_limit_reached_ &&
              !is_group_explored(canon_g)) {
            task_stack.push_back(
                SearchTask{.kind = TaskKind::kOptimizeExpr, .idx = cur_idx});
            push_explore_group(canon_g);
            break;
          }
          const bool group_changed = (canon_g != f.g);
          const bool epoch_changed =
              (memo_.Get(canon_g).merge_epoch != f.observed_merge_epoch);
          if (f.needs_full_rebuild || group_changed || epoch_changed) {
            if (optimize_steps_ >= lim) {
              optimize_limit_reached_ = true;
              f.needs_full_rebuild = false;
              f.stage = Stage::kFinalize;
              task_stack.push_back(
                  SearchTask{.kind = TaskKind::kOptimizeGroup, .idx = cur_idx});
              break;
            }
            ++optimize_steps_;
            unbind_frame_cte(f);
            optimizing_.erase(f.key);
            f.g = canon_g;
            uint32_t raw_ord_state = OrderDfsa::kAnyOrder;
            uint32_t red_ord_state = OrderDfsa::kAnyOrder;
            f.key =
                MakeGroupPropKey(f.g, f.props, &raw_ord_state, &red_ord_state);
            f.req_order_state = (red_ord_state == OrderDfsa::kAnyOrder &&
                                 f.key.order_state == OrderDfsa::kAnyOrder)
                                    ? OrderDfsa::kAnyOrder
                                    : raw_ord_state;
            f.red_order_state = red_ord_state;
            if (!f.props.ordering_required && !f.props.ordering.empty() &&
                red_ord_state != OrderDfsa::kOverflowState &&
                red_ord_state != raw_ord_state) {
              PP canon;
              if (try_reduce_order_props(f.g, f.props, red_ord_state, &canon)) {
                f.props = std::move(canon);
                f.req_order_state = red_ord_state;
              }
            }
            if (!optimizing_.emplace(f.key, uint8_t{1}).second) {
              deliver_and_pop(
                  OptResult{.best = std::nullopt, .hit_cycle = true});
              break;
            }
            f.needs_full_rebuild = false;
            f.best.reset();
            f.best_alt.reset();
            f.best_alt_passthrough = false;
            f.best_score = kInf;
            f.over_ub_best.reset();
            f.over_ub_score = kInf;
            f.min_alt_startup = kInf;
            f.any_cycle = false;
            f.any_pruned = false;
            f.min_pruned_lb = kInf;
            f.min_skipped_lb = kInf;
            f.short_circuit_empty = false;
            f.enforcer_phase_done = false;
            f.enforcer_prefix_lens.clear();
            f.enforcer_prefix_idx = 0;
            f.tasks.clear();
            f.task_idx = 0;
            f.enqueued_expr_count = 0;
            f.gc.reset();
            f.need_ord = !f.props.ordering.empty();
            f.req_ord = OrderingExprs(f.props.ordering);
            f.req_asc = f.props.sort_ascending.empty()
                            ? std::vector<bool>(f.req_ord.size(), true)
                            : f.props.sort_ascending;
            memo_.EnsureLogicalProperties(f.g);
            const Group& rmg = memo_.Get(f.g);
            const size_t canon_idx = resolve_frame_group_card(f, rmg);
            enqueue_frame_tasks(f, rmg, 0, canon_idx, /*reorder_canon=*/true);
          } else if (!f.short_circuit_empty &&
                     memo_.Get(f.g).expressions.size() >
                         f.enqueued_expr_count) {
            memo_.EnsureLogicalProperties(f.g);
            const Group& emg = memo_.Get(f.g);
            enqueue_frame_tasks(f, emg, f.enqueued_expr_count, 0,
                                /*reorder_canon=*/false);
            if (f.enforcer_phase_done) {
              f.enforcer_phase_done = false;
              f.enforcer_prefix_lens.clear();
              f.enforcer_prefix_idx = 0;
            }
          }
        }
        if (f.short_circuit_empty || f.task_idx >= f.tasks.size()) {
          if (f.need_ord && f.props.ordering_required &&
              !f.enforcer_phase_done && !f.short_circuit_empty) {
            f.enforcer_phase_done = true;
            PP unord_props = f.props;
            ClearOrdering(unord_props);
            unord_props.limit_hint = kMaxSize;
            const double cur = std::min(f.ub, f.best_score);
            double unord_ub = kInf;
            if (branch_and_bound_active_ && std::isfinite(cur) &&
                f.props.limit_hint == kMaxSize) {
              unord_ub = std::nextafter(cur, kInf);
            }
            const GroupId g = f.g;
            f.has_child_res = false;
            f.stage = Stage::kAfterEnforcerUnord;
            push_child_opt(cur_idx, TaskKind::kOptimizeGroup, g,
                           std::move(unord_props), unord_ub);
            break;
          }
          f.stage = Stage::kFinalize;
          task_stack.push_back(
              SearchTask{.kind = TaskKind::kOptimizeGroup, .idx = cur_idx});
          break;
        }
        f.child_idx = 0;
        f.g = memo_.FindGroup(f.g);
        const TaskItem& next_item = f.tasks[f.task_idx];
        const Group& next_mg = memo_.Get(f.g);
        if (next_item.expr_idx >= next_mg.expressions.size()) {
          ++f.task_idx;
          f.stage = Stage::kNextTask;
          task_stack.push_back(
              SearchTask{.kind = TaskKind::kOptimizeExpr, .idx = cur_idx});
          break;
        }
        f.active_expr = next_mg.expressions[next_item.expr_idx];
        const size_t nkids = f.active_expr.children.size();
        if (nkids != next_item.child_props.size()) {
          ++f.task_idx;
          f.stage = Stage::kNextTask;
          task_stack.push_back(
              SearchTask{.kind = TaskKind::kOptimizeExpr, .idx = cur_idx});
          break;
        }
        f.kids.clear();
        f.kids.reserve(nkids);
        f.ccost = 0.0;
        f.ccost_non_overridden = 0.0;
        f.cstartup_non_overridden = 0.0;
        f.has_child_res = false;
        f.stage = Stage::kNextChild;
        task_stack.push_back(
            SearchTask{.kind = TaskKind::kOptimizeInputs, .idx = cur_idx});
        break;
      }
      case TaskKind::kOptimizeInputs: {
        const size_t cur_idx = task.idx;
        OptFrame& f = frames[cur_idx];
        const GroupId inp_canon_g = memo_.FindGroup(f.g);
        if (!optimize_limit_reached_ &&
            (f.needs_full_rebuild || inp_canon_g != f.g ||
             memo_.Get(inp_canon_g).merge_epoch != f.observed_merge_epoch)) {
          unbind_frame_cte(f);
          f.has_child_res = false;
          f.stage = Stage::kNextTask;
          task_stack.push_back(
              SearchTask{.kind = TaskKind::kOptimizeExpr, .idx = cur_idx});
          break;
        }
        f.g = inp_canon_g;
        const Group& mg = memo_.Get(f.g);
        const TaskItem& item = f.tasks[f.task_idx];
        const LE& e = f.active_expr;
        const bool is_empty = e.operation == LO::kEmpty;
        const auto is_single_indexed_group = [&](GroupId gid) -> bool {
          if (gid >= memo_.GroupCount()) {
            return false;
          }
          const Group& grp = memo_.Get(memo_.FindGroup(gid));
          if (grp.relations.size() != 1) {
            return false;
          }
          const auto tit = ctx.tables.find(grp.relations[0]);
          return tit != ctx.tables.end() && tit->second != nullptr &&
                 tit->second->IndexCount() > 0;
        };
        const bool index_join_eligible_op =
            (e.operation == LO::kJoin && e.join_type == 0) ||
            (e.operation == LO::kOuterJoin && e.join_type == 0) ||
            e.operation == LO::kSemiJoin ||
            (e.operation == LO::kAntiJoin &&
             e.join_type != static_cast<uint8_t>(JoinKind::kNullAwareAnti));
        const bool right_child_may_override =
            index_join_eligible_op && e.children.size() == 2 &&
            (ctx.implementation_rules == nullptr ||
             (!f.props.require_row_position &&
              is_single_indexed_group(e.children[1])));
        const auto memo_group_may_be_cyclic = [&]() -> bool {
          if (cyclic_cache_rev != memo_.Revision()) {
            group_may_be_cyclic_cache.clear();
            cyclic_cache_rev = memo_.Revision();
          }
          if (const auto cit = group_may_be_cyclic_cache.find(f.g);
              cit != group_may_be_cyclic_cache.end()) {
            return cit->second;
          }
          auto compute_cyclic = [&]() -> bool {
            if (mg.relations.size() < 3) {
              return false;
            }
            if (ctx.ce_cache != nullptr && ctx.ce_cache->lp_snap != nullptr &&
                !EvalCachedLpSnapshotMayBeCyclic(ctx.ce_cache, mg.rel_bits)) {
              return false;
            }
            const bool canonical_inner_group =
                mg.tag.empty() || (mg.preserves_base_cardinality &&
                                   mg.tag.starts_with("join-project-join:"));
            if (!canonical_inner_group) {
              return true;
            }
            const std::vector<Expr> conjs = memo_.ConjunctsWithin(mg.rel_bits);
            if (conjs.empty()) {
              return true;
            }
            const size_t nr = mg.relations.size();
            std::vector<size_t> parent(nr);
            for (size_t i = 0; i < nr; ++i) {
              parent[i] = i;
            }
            const auto dsu_find = [&](size_t x) {
              while (parent[x] != x) {
                parent[x] = parent[parent[x]];
                x = parent[x];
              }
              return x;
            };
            std::unordered_set<uint64_t> seen_pairs;
            for (const Expr& c : conjs) {
              if (!c) {
                continue;
              }
              size_t hits = 0;
              size_t u = 0;
              size_t v = 0;
              for (const Col& col : c->TouchedColumns()) {
                if (col.schema.empty()) {
                  return true;
                }
                const auto it = rg::find(mg.relations, col.schema);
                if (it == mg.relations.end()) {
                  return true;
                }
                const size_t idx =
                    static_cast<size_t>(it - mg.relations.begin());
                if (hits == 0) {
                  u = idx;
                  hits = 1;
                } else if (hits == 1 && idx != u) {
                  v = idx;
                  hits = 2;
                } else if (idx != u && idx != v) {
                  return true;
                }
              }
              if (hits < 2) {
                continue;
              }
              if (u > v) {
                std::swap(u, v);
              }
              const uint64_t pk = (static_cast<uint64_t>(u) << 32U) | v;
              if (!seen_pairs.insert(pk).second) {
                continue;
              }
              const size_t ru = dsu_find(u);
              const size_t rv = dsu_find(v);
              if (ru == rv) {
                return true;
              }
              parent[rv] = ru;
            }
            return false;
          };
          const bool res = compute_cyclic();
          group_may_be_cyclic_cache.emplace(f.g, res);
          return res;
        };
        const bool free_join_may_override =
            e.operation == LO::kJoin && e.join_type == 0 &&
            e.children.size() == 2 && mg.relations.size() >= 3 &&
            ctx.distribution == nullptr && !f.props.ordering_required &&
            (ctx.implementation_rules == nullptr ||
             (ctx.implementation_rules->Contains("free_join") &&
              memo_group_may_be_cyclic()));
        const bool distinct_child_may_override =
            e.operation == LO::kDistinct && e.children.size() == 1 &&
            (ctx.implementation_rules == nullptr ||
             is_single_indexed_group(e.children[0]));
        const bool agg_child_may_override =
            e.operation == LO::kAggregation && e.children.size() == 1 &&
            e.grouping_sets.empty() && e.partition_by.empty() && !e.predicate &&
            e.target_list.size() == 1 &&
            (ctx.implementation_rules == nullptr ||
             is_single_indexed_group(e.children[0]));
        const bool is_cte_anchor =
            e.operation == LO::kCteAnchor && e.children.size() == 2;
        const bool cte_anchor_force_inline =
            is_cte_anchor &&
            rg::binary_search(item.child_props[1].forced_inline_ctes, e.cte_id);
        const auto child_may_override = [&](size_t t) -> bool {
          return free_join_may_override ||
                 (right_child_may_override && t == 1) ||
                 ((distinct_child_may_override || agg_child_may_override) &&
                  t == 0) ||
                 (is_cte_anchor && t == 0) ||
                 (t == 0 && (e.operation == LO::kLimit ||
                             (e.operation == LO::kTopN && !e.with_ties)));
        };
        const bool can_use_uncond_lb = ctx.implementation_rules != nullptr;
        const auto pred_has_const_empty = [](const Expr& pred) -> bool {
          if (!pred) {
            return false;
          }
          for (const Expr& conj : SplitConjuncts(pred)) {
            if (!conj || !conj->TouchedColumns().empty()) {
              continue;
            }
            if (conj->Type() == TT::kConstantValue &&
                !ContainsParameterSlot(conj) &&
                !conj->AsConstantValue().GetValue().IsNull() &&
                conj->AsConstantValue().GetValue().Truthy()) {
              continue;
            }
            return true;
          }
          return false;
        };
        const auto expr_pred_may_emit_empty = [&](const LE& ce) -> bool {
          if (!ce.predicate || !*ce.predicate) {
            return false;
          }
          const bool can_empty_on_false_pred =
              ce.operation == LO::kSelection || ce.operation == LO::kSemiJoin ||
              (ce.operation == LO::kJoin &&
               (ce.join_type == 0 ||
                ce.join_type == static_cast<uint8_t>(JoinKind::kSemi))) ||
              (ce.operation == LO::kApply &&
               (ce.join_type == static_cast<uint8_t>(JoinKind::kInner) ||
                ce.join_type == static_cast<uint8_t>(JoinKind::kSemi)));
          return can_empty_on_false_pred && pred_has_const_empty(*ce.predicate);
        };
        const bool const_pred_may_emit_empty =
            expr_pred_may_emit_empty(e) || pred_has_const_empty(mg.filter);
        const bool is_uncond_blocking_op =
            e.children.size() == 1 &&
            (e.operation == LO::kWindow ||
             (e.operation == LO::kAggregation && e.grouping_sets.empty() &&
              e.partition_by.empty() && !agg_child_may_override));
        const auto group_may_be_empty = [&](GroupId gid) -> bool {
          if (gid >= memo_.GroupCount()) {
            return false;
          }
          gid = memo_.FindGroup(gid);
          memo_.EnsureLogicalProperties(gid);
          gid = memo_.FindGroup(gid);
          const Group& cg = memo_.Get(gid);
          if (cg.logical_properties.is_empty ||
              pred_has_const_empty(cg.filter)) {
            return true;
          }
          if (const auto gc = LookupCachedGroupCardinality(gid);
              gc.has_value() && std::isfinite(gc->rows) && gc->rows <= 0.0) {
            return true;
          }
          return rg::any_of(cg.expressions, [&](const LE& ce) {
            return ce.operation == LO::kEmpty ||
                   (ce.operation == LO::kValues && ce.ValuesRows().empty()) ||
                   (ce.operation == LO::kDerivedPlan && ce.derived_plan &&
                    ce.derived_plan->NodeKind() == PlanKind::kEmpty) ||
                   expr_pred_may_emit_empty(ce) ||
                   (ce.operation == LO::kLimit && ce.limit_count.has_value() &&
                    *ce.limit_count == 0);
          });
        };
        const bool child_may_be_empty =
            rg::any_of(f.kids,
                       [](const BestPlan& kp) {
                         return kp.plan &&
                                kp.plan->NodeKind() == PlanKind::kEmpty;
                       }) ||
            rg::any_of(e.children,
                       [&](GroupId ch) { return group_may_be_empty(ch); });
        const bool startup_prune_safe =
            ctx.implementation_rules != nullptr && !is_empty &&
            !mg.logical_properties.is_empty && !const_pred_may_emit_empty &&
            !child_may_be_empty &&
            !OneOf(e.operation, LO::kLimit, LO::kTopN, LO::kUnionAll,
                   LO::kUnion, LO::kIntersect, LO::kIntersectAll, LO::kExcept,
                   LO::kExceptAll);

        if (f.has_child_res) {
          f.has_child_res = false;
          f.any_cycle |= f.last_child_res.hit_cycle;
          if (f.last_child_res.pruned) {
            f.any_pruned = true;
            const double clb = f.last_child_res.pruned_lb;
            double rem_after = 0.0;
            for (size_t t = f.child_idx + 1; t < e.children.size(); ++t) {
              if (!child_may_override(t)) {
                rem_after +=
                    lookup_child_lb(memo_.FindGroup(e.children[t]),
                                    item.child_props[t], can_use_uncond_lb);
              }
            }
            const double tlb =
                (f.props.limit_hint == kMaxSize && std::isfinite(clb) &&
                 std::isfinite(f.ccost_non_overridden))
                    ? (f.ccost_non_overridden + clb + rem_after)
                    : f.ub;
            f.min_pruned_lb = std::min(f.min_pruned_lb, tlb);
            f.min_skipped_lb = std::min(f.min_skipped_lb, tlb);
          }
          if (!f.last_child_res.best) {
            unbind_frame_cte(f);
            ++f.task_idx;
            f.stage = Stage::kNextTask;
            task_stack.push_back(
                SearchTask{.kind = TaskKind::kOptimizeExpr, .idx = cur_idx});
            break;
          }
          f.ccost += f.last_child_res.best->cost;
          if (!child_may_override(f.child_idx)) {
            f.ccost_non_overridden += f.last_child_res.best->cost;
            f.cstartup_non_overridden += f.last_child_res.best->startup_cost;
          }
          f.kids.push_back(std::move(*f.last_child_res.best));
          ++f.child_idx;
          if (is_cte_anchor && !cte_anchor_force_inline && f.child_idx == 1 &&
              f.kids.size() == 1 && f.kids[0].plan != nullptr) {
            const BestPlan& prod = f.kids[0];
            const double prows = std::isfinite(prod.estimated_rows)
                                     ? std::max(0.0, prod.estimated_rows)
                                     : 0.0;
            const Schema& psc = prod.plan->GetSchema();
            const TableStatistics& pst = prod.plan->GetStats();
            const size_t rbytes =
                (pst.IsMeasured() && pst.Columns() >= psc.ColumnCount())
                    ? plan_detail::EstimatePlanRowBytes(psc, &pst, 16)
                    : EstimateRowBytesForSchema(ctx, psc, psc.Name(), 16,
                                                nullptr);
            const double wf =
                std::sqrt(std::max(1.0, static_cast<double>(rbytes) / 128.0));
            MemoryBudget mb;
            mb.max_memory_bytes =
                static_cast<double>(EffectiveOperatorMemoryBudgetBytes(
                    ctx, DefaultPlannerOperatorMemoryBudgetBytes(
                             ctx.concurrent_blocking_ops)));
            mb.row_size_bytes =
                static_cast<double>(std::max<size_t>(64, rbytes));
            const double raw_spill =
                EstimateMemorySpillCost(OperatorCostKind::kSort, prows, mb);
            const double spill_c =
                (std::isfinite(raw_spill) && raw_spill > 0.0) ? raw_spill : 0.0;
            const double raw_write = prows * 0.25 * wf;
            const double write_mem =
                (std::isfinite(raw_write) && raw_write > 0.0) ? raw_write : 0.0;
            const double write_total = write_mem + spill_c;
            const double raw_read = prows * 0.125 * wf;
            const double read_total =
                (std::isfinite(raw_read) && raw_read > 0.0) ? raw_read : 0.0;
            ActiveCteState st;
            st.producer_plan = prod.plan;
            st.producer_cost = std::isfinite(prod.cost) ? prod.cost : 0.0;
            st.spool_write_cost =
                std::isfinite(write_total) ? write_total : 0.0;
            st.spool_read_cost = std::isfinite(read_total) ? read_total : 0.0;
            st.producer_rows = prows;
            st.producer_bd = prod.cost_breakdown;
            st.spool_write_bd =
                cost_model::PlanCost{.startup = st.spool_write_cost,
                                     .total = st.spool_write_cost,
                                     .cpu = prows * 0.05,
                                     .mem_bw = prows * 0.20 * wf,
                                     .spill_io = spill_c};
            if (!st.spool_write_bd.IsFinite()) {
              st.spool_write_bd = cost_model::PlanCost{};
            }
            if (const auto ait = active_ctes.find(e.cte_id);
                ait != active_ctes.end()) {
              f.prev_cte_state = ait->second;
            } else {
              f.prev_cte_state.reset();
            }
            active_ctes[e.cte_id] = std::move(st);
            f.cte_bound = true;
            f.bound_cte_id = e.cte_id;
          }
        }
        if (is_cte_anchor && cte_anchor_force_inline && f.child_idx == 0 &&
            f.kids.empty()) {
          f.kids.push_back(BestPlan{.plan = nullptr,
                                    .cost = 0.0,
                                    .estimated_rows = 0.0,
                                    .group = memo_.FindGroup(e.children[0])});
          f.child_idx = 1;
        }
        if (is_empty && f.child_idx == 0 && f.kids.empty() &&
            e.children.size() == 1 && ctx.implementation_rules != nullptr) {
          std::optional<Schema> empty_sc;
          if (e.output_schema.ColumnCount() > 0) {
            empty_sc = e.output_schema;
          } else {
            std::unordered_set<GroupId> visited;
            empty_sc = TryResolveEmptyGroupSchema(
                memo_, memo_.FindGroup(e.children[0]), ctx, 0, &visited);
          }
          if (empty_sc.has_value()) {
            f.kids.push_back(BestPlan{
                .plan = std::make_shared<EmptyPlan>(std::move(*empty_sc)),
                .cost = 0.0,
                .estimated_rows = 0.0,
                .group = memo_.FindGroup(e.children[0])});
            f.child_idx = e.children.size();
          }
        }
        if (f.child_idx < e.children.size()) {
          const double cur = std::min(f.ub, f.best_score);
          double cb = kInf;
          if (branch_and_bound_active_ && !is_empty && std::isfinite(cur)) {
            if (f.props.limit_hint == kMaxSize) {
              double rem_lb_from_j = 0.0;
              double rem_lb_after_j = 0.0;
              for (size_t t = f.child_idx; t < e.children.size(); ++t) {
                if (!child_may_override(t)) {
                  const double tlb =
                      lookup_child_lb(memo_.FindGroup(e.children[t]),
                                      item.child_props[t], can_use_uncond_lb);
                  rem_lb_from_j += tlb;
                  if (t > f.child_idx) {
                    rem_lb_after_j += tlb;
                  }
                }
              }
              const double lb_now = f.ccost_non_overridden + rem_lb_from_j;
              if (lb_now >= cur) {
                ++pruned_branches_;
                f.any_pruned = true;
                f.min_pruned_lb = std::min(f.min_pruned_lb, lb_now);
                f.min_skipped_lb = std::min(f.min_skipped_lb, lb_now);
                unbind_frame_cte(f);
                ++f.task_idx;
                f.stage = Stage::kNextTask;
                task_stack.push_back(SearchTask{.kind = TaskKind::kOptimizeExpr,
                                                .idx = cur_idx});
                break;
              }
              if (!child_may_override(f.child_idx) &&
                  item.child_props[f.child_idx].limit_hint == kMaxSize &&
                  (item.child_props[f.child_idx].ordering.empty() ||
                   item.child_props[f.child_idx].ordering_required)) {
                cb = std::nextafter(
                    cur - f.ccost_non_overridden - rem_lb_after_j, kInf);
              }
            } else if (startup_prune_safe) {
              double rem_startup = 0.0;
              for (size_t t = f.child_idx; t < e.children.size(); ++t) {
                if (!child_may_override(t)) {
                  const GroupId tg = memo_.FindGroup(e.children[t]);
                  rem_startup +=
                      (is_uncond_blocking_op &&
                       item.child_props[t].limit_hint == kMaxSize)
                          ? lookup_child_lb(tg, item.child_props[t],
                                            can_use_uncond_lb)
                          : lookup_child_startup_lb(tg, item.child_props[t]);
                }
              }
              const double base_startup = is_uncond_blocking_op
                                              ? f.ccost_non_overridden
                                              : f.cstartup_non_overridden;
              const double slb = base_startup + rem_startup;
              if (slb >= cur) {
                ++pruned_branches_;
                f.any_pruned = true;
                f.min_pruned_lb = std::min(f.min_pruned_lb, slb);
                f.min_skipped_lb = std::min(f.min_skipped_lb, slb);
                unbind_frame_cte(f);
                ++f.task_idx;
                f.stage = Stage::kNextTask;
                task_stack.push_back(SearchTask{.kind = TaskKind::kOptimizeExpr,
                                                .idx = cur_idx});
                break;
              }
              if (is_uncond_blocking_op && !child_may_override(f.child_idx) &&
                  item.child_props[f.child_idx].limit_hint == kMaxSize &&
                  (item.child_props[f.child_idx].ordering.empty() ||
                   item.child_props[f.child_idx].ordering_required)) {
                cb = std::nextafter(cur - base_startup, kInf);
              }
            }
          }
          const GroupId ch_gid = memo_.FindGroup(e.children[f.child_idx]);
          PP ch_props = item.child_props[f.child_idx];
          push_child_opt(cur_idx, TaskKind::kOptimizeInputs, ch_gid,
                         std::move(ch_props), cb);
          break;
        }
        const double ccost = is_empty ? 0.0 : f.ccost;
        if (!std::isfinite(ccost)) {
          unbind_frame_cte(f);
          ++f.task_idx;
          f.stage = Stage::kNextTask;
          task_stack.push_back(
              SearchTask{.kind = TaskKind::kOptimizeExpr, .idx = cur_idx});
          break;
        }
        const double min_cc =
            free_join_may_override                          ? 0.0
            : (right_child_may_override && !f.kids.empty()) ? f.kids[0].cost
            : (distinct_child_may_override || agg_child_may_override) ? 0.0
            : (is_cte_anchor && f.kids.size() == 2) ? f.kids[1].cost
            : (e.operation == LO::kLimit && f.kids.size() == 1)
                ? std::min(f.kids[0].children_cost, f.kids[0].startup_cost)
            : (e.operation == LO::kTopN && !e.with_ties && f.kids.size() == 1)
                ? f.kids[0].startup_cost
                : ccost;
        const double pre = std::min(f.ub, f.best_score);
        if (branch_and_bound_active_ && !is_empty && std::isfinite(pre) &&
            f.props.limit_hint == kMaxSize && min_cc >= pre) {
          ++pruned_branches_;
          f.any_pruned = true;
          f.min_pruned_lb = std::min(f.min_pruned_lb, min_cc);
          f.min_skipped_lb = std::min(f.min_skipped_lb, min_cc);
          unbind_frame_cte(f);
          ++f.task_idx;
          f.stage = Stage::kNextTask;
          task_stack.push_back(
              SearchTask{.kind = TaskKind::kOptimizeExpr, .idx = cur_idx});
          break;
        }
        const double post_startup_lb = is_uncond_blocking_op
                                           ? f.ccost_non_overridden
                                           : f.cstartup_non_overridden;
        if (branch_and_bound_active_ && startup_prune_safe &&
            std::isfinite(pre) && f.props.limit_hint != kMaxSize &&
            post_startup_lb >= pre) {
          ++pruned_branches_;
          f.any_pruned = true;
          f.min_pruned_lb = std::min(f.min_pruned_lb, post_startup_lb);
          f.min_skipped_lb = std::min(f.min_skipped_lb, post_startup_lb);
          unbind_frame_cte(f);
          ++f.task_idx;
          f.stage = Stage::kNextTask;
          task_stack.push_back(
              SearchTask{.kind = TaskKind::kOptimizeExpr, .idx = cur_idx});
          break;
        }
        const auto estimate_raw_operator_rows = [&]() -> std::optional<double> {
          if (const auto child_raw = row_preserving_child_raw(e, f.kids)) {
            return child_raw;
          }
          if (OneOf(e.operation, LO::kSelection, LO::kJoin, LO::kCrossJoin,
                    LO::kOuterJoin, LO::kSemiJoin, LO::kAntiJoin,
                    LO::kAggregation) &&
              !f.kids.empty()) {
            bool any_diff = false;
            std::vector<BestPlan> raw_kids = f.kids;
            for (size_t i = 0; i < raw_kids.size(); ++i) {
              std::optional<double> kr;
              if (i < e.children.size()) {
                if (const auto kgc = LookupCachedGroupCardinality(
                        memo_.FindGroup(e.children[i]));
                    kgc && kgc->raw_rows.has_value() &&
                    std::isfinite(*kgc->raw_rows) && *kgc->raw_rows >= 0.0) {
                  kr = *kgc->raw_rows;
                }
              }
              if (!kr.has_value() && raw_kids[i].plan != nullptr) {
                if (const auto pr = raw_kids[i].plan->RawEstimatedRows();
                    pr.has_value() && std::isfinite(*pr) && *pr >= 0.0) {
                  kr = *pr;
                }
              }
              if (kr.has_value() && *kr != raw_kids[i].estimated_rows) {
                raw_kids[i].estimated_rows = *kr;
                any_diff = true;
              }
            }
            if (any_diff) {
              if (const auto raw_gc =
                      ::tinylamb::EstimateLogicalOperatorCardinality(
                          memo_, f.g, e, raw_kids, ctx);
                  raw_gc && std::isfinite(raw_gc->rows)) {
                return raw_gc->rows;
              }
            }
          }
          return std::nullopt;
        };
        if (!f.gc && ctx.implementation_rules != nullptr) {
          std::optional<GroupCardinality> est_gc =
              ::tinylamb::EstimateLogicalOperatorCardinality(memo_, f.g, e,
                                                             f.kids, ctx);
          if (est_gc && std::isfinite(est_gc->rows)) {
            const std::optional<double> raw_est = estimate_raw_operator_rows();
            const double raw_val =
                ClampLogicalRows(raw_est.value_or(est_gc->rows), mg, false);
            if (const auto mult =
                    LookupExternalTemplateMultiplier(memo_, mg, ctx)) {
              double scaled = raw_val * *mult;
              const auto valid_rows = [](double r) noexcept {
                return std::isfinite(r) && r >= 0.0;
              };
              if (e.operation == LO::kSelection && !f.kids.empty() &&
                  valid_rows(f.kids[0].estimated_rows)) {
                scaled = std::min(scaled, f.kids[0].estimated_rows);
              } else if (e.operation == LO::kAggregation && !f.kids.empty()) {
                const bool empty_gk =
                    e.grouping_sets.empty() && e.partition_by.empty();
                if (empty_gk && (!e.predicate.has_value() || !*e.predicate)) {
                  scaled = 1.0;
                } else if (valid_rows(f.kids[0].estimated_rows)) {
                  scaled = std::min(scaled, f.kids[0].estimated_rows);
                }
              } else if (OneOf(e.operation, LO::kSemiJoin, LO::kAntiJoin) &&
                         f.kids.size() == 2 &&
                         valid_rows(f.kids[0].estimated_rows)) {
                scaled = std::min(scaled, f.kids[0].estimated_rows);
              } else if (e.operation == LO::kOuterJoin && f.kids.size() == 2 &&
                         valid_rows(f.kids[0].estimated_rows) &&
                         valid_rows(f.kids[1].estimated_rows)) {
                const double lr = f.kids[0].estimated_rows;
                const double rr = f.kids[1].estimated_rows;
                if (e.join_type == 0) {
                  scaled = std::clamp(scaled, lr, lr * std::max(1.0, rr));
                } else if (e.join_type == 1) {
                  scaled = std::clamp(scaled, rr, std::max(1.0, lr) * rr);
                } else if (e.join_type == 2) {
                  scaled = std::clamp(scaled, std::max(lr, rr),
                                      std::max(lr * rr, lr + rr));
                }
              } else if (e.operation == LO::kJoin && f.kids.size() == 2) {
                if (valid_rows(f.kids[0].estimated_rows) &&
                    valid_rows(f.kids[1].estimated_rows)) {
                  scaled = std::min(scaled, f.kids[0].estimated_rows *
                                                f.kids[1].estimated_rows);
                }
                if (ctx.ce_cache != nullptr) {
                  if (const auto ub =
                          EvalCachedLpBoundSubset(ctx.ce_cache, mg.rel_bits);
                      ub.has_value() && std::isfinite(*ub) && *ub >= 0.0) {
                    scaled = std::min(scaled, *ub);
                  }
                }
              }
              est_gc->rows = scaled;
            }
            est_gc->rows = ClampLogicalRows(est_gc->rows, mg, false);
            est_gc->raw_rows = raw_val;
            f.gc = *est_gc;
            StoreGroupCardinality(f.g, *f.gc);
          }
        } else if (f.gc && f.gc->overridden && !f.gc->raw_rows.has_value() &&
                   ctx.implementation_rules != nullptr) {
          if (const auto raw_est = estimate_raw_operator_rows()) {
            f.gc->raw_rows = ClampLogicalRows(*raw_est, mg, false);
            StoreGroupCardinality(f.g, *f.gc);
          } else if (const auto raw_gc =
                         ::tinylamb::EstimateLogicalOperatorCardinality(
                             memo_, f.g, e, f.kids, ctx);
                     raw_gc && std::isfinite(raw_gc->rows)) {
            f.gc->raw_rows = ClampLogicalRows(raw_gc->rows, mg, false);
            StoreGroupCardinality(f.g, *f.gc);
          }
        }
        const std::optional<double> card_override =
            (f.gc && f.gc->overridden && IsCardTargetOp(e, mg))
                ? std::optional<double>(f.gc->rows)
                : std::nullopt;
        const std::optional<double> grp_rows =
            f.gc ? std::optional<double>(f.gc->rows) : std::nullopt;
        struct
            ScopedCardCtx {  // NOLINT(cppcoreguidelines-special-member-functions)
          RuleContext& rc;
          std::optional<double> prev_ov;
          std::optional<double> prev_gr;
          ~ScopedCardCtx() {
            rc.cardinality_override = prev_ov;
            rc.group_rows = prev_gr;
          }
        } scoped_ctx{ctx, ctx.cardinality_override, ctx.group_rows};
        ctx.cardinality_override = card_override;
        ctx.group_rows = grp_rows;
        const RuleContext* impl_ctx = &ctx;
        const PP* impl_props = &f.props;
        PP scan_reduced_props;
        if (e.operation == LO::kScan && f.props.ordering_required &&
            !f.props.ordering.empty() &&
            f.red_order_state != OrderDfsa::kOverflowState &&
            f.red_order_state != f.req_order_state &&
            try_reduce_order_props(f.g, f.props, f.red_order_state,
                                   &scan_reduced_props)) {
          impl_props = &scan_reduced_props;
        }
        RunGuarded(
            "implementation for", static_cast<unsigned>(e.operation),
            &rule_failure_count_, [&] {
              for (PlanAlternative alt :
                   (*impl_ptr)(f.g, memo_, e, f.kids, *impl_props, *impl_ctx)) {
                if (!alt.plan || !std::isfinite(alt.local_cost)) {
                  continue;
                }
                if (is_empty || alt.plan->NodeKind() == PlanKind::kEmpty) {
                  alt.estimated_rows = 0.0;
                  if (!f.gc || !f.gc->overridden) {
                    f.gc = GroupCardinality{.rows = 0.0,
                                            .filter_version = mg.filter_version,
                                            .overridden = false,
                                            .raw_rows = 0.0};
                    StoreGroupCardinality(f.g, *f.gc);
                  }
                } else if (f.gc.has_value()) {
                  alt.estimated_rows = f.gc->rows;
                } else if (std::isfinite(alt.estimated_rows) &&
                           alt.estimated_rows >= 0.0) {
                  const double clamped =
                      ClampLogicalRows(alt.estimated_rows, mg, false);
                  const double raw_val = ClampLogicalRows(
                      row_preserving_child_raw(e, f.kids).value_or(clamped), mg,
                      false);
                  f.gc = GroupCardinality{.rows = clamped,
                                          .filter_version = mg.filter_version,
                                          .overridden = false,
                                          .raw_rows = raw_val};
                  StoreGroupCardinality(f.g, *f.gc);
                  alt.estimated_rows = clamped;
                }
                const double acc = alt.child_cost_override.value_or(ccost);
                double cost = acc + alt.local_cost;
                double startup_cost =
                    ComputeCombinedStartup(e, alt, f.kids, cost);
                cost_model::PlanCost combined_bd = alt.cost_breakdown;
                if (!is_empty) {
                  if (!alt.child_cost_override.has_value()) {
                    for (const BestPlan& kp : f.kids) {
                      combined_bd += kp.cost_breakdown;
                    }
                  } else if (alt.plan->NodeKind() == PlanKind::kFreeJoin) {
                    const auto* fj =
                        static_cast<const FreeJoinPlan*>(alt.plan.get());
                    for (const FreeJoinAtom& atom : fj->Atoms()) {
                      if (!atom.input) {
                        continue;
                      }
                      if (const auto pit =
                              plan_breakdowns.find(atom.input.get());
                          pit != plan_breakdowns.end()) {
                        combined_bd += pit->second;
                      } else if (const auto ac =
                                     atom.input->ExplainInfo().cumulative_cost;
                                 ac.has_value() && std::isfinite(*ac) &&
                                 *ac > 0.0) {
                        combined_bd.seq_io += *ac;
                      }
                    }
                  } else if (index_join_eligible_op && f.kids.size() == 2) {
                    combined_bd += f.kids[0].cost_breakdown;
                  } else if (e.operation == LO::kCteAnchor &&
                             f.kids.size() == 2) {
                    combined_bd += f.kids[1].cost_breakdown;
                    if (alt.local_cost > 0.0 ||
                        alt.child_cost_override.value_or(0.0) >
                            f.kids[1].cost) {
                      combined_bd += f.kids[0].cost_breakdown;
                    }
                  } else if ((e.operation == LO::kLimit ||
                              e.operation == LO::kTopN) &&
                             f.kids.size() == 1 &&
                             alt.child_cost_override.value_or(0.0) > 0.0 &&
                             f.kids[0].cost > 0.0) {
                    const double ratio = std::clamp(
                        alt.child_cost_override.value_or(0.0) / f.kids[0].cost,
                        0.0, 1.0);
                    combined_bd.cpu += f.kids[0].cost_breakdown.cpu * ratio;
                    combined_bd.seq_io +=
                        f.kids[0].cost_breakdown.seq_io * ratio;
                    combined_bd.rand_io +=
                        f.kids[0].cost_breakdown.rand_io * ratio;
                    combined_bd.mem_bw +=
                        f.kids[0].cost_breakdown.mem_bw * ratio;
                    combined_bd.spill_io +=
                        f.kids[0].cost_breakdown.spill_io * ratio;
                  }
                }
                combined_bd.startup = startup_cost;
                combined_bd.total = cost;
                const double bd_sum = combined_bd.cpu + combined_bd.seq_io +
                                      combined_bd.rand_io + combined_bd.mem_bw +
                                      combined_bd.spill_io;
                if (!combined_bd.IsFinite() || !std::isfinite(bd_sum)) {
                  continue;
                }
                double score = ScoreForLimitProps(cost, startup_cost,
                                                  alt.estimated_rows, f.props);
                const bool order_satisfied =
                    !f.need_ord || OrderSatisfiedByPlanCached(
                                       f.g, alt.plan, f.props, f.req_ord,
                                       f.req_asc, f.req_order_state);
                if (f.need_ord && !order_satisfied) {
                  if (f.props.ordering_required) {
                    continue;
                  }
                  const double rows = std::isfinite(alt.estimated_rows)
                                          ? std::max(0.0, alt.estimated_rows)
                                          : 0.0;
                  const MemoryBudget sb = EffectiveMemoryBudget(
                      ctx, alt.plan->GetSchema(),
                      DefaultPlannerOperatorMemoryBudgetBytes(
                          ctx.concurrent_blocking_ops),
                      64);
                  const double sort_cost =
                      EstimateSortPlanCost(rows, alt.plan->GetSchema(), ctx, sb)
                          .total;
                  score = cost + sort_cost;
                }
                if (!std::isfinite(cost) || !std::isfinite(score)) {
                  continue;
                }
                f.min_alt_startup = std::min(f.min_alt_startup, startup_cost);
                const bool is_passthrough =
                    rg::any_of(f.kids, [&](const BestPlan& kp) {
                      return kp.plan.get() == alt.plan.get();
                    });
                const auto record_node_explain = [&]() {
                  if (!is_passthrough) {
                    PlanExplainInfo node_info = alt.plan->ExplainInfo();
                    node_info.rule_name = alt.rule_name.empty()
                                              ? "implementation"
                                              : alt.rule_name;
                    node_info.physical_operator = PhysOpName(alt.plan);
                    node_info.required_properties = FormatProps(f.props);
                    node_info.local_cost = alt.local_cost;
                    node_info.cumulative_cost = cost;
                    node_info.estimated_rows = alt.estimated_rows;
                    alt.plan->SetExplainInfo(std::move(node_info));
                    if (f.gc && f.gc->raw_rows.has_value()) {
                      stamp_raw_estimated_rows(alt.plan.get(), *f.gc->raw_rows,
                                               f.kids);
                    }
                  }
                };
                if (branch_and_bound_active_ && std::isfinite(f.ub) &&
                    score >= f.ub) {
                  ++pruned_branches_;
                  f.any_pruned = true;
                  f.min_pruned_lb = std::min(f.min_pruned_lb, score);
                  if (!f.is_root && !f.need_ord && !f.best &&
                      (!f.over_ub_best || score < f.over_ub_score)) {
                    f.over_ub_score = score;
                    f.over_ub_best =
                        BestPlan{.plan = alt.plan,
                                 .cost = cost,
                                 .estimated_rows = alt.estimated_rows,
                                 .children_cost = acc,
                                 .group = f.g,
                                 .expression_index = item.expr_idx,
                                 .startup_cost = startup_cost,
                                 .cost_breakdown = combined_bd};
                    record_node_explain();
                  }
                  continue;
                }
                if (!f.best || score < f.best_score ||
                    (score == f.best_score && is_empty)) {
                  f.best_score = score;
                  f.best = BestPlan{.plan = alt.plan,
                                    .cost = cost,
                                    .estimated_rows = alt.estimated_rows,
                                    .children_cost = acc,
                                    .group = f.g,
                                    .expression_index = item.expr_idx,
                                    .startup_cost = startup_cost,
                                    .cost_breakdown = combined_bd};
                  if (!f.is_root) {
                    record_node_explain();
                  }
                  if (f.is_root) {
                    f.best_alt_passthrough =
                        is_passthrough && alt.local_cost == 0.0;
                    f.best_alt = std::move(alt);
                  }
                }
              }
            });
        if (is_empty && f.best && f.best->plan &&
            f.best->plan->NodeKind() == PlanKind::kEmpty) {
          f.short_circuit_empty = true;
        }
        unbind_frame_cte(f);
        ++f.task_idx;
        f.stage = Stage::kNextTask;
        task_stack.push_back(
            SearchTask{.kind = TaskKind::kOptimizeExpr, .idx = cur_idx});
        break;
      }
    }
  }
  if (rule_stats_) {
    std::ostringstream out;
    out << "rule stats (steps=" << steps_ << ", pops=" << explore_pops
        << "):\n";
    std::vector<std::pair<std::string, std::pair<size_t, uint64_t>>> entries;
    entries.reserve(rule_attempt_counts_.size());
    for (const auto& [name, cnt] : rule_attempt_counts_) {
      entries.emplace_back(name, std::pair{cnt, rule_attempt_nanos_[name]});
    }
    rg::sort(entries, [](const auto& a, const auto& b) {
      return a.second.second > b.second.second;
    });
    for (const auto& [name, t] : entries) {
      out << "  " << name << ' ' << t.first << " attempts, "
          << static_cast<double>(t.second) / 1e6 << "ms\n";
    }
    LOG(INFO) << out.str();
  }
  return root_res.best;
}

std::optional<plan_ir::ColumnId> ResolveOrderColumnId(
    const Memo& memo, const Group& grp, const ColumnName& col,
    std::string_view schema_hint, std::optional<std::string_view> rel_hint) {
  if (rel_hint.has_value() &&
      (col.schema.empty() ||
       (!schema_hint.empty() && IdentifierEquals(col.schema, schema_hint)))) {
    if (const auto cid = memo.ResolveColumnId(
            ColumnName(std::string(*rel_hint), col.name), &grp.relations)) {
      return cid;
    }
  }
  if (const auto cid = memo.ResolveColumnId(col, &grp.relations)) {
    return cid;
  }
  if (col.schema.empty() && !schema_hint.empty()) {
    if (const auto cid = memo.ResolveColumnId(
            ColumnName(std::string(schema_hint), col.name), &grp.relations)) {
      return cid;
    }
  }
  if (col.schema.empty() && grp.relations.size() == 1) {
    if (const auto cid = memo.ResolveColumnId(
            ColumnName(grp.relations.front(), col.name), &grp.relations)) {
      return cid;
    }
  }
  if (!col.schema.empty()) {
    const auto try_physical_alias =
        [&](std::string_view alias) -> std::optional<plan_ir::ColumnId> {
      const auto& tschemas = memo.GetTableSchemas();
      if (const auto sit = tschemas.find(std::string(alias));
          sit != tschemas.end() &&
          IdentifierEquals(sit->second.Name(), col.schema)) {
        return memo.ResolveColumnId(ColumnName(std::string(alias), col.name),
                                    &grp.relations);
      }
      return std::nullopt;
    };
    if (rel_hint.has_value()) {
      if (const auto cid = try_physical_alias(*rel_hint)) {
        return cid;
      }
    }
    if (grp.relations.size() == 1) {
      if (const auto cid = try_physical_alias(grp.relations.front())) {
        return cid;
      }
    }
  } else {
    return ResolveScopedOrSyntheticColumnId(memo, col, &grp.relations);
  }
  return std::nullopt;
}

namespace {

bool HasUniqueBareName(const Schema& sc, size_t idx,
                       std::string_view name) noexcept {
  for (size_t j = 0; j < sc.ColumnCount(); ++j) {
    if (j != idx && IdentifierEquals(sc.GetColumn(j).Name().name, name)) {
      return false;
    }
  }
  return true;
}

constexpr int kColLookupMiss = -1;
constexpr int kColLookupAmbiguous = -2;

// Lookup `col` over `sc[begin, end)` (treating `rel_name` as the side's owning
// relation if non-empty). When `allow_bare_fallback` is true and `col.schema`
// is non-empty, an unqualified column matches only if `rel_name` is empty or
// matches `col.schema`. Returns unique offset, `kColLookupMiss`, or
// `kColLookupAmbiguous`.
int LookupRangeOffset(const Schema& sc, size_t begin, size_t end,
                      std::string_view rel_name, const Col& col,
                      bool allow_bare_fallback) noexcept {
  end = std::min(end, static_cast<size_t>(sc.ColumnCount()));
  if (begin >= end) {
    return kColLookupMiss;
  }
  if (!col.schema.empty() && !rel_name.empty() &&
      !IdentifierEquals(rel_name, col.schema)) {
    return kColLookupMiss;
  }
  int found = kColLookupMiss;
  for (size_t i = begin; i < end; ++i) {
    const Col& cn = sc.GetColumn(i).Name();
    if (!IdentifierEquals(cn.name, col.name)) {
      continue;
    }
    const bool matches = col.schema.empty() ||
                         IdentifierEquals(cn.schema, col.schema) ||
                         (allow_bare_fallback && cn.schema.empty());
    if (!matches) {
      continue;
    }
    if (found >= 0) {
      return kColLookupAmbiguous;
    }
    found = static_cast<int>(i);
  }
  return found;
}

int LookupUnambiguousOffset(const Schema& sc, const Col& col) {
  int off = LookupRangeOffset(sc, 0, sc.ColumnCount(), sc.Name(), col, false);
  if (off == kColLookupMiss && !col.schema.empty()) {
    off = LookupRangeOffset(sc, 0, sc.ColumnCount(), sc.Name(), col, true);
  }
  if (off < 0 || static_cast<size_t>(off) >= sc.ColumnCount()) {
    return -1;
  }
  const size_t uoff = static_cast<size_t>(off);
  const Col out_col = sc.GetColumn(uoff).Name();
  if (sc.Offset(out_col) != off || !HasUniqueBareName(sc, uoff, out_col.name)) {
    return -1;
  }
  return off;
}

bool GroupContainsVectorSearch(const Memo& memo, const Group& grp) {
  constexpr size_t kMaxDepth = 16;
  std::vector<std::pair<const Group*, size_t>> stack{{&grp, 0}};
  std::unordered_set<GroupId> visited;
  if (grp.id < memo.GroupCount()) {
    visited.insert(memo.FindGroup(grp.id));
  }
  while (!stack.empty()) {
    const auto [cur, depth] = stack.back();
    stack.pop_back();
    for (const LE& e : cur->expressions) {
      if (e.operation == LO::kVectorSearch && e.vector_search != nullptr) {
        return true;
      }
      if (depth >= kMaxDepth) {
        continue;
      }
      for (const GroupId raw_ch : e.children) {
        if (raw_ch >= memo.GroupCount()) {
          continue;
        }
        const GroupId ch = memo.FindGroup(raw_ch);
        if (visited.insert(ch).second) {
          stack.emplace_back(&memo.Get(ch), depth + 1);
        }
      }
    }
  }
  return false;
}

bool IsVectorSearchExactDistanceColumn(
    const Memo& memo, const Group& grp, const TopNPlan& tn, const Col& col_name,
    std::optional<std::string_view> rel_hint) {
  if (!IdentifierEquals(col_name.name, "distance") ||
      !tn.ExplainLabel().starts_with("VectorSearchExact(")) {
    return false;
  }
  if (rel_hint.has_value() && !col_name.schema.empty() &&
      !IdentifierEquals(col_name.schema, *rel_hint)) {
    return false;
  }
  const Schema& tsc = tn.GetSchema();
  if (tsc.ColumnCount() == 0) {
    return false;
  }
  const int off = LookupUnambiguousOffset(tsc, col_name);
  if (off < 0 || static_cast<size_t>(off) + 1 != tsc.ColumnCount()) {
    return false;
  }
  const Plan& child = tn.Child();
  if (!child || child->NodeKind() != PlanKind::kSelection) {
    return false;
  }
  const auto& sel = static_cast<const SelectionPlan&>(*child);
  if (!sel.Predicate() || !sel.Src() ||
      sel.Src()->NodeKind() != PlanKind::kProjection) {
    return false;
  }
  const bool filters_dist_not_null =
      rg::any_of(SplitConjuncts(sel.Predicate()), [](const Expr& conj) {
        return conj && conj->Type() == TT::kUnaryExp &&
               conj->AsUnaryExpression().Op() == UnaryOperation::kIsNotNull &&
               IsCol(conj->AsUnaryExpression().Child()) &&
               IdentifierEquals(ColOf(conj->AsUnaryExpression().Child()).name,
                                "distance");
      });
  if (!filters_dist_not_null) {
    return false;
  }
  const auto& proj = static_cast<const ProjectionPlan&>(*sel.Src());
  const auto& pcols = proj.Columns();
  if (pcols.size() != tsc.ColumnCount() ||
      !IdentifierEquals(pcols.back().name, "distance") ||
      !pcols.back().expression ||
      pcols.back().expression->Type() != TT::kFunctionCallExp ||
      !IdentifierEquals(
          pcols.back().expression->AsFunctionCallExpression().FuncName(),
          "cosine_distance")) {
    return false;
  }
  return GroupContainsVectorSearch(memo, grp);
}

bool PlanPreservesColumnIdentityRec(  // NOLINT(misc-no-recursion)
    const Memo& memo, const Group& grp, const PlanBase& plan,
    const Col& col_name, plan_ir::ColumnId req_cid,
    std::optional<std::string_view> rel_hint, size_t depth) {
  if (depth >= 64) {
    return false;
  }
  const auto leaf_matches = [&]() {
    const auto cid = ResolveOrderColumnId(memo, grp, col_name,
                                          plan.GetSchema().Name(), rel_hint);
    return cid.has_value() && *cid == req_cid;
  };
  const auto recurse_single = [&](const PlanBase* child, const Col& next_col,
                                  std::optional<std::string_view> next_hint) {
    return child != nullptr &&
           PlanPreservesColumnIdentityRec(memo, grp, *child, next_col, req_cid,
                                          next_hint, depth + 1);
  };
  const auto recurse_single_child = [&](const PlanBase& node) {
    const auto ch = node.PlanChildren();
    return ch.size() == 1 && recurse_single(ch[0], col_name, rel_hint);
  };
  const auto recurse_extending = [&](const PlanBase* child) {
    if (child == nullptr) {
      return false;
    }
    const int off = LookupUnambiguousOffset(plan.GetSchema(), col_name);
    if (off < 0 ||
        static_cast<size_t>(off) >= child->GetSchema().ColumnCount()) {
      return false;
    }
    return recurse_single(child, col_name, rel_hint);
  };
  // Returns 0 if `col_name` uniquely belongs to left, 1 for right, -1
  // otherwise.
  const auto pick_two_sided = [&](const Schema& lsc, size_t lb, size_t le,
                                  std::string_view lrel, const Schema& rsc,
                                  size_t rb, size_t re,
                                  std::string_view rrel) -> int {
    int lo = LookupRangeOffset(lsc, lb, le, lrel, col_name, false);
    int ro = LookupRangeOffset(rsc, rb, re, rrel, col_name, false);
    if (lo == kColLookupAmbiguous || ro == kColLookupAmbiguous) {
      return -1;
    }
    if (lo == kColLookupMiss && ro == kColLookupMiss &&
        !col_name.schema.empty()) {
      lo = LookupRangeOffset(lsc, lb, le, lrel, col_name, true);
      ro = LookupRangeOffset(rsc, rb, re, rrel, col_name, true);
      if (lo == kColLookupAmbiguous || ro == kColLookupAmbiguous) {
        return -1;
      }
    }
    if ((lo >= 0 && ro >= 0) || (lo < 0 && ro < 0)) {
      return -1;
    }
    return lo >= 0 ? 0 : 1;
  };
  const auto lookup_side = [&](const Schema& sc,
                               std::string_view rel_name) -> int {
    int off =
        LookupRangeOffset(sc, 0, sc.ColumnCount(), rel_name, col_name, false);
    if (off == kColLookupMiss && !col_name.schema.empty()) {
      off =
          LookupRangeOffset(sc, 0, sc.ColumnCount(), rel_name, col_name, true);
    }
    return off;
  };
  const auto recurse_left_only = [&](const PlanBase* left,
                                     bool has_extra_cols) -> bool {
    if (left == nullptr) {
      return false;
    }
    const Schema& lsc = left->GetSchema();
    if (has_extra_cols) {
      const Schema& osc = plan.GetSchema();
      const int out_off = lookup_side(osc, osc.Name());
      if (out_off < 0 || static_cast<size_t>(out_off) >= lsc.ColumnCount()) {
        return false;
      }
    }
    if (lookup_side(lsc, lsc.Name()) < 0) {
      return false;
    }
    return recurse_single(left, col_name, std::nullopt);
  };
  const auto recurse_binary_join =
      [&](const PlanBase* left, const PlanBase* right, JoinKind kind) -> bool {
    if (IsSemiOrAntiJoinKind(kind) || kind == JoinKind::kMark) {
      return recurse_left_only(left, kind == JoinKind::kMark);
    }
    if (left == nullptr) {
      return false;
    }
    if (right == nullptr) {
      return recurse_left_only(left, plan.GetSchema().ColumnCount() >
                                         left->GetSchema().ColumnCount());
    }
    const Schema& lsc = left->GetSchema();
    const Schema& rsc = right->GetSchema();
    const int side = pick_two_sided(lsc, 0, lsc.ColumnCount(), lsc.Name(), rsc,
                                    0, rsc.ColumnCount(), rsc.Name());
    if (side < 0) {
      return false;
    }
    return side == 0 ? recurse_single(left, col_name, std::nullopt)
                     : recurse_single(right, col_name, std::nullopt);
  };

  switch (plan.NodeKind()) {
    case PlanKind::kEmpty:
      return true;
    case PlanKind::kFullScan:
    case PlanKind::kIndexScan:
    case PlanKind::kIndexOnlyScan:
    case PlanKind::kBitmapScan:
    case PlanKind::kMultiIndexCoveringScan:
    case PlanKind::kVectorSearch:
    case PlanKind::kMinMaxIndex:
    case PlanKind::kValues:
    case PlanKind::kDummyScan:
    case PlanKind::kSkipScanDistinct:
      return leaf_matches();
    case PlanKind::kProjection: {
      const auto& pr = static_cast<const ProjectionPlan&>(plan);
      const Schema& psc = pr.GetSchema();
      const auto& cols = pr.Columns();
      const int off = LookupUnambiguousOffset(psc, col_name);
      if (off < 0 || static_cast<size_t>(off) >= cols.size()) {
        return false;
      }
      const size_t uoff = static_cast<size_t>(off);
      if (!IsCol(cols[uoff].expression) || !pr.GetSource()) {
        return false;
      }
      const Col src_col = ColOf(cols[uoff].expression);
      const auto src_id = ResolveOrderColumnId(
          memo, grp, src_col, pr.GetSource()->GetSchema().Name(), rel_hint);
      if (!src_id.has_value()) {
        return false;
      }
      if (*src_id == req_cid) {
        return recurse_single(pr.GetSource().get(), src_col, rel_hint);
      }
      if (rel_hint.has_value() && !src_col.schema.empty() &&
          !Has(grp.relations, src_col.schema) &&
          Has(grp.relations, *rel_hint) &&
          IdentifierEquals(src_col.name, col_name.name)) {
        const auto outer_cid = memo.ResolveColumnId(
            Col(std::string(*rel_hint), col_name.name), &grp.relations);
        if (outer_cid.has_value() && *outer_cid == req_cid) {
          return PlanPreservesColumnIdentityRec(memo, grp, *pr.GetSource(),
                                                src_col, *src_id, std::nullopt,
                                                depth + 1);
        }
      }
      return false;
    }
    case PlanKind::kSelection:
      return recurse_single(static_cast<const SelectionPlan&>(plan).Src().get(),
                            col_name, rel_hint);
    case PlanKind::kLimit:
      return recurse_single(static_cast<const LimitPlan&>(plan).Src().get(),
                            col_name, rel_hint);
    case PlanKind::kSort:
      return recurse_single(static_cast<const SortPlan&>(plan).Child().get(),
                            col_name, rel_hint);
    case PlanKind::kIncrementalSort:
      return recurse_single(
          static_cast<const IncrementalSortPlan&>(plan).Child().get(), col_name,
          rel_hint);
    case PlanKind::kTopN: {
      const auto& tn = static_cast<const TopNPlan&>(plan);
      if (IsVectorSearchExactDistanceColumn(memo, grp, tn, col_name,
                                            rel_hint)) {
        return leaf_matches();
      }
      return recurse_single(tn.Child().get(), col_name, rel_hint);
    }
    case PlanKind::kSortDistinct:
      return recurse_single(
          static_cast<const SortDistinctPlan&>(plan).Child().get(), col_name,
          rel_hint);
    case PlanKind::kSample:
      return recurse_single(static_cast<const SamplePlan&>(plan).Child().get(),
                            col_name, rel_hint);
    case PlanKind::kDistinct:
      return recurse_single_child(plan);
    case PlanKind::kWindow:
      return recurse_extending(
          static_cast<const WindowPlan&>(plan).GetSource().get());
    case PlanKind::kUnnest: {
      const auto ch = plan.PlanChildren();
      return ch.size() == 1 && recurse_extending(ch[0]);
    }
    case PlanKind::kRelationRename: {
      const auto& rr = static_cast<const RelationRenamePlan&>(plan);
      if (rr.IsSharedCte()) {
        return true;
      }
      const Plan& src = rr.GetSource();
      if (!src) {
        return false;
      }
      // `RelationRenamePlan` overwrites every output column's qualifier with
      // `rr.RelationName()`. Strip it back to the unique bare child column name
      // so wrapped projections exposing physical qualifiers (e.g. projected
      // aliased IndexScan) still resolve their slot without relaxing `schema`
      // matching for unrelated relations or duplicate bare names.
      const Schema& rsc = rr.GetSchema();
      const int off =
          LookupRangeOffset(rsc, 0, rsc.ColumnCount(), rsc.Name(), col_name,
                            /*allow_bare_fallback=*/false);
      if (off == kColLookupAmbiguous) {
        return false;
      }
      Col next_col = col_name;
      const Schema& ssc = src->GetSchema();
      if (off >= 0 && static_cast<size_t>(off) < ssc.ColumnCount()) {
        next_col = Col("", ssc.GetColumn(static_cast<size_t>(off)).Name().name);
      }
      if (rel_hint.has_value() && !rr.RelationName().empty() &&
          !IdentifierEquals(rr.RelationName(), *rel_hint) &&
          !Has(grp.relations, rr.RelationName()) &&
          Has(grp.relations, *rel_hint) &&
          IdentifierEquals(next_col.name, col_name.name)) {
        const auto outer_cid = memo.ResolveColumnId(
            Col(std::string(*rel_hint), col_name.name), &grp.relations);
        const auto inner_cid = ResolveOrderColumnId(
            memo, grp, Col(rr.RelationName(), next_col.name), "", std::nullopt);
        if (!outer_cid.has_value() || *outer_cid != req_cid ||
            !inner_cid.has_value()) {
          return false;
        }
        return PlanPreservesColumnIdentityRec(memo, grp, *src, next_col,
                                              *inner_cid, rr.RelationName(),
                                              depth + 1);
      }
      return recurse_single(src.get(), next_col, rr.RelationName());
    }
    case PlanKind::kAggregation: {
      const auto& agg = static_cast<const AggregationPlan&>(plan);
      const int off = LookupUnambiguousOffset(agg.GetSchema(), col_name);
      const auto& gks = agg.GroupKeys();
      const auto ch = agg.PlanChildren();
      if (off < 0 || ch.size() != 1 || ch[0] == nullptr) {
        return false;
      }
      if (static_cast<size_t>(off) >= gks.size()) {
        const auto* info = memo.Columns().LookupColumn(req_cid);
        if (info == nullptr || info->table_occ.Valid() ||
            !info->qualifier.empty() || !col_name.schema.empty()) {
          return false;
        }
        const std::string& out_name =
            agg.GetSchema().GetColumn(static_cast<size_t>(off)).Name().name;
        if (!IdentifierEquals(info->name, out_name)) {
          return false;
        }
        const auto cid = memo.Columns().FindColumn("", col_name.name);
        return cid.has_value() && *cid == req_cid;
      }
      const Expr& gk_expr = gks[static_cast<size_t>(off)].expression;
      if (!IsCol(gk_expr)) {
        return false;
      }
      const Col src_col = ColOf(gk_expr);
      const auto src_id = ResolveOrderColumnId(
          memo, grp, src_col, ch[0]->GetSchema().Name(), rel_hint);
      if (!src_id.has_value() || *src_id != req_cid) {
        return false;
      }
      return recurse_single(ch[0], src_col, rel_hint);
    }
    case PlanKind::kProduct: {
      const auto& prod = static_cast<const ProductPlan&>(plan);
      const JoinKind kind = prod.Kind();
      if (IsSemiOrAntiJoinKind(kind) || kind == JoinKind::kMark) {
        return recurse_left_only(prod.Left().get(), kind == JoinKind::kMark);
      }
      if (prod.Right() != nullptr || prod.RightTable() == nullptr) {
        return recurse_binary_join(prod.Left().get(), prod.Right().get(), kind);
      }
      if (!prod.Left()) {
        return false;
      }
      const Schema& lsc = prod.Left()->GetSchema();
      const Schema& rsc = prod.RightTable()->GetSchema();
      const int side = pick_two_sided(lsc, 0, lsc.ColumnCount(), lsc.Name(),
                                      rsc, 0, rsc.ColumnCount(), rsc.Name());
      if (side < 0) {
        return false;
      }
      if (side == 0) {
        return recurse_single(prod.Left().get(), col_name, std::nullopt);
      }
      const auto rcid =
          ResolveOrderColumnId(memo, grp, col_name, rsc.Name(), std::nullopt);
      return rcid.has_value() && *rcid == req_cid;
    }
    case PlanKind::kMergeJoin: {
      const auto& mj = static_cast<const MergeJoinPlan&>(plan);
      return recurse_binary_join(mj.Left().get(), mj.Right().get(), mj.Kind());
    }
    case PlanKind::kBandJoin: {
      const auto& bj = static_cast<const BandJoinPlan&>(plan);
      return recurse_binary_join(bj.Left().get(), bj.Right().get(), bj.Kind());
    }
    case PlanKind::kApply: {
      const auto& ap = static_cast<const ApplyPlan&>(plan);
      const auto ch = ap.PlanChildren();
      if (ch.empty() || ch.size() > 2) {
        return false;
      }
      return recurse_binary_join(ch[0], ch.size() == 2 ? ch[1] : nullptr,
                                 ap.Kind());
    }
    case PlanKind::kLateMaterializationJoin: {
      const auto& lm = static_cast<const LateMaterializationJoinPlan&>(plan);
      if (!lm.Left()) {
        return false;
      }
      const Schema& lsc = lm.Left()->GetSchema();
      const Schema& out_sc = lm.GetSchema();
      const size_t lw = std::min(lsc.ColumnCount(), out_sc.ColumnCount());
      const std::string_view rsc_name =
          lm.RightTable() != nullptr
              ? std::string_view(lm.RightTable()->GetSchema().Name())
              : std::string_view{};
      const int side =
          pick_two_sided(lsc, 0, lsc.ColumnCount(), lsc.Name(), out_sc, lw,
                         out_sc.ColumnCount(), rsc_name);
      if (side < 0) {
        return false;
      }
      if (side == 0) {
        return recurse_single(lm.Left().get(), col_name, std::nullopt);
      }
      const auto rcid =
          ResolveOrderColumnId(memo, grp, col_name, rsc_name, std::nullopt);
      return rcid.has_value() && *rcid == req_cid;
    }
    case PlanKind::kFreeJoin: {
      const auto& fj = static_cast<const FreeJoinPlan&>(plan);
      const PlanBase* match = nullptr;
      for (const FreeJoinAtom& atom : fj.Atoms()) {
        if (!atom.input) {
          continue;
        }
        const Schema& asc = atom.input->GetSchema();
        int off = asc.Offset(col_name);
        if (off < 0 && !col_name.schema.empty()) {
          off = asc.Offset(Col("", col_name.name));
        }
        if (off >= 0) {
          if (match != nullptr) {
            return false;
          }
          match = atom.input.get();
        }
      }
      return recurse_single(match, col_name, std::nullopt);
    }
    case PlanKind::kSetOperation: {
      const int off = LookupUnambiguousOffset(plan.GetSchema(), col_name);
      const auto ch = plan.PlanChildren();
      if (off < 0 || ch.empty()) {
        return false;
      }
      const size_t uoff = static_cast<size_t>(off);
      return rg::all_of(ch, [&](const PlanBase* kid) {
        return kid != nullptr && uoff < kid->GetSchema().ColumnCount() &&
               recurse_single(kid, kid->GetSchema().GetColumn(uoff).Name(),
                              std::nullopt);
      });
    }
    case PlanKind::kRecursiveCte:
    case PlanKind::kGroupBy:
    case PlanKind::kDerivedInput:
    case PlanKind::kOther:
      return false;
  }
  return false;
}

}  // namespace

bool SearchEngine::PlanPreservesColumnIdentity(
    const Memo& memo, const Group& grp, const PlanBase& plan,
    const ColumnName& col_name, plan_ir::ColumnId req_cid,
    std::optional<std::string_view> rel_hint) {
  return PlanPreservesColumnIdentityRec(memo, grp, plan, col_name, req_cid,
                                        rel_hint, 0);
}

bool ExtractProvidedOrderAtoms(  // NOLINT(misc-no-recursion)
    const Memo& memo, const Group& grp, const PlanBase& plan,
    std::vector<OrderAtom>* out, std::optional<std::string_view> rel_hint) {
  constexpr uint8_t kCiByte = static_cast<uint8_t>(Collation::kCaseInsensitive);
  const std::string_view sc_name = plan.GetSchema().Name();
  auto push_expr_atom = [&](const Expr& expr, bool asc, std::optional<bool> nf,
                            Collation coll) -> bool {
    const ExpressionBase* u = coll != Collation::kNone
                                  ? plan_detail::UnwrapCollateKey(expr)
                                  : expr.get();
    if (!u || u->Type() != TT::kColumnValue) {
      return false;
    }
    const auto cid = ResolveOrderColumnId(
        memo, grp, u->AsColumnValue().GetColumnName(), sc_name, rel_hint);
    if (!cid.has_value()) {
      return false;
    }
    out->push_back(
        OrderAtom{*cid, asc, nf.value_or(asc), CanonicalOrderCollation(coll)});
    return true;
  };
  auto extract_sort_keys = [&](const std::vector<SortKey>& keys) {
    for (const SortKey& k : keys) {
      if (!push_expr_atom(k.expression, k.ascending, k.nulls_first,
                          k.collation)) {
        break;
      }
    }
    return !out->empty();
  };
  switch (plan.NodeKind()) {
    case PlanKind::kSort:
      return extract_sort_keys(static_cast<const SortPlan&>(plan).Keys());
    case PlanKind::kIncrementalSort: {
      const auto& is = static_cast<const IncrementalSortPlan&>(plan);
      if (!extract_sort_keys(is.PrefixKeys())) {
        return false;
      }
      if (out->size() == is.PrefixKeys().size()) {
        extract_sort_keys(is.SuffixKeys());
      }
      return true;
    }
    case PlanKind::kTopN: {
      const auto& tn = static_cast<const TopNPlan&>(plan);
      for (const TopNKey& k : tn.Keys()) {
        if (!push_expr_atom(k.expression, k.ascending, k.nulls_first,
                            k.collation)) {
          break;
        }
      }
      return !out->empty();
    }
    case PlanKind::kSetOperation:
      return extract_sort_keys(
          static_cast<const SetOperationPlan&>(plan).OrderKeys());
    case PlanKind::kAggregation: {
      const auto& agg = static_cast<const AggregationPlan&>(plan);
      if (agg.Strategy() != AggregationStrategy::kStream) {
        return false;
      }
      const auto& gks = agg.GroupKeys();
      for (size_t i = 0; i < gks.size(); ++i) {
        const Collation coll = agg.OrderCollationAt(i);
        const ExpressionBase* u =
            coll != Collation::kNone
                ? plan_detail::UnwrapCollateKey(gks[i].expression)
                : gks[i].expression.get();
        if (!gks[i].name.empty() && u != nullptr &&
            u->Type() == TT::kColumnValue &&
            !IdentifierEquals(gks[i].name,
                              u->AsColumnValue().GetColumnName().name)) {
          break;
        }
        if (!push_expr_atom(gks[i].expression, true, true, coll)) {
          break;
        }
      }
      return !out->empty();
    }
    case PlanKind::kMergeJoin: {
      const auto& mj = static_cast<const MergeJoinPlan&>(plan);
      if (IsRightOuterJoinKind(mj.Kind()) || IsFullOuterJoinKind(mj.Kind()) ||
          !mj.Left()) {
        return false;
      }
      std::vector<OrderAtom> left_ord;
      if (!ExtractProvidedOrderAtoms(memo, grp, *mj.Left(), &left_ord,
                                     rel_hint)) {
        return false;
      }
      const auto& lkeys = mj.LeftKeys();
      const std::string_view lsc_name = mj.Left()->GetSchema().Name();
      const size_t n = std::min(left_ord.size(), lkeys.size());
      for (size_t i = 0; i < n; ++i) {
        const auto lcid =
            ResolveOrderColumnId(memo, grp, lkeys[i], lsc_name, rel_hint);
        if (!lcid.has_value() || left_ord[i].column != *lcid ||
            left_ord[i].ascending != mj.IsKeyAscending(i)) {
          break;
        }
        out->push_back(left_ord[i]);
      }
      return !out->empty();
    }
    case PlanKind::kBandJoin: {
      const auto& bj = static_cast<const BandJoinPlan&>(plan);
      if (bj.IsIeJoin() || IsLeftOuterJoinKind(bj.Kind()) ||
          IsRightOuterJoinKind(bj.Kind()) || IsFullOuterJoinKind(bj.Kind()) ||
          bj.Kind() == JoinKind::kSingle || bj.LeftKeys().empty() ||
          !bj.Left()) {
        return false;
      }
      std::vector<OrderAtom> left_ord;
      if (!ExtractProvidedOrderAtoms(memo, grp, *bj.Left(), &left_ord,
                                     rel_hint) ||
          left_ord.empty()) {
        return false;
      }
      const auto lcid =
          ResolveOrderColumnId(memo, grp, bj.LeftKeys().front(),
                               bj.Left()->GetSchema().Name(), rel_hint);
      if (!lcid.has_value() || left_ord[0].column != *lcid ||
          !left_ord[0].ascending) {
        return false;
      }
      out->push_back(left_ord[0]);
      return true;
    }
    case PlanKind::kProduct: {
      const auto& prod = static_cast<const ProductPlan&>(plan);
      return prod.PreservesLeftOrder() && prod.Left() &&
             ExtractProvidedOrderAtoms(memo, grp, *prod.Left(), out, rel_hint);
    }
    case PlanKind::kLateMaterializationJoin: {
      const auto& lm = static_cast<const LateMaterializationJoinPlan&>(plan);
      if (!lm.Left()) {
        return false;
      }
      if (lm.Identity() == LateMaterializationIdentity::kRowId) {
        return ExtractProvidedOrderAtoms(memo, grp, *lm.Left(), out, rel_hint);
      }
      std::vector<OrderAtom> left_ord;
      if (!ExtractProvidedOrderAtoms(memo, grp, *lm.Left(), &left_ord,
                                     rel_hint)) {
        return false;
      }
      const auto& lkeys = lm.LeftKeys();
      const std::string_view lsc_name = lm.Left()->GetSchema().Name();
      const size_t n = std::min(left_ord.size(), lkeys.size());
      for (size_t i = 0; i < n; ++i) {
        const auto lcid =
            ResolveOrderColumnId(memo, grp, lkeys[i], lsc_name, rel_hint);
        if (!lcid.has_value() || left_ord[i].column != *lcid ||
            !left_ord[i].ascending) {
          break;
        }
        out->push_back(left_ord[i]);
      }
      return !out->empty();
    }
    case PlanKind::kFullScan: {
      const auto& fs = static_cast<const FullScanPlan&>(plan);
      if (!fs.ReportsClusteredOrder()) {
        return false;
      }
      const slot_t col_slot = fs.ClusteredColumn();
      const Schema& tsc = fs.ScanSource()->GetSchema();
      if (col_slot >= tsc.ColumnCount()) {
        return false;
      }
      const Column& col = tsc.GetColumn(col_slot);
      const auto cid =
          ResolveOrderColumnId(memo, grp, col.Name(), tsc.Name(), rel_hint);
      if (!cid.has_value()) {
        return false;
      }
      const Collation coll = col.GetCollation() == kCiByte
                                 ? Collation::kCaseInsensitive
                                 : Collation::kBinary;
      out->push_back(OrderAtom{*cid, true, true, coll});
      return true;
    }
    case PlanKind::kIndexScan:
    case PlanKind::kIndexOnlyScan: {
      const Table* tbl = plan.ScanSource();
      if (tbl == nullptr) {
        return false;
      }
      const Index& idx =
          plan.NodeKind() == PlanKind::kIndexScan
              ? static_cast<const IndexScanPlan&>(plan).GetIndex()
              : static_cast<const IndexOnlyScanPlan&>(plan).GetIndex();
      const bool asc =
          plan.NodeKind() == PlanKind::kIndexScan
              ? static_cast<const IndexScanPlan&>(plan).IsAscending()
              : static_cast<const IndexOnlyScanPlan&>(plan).IsAscending();
      const Schema& tsc = tbl->GetSchema();
      std::vector<Expr> pexprs;
      std::vector<bool> pasc;
      std::vector<std::optional<bool>> pnf;
      for (size_t i = 0; i < idx.sc_.key_.size(); ++i) {
        const slot_t slot = idx.sc_.key_[i];
        if (slot >= tsc.ColumnCount()) {
          break;
        }
        const Column& kcol = tsc.GetColumn(slot);
        pexprs.push_back(ColumnValueExp(kcol.Name()));
        pasc.push_back(asc);
        pnf.push_back(asc);
        if (!plan.IsOrderedBy(pexprs, pasc, pnf)) {
          break;
        }
        const auto cid =
            ResolveOrderColumnId(memo, grp, kcol.Name(), tsc.Name(), rel_hint);
        if (!cid.has_value()) {
          break;
        }
        const Collation kcoll =
            (idx.sc_.KeyCollation(i) == Collation::kCaseInsensitive ||
             kcol.GetCollation() == kCiByte)
                ? Collation::kCaseInsensitive
                : Collation::kBinary;
        out->push_back(OrderAtom{*cid, asc, asc, kcoll});
      }
      return !out->empty();
    }
    case PlanKind::kSkipScanDistinct: {
      const auto& ss = static_cast<const SkipScanDistinctPlan&>(plan);
      if (!ss.IsAscending() || ss.SelectItems().empty() ||
          !IsCol(ss.SelectItems()[0].expression)) {
        return false;
      }
      const Expr& key_expr = ss.SelectItems()[0].expression;
      if (!ss.IsOrderedBy({key_expr}, {true}, {true})) {
        return false;
      }
      const Collation expr_coll =
          CollationOfExpression(key_expr, ss.GetSchema());
      const Collation idx_coll = ss.GetIndex().sc_.key_.empty()
                                     ? Collation::kNone
                                     : ss.GetIndex().sc_.KeyCollation(0);
      const Collation coll = (expr_coll == Collation::kCaseInsensitive ||
                              idx_coll == Collation::kCaseInsensitive)
                                 ? Collation::kCaseInsensitive
                                 : Collation::kBinary;
      return push_expr_atom(key_expr, true, true, coll);
    }
    case PlanKind::kVectorSearch: {
      const auto& vs = static_cast<const VectorSearchPlan&>(plan);
      const Schema& vsc = vs.GetSchema();
      if (vsc.ColumnCount() == 0) {
        return false;
      }
      const Column& dist_col = vsc.GetColumn(vsc.ColumnCount() - 1);
      if (!vs.IsOrderedBy({ColumnValueExp(dist_col.Name())}, {true}, {true})) {
        return false;
      }
      const auto cid = ResolveOrderColumnId(memo, grp, dist_col.Name(),
                                            vsc.Name(), rel_hint);
      if (!cid.has_value()) {
        return false;
      }
      // `distance` is NOT NULL and ascending; keep nulls_first=false atom for
      // compatibility while `PopulateOrderDfsaGroupContext` marks `distance`
      // NOT NULL so both ASC NULLS FIRST and ASC NULLS LAST are satisfied.
      out->push_back(OrderAtom{*cid, true, false, Collation::kBinary});
      return true;
    }
    case PlanKind::kSelection: {
      const auto& s = static_cast<const SelectionPlan&>(plan);
      return s.Src() &&
             ExtractProvidedOrderAtoms(memo, grp, *s.Src(), out, rel_hint);
    }
    case PlanKind::kLimit: {
      const auto& l = static_cast<const LimitPlan&>(plan);
      return l.Src() &&
             ExtractProvidedOrderAtoms(memo, grp, *l.Src(), out, rel_hint);
    }
    case PlanKind::kSortDistinct: {
      const auto& sd = static_cast<const SortDistinctPlan&>(plan);
      return sd.Child() &&
             ExtractProvidedOrderAtoms(memo, grp, *sd.Child(), out, rel_hint);
    }
    case PlanKind::kSample: {
      const auto& sp = static_cast<const SamplePlan&>(plan);
      return sp.Spec().method != TableSampleMethod::kReservoir &&
             sp.Spec().method != TableSampleMethod::kSystem && sp.Child() &&
             ExtractProvidedOrderAtoms(memo, grp, *sp.Child(), out, rel_hint);
    }
    case PlanKind::kWindow: {
      const auto& w = static_cast<const WindowPlan&>(plan);
      return !w.SpillCapable() && w.GetSource() &&
             ExtractProvidedOrderAtoms(memo, grp, *w.GetSource(), out,
                                       rel_hint);
    }
    case PlanKind::kRelationRename: {
      const auto& rr = static_cast<const RelationRenamePlan&>(plan);
      if (rr.IsSharedCte() || !rr.GetSource()) {
        return false;
      }
      std::vector<OrderAtom> src_atoms;
      if (!ExtractProvidedOrderAtoms(memo, grp, *rr.GetSource(), &src_atoms,
                                     rr.RelationName())) {
        return false;
      }
      const std::string& alias = rr.RelationName();
      const bool remap_inner = !alias.empty() && Has(grp.relations, alias);
      for (OrderAtom& atom : src_atoms) {
        if (remap_inner) {
          const auto* info = memo.Columns().LookupColumn(atom.column);
          if (info != nullptr && !info->qualifier.empty() &&
              !IdentifierEquals(info->qualifier, alias) &&
              !Has(grp.relations, info->qualifier) && !info->name.empty()) {
            const int off =
                LookupUnambiguousOffset(rr.GetSchema(), Col(alias, info->name));
            const auto mapped_id =
                off >= 0 ? memo.ResolveColumnId(Col(alias, info->name),
                                                &grp.relations)
                         : std::nullopt;
            if (!mapped_id.has_value()) {
              break;
            }
            atom.column = *mapped_id;
          }
        }
        out->push_back(atom);
      }
      return !out->empty();
    }
    case PlanKind::kProjection: {
      const auto& pr = static_cast<const ProjectionPlan&>(plan);
      if (!pr.GetSource()) {
        return false;
      }
      std::vector<OrderAtom> child_ord;
      if (!ExtractProvidedOrderAtoms(memo, grp, *pr.GetSource(), &child_ord,
                                     rel_hint)) {
        return false;
      }
      const auto& cols = pr.Columns();
      const Schema& psc = pr.GetSchema();
      const std::string_view src_sc = pr.GetSource()->GetSchema().Name();
      for (const OrderAtom& ck : child_ord) {
        bool mapped = false;
        for (size_t i = 0; i < cols.size() && i < psc.ColumnCount(); ++i) {
          if (!IsCol(cols[i].expression)) {
            continue;
          }
          const Col& src_col = ColOf(cols[i].expression);
          const auto src_id =
              ResolveOrderColumnId(memo, grp, src_col, src_sc, rel_hint);
          if (!src_id.has_value() || *src_id != ck.column) {
            continue;
          }
          const Col out_col = psc.GetColumn(i).Name();
          if (psc.Offset(out_col) != static_cast<int>(i)) {
            continue;
          }
          bool dup_name = false;
          for (size_t j = 0; j < psc.ColumnCount(); ++j) {
            if (j != i &&
                IdentifierEquals(psc.GetColumn(j).Name().name, out_col.name)) {
              dup_name = true;
              break;
            }
          }
          if (dup_name) {
            continue;
          }
          const auto out_id =
              ResolveOrderColumnId(memo, grp, out_col, psc.Name(), rel_hint);
          // Only preserve unambiguous identity pass-through columns; renaming
          // `a AS b` onto a distinct base column `b` must not inherit `b`'s
          // ECs, constants, or FDs in `grp`.
          const bool cte_alias_passthrough =
              rel_hint.has_value() && !src_col.schema.empty() &&
              !Has(grp.relations, src_col.schema) &&
              Has(grp.relations, *rel_hint) &&
              IdentifierEquals(src_col.name, out_col.name);
          if (out_id.has_value() &&
              (*out_id == *src_id || cte_alias_passthrough)) {
            out->push_back(
                OrderAtom{*out_id, ck.ascending, ck.nulls_first, ck.collation});
            mapped = true;
            break;
          }
        }
        if (!mapped) {
          break;
        }
      }
      return !out->empty();
    }
    default:
      return false;
  }
}

bool OrderCollationFastPathSafe(const PlanBase& plan) noexcept {
  const PlanBase* cur = &plan;
  for (size_t depth = 0; cur != nullptr && depth < 64; ++depth) {
    switch (cur->NodeKind()) {
      case PlanKind::kFullScan:
      case PlanKind::kSkipScanDistinct:
        return false;
      case PlanKind::kProduct: {
        const auto* prod = static_cast<const ProductPlan*>(cur);
        if (!prod->PreservesLeftOrder()) {
          return false;
        }
        cur = prod->Left().get();
        break;
      }
      case PlanKind::kLateMaterializationJoin:
        cur =
            static_cast<const LateMaterializationJoinPlan*>(cur)->Left().get();
        break;
      case PlanKind::kRelationRename: {
        const auto* rr = static_cast<const RelationRenamePlan*>(cur);
        if (rr->IsSharedCte()) {
          return false;
        }
        cur = rr->GetSource().get();
        break;
      }
      case PlanKind::kSample: {
        const auto* sp = static_cast<const SamplePlan*>(cur);
        if (sp->Spec().method == TableSampleMethod::kReservoir ||
            sp->Spec().method == TableSampleMethod::kSystem) {
          return false;
        }
        cur = sp->Child().get();
        break;
      }
      case PlanKind::kWindow: {
        const auto* w = static_cast<const WindowPlan*>(cur);
        if (w->SpillCapable()) {
          return false;
        }
        cur = w->GetSource().get();
        break;
      }
      case PlanKind::kVectorSearch:
        return true;
      case PlanKind::kSelection:
        cur = static_cast<const SelectionPlan*>(cur)->Src().get();
        break;
      case PlanKind::kLimit:
        cur = static_cast<const LimitPlan*>(cur)->Src().get();
        break;
      case PlanKind::kSortDistinct:
        cur = static_cast<const SortDistinctPlan*>(cur)->Child().get();
        break;
      case PlanKind::kProjection:
        cur = static_cast<const ProjectionPlan*>(cur)->GetSource().get();
        break;
      case PlanKind::kMergeJoin:
        cur = static_cast<const MergeJoinPlan*>(cur)->Left().get();
        break;
      case PlanKind::kBandJoin:
        cur = static_cast<const BandJoinPlan*>(cur)->Left().get();
        break;
      default:
        return true;
    }
  }
  return false;
}

void PopulateOrderDfsaGroupContext(const Memo& memo, const Group& grp,
                                   const Schema* plan_sc,
                                   OrderDfsa::GroupContext* out,
                                   bool* used_plan_sc) {
  if (used_plan_sc != nullptr) {
    *used_plan_sc = false;
  }
  if (out == nullptr) {
    return;
  }
  const LogicalProperties& lp = grp.logical_properties;
  out->not_null = lp.not_null_column_ids;
  bool has_vector_search = false;
  for (const LE& e : grp.expressions) {
    if (e.operation == LO::kVectorSearch) {
      has_vector_search = true;
      const std::string_view rel =
          (grp.relations.size() == 1 && !grp.relations[0].empty())
              ? std::string_view(grp.relations[0])
              : (!e.table.empty() ? std::string_view(e.table)
                                  : (!grp.relations.empty()
                                         ? std::string_view(grp.relations[0])
                                         : std::string_view{}));
      if (const auto cid = ResolveOrderColumnId(
              memo, grp, Col(std::string(rel), "distance"), rel)) {
        out->not_null.Set(cid->value);
      }
      if (e.output_schema.ColumnCount() > 0) {
        const Column& last =
            e.output_schema.GetColumn(e.output_schema.ColumnCount() - 1);
        if (IdentifierEquals(last.Name().name, "distance")) {
          if (const auto lcid = ResolveOrderColumnId(memo, grp, last.Name(),
                                                     e.output_schema.Name())) {
            out->not_null.Set(lcid->value);
          }
        }
      }
    }
  }
  if (has_vector_search && plan_sc != nullptr) {
    for (size_t i = 0; i < plan_sc->ColumnCount(); ++i) {
      const Column& col = plan_sc->GetColumn(i);
      if (IdentifierEquals(col.Name().name, "distance") && col.IsNotNull()) {
        if (const auto cid =
                ResolveOrderColumnId(memo, grp, col.Name(), plan_sc->Name())) {
          if (!out->not_null.Test(cid->value)) {
            out->not_null.Set(cid->value);
            if (used_plan_sc != nullptr) {
              *used_plan_sc = true;
            }
          }
        }
      }
    }
  }
  lp.constant_column_ids.ForEachBit([&](size_t bit) {
    out->AddConstant(plan_ir::ColumnId{static_cast<uint32_t>(bit)},
                     Collation::kBinary);
  });
  for (const TypedEquivalenceClass& tec : lp.typed_equivalence_classes) {
    if (tec.column_ids.size() < 2) {
      continue;
    }
    const Collation tc = static_cast<Collation>(tec.collation);
    for (size_t i = 1; i < tec.column_ids.size(); ++i) {
      out->AddEquivalence(tec.column_ids[0], tec.column_ids[i], tc);
    }
  }
  for (const FunctionalDependency& fd : lp.functional_dependencies) {
    if (fd.determinant_ids.empty() || fd.dependent_ids.empty() ||
        fd.determinant_ids.size() != fd.determinant.size() ||
        fd.dependent_ids.size() != fd.dependent.size()) {
      continue;
    }
    const auto [det_c, dep_c] =
        ResolveFdCollations(memo, grp, plan_sc, fd, used_plan_sc);
    out->AddFunctionalDep(ColumnFunctionalDep{
        .determinant = fd.determinant_ids,
        .dependent = fd.dependent_ids,
        .det_collation = det_c,
        .dep_collation = dep_c,
    });
  }
}

}  // namespace tinylamb::cascades
