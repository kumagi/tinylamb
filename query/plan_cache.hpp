/**
 * Copyright 2026 KUMAZAKI Hiroki
 * Licensed under the Apache License, Version 2.0.
 */

#ifndef TINYLAMB_PLAN_CACHE_HPP
#define TINYLAMB_PLAN_CACHE_HPP

// Phase 2-1: compiled-plan cache ("prepared plans"), the compiled-plan cache
// design notes.
//
// Key:    SQL fingerprint, database and schema/statistics epoch, optimizer
//         toggles, and memory settings used to select the physical plan.
// Value:  a CompiledPlan, one of
//           (a) kSelect/kUpdate/kDelete: a plan whose bindable literals are
//               ParameterSlots. Replay binds the incoming values into those
//               slots and rebuilds index seek keys from the predicate, so a
//               repeated shape hits regardless of its literals. A SELECT whose
//               later execution is both slower than 50ms and at least 8x its
//               first replay is dropped and planned again (parameter sniffing).
//               Shapes that cannot keep the slots fall back to an
//               identical-parameter replay and are never permanently retired.
//           (b) kInsert: a parametric artifact whose bindable literals were
//               replaced by ParameterSlot placeholders; runtime values are
//               injected per execution ("prepared" style), so every repeated
//               INSERT shape hits regardless of its literal values.
//
// Invalidation: Database::BumpSchemaEpoch() advances on CREATE TABLE / DROP
// TABLE / CREATE INDEX / statistics refresh (ANALYZE). Entries whose epoch no
// longer matches are dropped lazily on lookup and recompiled through the
// legacy path. Row-count drift between ANALYZEs only skews cost estimates,
// never results, so it does not need its own invalidation trigger -- with one
// exception: a *clustered index order* a full scan reports is a measured,
// revocable proof (plan/full_scan_plan.hpp). A statement planned while such a
// proof was live may have baked an order assumption into its tree (a folded
// LIMIT, an incremental sort over the clustered prefix), which a later
// execution of the cached plan would take at face value. SqlEngine therefore
// keeps such statements out of this cache: it samples
// AnyResolvedTableHasClusteredOrder() before optimizing and again before
// storing, and skips the fill if either sample was true.
//
// External retention policy matches the existing sql_template AST cache:
// entries are advisory process-global state; nothing outside the cache pins
// them, and eviction simply drops them.
//
// Safety valve: any shape the fast path cannot represent (DDL, EXPLAIN,
// non-deterministic functions like CURRENT_TIMESTAMP, subqueries in INSERT
// VALUES, relational-route SELECTs) is never stored; lookups miss and the
// legacy Prepare path runs verbatim.

#include <algorithm>
#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <limits>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/platform/process.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/array_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/bytecode.hpp"
#include "expression/case_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/interval_expression.hpp"
#include "expression/lambda_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/query_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "plan/plan.hpp"
#include "query/statement.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {

class Table;
class TableStatistics;
class Database;

// ---------------------------------------------------------------------------
// Observability: process-global counters. Tests read deltas; benchmarks can
// log PlanCacheStats() snapshots to expose hit rates.
// ---------------------------------------------------------------------------
struct PlanCacheCounters {
  alignas(64) std::atomic<uint64_t> hits{0};
  // A lookup hit is not necessarily executable: specialized OLTP plans bake
  // constants into their index bounds.  Keep replay and literal-mismatch
  // counts separate so a busy fingerprint cannot masquerade as a useful
  // cache hit merely because its last artifact was found.
  alignas(64) std::atomic<uint64_t> replays{0};
  alignas(64) std::atomic<uint64_t> parameter_mismatches{0};
  alignas(64) std::atomic<uint64_t> misses{0};
  alignas(64) std::atomic<uint64_t> fills{0};
  alignas(64) std::atomic<uint64_t> evictions{0};
  alignas(64) std::atomic<uint64_t> epoch_invalidations{0};
  // The parsed-tree cache (`FindTemplate`/`RememberTemplate` in sql_engine) is
  // separate from compiled plans and is keyed by the literal-free fingerprint.
  // `template_fills` counts a stored tree; `template_hits` counts a lookup
  // whose literals rebound successfully (a failed rebind parses the SQL
  // verbatim, so it is neither a hit nor a fill).
  alignas(64) std::atomic<uint64_t> template_fills{0};
  alignas(64) std::atomic<uint64_t> template_hits{0};
  // Shard-capacity evictions from the parsed-tree cache (distinct from the
  // compiled-plan `evictions` above).
  alignas(64) std::atomic<uint64_t> template_evictions{0};
};

inline PlanCacheCounters& PlanCacheStats() {
  // Function-local statics are initialized thread-safely, and every field of
  // PlanCacheCounters is std::atomic, so concurrent callers need no extra lock.
  static PlanCacheCounters counters;
  return counters;
}

// Rebuilds `expression` in a single bottom-up O(N) pass so every ParameterSlot
// reads from `values`. Slot-free subtrees are shared unchanged by pointer
// identity (`new_child.get() == child.get()`); only nodes on paths carrying
// slots are copied.
inline Expression CloneWithPreparedValues(  // NOLINT(misc-no-recursion)
    const Expression& expression,
    const std::shared_ptr<const PreparedValues>& values) {
  if (!expression) {
    return expression;
  }
  switch (expression->Type()) {
    case TypeTag::kConstantValue: {
      const auto* slot = dynamic_cast<const ParameterSlot*>(expression.get());
      return slot == nullptr ? expression : slot->Rebind(values);
    }
    case TypeTag::kColumnValue:
    case TypeTag::kIntervalExp:
      return expression;
    case TypeTag::kBinaryExp: {
      const auto& binary = expression->AsBinaryExpression();
      Expression left = CloneWithPreparedValues(binary.Left(), values);
      Expression right = CloneWithPreparedValues(binary.Right(), values);
      if (left.get() == binary.Left().get() &&
          right.get() == binary.Right().get()) {
        return expression;
      }
      return BinaryExpressionExp(std::move(left), binary.Op(),
                                 std::move(right));
    }
    case TypeTag::kUnaryExp: {
      const auto& unary = expression->AsUnaryExpression();
      Expression child = CloneWithPreparedValues(unary.Child(), values);
      if (child.get() == unary.Child().get()) {
        return expression;
      }
      return UnaryExpressionExp(std::move(child), unary.Op());
    }
    case TypeTag::kAggregateExp: {
      // P295: rebuild every attribute ContainsParameterSlot descends into
      // (WHERE filter, HAVING, inner ORDER BY / GROUP BY, secondary and
      // trailing args), not just (type, child, distinct).
      bool changed = false;
      Expression rebuilt = RebuildAggregateAttributes(
          expression,
          [&](const Expression& inner) {
            Expression rebound = CloneWithPreparedValues(inner, values);
            if (rebound.get() != inner.get()) {
              changed = true;
            }
            return rebound;
          },
          /*ok=*/nullptr);
      return changed ? rebuilt : expression;
    }
    case TypeTag::kCaseExp: {
      const auto& searched = expression->AsCaseExpression();
      const auto& orig = searched.when_clauses_;
      std::vector<std::pair<Expression, Expression>> clauses;
      for (size_t i = 0; i < orig.size(); ++i) {
        Expression cond = CloneWithPreparedValues(orig[i].first, values);
        Expression res = CloneWithPreparedValues(orig[i].second, values);
        if (!clauses.empty()) {
          clauses.emplace_back(std::move(cond), std::move(res));
        } else if (cond.get() != orig[i].first.get() ||
                   res.get() != orig[i].second.get()) {
          clauses.reserve(orig.size());
          for (size_t j = 0; j < i; ++j) {
            clauses.push_back(orig[j]);
          }
          clauses.emplace_back(std::move(cond), std::move(res));
        }
      }
      Expression else_clause =
          CloneWithPreparedValues(searched.else_clause_, values);
      if (clauses.empty() && else_clause.get() == searched.else_clause_.get()) {
        return expression;
      }
      if (clauses.empty()) {
        clauses = orig;
      }
      return CaseExpressionExp(std::move(clauses), std::move(else_clause));
    }
    case TypeTag::kInExp: {
      const auto& in = expression->AsInExpression();
      Expression child = CloneWithPreparedValues(in.child_, values);
      const auto& orig = in.list_;
      std::vector<Expression> list;
      for (size_t i = 0; i < orig.size(); ++i) {
        Expression rebound = CloneWithPreparedValues(orig[i], values);
        if (!list.empty()) {
          list.push_back(std::move(rebound));
        } else if (rebound.get() != orig[i].get()) {
          list.reserve(orig.size());
          for (size_t j = 0; j < i; ++j) {
            list.push_back(orig[j]);
          }
          list.push_back(std::move(rebound));
        }
      }
      if (child.get() == in.child_.get() && list.empty()) {
        return expression;
      }
      if (list.empty()) {
        list = orig;
      }
      return InExpressionExp(std::move(child), std::move(list));
    }
    case TypeTag::kFunctionCallExp: {
      const auto& call = expression->AsFunctionCallExpression();
      const auto& orig = call.Args();
      std::vector<Expression> args;
      for (size_t i = 0; i < orig.size(); ++i) {
        Expression rebound = CloneWithPreparedValues(orig[i], values);
        if (!args.empty()) {
          args.push_back(std::move(rebound));
        } else if (rebound.get() != orig[i].get()) {
          args.reserve(orig.size());
          for (size_t j = 0; j < i; ++j) {
            args.push_back(orig[j]);
          }
          args.push_back(std::move(rebound));
        }
      }
      if (args.empty()) {
        return expression;
      }
      // FunctionCallExpression is already fully desugared by the frontend:
      // named arguments (`name => value`) are resolved to positional order,
      // and `SAFE.<fn>` is represented by a nulliferror(<fn>) expression.
      // There is no separate SAFE/error-mode metadata to copy. If unrelated
      // metadata is added to this node later, preserve it in this rebuild (and
      // the parallel one in expression/parameter_slot.hpp) as well.
      return FunctionCallExp(call.FuncName(), std::move(args));
    }
    case TypeTag::kArrayExp: {
      const auto& array = expression->AsArrayExpression();
      const auto& orig = array.Elements();
      std::vector<Expression> elements;
      for (size_t i = 0; i < orig.size(); ++i) {
        Expression rebound = CloneWithPreparedValues(orig[i], values);
        if (!elements.empty()) {
          elements.push_back(std::move(rebound));
        } else if (rebound.get() != orig[i].get()) {
          elements.reserve(orig.size());
          for (size_t j = 0; j < i; ++j) {
            elements.push_back(orig[j]);
          }
          elements.push_back(std::move(rebound));
        }
      }
      if (elements.empty()) {
        return expression;
      }
      return ArrayExpressionExp(std::move(elements), array.ElementSqlType());
    }
    case TypeTag::kCastExp: {
      const auto& cast = expression->AsCastExpression();
      Expression child = CloneWithPreparedValues(cast.Child(), values);
      if (child.get() == cast.Child().get()) {
        return expression;
      }
      return CastExpressionExp(std::move(child), cast.TargetTypeName(),
                               cast.ReturnNullOnError());
    }
    case TypeTag::kLambdaExp: {
      const auto& lambda = expression->AsLambdaExpression();
      Expression body = CloneWithPreparedValues(lambda.Body(), values);
      if (body.get() == lambda.Body().get()) {
        return expression;
      }
      return std::make_shared<LambdaExpression>(lambda.Parameters(),
                                                std::move(body));
    }
    case TypeTag::kQueryExp: {
      const auto& query = expression->AsQueryExpression();
      Expression test = CloneWithPreparedValues(query.Test(), values);
      if (test.get() == query.Test().get()) {
        return expression;
      }
      auto rebuilt = std::make_shared<QueryExpression>(
          query.Query(), std::move(test), query.Exists(), query.Negated(),
          query.Op(), query.Mode());
      rebuilt->SetArrayResult(query.ArrayResult());
      rebuilt->SetArrayElementSqlType(query.ArrayElementSqlType());
      return Expression{std::move(rebuilt)};
    }
    case TypeTag::kWindowFunctionExp: {
      const auto& window = expression->AsWindowFunctionCallExpression();
      bool changed = false;
      auto clone_expr = [&](const Expression& inner) -> Expression {
        Expression rebound = CloneWithPreparedValues(inner, values);
        if (rebound.get() != inner.get()) {
          changed = true;
        }
        return rebound;
      };
      std::vector<Expression> args;
      args.reserve(window.args.size());
      for (const Expression& arg : window.args) {
        args.push_back(clone_expr(arg));
      }
      Expression where_filter = clone_expr(window.where_filter);
      std::vector<WindowOrderTerm> inner_order_by;
      inner_order_by.reserve(window.inner_order_by.size());
      for (const WindowOrderTerm& term : window.inner_order_by) {
        WindowOrderTerm copy = term;
        copy.expression = clone_expr(term.expression);
        inner_order_by.push_back(std::move(copy));
      }
      std::vector<Expression> partition_by;
      partition_by.reserve(window.partition_by.size());
      for (const Expression& key : window.partition_by) {
        partition_by.push_back(clone_expr(key));
      }
      std::vector<WindowOrderTerm> order_by;
      order_by.reserve(window.order_by.size());
      for (const WindowOrderTerm& term : window.order_by) {
        WindowOrderTerm copy = term;
        copy.expression = clone_expr(term.expression);
        order_by.push_back(std::move(copy));
      }
      Expression frame_start_offset = clone_expr(window.frame_start.offset);
      Expression frame_end_offset = clone_expr(window.frame_end.offset);
      if (!changed) {
        return expression;
      }
      auto rebuilt = std::make_shared<WindowFunctionCallExpression>();
      rebuilt->function = window.function;
      rebuilt->args = std::move(args);
      rebuilt->where_filter = std::move(where_filter);
      rebuilt->distinct = window.distinct;
      rebuilt->inner_order_by = std::move(inner_order_by);
      rebuilt->inner_limit = window.inner_limit;
      rebuilt->partition_by = std::move(partition_by);
      rebuilt->order_by = std::move(order_by);
      rebuilt->frame_unit = window.frame_unit;
      rebuilt->frame_start =
          WindowFrameBound{.type = window.frame_start.type,
                           .offset = std::move(frame_start_offset)};
      rebuilt->frame_end = WindowFrameBound{
          .type = window.frame_end.type, .offset = std::move(frame_end_offset)};
      rebuilt->has_frame = window.has_frame;
      rebuilt->exclusion = window.exclusion;
      rebuilt->respect_nulls = window.respect_nulls;
      rebuilt->ignore_nulls = window.ignore_nulls;
      return Expression{std::move(rebuilt)};
    }
    default:
      return expression;
  }
}

// True when evaluating `expression` per row could yield different results
// between executions of the same cached artifact (e.g. CURRENT_TIMESTAMP).
// Fails closed (`default: return true`) for unknown/future expression kinds.
inline bool ContainsNonDeterministicCall(  // NOLINT(misc-no-recursion)
    const Expression& expression) {
  if (!expression) {
    return false;
  }
  switch (expression->Type()) {
    case TypeTag::kConstantValue:
    case TypeTag::kColumnValue:
    case TypeTag::kIntervalExp:
      return false;
    case TypeTag::kFunctionCallExp: {
      const auto& call = expression->AsFunctionCallExpression();
      if (GetFunctionVolatility(call.FuncName()) != Volatility::kImmutable) {
        return true;
      }
      return std::ranges::any_of(call.Args(), [](const Expression& arg) {
        return ContainsNonDeterministicCall(arg);
      });
    }
    case TypeTag::kBinaryExp: {
      const auto& binary = expression->AsBinaryExpression();
      return ContainsNonDeterministicCall(binary.Left()) ||
             ContainsNonDeterministicCall(binary.Right());
    }
    case TypeTag::kUnaryExp:
      return ContainsNonDeterministicCall(
          expression->AsUnaryExpression().Child());
    case TypeTag::kAggregateExp: {
      // A non-deterministic call can hide in any of the aggregate's modifiers,
      // not just its child (cf. the parallel deep scan in ContainsParameterSlot
      // in expression/parameter_slot.hpp). Missing one here would let a plan
      // filled with, say, ARRAY_AGG(x ORDER BY RAND()) or SUM(x WHERE f()),
      // be replayed with the fill-time value.
      const auto& aggregate = expression->AsAggregateExpression();
      if (ContainsNonDeterministicCall(aggregate.Child()) ||
          ContainsNonDeterministicCall(aggregate.SecondaryArg()) ||
          ContainsNonDeterministicCall(aggregate.WhereFilter()) ||
          ContainsNonDeterministicCall(aggregate.HavingCondition())) {
        return true;
      }
      for (const Expression& extra : aggregate.TrailingArgs()) {
        if (ContainsNonDeterministicCall(extra)) {
          return true;
        }
      }
      return std::ranges::any_of(
                 aggregate.InnerOrderBy(),
                 [](const WindowOrderTerm& term) {
                   return ContainsNonDeterministicCall(term.expression);
                 }) ||
             std::ranges::any_of(aggregate.InnerGroupBy(),
                                 [](const Expression& key) {
                                   return ContainsNonDeterministicCall(key);
                                 });
    }
    case TypeTag::kCaseExp: {
      const auto& searched = expression->AsCaseExpression();
      for (const auto& clause : searched.when_clauses_) {
        if (ContainsNonDeterministicCall(clause.first) ||
            ContainsNonDeterministicCall(clause.second)) {
          return true;
        }
      }
      return ContainsNonDeterministicCall(searched.else_clause_);
    }
    case TypeTag::kInExp: {
      const auto& in = expression->AsInExpression();
      if (ContainsNonDeterministicCall(in.child_)) {
        return true;
      }
      return std::ranges::any_of(in.list_, [](const Expression& item) {
        return ContainsNonDeterministicCall(item);
      });
    }
    case TypeTag::kArrayExp:
      return std::ranges::any_of(expression->AsArrayExpression().Elements(),
                                 [](const Expression& element) {
                                   return ContainsNonDeterministicCall(element);
                                 });
    case TypeTag::kCastExp:
      // A nondeterministic call hidden under a cast must still disqualify
      // the artifact, or a replay would serve the fill-time value.
      return ContainsNonDeterministicCall(
          expression->AsCastExpression().Child());
    case TypeTag::kLambdaExp:
      return ContainsNonDeterministicCall(
          expression->AsLambdaExpression().Body());
    case TypeTag::kWindowFunctionExp: {
      const auto& window = expression->AsWindowFunctionCallExpression();
      if (GetFunctionVolatility(window.function) != Volatility::kImmutable ||
          ContainsNonDeterministicCall(window.where_filter) ||
          ContainsNonDeterministicCall(window.frame_start.offset) ||
          ContainsNonDeterministicCall(window.frame_end.offset)) {
        return true;
      }
      return std::ranges::any_of(window.args,
                                 [](const Expression& arg) {
                                   return ContainsNonDeterministicCall(arg);
                                 }) ||
             std::ranges::any_of(window.partition_by,
                                 [](const Expression& key) {
                                   return ContainsNonDeterministicCall(key);
                                 }) ||
             std::ranges::any_of(
                 window.inner_order_by,
                 [](const WindowOrderTerm& term) {
                   return ContainsNonDeterministicCall(term.expression);
                 }) ||
             std::ranges::any_of(
                 window.order_by, [](const WindowOrderTerm& term) {
                   return ContainsNonDeterministicCall(term.expression);
                 });
    }
    case TypeTag::kQueryExp:
      // A subquery may read mutable tables or embed volatile/stable calls
      // inside its inner SelectStatement; fail closed.
      return true;
    default:
      return true;
  }
}

// ---------------------------------------------------------------------------
// Cached artifact.
// ---------------------------------------------------------------------------
struct PlanMemorySettings {
  size_t process_limit;
  size_t operator_limit;
  bool always_spill;

  static PlanMemorySettings Current() noexcept {
    const auto& budget = ProcessMemoryBudget::Global();
    return {.process_limit = budget.Limit(),
            .operator_limit = budget.OpMemoryOverrideBytes(),
            .always_spill = budget.AlwaysSpillEnabled()};
  }
  bool operator==(const PlanMemorySettings&) const = default;
};

struct CompiledPlan {
  enum class Kind : uint8_t { kSelect, kInsert, kUpdate, kDelete };

  // Defaulted so the implicit default constructor cannot leave it
  // uninitialized (every caller overwrites it immediately after).
  Kind kind{Kind::kSelect};
  // Plans retain Table/Index objects from the database that produced them.
  // Schema epochs are local to a Database, so an epoch alone cannot prevent a
  // plan compiled for another database instance from being replayed here.
  const Database* database{nullptr};
  uint64_t epoch{0};
  // Optimizer/bytecode toggle bitmask active at compile time
  // (PlanCacheToggleInvalidation.lean).
  uint64_t opt_bits{0};
  PlanMemorySettings memory_settings = PlanMemorySettings::Current();
  // Fill-time parameter values. When `parameter_slots` is non-empty the plan
  // is parametric and these values are only the sniffed bindings from the
  // fill. When it is empty, a non-INSERT hit still requires exact equality.
  std::vector<Value> parameters;
  // Optimizer-resident slots shared with the plan tree, in parameter order.
  // Empty when the shape could not be slotized; replay then requires equal
  // parameters and a miss recompiles without retiring the fingerprint.
  std::vector<Expression> parameter_slots;
  // First successful SELECT replay's elapsed time. Later replays that are
  // both above the floor and several times this baseline drop the entry.
  mutable std::atomic<uint64_t> reuse_baseline_ns{0};
  // A replay that ends in error is not a timing sample, but repeated errors
  // (spill/OOM under memory pressure) still signal a plan that must be
  // replanned instead of being replayed forever. A successful replay clears it.
  mutable std::atomic<uint32_t> reuse_error_streak{0};
  // An immutable SELECT artifact can be shared across workers. Retiring the
  // artifact itself also prevents another worker from reviving a slow plan.
  mutable std::atomic<bool> retired{false};
  // Count of live executors currently borrowing this plan (and its mutable
  // parameter slots). ParameterSlot::Bind() refuses to mutate in place while
  // any borrowing executor is still alive.
  mutable std::atomic<uint32_t> active_executors{0};
  // Audited slot-free bounded column read or scalar aggregate. Replay by exact
  // SQL even when there are no expression literals for the template binder.
  bool immutable_exact_read{false};

  // Specialized tiers: the compiled physical plan.
  std::shared_ptr<PlanBase> plan;
  // kUpdate/kDelete target table image captured at fill time; DDL is guarded
  // by the epoch check.
  std::shared_ptr<Table> table;

  // kSelect: every fill-time Table the compiled plan tree borrows. Scan and
  // join plans embed `const Table&` / `const Index&` captured while optimizing
  // (indexes live inside their Table), and each referenced Table is owned only
  // by the fill-time TransactionContext (Database::GetTable deserializes a
  // fresh instance per call; ctx.tables_ holds its sole shared_ptr). Without
  // this retention, replaying a hit after the fill transaction ends walks
  // freed memory -- e.g. IndexScanPlan::EmitExecutor copying the dead Schema.
  // Planning resolves every relation through TransactionContext::GetTable, so
  // the snapshot taken after Optimize is a superset of what the plan touches.
  std::vector<std::shared_ptr<Table>> retained_tables;
  // Same story for TableStatistics: scan plans embed `const TableStatistics&`
  // (e.g. FullScanPlan::stats_), whose shared_ptr lives only in the fill-time
  // ctx.stats_ cache. ANALYZE/DROP erase that cache, so a replay without
  // retention reads freed memory (ASan: heap-use-after-free in
  // TableStatistics::Rows).
  std::vector<std::shared_ptr<TableStatistics>> retained_stats;

  // kSelect: everything the executor-construction tail needs, captured from
  // the fill-time bound statement so hits replay it without re-binding.
  struct SelectShape {
    std::vector<std::string> column_names;
    // Parallel to column_names: non-null for unnamed SELECT-list items whose
    // expression contains ParameterSlots, so replay re-derives the column name
    // via ToString() after rebinding slots.
    std::vector<Expression> column_name_expressions;
    std::vector<ValueType> column_types;
    std::vector<Column> columns;
    std::vector<Expression> order_expressions;
    std::vector<bool> order_ascending;
    // Parallels order_expressions; absent entries mean the engine default.
    std::vector<std::optional<bool>> order_nulls_first;
    std::vector<std::pair<Expression, bool>> sort_keys;
    bool distinct{false};
    bool has_limit{false};
    bool with_ties{false};
    size_t limit{0};
    size_t offset{0};
    size_t visible_columns{0};
    size_t final_select_size{0};
  };
  std::shared_ptr<const SelectShape> select_shape;

  // kInsert: parametric artifact (prepared style). Cells carry ParameterSlot
  // placeholders in SQL-text order; `reorder` maps provided-cell index to
  // destination offset when the statement named explicit columns.
  struct InsertShape {
    std::shared_ptr<Table> table;
    Schema schema;
    std::vector<std::vector<Expression>> cells;
    std::vector<size_t> reorder;  // empty when columns were not named
    bool has_named_columns{false};
  };
  std::shared_ptr<const InsertShape> insert_shape;
};

using CompiledPlanPtr = std::shared_ptr<const CompiledPlan>;

// Deterministic memory-footprint estimate used for plan-cache byte caps and
// ProcessMemoryBudget::Global() (MemoryPoolKind::kColumnar) accounting.
[[nodiscard]] inline size_t EstimateCompiledPlanBytes(
    std::string_view fingerprint, const CompiledPlan& plan) noexcept {
  size_t bytes = sizeof(CompiledPlan) + fingerprint.size() + 128U;
  if (plan.plan != nullptr) {
    bytes += 1024U;
  }
  bytes += plan.parameters.size() * sizeof(Value);
  for (const Value& v : plan.parameters) {
    if (v.type == ValueType::kVarChar || v.type == ValueType::kBytes) {
      bytes += v.value.varchar_value.size();
    }
  }
  bytes += plan.parameter_slots.size() * (sizeof(Expression) + 96U);
  bytes +=
      plan.retained_tables.size() * (sizeof(std::shared_ptr<Table>) + 512U);
  bytes += plan.retained_stats.size() *
           (sizeof(std::shared_ptr<TableStatistics>) + 512U);
  if (plan.select_shape != nullptr) {
    const auto& s = *plan.select_shape;
    bytes += sizeof(CompiledPlan::SelectShape);
    for (const std::string& name : s.column_names) {
      bytes += sizeof(std::string) + name.size();
    }
    bytes += s.column_name_expressions.size() * (sizeof(Expression) + 64U);
    bytes += s.column_types.size() * sizeof(ValueType);
    bytes += s.columns.size() * sizeof(Column);
    bytes += s.order_expressions.size() * (sizeof(Expression) + 64U);
    bytes += (s.order_ascending.size() / 8U) + 8U;
    bytes += s.order_nulls_first.size() * sizeof(std::optional<bool>);
    bytes += s.sort_keys.size() * (sizeof(std::pair<Expression, bool>) + 64U);
  }
  if (plan.insert_shape != nullptr) {
    const auto& ins = *plan.insert_shape;
    bytes += sizeof(CompiledPlan::InsertShape);
    bytes += ins.reorder.size() * sizeof(size_t);
    for (const auto& row : ins.cells) {
      bytes += sizeof(std::vector<Expression>) +
               row.size() * (sizeof(Expression) + 96U);
    }
  }
  return bytes;
}

// True when `plan` holds no in-place mutable ParameterSlot (either slot-free
// or every slot reads from an immutable per-execution PreparedValues carrier).
[[nodiscard]] inline bool AreParameterSlotsImmutable(
    const CompiledPlan& plan) noexcept {
  for (const Expression& expr : plan.parameter_slots) {
    const auto* slot = dynamic_cast<const ParameterSlot*>(expr.get());
    if (slot == nullptr || !slot->UsesPreparedValues()) {
      return false;
    }
  }
  return true;
}

// Validates and rebinds mutable optimizer-resident ParameterSlots in a single
// dynamic_cast pass (all-or-nothing: a type or subtype mismatch leaves every
// slot untouched and increments PlanCacheStats().parameter_mismatches).
[[nodiscard]] inline bool RebindPlanParameters(
    const CompiledPlan& plan, const std::vector<Value>& parameters) noexcept {
  const size_t n = plan.parameter_slots.size();
  constexpr size_t kInlineSlots = 16;
  std::array<ParameterSlot*, kInlineSlots> inline_slots{};
  std::vector<ParameterSlot*> heap_slots;
  ParameterSlot** slots = inline_slots.data();
  if (n > kInlineSlots) {
    try {
      heap_slots.resize(n);
    } catch (...) {
      return false;
    }
    slots = heap_slots.data();
  }
  for (size_t i = 0; i < n; ++i) {
    auto* slot = dynamic_cast<ParameterSlot*>(plan.parameter_slots[i].get());
    if (slot == nullptr || slot->UsesPreparedValues()) {
      PlanCacheStats().parameter_mismatches.fetch_add(
          1, std::memory_order_relaxed);
      return false;
    }
    const size_t idx = slot->Index();
    if (idx >= parameters.size() ||
        slot->ExpectedType() != parameters[idx].type) {
      PlanCacheStats().parameter_mismatches.fetch_add(
          1, std::memory_order_relaxed);
      return false;
    }
    if (idx < plan.parameters.size()) {
      const Value& fill_val = plan.parameters[idx];
      const Value& incoming = parameters[idx];
      if (incoming.IsUnsigned() != fill_val.IsUnsigned() ||
          incoming.IsInterval() != fill_val.IsInterval() ||
          incoming.Collation() != fill_val.Collation()) {
        PlanCacheStats().parameter_mismatches.fetch_add(
            1, std::memory_order_relaxed);
        return false;
      }
    }
    slots[i] = slot;
  }
  for (size_t i = 0; i < n; ++i) {
    slots[i]->Bind(parameters[slots[i]->Index()]);
  }
  return true;
}

// Rebinds expressions inside a SelectShape against `values` using single-pass
// O(N) CloneWithPreparedValues, returning a shared_ptr to the updated shape.
[[nodiscard]] inline std::shared_ptr<const CompiledPlan::SelectShape>
CloneSelectShapeForExecution(
    const CompiledPlan::SelectShape& shape,
    const std::shared_ptr<const PreparedValues>& values) {
  auto cloned = std::make_shared<CompiledPlan::SelectShape>(shape);
  for (Expression& expr : cloned->column_name_expressions) {
    expr = CloneWithPreparedValues(expr, values);
  }
  for (Expression& expr : cloned->order_expressions) {
    expr = CloneWithPreparedValues(expr, values);
  }
  for (auto& [expr, asc] : cloned->sort_keys) {
    (void)asc;
    expr = CloneWithPreparedValues(expr, values);
  }
  return cloned;
}

// Produces a per-execution CompiledPlan bound to `parameters` for cross-session
// sharing of immutable-slot plans (kInsert or plans whose slots all use
// PreparedValues). Returns nullptr if `plan` carries mutable slots or if any
// parameter fails type/subtype validation.
[[nodiscard]] inline CompiledPlanPtr CloneCompiledPlanForExecution(
    const CompiledPlan& plan, const std::vector<Value>& parameters) {
  if (plan.kind != CompiledPlan::Kind::kInsert &&
      !AreParameterSlotsImmutable(plan)) {
    return nullptr;
  }
  for (const Expression& expr : plan.parameter_slots) {
    const auto* slot = dynamic_cast<const ParameterSlot*>(expr.get());
    if (slot == nullptr || slot->Index() >= parameters.size() ||
        slot->ExpectedType() != parameters[slot->Index()].type) {
      PlanCacheStats().parameter_mismatches.fetch_add(
          1, std::memory_order_relaxed);
      return nullptr;
    }
    if (slot->Index() < plan.parameters.size()) {
      const Value& fill_val = plan.parameters[slot->Index()];
      const Value& incoming = parameters[slot->Index()];
      if (incoming.IsUnsigned() != fill_val.IsUnsigned() ||
          incoming.IsInterval() != fill_val.IsInterval() ||
          incoming.Collation() != fill_val.Collation()) {
        PlanCacheStats().parameter_mismatches.fetch_add(
            1, std::memory_order_relaxed);
        return nullptr;
      }
    }
  }
  auto values = std::make_shared<const PreparedValues>(parameters);
  auto copy = std::make_shared<CompiledPlan>();
  copy->kind = plan.kind;
  copy->database = plan.database;
  copy->epoch = plan.epoch;
  copy->opt_bits = plan.opt_bits;
  copy->memory_settings = plan.memory_settings;
  copy->parameters = parameters;
  copy->parameter_slots.reserve(plan.parameter_slots.size());
  for (const Expression& slot_expr : plan.parameter_slots) {
    copy->parameter_slots.push_back(CloneWithPreparedValues(slot_expr, values));
  }
  copy->immutable_exact_read = plan.immutable_exact_read;
  copy->plan = plan.plan;
  copy->table = plan.table;
  copy->retained_tables = plan.retained_tables;
  copy->retained_stats = plan.retained_stats;
  if (plan.select_shape != nullptr) {
    copy->select_shape =
        CloneSelectShapeForExecution(*plan.select_shape, values);
  }
  if (plan.insert_shape != nullptr) {
    auto ins = std::make_shared<CompiledPlan::InsertShape>(*plan.insert_shape);
    for (auto& row : ins->cells) {
      for (Expression& cell : row) {
        cell = CloneWithPreparedValues(cell, values);
      }
    }
    copy->insert_shape = std::move(ins);
  }
  return copy;
}

// Bindable SELECT/UPDATE/DELETE plans are thread-local: Bind() mutates their
// slots. INSERT clones its slots per execution. A slot-free bounded ordered
// column read may also use the global cache; replay requires exact parameters.
extern thread_local std::unordered_map<std::string, CompiledPlanPtr>
    thread_compiled_plans;
class VolatileFingerprintLru;
inline constexpr size_t kThreadCompiledPlanCapacity = 256;
inline constexpr size_t kSessionCompiledPlanMaxBytes = size_t{16} << 20;
inline constexpr size_t kVolatileFingerprintCapacity = 1024;

namespace plan_cache_detail {

// Bounded O(1) LRU set of fingerprints whose compilation folded session-local
// data (`SQL-04`): once capacity hits `kVolatileFingerprintCapacity`, evicting
// the least-recently-used entry instead of setting a session-wide saturation
// kill-switch keeps compiled-plan reuse healthy across unrelated queries.
class VolatileFingerprintLru {
 public:
  VolatileFingerprintLru() = default;
  VolatileFingerprintLru(const VolatileFingerprintLru& other)
      : lru_(other.lru_) {
    RebuildIndex();
  }
  VolatileFingerprintLru& operator=(const VolatileFingerprintLru& other) {
    if (this != &other) {
      index_.clear();
      lru_ = other.lru_;
      RebuildIndex();
    }
    return *this;
  }
  VolatileFingerprintLru(VolatileFingerprintLru&& other) noexcept
      : lru_(std::move(other.lru_)), index_(std::move(other.index_)) {}
  VolatileFingerprintLru& operator=(VolatileFingerprintLru&& other) noexcept {
    if (this != &other) {
      lru_ = std::move(other.lru_);
      index_ = std::move(other.index_);
    }
    return *this;
  }

  [[nodiscard]] bool TouchAndContains(std::string_view fingerprint) noexcept {
    const auto it = index_.find(fingerprint);
    if (it == index_.end()) {
      return false;
    }
    lru_.splice(lru_.begin(), lru_, it->second);
    return true;
  }

  bool InsertBounded(const std::string& fingerprint, size_t capacity) {
    if (capacity == 0) {
      return false;
    }
    if (const auto it = index_.find(fingerprint); it != index_.end()) {
      lru_.splice(lru_.begin(), lru_, it->second);
      return false;
    }
    while (lru_.size() >= capacity) {
      const auto victim = std::prev(lru_.end());
      index_.erase(std::string_view(*victim));
      lru_.erase(victim);
    }
    lru_.push_front(fingerprint);
    const auto head = lru_.begin();
    try {
      index_.emplace(std::string_view(*head), head);
    } catch (...) {
      lru_.pop_front();
      throw;
    }
    return true;
  }

  bool Erase(std::string_view fingerprint) noexcept {
    const auto it = index_.find(fingerprint);
    if (it == index_.end()) {
      return false;
    }
    const auto node = it->second;
    index_.erase(it);
    lru_.erase(node);
    return true;
  }

  void Clear() noexcept {
    index_.clear();
    lru_.clear();
  }

  [[nodiscard]] bool empty() const noexcept { return lru_.empty(); }
  [[nodiscard]] size_t size() const noexcept { return lru_.size(); }
  [[nodiscard]] bool contains(std::string_view fp) const noexcept {
    return index_.contains(fp);
  }
  void clear() noexcept { Clear(); }
  size_t erase(std::string_view fp) noexcept { return Erase(fp) ? 1U : 0U; }

 private:
  void RebuildIndex() {
    index_.clear();
    index_.reserve(lru_.size());
    for (auto it = lru_.begin(); it != lru_.end(); ++it) {
      index_.emplace(std::string_view(*it), it);
    }
  }

  std::list<std::string> lru_;
  std::unordered_map<std::string_view, std::list<std::string>::iterator> index_;
};

struct SessionLruEntry {
  std::string key;
  size_t estimated_bytes{0};
};

// Auxiliary O(1) LRU + byte-budget tracker paired with a session/thread
// `std::unordered_map<std::string, CompiledPlanPtr>`. Reconciles lazily if an
// external test clears the map directly via `CurrentCompiledPlans().clear()`.
struct SessionPlanLruState {
  std::list<SessionLruEntry> lru;  // front = most recently used
  std::unordered_map<std::string_view, std::list<SessionLruEntry>::iterator>
      index;
  size_t cached_bytes{0};
  size_t max_bytes{kSessionCompiledPlanMaxBytes};

  SessionPlanLruState() = default;
  SessionPlanLruState(const SessionPlanLruState& other)
      : lru(other.lru),
        cached_bytes(other.cached_bytes),
        max_bytes(other.max_bytes) {
    RebuildIndex();
  }
  SessionPlanLruState& operator=(const SessionPlanLruState& other) {
    if (this != &other) {
      index.clear();
      lru = other.lru;
      cached_bytes = other.cached_bytes;
      max_bytes = other.max_bytes;
      RebuildIndex();
    }
    return *this;
  }
  SessionPlanLruState(SessionPlanLruState&& other) noexcept
      : lru(std::move(other.lru)),
        index(std::move(other.index)),
        cached_bytes(other.cached_bytes),
        max_bytes(other.max_bytes) {
    other.cached_bytes = 0;
  }
  SessionPlanLruState& operator=(SessionPlanLruState&& other) noexcept {
    if (this != &other) {
      index.clear();
      lru = std::move(other.lru);
      index = std::move(other.index);
      cached_bytes = other.cached_bytes;
      max_bytes = other.max_bytes;
      other.cached_bytes = 0;
    }
    return *this;
  }
  ~SessionPlanLruState() = default;

  void Clear() noexcept {
    index.clear();
    lru.clear();
    cached_bytes = 0;
  }

  void SyncIfMapCleared(
      const std::unordered_map<std::string, CompiledPlanPtr>& plans) noexcept {
    if (plans.empty() && (!lru.empty() || cached_bytes != 0)) {
      Clear();
    }
  }

  void Touch(std::string_view key) noexcept {
    if (const auto it = index.find(key); it != index.end()) {
      lru.splice(lru.begin(), lru, it->second);
    }
  }

  void Erase(std::string_view key) noexcept {
    const auto it = index.find(key);
    if (it == index.end()) {
      return;
    }
    const auto node_it = it->second;
    const size_t bytes = node_it->estimated_bytes;
    index.erase(it);
    lru.erase(node_it);
    cached_bytes -= std::min(cached_bytes, bytes);
  }

  bool EvictLruVictim(
      std::unordered_map<std::string, CompiledPlanPtr>& plans) noexcept {
    while (!lru.empty()) {
      auto victim = std::prev(lru.end());
      const size_t victim_bytes = victim->estimated_bytes;
      if (auto idx_it = index.find(std::string_view(victim->key));
          idx_it != index.end()) {
        index.erase(idx_it);
      }
      const std::string victim_key = std::move(victim->key);
      lru.erase(victim);
      cached_bytes -= std::min(cached_bytes, victim_bytes);
      if (plans.erase(victim_key) > 0) {
        PlanCacheStats().evictions.fetch_add(1, std::memory_order_relaxed);
        return true;
      }
    }
    if (!plans.empty()) {
      plans.erase(plans.begin());
      PlanCacheStats().evictions.fetch_add(1, std::memory_order_relaxed);
      return true;
    }
    return false;
  }

 private:
  void RebuildIndex() {
    index.clear();
    index.reserve(lru.size());
    for (auto it = lru.begin(); it != lru.end(); ++it) {
      index.emplace(std::string_view(it->key), it);
    }
  }
};

}  // namespace plan_cache_detail

inline thread_local plan_cache_detail::SessionPlanLruState
    thread_compiled_plans_lru;
inline thread_local plan_cache_detail::VolatileFingerprintLru
    thread_volatile_specialized_plans;

// A migrating SQL session exclusively owns its mutable parameter slots.
// The scheduler must allow at most one active scope per session; unrelated
// sessions never share these entries, even when their worker changes.
struct PreparedPlanSessionCache {
  std::unordered_map<std::string, CompiledPlanPtr> plans;
  plan_cache_detail::SessionPlanLruState lru_state;
  plan_cache_detail::VolatileFingerprintLru volatile_fingerprints;

  [[nodiscard]] size_t CachedBytes() const noexcept {
    return plans.empty() ? 0 : lru_state.cached_bytes;
  }

  void SetMaxBytesForTest(size_t max_bytes) noexcept {
    lru_state.max_bytes =
        max_bytes == 0 ? kSessionCompiledPlanMaxBytes : max_bytes;
  }

  void ClearPlans() noexcept {
    plans.clear();
    lru_state.Clear();
  }

  size_t EvictDatabase(const Database* database) noexcept {
    if (database == nullptr) {
      return 0;
    }
    lru_state.SyncIfMapCleared(plans);
    size_t evicted = 0;
    for (auto it = plans.begin(); it != plans.end();) {
      if (it->second == nullptr || it->second->database == database) {
        lru_state.Erase(it->first);
        it = plans.erase(it);
        ++evicted;
      } else {
        ++it;
      }
    }
    return evicted;
  }
};
inline thread_local PreparedPlanSessionCache* active_plan_session = nullptr;
class ScopedPreparedPlanSession {
 public:
  explicit ScopedPreparedPlanSession(PreparedPlanSessionCache* session)
      : previous_(active_plan_session) {
    active_plan_session = session;
  }
  ~ScopedPreparedPlanSession() { active_plan_session = previous_; }
  ScopedPreparedPlanSession(const ScopedPreparedPlanSession&) = delete;
  ScopedPreparedPlanSession& operator=(const ScopedPreparedPlanSession&) =
      delete;
  ScopedPreparedPlanSession(ScopedPreparedPlanSession&&) = delete;
  ScopedPreparedPlanSession& operator=(ScopedPreparedPlanSession&&) = delete;

 private:
  PreparedPlanSessionCache* previous_;
};
inline auto& CurrentCompiledPlans() {
  return (active_plan_session != nullptr) ? active_plan_session->plans
                                          : thread_compiled_plans;
}
inline auto& CurrentCompiledPlansLru() {
  return (active_plan_session != nullptr) ? active_plan_session->lru_state
                                          : thread_compiled_plans_lru;
}
inline auto& CurrentVolatileFingerprints() {
  return (active_plan_session != nullptr)
             ? active_plan_session->volatile_fingerprints
             : thread_volatile_specialized_plans;
}

// A reused SELECT is planned again when a later execution is slower than
// 50ms and more than 8x the first replay. Point lookups stay cached. A plan
// that becomes pathologically slow for a new literal is dropped.
inline constexpr uint64_t kSelectReuseLatencyFloorNs = 50'000'000ULL;
inline constexpr uint64_t kSelectReuseLatencyFactor = 8;

inline bool SelectReuseExceededThreshold(uint64_t elapsed_ns,
                                         uint64_t baseline_ns) {
  if (baseline_ns == 0 || elapsed_ns <= kSelectReuseLatencyFloorNs) {
    return false;
  }
  // Guard the product against wraparound: a corrupted/overflowed baseline can
  // be larger than UINT64_MAX / factor, in which case no measurable elapsed_ns
  // could ever exceed the true threshold. Letting it wrap would make the
  // safety valve fire on a tiny bogus threshold instead.
  if (baseline_ns >
      std::numeric_limits<uint64_t>::max() / kSelectReuseLatencyFactor) {
    return false;
  }
  return elapsed_ns > baseline_ns * kSelectReuseLatencyFactor;
}

inline bool IsVolatileSpecializedPlan(const std::string& fingerprint) {
  return CurrentVolatileFingerprints().TouchAndContains(fingerprint);
}

// Prepends a fingerprint to the bounded volatile LRU for the duration of one
// statement compile (used by the DML subquery fold path), returning true
// when the entry was freshly added so the caller can demote it later.
inline bool MarkFingerprintVolatile(const std::string& fingerprint) {
  return CurrentVolatileFingerprints().InsertBounded(
      fingerprint, kVolatileFingerprintCapacity);
}

inline void DemoteVolatileFingerprint(const std::string& fingerprint,
                                      bool was_fresh) {
  if (was_fresh) {
    CurrentVolatileFingerprints().Erase(fingerprint);
  }
}

// A compile that folds session data permanently excludes this fingerprint
// from reuse, including when compilation exits by throwing.
class
    ScopedFoldFingerprint {  // NOLINT(cppcoreguidelines-special-member-functions):
                             // scope-owned cleanup.

 public:
  ScopedFoldFingerprint(const std::string& fingerprint, const bool& folded)
      : fingerprint_(fingerprint),
        folded_(folded),
        fresh_(!fingerprint.empty() && MarkFingerprintVolatile(fingerprint)) {}
  ~ScopedFoldFingerprint() {
    DemoteVolatileFingerprint(fingerprint_, fresh_ && !folded_);
  }
  ScopedFoldFingerprint(const ScopedFoldFingerprint&) = delete;
  ScopedFoldFingerprint& operator=(const ScopedFoldFingerprint&) = delete;

 private:
  const std::string& fingerprint_;
  const bool& folded_;
  const bool fresh_;
};

namespace plan_cache_detail {

namespace env_gen_fallback {
struct FallbackEnvGenTag {};
template <typename... Args>
[[nodiscard]] inline FallbackEnvGenTag EnvGeneration(Args...) noexcept {
  return {};
}
}  // namespace env_gen_fallback

[[nodiscard]] inline std::optional<uint64_t> WrapEnvGenResult(
    env_gen_fallback::FallbackEnvGenTag) noexcept {
  return std::nullopt;
}

[[nodiscard]] inline std::optional<uint64_t> WrapEnvGenResult(
    uint64_t gen) noexcept {
  return gen;
}

// Picks ::tinylamb::platform::EnvGeneration() automatically when available
// (non-template beats fallback template in overload resolution), or returns
// std::nullopt when built against an older common/platform/process.hpp.
[[nodiscard]] inline std::optional<uint64_t> PlatformEnvGeneration() noexcept {
  using namespace ::tinylamb::platform;
  using namespace env_gen_fallback;
  return WrapEnvGenResult(EnvGeneration());
}

[[nodiscard]] inline uint64_t ComputePlanOptToggleBits(
    bool bytecode_enabled) noexcept {
  auto bits = static_cast<uint64_t>(BytecodeOptToggleBits());
  if (!bytecode_enabled) {
    bits |= uint64_t{1} << 8U;
  }
  const auto env_on = [](const char* name) noexcept {
    const char* v = ::tinylamb::platform::GetEnv(name);
    return v != nullptr && v[0] != '\0' && v[0] != '0';
  };
  const auto env_starts_with_1 = [](const char* name) noexcept {
    const char* v = ::tinylamb::platform::GetEnv(name);
    return v != nullptr && v[0] == '1';
  };
  if (env_on("TINYLAMB_DISABLE_QUALIFY_PUSHDOWN")) {
    bits |= uint64_t{1} << 9U;
  }
  if (env_starts_with_1("TINYLAMB_DISABLE_DISTINCT_ON_TOP1")) {
    bits |= uint64_t{1} << 10U;
  }
  if (env_starts_with_1("TINYLAMB_DISABLE_OUTER_OR_BRANCHES")) {
    bits |= uint64_t{1} << 11U;
  }
  if (env_on("TINYLAMB_DISABLE_OUTER_FETCH_TIES")) {
    bits |= uint64_t{1} << 12U;
  }
  if (env_on("TINYLAMB_DISABLE_OUTER_JOIN_COUNTS")) {
    bits |= uint64_t{1} << 13U;
  }
  if (env_starts_with_1("TINYLAMB_DISABLE_WINDOW_DISTINCT_INVERSE")) {
    bits |= uint64_t{1} << 14U;
  }
  if (env_on("TINYLAMB_DISABLE_NTH_NON_NULL_FRAME")) {
    bits |= uint64_t{1} << 15U;
  }
  if (env_on("TINYLAMB_DISABLE_RANGE_DISTINCT_INDEX")) {
    bits |= uint64_t{1} << 16U;
  }
  if (env_on("TINYLAMB_DISABLE_QUANTIFIED_RANGE_SUMMARY")) {
    bits |= uint64_t{1} << 17U;
  }
  if (env_on("TINYLAMB_DISABLE_DEMAND_SCALAR")) {
    bits |= uint64_t{1} << 18U;
  }
  if (env_on("TINYLAMB_DISABLE_SKYLINE_ANTIJOIN")) {
    bits |= uint64_t{1} << 19U;
  }
  if (env_on("TINYLAMB_DISABLE_INTERVAL_COUNT_SWEEP")) {
    bits |= uint64_t{1} << 20U;
  }
  if (env_on("TINYLAMB_DISABLE_PACKED_ORDER_KEY")) {
    bits |= uint64_t{1} << 21U;
  }
  if (env_on("TINYLAMB_DISABLE_WINDOW_HALO")) {
    bits |= uint64_t{1} << 22U;
  }
  if (::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_GROUPED_JOIN_FUSION") !=
      nullptr) {
    bits |= uint64_t{1} << 23U;
  }
  if (const char* v =
          ::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_BLOCK_KLEENE");
      v != nullptr && v[0] == '1') {
    bits |= uint64_t{1} << 24U;
  }
  if (const char* v = ::tinylamb::platform::GetEnv("TINYLAMB_EXEC_ENGINE");
      v != nullptr && std::string_view(v) == "legacy") {
    bits |= uint64_t{1} << 25U;
  }
  if (const char* v = ::tinylamb::platform::GetEnv("TINYLAMB_FUSE_SIBLING_AGG");
      v != nullptr && std::string_view(v) == "0") {
    bits |= uint64_t{1} << 26U;
  }
  if (::tinylamb::platform::EnvTruthy("TINYLAMB_ENABLE_PER_SPLIT_PLAN")) {
    bits |= uint64_t{1} << 27U;
  }
  if (::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_PER_SPLIT_PLAN")) {
    bits |= uint64_t{1} << 28U;
  }
  if (::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_SPLIT_JOIN")) {
    bits |= uint64_t{1} << 29U;
  }
  if (::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_LPBOUND")) {
    bits |= uint64_t{1} << 30U;
  }
  if (::tinylamb::platform::EnvTruthy("TINYLAMB_ENABLE_SPLIT_JOIN")) {
    bits |= uint64_t{1} << 31U;
  }
  if (const char* v =
          ::tinylamb::platform::GetEnv("TINYLAMB_SCALAR_FN_CASCADES");
      v != nullptr && std::string_view(v) == "1") {
    bits |= uint64_t{1} << 32U;
  }
  if (::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_EAGER_CTE_COST_GUARD") !=
      nullptr) {
    bits |= uint64_t{1} << 33U;
  }
  if (env_on("TINYLAMB_DISABLE_GROUPED_PIPELINE")) {
    bits |= uint64_t{1} << 34U;
  }
  if (env_on("TINYLAMB_ENABLE_GROUPED_PIPELINE")) {
    bits |= uint64_t{1} << 35U;
  }
  if (const char* v = ::tinylamb::platform::GetEnv("TINYLAMB_GROUPED_ROUTE");
      v != nullptr && v[0] != '\0') {
    const std::string_view route(v);
    if (route == "cascades") {
      bits |= uint64_t{1} << 36U;
    } else if (route == "relational") {
      bits |= uint64_t{1} << 37U;
    } else {
      bits |= (uint64_t{1} << 36U) | (uint64_t{1} << 37U);
    }
  }
  return bits;
}

struct CachedPlanOptToggleBits {
  bool valid{false};
  uint64_t env_gen{0};
  bool bytecode_enabled{true};
  uint64_t bits{0};
};

[[nodiscard]] inline uint64_t LookupOrComputePlanOptToggleBits(
    CachedPlanOptToggleBits* cache, std::optional<uint64_t> env_gen,
    bool bytecode_enabled) noexcept {
  if (env_gen.has_value() && cache->valid && cache->env_gen == *env_gen &&
      cache->bytecode_enabled == bytecode_enabled) {
    return cache->bits;
  }
  const uint64_t bits = ComputePlanOptToggleBits(bytecode_enabled);
  if (env_gen.has_value()) {
    cache->valid = true;
    cache->env_gen = *env_gen;
    cache->bytecode_enabled = bytecode_enabled;
    cache->bits = bits;
  }
  return bits;
}

}  // namespace plan_cache_detail

// Lean proof: lean/TinylambOpt/ResearchProofs/PlanCacheToggleInvalidation.lean
//   (sound)
[[nodiscard]] inline uint64_t CurrentPlanOptToggleBits() noexcept {
  const std::optional<uint64_t> env_gen =
      plan_cache_detail::PlatformEnvGeneration();
  const bool bytecode_enabled = BytecodeEnabled();
  thread_local plan_cache_detail::CachedPlanOptToggleBits tl_cache;
  return plan_cache_detail::LookupOrComputePlanOptToggleBits(&tl_cache, env_gen,
                                                             bytecode_enabled);
}

[[nodiscard]] inline std::string PlanCacheKeyWithOptBits(
    const std::string& fingerprint, uint64_t opt_bits) {
  if (opt_bits == 0) {
    return fingerprint;
  }
  return fingerprint + "\x1fopt:" + std::to_string(opt_bits);
}

[[nodiscard]] inline std::string PlanCacheKeyWithSettings(
    const std::string& fingerprint, uint64_t opt_bits,
    const PlanMemorySettings& memory_settings) {
  std::string key = PlanCacheKeyWithOptBits(fingerprint, opt_bits);
  key += "\x1fmem:";
  key += std::to_string(memory_settings.process_limit);
  key.push_back(',');
  key += std::to_string(memory_settings.operator_limit);
  key.push_back(',');
  key.push_back(memory_settings.always_spill ? '1' : '0');
  return key;
}

inline CompiledPlanPtr FindThreadCompiledPlan(
    const std::string& fingerprint, const Database* database, uint64_t epoch,
    uint64_t opt_bits = CurrentPlanOptToggleBits(),
    PlanMemorySettings memory_settings = PlanMemorySettings::Current()) {
  auto& plans = CurrentCompiledPlans();
  auto& lru_state = CurrentCompiledPlansLru();
  lru_state.SyncIfMapCleared(plans);
  const std::string key =
      PlanCacheKeyWithSettings(fingerprint, opt_bits, memory_settings);
  const auto found = plans.find(key);
  if (found == plans.end()) {
    return nullptr;
  }
  if (found->second == nullptr || found->second->database != database ||
      found->second->epoch != epoch || found->second->opt_bits != opt_bits ||
      found->second->memory_settings != memory_settings) {
    lru_state.Erase(found->first);
    plans.erase(found);
    PlanCacheStats().epoch_invalidations.fetch_add(1,
                                                   std::memory_order_relaxed);
    PlanCacheStats().misses.fetch_add(1, std::memory_order_relaxed);
    return nullptr;
  }
  lru_state.Touch(found->first);
  PlanCacheStats().hits.fetch_add(1, std::memory_order_relaxed);
  return found->second;
}

inline void RememberThreadCompiledPlan(const std::string& fingerprint,
                                       CompiledPlanPtr plan) {
  auto& plans = CurrentCompiledPlans();
  auto& lru_state = CurrentCompiledPlansLru();
  lru_state.SyncIfMapCleared(plans);
  const uint64_t opt_bits = plan ? plan->opt_bits : CurrentPlanOptToggleBits();
  const PlanMemorySettings memory_settings =
      plan ? plan->memory_settings : PlanMemorySettings::Current();
  const std::string key =
      PlanCacheKeyWithSettings(fingerprint, opt_bits, memory_settings);
  if (plan == nullptr) {
    lru_state.Erase(key);
    plans.erase(key);
    return;
  }
  const size_t entry_bytes = EstimateCompiledPlanBytes(fingerprint, *plan);
  if (entry_bytes > lru_state.max_bytes) {
    lru_state.Erase(key);
    plans.erase(key);
    return;
  }
  if (const auto existing = lru_state.index.find(key);
      existing != lru_state.index.end()) {
    const auto node_it = existing->second;
    lru_state.cached_bytes -=
        std::min(lru_state.cached_bytes, node_it->estimated_bytes);
    node_it->estimated_bytes = entry_bytes;
    lru_state.cached_bytes += entry_bytes;
    lru_state.lru.splice(lru_state.lru.begin(), lru_state.lru, node_it);
    plans.insert_or_assign(key, std::move(plan));
    while (lru_state.cached_bytes > lru_state.max_bytes &&
           lru_state.lru.size() > 1) {
      if (!lru_state.EvictLruVictim(plans)) {
        break;
      }
    }
    return;
  }
  const size_t capacity = kThreadCompiledPlanCapacity;
  const size_t spare_bytes = lru_state.max_bytes - entry_bytes;
  while ((plans.size() >= capacity || lru_state.cached_bytes > spare_bytes) &&
         !plans.empty()) {
    if (!lru_state.EvictLruVictim(plans)) {
      break;
    }
  }
  lru_state.lru.push_front(plan_cache_detail::SessionLruEntry{
      .key = key, .estimated_bytes = entry_bytes});
  const auto node_it = lru_state.lru.begin();
  try {
    lru_state.index.emplace(std::string_view(node_it->key), node_it);
    plans.insert_or_assign(key, std::move(plan));
  } catch (...) {
    if (auto idx_it = lru_state.index.find(std::string_view(node_it->key));
        idx_it != lru_state.index.end()) {
      lru_state.index.erase(idx_it);
    }
    lru_state.lru.pop_front();
    throw;
  }
  lru_state.cached_bytes += entry_bytes;
}

inline void StoreThreadCompiledPlan(const std::string& fingerprint,
                                    CompiledPlanPtr plan) {
  RememberThreadCompiledPlan(fingerprint, std::move(plan));
  PlanCacheStats().fills.fetch_add(1, std::memory_order_relaxed);
}

inline void ForgetThreadCompiledPlan(
    const std::string& fingerprint,
    uint64_t opt_bits = CurrentPlanOptToggleBits(),
    PlanMemorySettings memory_settings = PlanMemorySettings::Current()) {
  auto& plans = CurrentCompiledPlans();
  auto& lru_state = CurrentCompiledPlansLru();
  lru_state.SyncIfMapCleared(plans);
  const std::string key =
      PlanCacheKeyWithSettings(fingerprint, opt_bits, memory_settings);
  lru_state.Erase(key);
  plans.erase(key);
}

inline size_t EvictDatabaseFromCurrentSession(
    const Database* database) noexcept {
  if (database == nullptr) {
    return 0;
  }
  auto& plans = CurrentCompiledPlans();
  auto& lru_state = CurrentCompiledPlansLru();
  lru_state.SyncIfMapCleared(plans);
  size_t evicted = 0;
  for (auto it = plans.begin(); it != plans.end();) {
    if (it->second == nullptr || it->second->database == database) {
      lru_state.Erase(it->first);
      it = plans.erase(it);
      ++evicted;
    } else {
      ++it;
    }
  }
  return evicted;
}

// ---------------------------------------------------------------------------
// Process-global sharded byte-budgeted LRU cache (transparent lookup keys +
// ProcessMemoryBudget kColumnar accounting + non-blocking reclaim hook).
// ---------------------------------------------------------------------------
namespace plan_cache_detail {

struct PlanCacheKey {
  std::string fingerprint;
  uint64_t opt_bits{0};
  PlanMemorySettings memory_settings{};

  bool operator==(const PlanCacheKey&) const = default;
};

struct PlanCacheKeyView {
  std::string_view fingerprint;
  uint64_t opt_bits{0};
  PlanMemorySettings memory_settings{};

  bool operator==(const PlanCacheKeyView&) const = default;
};

struct PlanCacheKeyHash {
  using is_transparent = void;

  static size_t HashParts(std::string_view fingerprint, uint64_t opt_bits,
                          const PlanMemorySettings& mem) noexcept {
    size_t h = std::hash<std::string_view>{}(fingerprint);
    const auto mix = [&h](uint64_t v) noexcept {
      h ^= std::hash<uint64_t>{}(v) + 0x9e3779b97f4a7c15ULL + (h << 6U) +
           (h >> 2U);
    };
    mix(opt_bits);
    mix(static_cast<uint64_t>(mem.process_limit));
    mix(static_cast<uint64_t>(mem.operator_limit));
    mix(mem.always_spill ? uint64_t{1} : uint64_t{0});
    return h;
  }

  size_t operator()(const PlanCacheKey& key) const noexcept {
    return HashParts(key.fingerprint, key.opt_bits, key.memory_settings);
  }
  size_t operator()(const PlanCacheKeyView& key) const noexcept {
    return HashParts(key.fingerprint, key.opt_bits, key.memory_settings);
  }
};

struct PlanCacheKeyEqual {
  using is_transparent = void;

  bool operator()(const PlanCacheKey& a, const PlanCacheKey& b) const noexcept {
    return a.opt_bits == b.opt_bits && a.memory_settings == b.memory_settings &&
           a.fingerprint == b.fingerprint;
  }
  bool operator()(const PlanCacheKey& a,
                  const PlanCacheKeyView& b) const noexcept {
    return a.opt_bits == b.opt_bits && a.memory_settings == b.memory_settings &&
           a.fingerprint == b.fingerprint;
  }
  bool operator()(const PlanCacheKeyView& a,
                  const PlanCacheKey& b) const noexcept {
    return a.opt_bits == b.opt_bits && a.memory_settings == b.memory_settings &&
           a.fingerprint == b.fingerprint;
  }
  bool operator()(const PlanCacheKeyView& a,
                  const PlanCacheKeyView& b) const noexcept {
    return a.opt_bits == b.opt_bits && a.memory_settings == b.memory_settings &&
           a.fingerprint == b.fingerprint;
  }
};

}  // namespace plan_cache_detail

class PreparedPlanCache {
 public:
  static constexpr size_t kShards = 16;
  static constexpr size_t kCapacity = 1024;
  static constexpr size_t kCapacityPerShard = kCapacity / kShards;
  static constexpr size_t kMaxBytes = size_t{64} << 20;  // 64 MiB
  static constexpr size_t kMaxBytesPerShard = kMaxBytes / kShards;

  static PreparedPlanCache& Instance() {
    // The function-local static is initialized thread-safely and every access
    // to its contents goes through a per-shard mutex (Find/Store/Erase/Clear),
    // so it is safe to share across threads without thread_local or an outer
    // lock. Constructing the reclaim hook here ensures ProcessMemoryBudget is
    // initialized before this instance and destroyed after it.
    static PreparedPlanCache cache;
    return cache;
  }

  PreparedPlanCache(const PreparedPlanCache&) = delete;
  PreparedPlanCache& operator=(const PreparedPlanCache&) = delete;
  PreparedPlanCache(PreparedPlanCache&&) = delete;
  PreparedPlanCache& operator=(PreparedPlanCache&&) = delete;

  // Returns the entry for `fingerprint` when present AND stamped with
  // `epoch`, `opt_bits`, and `memory_settings`; stale entries are dropped here.
  // Lean proof:
  // lean/TinylambOpt/ResearchProofs/PlanCacheToggleInvalidation.lean
  //   (sound)
  CompiledPlanPtr Find(
      std::string_view fingerprint, const Database* database, uint64_t epoch,
      uint64_t opt_bits = CurrentPlanOptToggleBits(),
      PlanMemorySettings memory_settings = PlanMemorySettings::Current()) {
    const plan_cache_detail::PlanCacheKeyView key_view{
        .fingerprint = fingerprint,
        .opt_bits = opt_bits,
        .memory_settings = memory_settings};
    Shard& shard = shard_for(key_view);
    std::scoped_lock lock(shard.mutex);
    const auto found = shard.index.find(key_view);
    if (found == shard.index.end()) {
      PlanCacheStats().misses.fetch_add(1, std::memory_order_relaxed);
      return nullptr;
    }
    const auto entry_it = found->second;
    if (entry_it->plan == nullptr || entry_it->plan->database != database ||
        entry_it->plan->epoch != epoch ||
        entry_it->plan->opt_bits != opt_bits ||
        entry_it->plan->memory_settings != memory_settings) {
      EraseEntryLocked(shard, entry_it);
      PlanCacheStats().epoch_invalidations.fetch_add(1,
                                                     std::memory_order_relaxed);
      PlanCacheStats().misses.fetch_add(1, std::memory_order_relaxed);
      return nullptr;
    }
    shard.lru.splice(shard.lru.begin(), shard.lru, entry_it);
    PlanCacheStats().hits.fetch_add(1, std::memory_order_relaxed);
    return entry_it->plan;
  }

  void Store(std::string_view fingerprint, CompiledPlanPtr plan) {
    if (plan == nullptr) {
      return;
    }
    if (plan->kind != CompiledPlan::Kind::kInsert &&
        !AreParameterSlotsImmutable(*plan)) {
      // Mutable ParameterSlot plans must stay thread-/session-local.
      return;
    }
    const uint64_t opt_bits = plan->opt_bits;
    const PlanMemorySettings memory_settings = plan->memory_settings;
    const size_t entry_bytes = EstimateCompiledPlanBytes(fingerprint, *plan);
    const size_t shard_byte_cap =
        max_bytes_per_shard_.load(std::memory_order_acquire);
    const plan_cache_detail::PlanCacheKeyView key_view{
        .fingerprint = fingerprint,
        .opt_bits = opt_bits,
        .memory_settings = memory_settings};
    Shard& shard = shard_for(key_view);
    std::scoped_lock lock(shard.mutex);
    const auto found = shard.index.find(key_view);
    if (entry_bytes > shard_byte_cap) {
      if (found != shard.index.end()) {
        EraseEntryLocked(shard, found->second);
      }
      return;
    }
    if (found != shard.index.end()) {
      const auto entry_it = found->second;
      const size_t old_bytes = entry_it->charged_bytes;
      shard.lru.splice(shard.lru.begin(), shard.lru, entry_it);
      if (entry_bytes > old_bytes) {
        const size_t delta = entry_bytes - old_bytes;
        const size_t spare = shard_byte_cap - delta;
        while (shard.cached_bytes > spare && shard.lru.size() > 1) {
          EraseEntryLocked(shard, std::prev(shard.lru.end()));
          PlanCacheStats().evictions.fetch_add(1, std::memory_order_relaxed);
        }
        if (!ProcessMemoryBudget::Global().TryReserveNoFault(
                MemoryPoolKind::kColumnar, delta)) {
          EraseEntryLocked(shard, entry_it);
          return;
        }
        entry_it->plan = std::move(plan);
        entry_it->charged_bytes = entry_bytes;
        shard.cached_bytes += delta;
      } else {
        const size_t refund = old_bytes - entry_bytes;
        entry_it->plan = std::move(plan);
        entry_it->charged_bytes = entry_bytes;
        shard.cached_bytes -= std::min(shard.cached_bytes, refund);
        ProcessMemoryBudget::Global().Release(MemoryPoolKind::kColumnar,
                                              refund);
      }
      PlanCacheStats().fills.fetch_add(1, std::memory_order_relaxed);
      return;
    }
    const size_t spare = shard_byte_cap - entry_bytes;
    while (!shard.lru.empty() && (shard.lru.size() >= kCapacityPerShard ||
                                  shard.cached_bytes > spare)) {
      EraseEntryLocked(shard, std::prev(shard.lru.end()));
      PlanCacheStats().evictions.fetch_add(1, std::memory_order_relaxed);
    }
    if (!ProcessMemoryBudget::Global().TryReserveNoFault(
            MemoryPoolKind::kColumnar, entry_bytes)) {
      return;
    }
    bool pushed = false;
    try {
      shard.lru.push_front(
          CacheEntry{.key = plan_cache_detail::PlanCacheKey{
                         .fingerprint = std::string(fingerprint),
                         .opt_bits = opt_bits,
                         .memory_settings = memory_settings},
                     .plan = std::move(plan),
                     .charged_bytes = entry_bytes});
      pushed = true;
      const auto entry_it = shard.lru.begin();
      const plan_cache_detail::PlanCacheKeyView stored_view{
          .fingerprint = entry_it->key.fingerprint,
          .opt_bits = entry_it->key.opt_bits,
          .memory_settings = entry_it->key.memory_settings};
      shard.index.emplace(stored_view, entry_it);
    } catch (...) {
      if (pushed) {
        shard.lru.pop_front();
      }
      ProcessMemoryBudget::Global().Release(MemoryPoolKind::kColumnar,
                                            entry_bytes);
      throw;
    }
    shard.cached_bytes += entry_bytes;
    PlanCacheStats().fills.fetch_add(1, std::memory_order_relaxed);
  }

  // Removes a specific entry (e.g. a retired or invalidated plan) so later
  // lookups across threads do not keep hitting a zombie entry.
  bool Erase(
      std::string_view fingerprint,
      uint64_t opt_bits = CurrentPlanOptToggleBits(),
      PlanMemorySettings memory_settings = PlanMemorySettings::Current()) {
    const plan_cache_detail::PlanCacheKeyView key_view{
        .fingerprint = fingerprint,
        .opt_bits = opt_bits,
        .memory_settings = memory_settings};
    Shard& shard = shard_for(key_view);
    std::scoped_lock lock(shard.mutex);
    const auto found = shard.index.find(key_view);
    if (found == shard.index.end()) {
      return false;
    }
    EraseEntryLocked(shard, found->second);
    return true;
  }

  // Purges every cached plan belonging to `database` so destroyed databases do
  // not leave pinned Table/TableStatistics objects resident in the global
  // cache.
  size_t EvictDatabase(const Database* database) {
    if (database == nullptr) {
      return 0;
    }
    size_t evicted = 0;
    for (Shard& shard : shards_) {
      std::scoped_lock lock(shard.mutex);
      for (auto it = shard.lru.begin(); it != shard.lru.end();) {
        auto current = it++;
        if (current->plan == nullptr || current->plan->database == database) {
          EraseEntryLocked(shard, current);
          ++evicted;
        }
      }
    }
    return evicted;
  }

  void Clear() {
    for (Shard& shard : shards_) {
      std::scoped_lock lock(shard.mutex);
      const size_t bytes = shard.cached_bytes;
      shard.index.clear();
      shard.lru.clear();
      shard.cached_bytes = 0;
      ProcessMemoryBudget::Global().Release(MemoryPoolKind::kColumnar, bytes);
    }
  }

  // Non-blocking reclaim callback (uses try_to_lock per shard).
  size_t Reclaim(size_t target_bytes) noexcept {
    if (target_bytes == 0) {
      return 0;
    }
    size_t freed = 0;
    const size_t start =
        reclaim_cursor_.fetch_add(1, std::memory_order_relaxed) % kShards;
    for (size_t i = 0; i < kShards && freed < target_bytes; ++i) {
      Shard& shard = shards_[(start + i) % kShards];
      std::unique_lock<std::mutex> lock(shard.mutex, std::try_to_lock);
      if (!lock.owns_lock()) {
        continue;
      }
      while (!shard.lru.empty() && freed < target_bytes) {
        auto victim = std::prev(shard.lru.end());
        const size_t victim_bytes = victim->charged_bytes;
        EraseEntryLocked(shard, victim);
        PlanCacheStats().evictions.fetch_add(1, std::memory_order_relaxed);
        freed += victim_bytes;
      }
    }
    return freed;
  }

  [[nodiscard]] size_t CachedBytes() const {
    size_t total = 0;
    for (const Shard& shard : shards_) {
      std::scoped_lock lock(shard.mutex);
      total += shard.cached_bytes;
    }
    return total;
  }

  [[nodiscard]] size_t CachedCount() const {
    size_t total = 0;
    for (const Shard& shard : shards_) {
      std::scoped_lock lock(shard.mutex);
      total += shard.lru.size();
    }
    return total;
  }

  // Test hook: overrides the per-shard byte cap (`total_bytes / kShards`); 0
  // restores the default `kMaxBytes`.
  void SetMaxBytesForTest(size_t total_bytes) noexcept {
    const size_t per_shard = total_bytes == 0
                                 ? kMaxBytesPerShard
                                 : std::max<size_t>(1, total_bytes / kShards);
    max_bytes_per_shard_.store(per_shard, std::memory_order_release);
  }

 private:
  struct CacheEntry {
    plan_cache_detail::PlanCacheKey key;
    CompiledPlanPtr plan;
    size_t charged_bytes{0};
  };
  struct alignas(64) Shard {
    mutable std::mutex mutex;
    // Front = most recently used. `index` keys reference strings owned by list
    // nodes; always erase from `index` before erasing from `lru`.
    std::list<CacheEntry> lru;
    std::unordered_map<plan_cache_detail::PlanCacheKeyView,
                       std::list<CacheEntry>::iterator,
                       plan_cache_detail::PlanCacheKeyHash,
                       plan_cache_detail::PlanCacheKeyEqual>
        index;
    size_t cached_bytes{0};
  };

  PreparedPlanCache()
      : reclaim_hook_(ReclaimStage::kColumnar,
                      [this](size_t target_bytes) -> size_t {
                        return Reclaim(target_bytes);
                      }) {}

  ~PreparedPlanCache() {
    reclaim_hook_.Reset();
    Clear();
  }

  static void EraseEntryLocked(
      Shard& shard, std::list<CacheEntry>::iterator entry_it) noexcept {
    const plan_cache_detail::PlanCacheKeyView view{
        .fingerprint = entry_it->key.fingerprint,
        .opt_bits = entry_it->key.opt_bits,
        .memory_settings = entry_it->key.memory_settings};
    if (auto idx_it = shard.index.find(view); idx_it != shard.index.end()) {
      shard.index.erase(idx_it);
    }
    const size_t bytes = entry_it->charged_bytes;
    shard.lru.erase(entry_it);
    shard.cached_bytes -= std::min(shard.cached_bytes, bytes);
    ProcessMemoryBudget::Global().Release(MemoryPoolKind::kColumnar, bytes);
  }

  Shard& shard_for(const plan_cache_detail::PlanCacheKeyView& key) {
    return shards_[plan_cache_detail::PlanCacheKeyHash{}(key) % kShards];
  }

  std::array<Shard, kShards> shards_{};
  std::atomic<size_t> max_bytes_per_shard_{kMaxBytesPerShard};
  std::atomic<size_t> reclaim_cursor_{0};
  ScopedReclaimHook reclaim_hook_;
};

inline void StoreCompiledPlan(std::string_view fingerprint,
                              CompiledPlanPtr plan) {
  PreparedPlanCache::Instance().Store(fingerprint, std::move(plan));
}

}  // namespace tinylamb

#endif  // TINYLAMB_PLAN_CACHE_HPP
