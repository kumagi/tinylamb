/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_PLAN_CACHE_HPP
#define TINYLAMB_PLAN_CACHE_HPP

// Compiled-plan cache keyed by (fingerprint, database, epoch, opt_bits,
// memory_settings). Mutable-slot plans stay thread/session-local; INSERT and
// PreparedValues-backed plans share the 16-shard byte-budgeted global cache.
// Plans relying on clustered scan order are never cached by SqlEngine.

#include <algorithm>
#include <array>
#include <atomic>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/query_grant.hpp"
#include "common/query_parallelism.hpp"
#include "executor/detail/high_program.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/array_expression.hpp"
#include "expression/binary_expression.hpp"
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
#include "expression/scalar_utils.hpp"
#include "expression/statement.hpp"
#include "expression/unary_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "plan/plan.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {

class Table;
class TableStatistics;
class Database;

struct PlanCacheCounters {
  alignas(64) std::atomic<uint64_t> hits{0};
  alignas(64) std::atomic<uint64_t> replays{0};
  alignas(64) std::atomic<uint64_t> parameter_mismatches{0};
  alignas(64) std::atomic<uint64_t> misses{0};
  alignas(64) std::atomic<uint64_t> fills{0};
  alignas(64) std::atomic<uint64_t> evictions{0};
  alignas(64) std::atomic<uint64_t> epoch_invalidations{0};
  alignas(64) std::atomic<uint64_t> template_fills{0};
  alignas(64) std::atomic<uint64_t> template_hits{0};
  alignas(64) std::atomic<uint64_t> template_evictions{0};
  alignas(64) std::atomic<uint64_t> pgwire_probe_executions{0};
};

inline PlanCacheCounters& PlanCacheStats() {
  static PlanCacheCounters counters;
  return counters;
}

namespace plan_cache_detail {

inline void Bump(std::atomic<uint64_t>& c) noexcept {
  c.fetch_add(1, std::memory_order_relaxed);
}

// Copy-on-write vector transform: allocates only when at least one item
// reports `diff(orig[i], mapped)` == true.
template <typename Vec, typename MapFn, typename DiffFn>
inline bool CowMap(const Vec& orig, Vec* out, MapFn&& map, DiffFn&& diff) {
  for (size_t i = 0; i < orig.size(); ++i) {
    auto mapped = map(orig[i]);
    if (!out->empty()) {
      out->push_back(std::move(mapped));
    } else if (diff(orig[i], mapped)) {
      out->reserve(orig.size());
      out->insert(out->end(), orig.begin(),
                  orig.begin() + static_cast<std::ptrdiff_t>(i));
      out->push_back(std::move(mapped));
    }
  }
  return !out->empty();
}

}  // namespace plan_cache_detail

// Single-pass bottom-up rebuild so every ParameterSlot reads from `values`;
// slot-free subtrees are shared by pointer identity.
inline Expression CloneWithPreparedValues(  // NOLINT(misc-no-recursion)
    const Expression& expression,
    const std::shared_ptr<const PreparedValues>& values,
    bool bind_literal = false) {
  if (!expression) {
    return expression;
  }
  auto clone = [&](const Expression& e) {
    return CloneWithPreparedValues(e, values, bind_literal);
  };
  auto expr_diff = [](const Expression& a, const Expression& b) {
    return a.get() != b.get();
  };
  switch (expression->Type()) {
    case TypeTag::kConstantValue: {
      const auto* slot = dynamic_cast<const ParameterSlot*>(expression.get());
      if (!slot) return expression;
      // SELECT lowering also reads ConstantValue::GetValue() when compiling
      // operators. Bind a private literal while preserving the slot identity.
      if (bind_literal)
        return std::make_shared<ParameterSlot>(slot->Index(),
                                               values->at(slot->Index()));
      return slot->Rebind(values);
    }
    case TypeTag::kColumnValue:
    case TypeTag::kIntervalExp:
      return expression;
    case TypeTag::kBinaryExp: {
      const auto& b = expression->AsBinaryExpression();
      Expression l = clone(b.Left());
      Expression r = clone(b.Right());
      return l.get() == b.Left().get() && r.get() == b.Right().get()
                 ? expression
                 : BinaryExpressionExp(std::move(l), b.Op(), std::move(r));
    }
    case TypeTag::kUnaryExp: {
      const auto& u = expression->AsUnaryExpression();
      Expression c = clone(u.Child());
      return c.get() == u.Child().get()
                 ? expression
                 : UnaryExpressionExp(std::move(c), u.Op());
    }
    case TypeTag::kAggregateExp: {
      bool changed = false;
      Expression rebuilt = RebuildAggregateAttributes(
          expression,
          [&](const Expression& inner) {
            Expression r = clone(inner);
            changed = changed || r.get() != inner.get();
            return r;
          },
          /*ok=*/nullptr);
      return changed ? rebuilt : expression;
    }
    case TypeTag::kCaseExp: {
      const auto& cs = expression->AsCaseExpression();
      std::vector<std::pair<Expression, Expression>> clauses;
      const bool ch = plan_cache_detail::CowMap(
          cs.when_clauses_, &clauses,
          [&](const auto& p) {
            return std::pair{clone(p.first), clone(p.second)};
          },
          [](const auto& a, const auto& b) {
            return a.first.get() != b.first.get() ||
                   a.second.get() != b.second.get();
          });
      Expression els = clone(cs.else_clause_);
      if (!ch && els.get() == cs.else_clause_.get()) {
        return expression;
      }
      if (!ch) {
        clauses = cs.when_clauses_;
      }
      return CaseExpressionExp(std::move(clauses), std::move(els));
    }
    case TypeTag::kInExp: {
      const auto& in = expression->AsInExpression();
      Expression c = clone(in.child_);
      std::vector<Expression> list;
      const bool ch =
          plan_cache_detail::CowMap(in.list_, &list, clone, expr_diff);
      if (!ch && c.get() == in.child_.get()) {
        return expression;
      }
      if (!ch) {
        list = in.list_;
      }
      return InExpressionExp(std::move(c), std::move(list));
    }
    case TypeTag::kFunctionCallExp: {
      const auto& call = expression->AsFunctionCallExpression();
      std::vector<Expression> args;
      return plan_cache_detail::CowMap(call.Args(), &args, clone, expr_diff)
                 ? FunctionCallExp(call.FuncName(), std::move(args))
                 : expression;
    }
    case TypeTag::kArrayExp: {
      const auto& arr = expression->AsArrayExpression();
      std::vector<Expression> elems;
      return plan_cache_detail::CowMap(arr.Elements(), &elems, clone, expr_diff)
                 ? ArrayExpressionExp(std::move(elems), arr.ElementSqlType())
                 : expression;
    }
    case TypeTag::kCastExp: {
      const auto& ca = expression->AsCastExpression();
      Expression c = clone(ca.Child());
      return c.get() == ca.Child().get()
                 ? expression
                 : CastExpressionExp(std::move(c), ca.TargetTypeName(),
                                     ca.ReturnNullOnError());
    }
    case TypeTag::kLambdaExp: {
      const auto& lam = expression->AsLambdaExpression();
      Expression b = clone(lam.Body());
      return b.get() == lam.Body().get() ? expression
                                         : std::make_shared<LambdaExpression>(
                                               lam.Parameters(), std::move(b));
    }
    case TypeTag::kQueryExp: {
      const auto& q = expression->AsQueryExpression();
      Expression t = clone(q.Test());
      if (t.get() == q.Test().get()) {
        return expression;
      }
      auto r = std::make_shared<QueryExpression>(
          q.Query(), std::move(t), q.Exists(), q.Negated(), q.Op(), q.Mode());
      r->SetArrayResult(q.ArrayResult());
      r->SetArrayElementSqlType(q.ArrayElementSqlType());
      return Expression{std::move(r)};
    }
    case TypeTag::kWindowFunctionExp: {
      const auto& w = expression->AsWindowFunctionCallExpression();
      auto map_term = [&](const WindowOrderTerm& t) {
        WindowOrderTerm cp = t;
        cp.expression = clone(t.expression);
        return cp;
      };
      auto term_diff = [](const WindowOrderTerm& a, const WindowOrderTerm& b) {
        return a.expression.get() != b.expression.get();
      };
      std::vector<Expression> args, part;
      std::vector<WindowOrderTerm> iord, ord;
      const bool ca =
          plan_cache_detail::CowMap(w.args, &args, clone, expr_diff);
      const bool cp =
          plan_cache_detail::CowMap(w.partition_by, &part, clone, expr_diff);
      const bool ci = plan_cache_detail::CowMap(w.inner_order_by, &iord,
                                                map_term, term_diff);
      const bool co =
          plan_cache_detail::CowMap(w.order_by, &ord, map_term, term_diff);
      Expression wf = clone(w.where_filter);
      Expression fs = clone(w.frame_start.offset);
      Expression fe = clone(w.frame_end.offset);
      if (!ca && !cp && !ci && !co && wf.get() == w.where_filter.get() &&
          fs.get() == w.frame_start.offset.get() &&
          fe.get() == w.frame_end.offset.get()) {
        return expression;
      }
      auto r = std::make_shared<WindowFunctionCallExpression>();
      auto set_or_copy = [](auto& dst, bool ch, auto& mv, const auto& orig) {
        if (ch) {
          dst = std::move(mv);
        } else {
          dst = orig;
        }
      };
      r->function = w.function;
      set_or_copy(r->args, ca, args, w.args);
      r->where_filter = std::move(wf);
      r->distinct = w.distinct;
      set_or_copy(r->inner_order_by, ci, iord, w.inner_order_by);
      r->inner_limit = w.inner_limit;
      set_or_copy(r->partition_by, cp, part, w.partition_by);
      set_or_copy(r->order_by, co, ord, w.order_by);
      r->frame_unit = w.frame_unit;
      r->frame_start = {.type = w.frame_start.type, .offset = std::move(fs)};
      r->frame_end = {.type = w.frame_end.type, .offset = std::move(fe)};
      r->has_frame = w.has_frame;
      r->exclusion = w.exclusion;
      r->respect_nulls = w.respect_nulls;
      r->ignore_nulls = w.ignore_nulls;
      return Expression{std::move(r)};
    }
    default:
      return expression;
  }
}

// Fails closed (`return true`) on subqueries and unknown node kinds.
inline bool ContainsNonDeterministicCall(  // NOLINT(misc-no-recursion)
    const Expression& expression) {
  if (!expression) {
    return false;
  }
  auto nd = [](const Expression& e) { return ContainsNonDeterministicCall(e); };
  auto any_e = [&](const auto& r) { return std::ranges::any_of(r, nd); };
  auto any_t = [&](const auto& r) {
    return std::ranges::any_of(
        r, [&](const WindowOrderTerm& t) { return nd(t.expression); });
  };
  switch (expression->Type()) {
    case TypeTag::kConstantValue:
    case TypeTag::kColumnValue:
    case TypeTag::kIntervalExp:
      return false;
    case TypeTag::kFunctionCallExp: {
      const auto& c = expression->AsFunctionCallExpression();
      return GetFunctionVolatility(c.FuncName()) != Volatility::kImmutable ||
             any_e(c.Args());
    }
    case TypeTag::kBinaryExp: {
      const auto& b = expression->AsBinaryExpression();
      return nd(b.Left()) || nd(b.Right());
    }
    case TypeTag::kUnaryExp:
      return nd(expression->AsUnaryExpression().Child());
    case TypeTag::kAggregateExp: {
      const auto& a = expression->AsAggregateExpression();
      return nd(a.Child()) || nd(a.SecondaryArg()) || nd(a.WhereFilter()) ||
             nd(a.HavingCondition()) || any_e(a.TrailingArgs()) ||
             any_t(a.InnerOrderBy()) || any_e(a.InnerGroupBy());
    }
    case TypeTag::kCaseExp: {
      const auto& c = expression->AsCaseExpression();
      return std::ranges::any_of(
                 c.when_clauses_,
                 [&](const auto& p) { return nd(p.first) || nd(p.second); }) ||
             nd(c.else_clause_);
    }
    case TypeTag::kInExp: {
      const auto& i = expression->AsInExpression();
      return nd(i.child_) || any_e(i.list_);
    }
    case TypeTag::kArrayExp:
      return any_e(expression->AsArrayExpression().Elements());
    case TypeTag::kCastExp:
      return nd(expression->AsCastExpression().Child());
    case TypeTag::kLambdaExp:
      return nd(expression->AsLambdaExpression().Body());
    case TypeTag::kWindowFunctionExp: {
      const auto& w = expression->AsWindowFunctionCallExpression();
      return GetFunctionVolatility(w.function) != Volatility::kImmutable ||
             nd(w.where_filter) || nd(w.frame_start.offset) ||
             nd(w.frame_end.offset) || any_e(w.args) || any_e(w.partition_by) ||
             any_t(w.inner_order_by) || any_t(w.order_by);
    }
    case TypeTag::kQueryExp:
    default:
      return true;
  }
}

struct PlanMemorySettings {
  size_t process_limit;
  size_t operator_limit;
  bool always_spill;
  size_t query_memory_limit{0};
  size_t effective_dop{0};

  // Returns the configured worker cap (respecting TINYLAMB_MAX_THREADS, CPU
  // affinity/cgroup quota, and any scoped coordinator `cpu_slots` ceiling)
  // without dividing by transient in-flight `outstanding` or `snapshot_reads`
  // counts, so fluctuating concurrency does not thrash the plan-cache key.
  [[nodiscard]] static size_t ConfiguredEffectiveDop() noexcept {
    const auto budget = query_parallelism_budget;
    size_t cap = 1;
    if (budget.outstanding != nullptr) {
      const ScopedQueryParallelismBudget uncontended(nullptr, 1);
      cap = ParallelWorkerCount(std::numeric_limits<size_t>::max());
      cap = std::min(cap, std::max<size_t>(1, budget.cpu_slots));
    } else {
      cap = ParallelWorkerCount(std::numeric_limits<size_t>::max());
    }
    return std::max<size_t>(1, cap);
  }

  static PlanMemorySettings Current() noexcept {
    const auto& b = ProcessMemoryBudget::Global();
    return {.process_limit = b.Limit(),
            .operator_limit = b.OpMemoryOverrideBytes(),
            .always_spill = b.AlwaysSpillEnabled(),
            .query_memory_limit =
                QueryMemoryCoordinator::Global().MaxGrantFromEnv(),
            .effective_dop = ConfiguredEffectiveDop()};
  }
  bool operator==(const PlanMemorySettings&) const = default;
};

struct CompiledPlan {
  enum class Kind : uint8_t {
    kSelect,
    kGroupedSelect,
    kInsert,
    kUpdate,
    kDelete
  };

  Kind kind{Kind::kSelect};
  const Database* database{nullptr};
  uint64_t catalog_instance_id{0};
  uint64_t epoch{0};
  uint64_t opt_bits{0};
  // Pre-planning snapshot of (lowercase canonical table name, TableStatsEpoch)
  // for every table referenced by this plan. Checked together with
  // (catalog_instance_id, epoch) on cache hit so ANALYZE on an unrelated table
  // keeps this plan valid and DropTable+recreate ABA cannot match.
  std::vector<std::pair<std::string, uint64_t>> table_stats_epochs;
  PlanMemorySettings memory_settings = PlanMemorySettings::Current();
  std::vector<Value> parameters;
  std::vector<Expression> parameter_slots;
  mutable std::atomic<uint64_t> reuse_baseline_ns{0};
  mutable std::atomic<uint32_t> reuse_error_streak{0};
  mutable std::atomic<bool> retired{false};
  mutable std::atomic<uint32_t> active_executors{0};
  bool immutable_exact_read{false};
  std::shared_ptr<PlanBase> plan;
  std::shared_ptr<Table> table;
  // Keeps Table/TableStatistics alive beyond the fill transaction (scan plans
  // embed raw `const Table&` / `const TableStatistics&`).
  std::vector<std::shared_ptr<Table>> retained_tables;
  std::vector<std::shared_ptr<TableStatistics>> retained_stats;

  struct SelectShape {
    // A completed physical candidate from a step-bounded search is valid
    // for this statement only. Never generalize it to a template or publish
    // it to the global cache.
    std::string bounded_search_sql;
    std::vector<std::string> column_names;
    std::vector<Expression> column_name_expressions;
    std::vector<ValueType> column_types;
    std::vector<Column> columns;
    bool is_literal_constant{false};
    // Immutable descriptor enabling session-scoped CeFeedbackCache recording on
    // compiled-plan replay without mutating the cached LambProgram or freezing
    // a stale LayoutGeneration (docs/ir/74-lambir.md §4.12).
    struct CeFeedbackSpec {
      uint8_t root_op{0};
      // Query-local alias and canonical physical table name, aligned 1:1 so
      // replay re-reads each table's current LayoutGeneration and calls
      // feedback::BuildCanonicalFeedbackKey.
      std::vector<std::string> aliases;
      std::vector<std::string> phys_tables;
      // Already-rewritten non-const-true conjuncts (may hold ParameterSlots
      // rebound via frame->bind on replay; never mutated in place).
      std::vector<Expression> conjuncts;
      double estimated_rows{0.0};
      // Pre-feedback raw base estimate at compile time for
      // `compiled->parameters`. Used for LEO template ratios on exact-parameter
      // replays only.
      std::optional<double> raw_estimated_rows;
    };
    std::optional<CeFeedbackSpec> ce_feedback;
    // Immutable intermediate Scan/InnerJoin RuntimeFacts target descriptors
    // (no raw pointers or Plan*) so ServeFromPlanCache records intermediate
    // observations across repeated and cross-thread shared replays.
    struct CeFeedbackNodeSpec {
      uint64_t resource_id{0};
      CeFeedbackSpec spec;
      bool exact_params_only{false};
    };
    std::vector<CeFeedbackNodeSpec> ce_feedback_nodes;
  };
  std::shared_ptr<const SelectShape> select_shape;

  // The plan cache owns immutable instructions. Each replay gets its own
  // PipelineGraph with fresh operators, cursors, grants and counters.
  std::shared_ptr<const HighQuery> program;

  struct InsertShape {
    std::shared_ptr<Table> table;
    Schema schema;
    std::vector<std::vector<Expression>> cells;
    std::vector<size_t> reorder;
    bool has_named_columns{false};
  };
  std::shared_ptr<const InsertShape> insert_shape;
};

using CompiledPlanPtr = std::shared_ptr<const CompiledPlan>;

[[nodiscard]] inline size_t EstimateCompiledPlanBytes(
    std::string_view fingerprint, const CompiledPlan& plan) noexcept {
  size_t bytes =
      sizeof(CompiledPlan) + fingerprint.size() + 128U +
      (plan.plan != nullptr ? 1024U : 0U) +
      (plan.parameters.size() * sizeof(Value)) +
      (plan.parameter_slots.size() * (sizeof(Expression) + 96U)) +
      (plan.retained_tables.size() * (sizeof(std::shared_ptr<Table>) + 512U)) +
      (plan.retained_stats.size() *
       (sizeof(std::shared_ptr<TableStatistics>) + 512U));
  for (const Value& v : plan.parameters) {
    if (v.type == ValueType::kVarChar || v.type == ValueType::kBytes) {
      bytes += v.value.varchar_value.size();
    }
  }
  for (const auto& [tbl, _] : plan.table_stats_epochs) {
    bytes += sizeof(std::pair<std::string, uint64_t>) + tbl.size();
  }
  if (plan.select_shape != nullptr) {
    const auto& s = *plan.select_shape;
    bytes += sizeof(CompiledPlan::SelectShape) + s.bounded_search_sql.size() +
             (s.column_name_expressions.size() * (sizeof(Expression) + 64U)) +
             (s.column_types.size() * sizeof(ValueType)) +
             (s.columns.size() * sizeof(Column));
    for (const std::string& name : s.column_names) {
      bytes += sizeof(std::string) + name.size();
    }
    const auto estimate_fb_spec =
        [](const CompiledPlan::SelectShape::CeFeedbackSpec& fb) {
          size_t fb_bytes = fb.conjuncts.size() * (sizeof(Expression) + 64U);
          for (const std::string& r : fb.aliases) {
            fb_bytes += sizeof(std::string) + r.size();
          }
          for (const std::string& t : fb.phys_tables) {
            fb_bytes += sizeof(std::string) + t.size();
          }
          return fb_bytes;
        };
    if (s.ce_feedback.has_value()) {
      bytes += estimate_fb_spec(*s.ce_feedback);
    }
    for (const auto& node : s.ce_feedback_nodes) {
      bytes += sizeof(CompiledPlan::SelectShape::CeFeedbackNodeSpec) +
               estimate_fb_spec(node.spec);
    }
  }
  if (plan.program) {
    const auto retained = plan.program->EstimatedBytes();
    if (retained > std::numeric_limits<size_t>::max() - bytes)
      return std::numeric_limits<size_t>::max();
    bytes += retained;
  }
  if (plan.insert_shape != nullptr) {
    const auto& ins = *plan.insert_shape;
    bytes += sizeof(CompiledPlan::InsertShape) +
             (ins.reorder.size() * sizeof(size_t));
    for (const auto& row : ins.cells) {
      bytes += sizeof(std::vector<Expression>) +
               (row.size() * (sizeof(Expression) + 96U));
    }
  }
  return bytes;
}

[[nodiscard]] inline bool AreParameterSlotsImmutable(
    const CompiledPlan& plan) noexcept {
  return std::ranges::all_of(plan.parameter_slots, [](const Expression& e) {
    const auto* slot = dynamic_cast<const ParameterSlot*>(e.get());
    return slot != nullptr && slot->UsesPreparedValues();
  });
}

// True when a compiled SELECT/GROUPED SELECT owns only a retainable, immutable
// HighQuery (`plan == nullptr`) so ServeFromPlanCache rebinds parameters via a
// per-execution LambExecutionFrame instead of mutating `parameter_slots`.
[[nodiscard]] inline bool IsImmutableProgramPlan(const CompiledPlan& plan) {
  return (plan.kind == CompiledPlan::Kind::kSelect ||
          plan.kind == CompiledPlan::Kind::kGroupedSelect) &&
         plan.program != nullptr && plan.plan == nullptr &&
         plan.select_shape != nullptr &&
         plan.select_shape->bounded_search_sql.empty() &&
         plan.program->CanRetain();
}

namespace plan_cache_detail {

[[nodiscard]] inline bool ValidateSlotBinding(const ParameterSlot* slot,
                                              const CompiledPlan& plan,
                                              const std::vector<Value>& params,
                                              bool require_mutable) noexcept {
  if (slot == nullptr || (require_mutable && slot->UsesPreparedValues()) ||
      slot->Index() >= params.size() ||
      slot->ExpectedType() != params[slot->Index()].type) {
    Bump(PlanCacheStats().parameter_mismatches);
    return false;
  }
  if (slot->Index() < plan.parameters.size()) {
    const Value& fill = plan.parameters[slot->Index()];
    const Value& in = params[slot->Index()];
    if (in.IsNull() != fill.IsNull() || in.IsUnsigned() != fill.IsUnsigned() ||
        in.IsInterval() != fill.IsInterval() || in.IsJson() != fill.IsJson() ||
        in.IsVector() != fill.IsVector() ||
        in.Collation() != fill.Collation() ||
        (in.type == ValueType::kNumeric &&
         in.value.numeric_value.Scale() != fill.value.numeric_value.Scale())) {
      Bump(PlanCacheStats().parameter_mismatches);
      return false;
    }
  }
  return true;
}

// Exact-only replay must not rely on Value::operator== alone because it
// equates cross-type numerics (INT64/DOUBLE/NUMERIC), signed/unsigned ints,
// -0.0/+0.0, distinct NUMERIC scales, and VARCHARs with differing collation or
// JSON tags.
[[nodiscard]] inline bool ExactParametersMatch(const std::vector<Value>& fill,
                                               const std::vector<Value>& in) {
  if (fill.size() != in.size()) {
    return false;
  }
  for (size_t i = 0; i < fill.size(); ++i) {
    const Value& a = fill[i];
    const Value& b = in[i];
    if (a.type != b.type || a.IsUnsigned() != b.IsUnsigned() ||
        a.IsJson() != b.IsJson() || a.IsVector() != b.IsVector() ||
        a.Collation() != b.Collation()) {
      return false;
    }
    if (a.type == ValueType::kDouble) {
      const double da = a.value.double_value;
      const double db = b.value.double_value;
      if (std::isnan(da) || std::isnan(db)) {
        if (!(std::isnan(da) && std::isnan(db))) {
          return false;
        }
        continue;
      }
      if (da != db || std::signbit(da) != std::signbit(db)) {
        return false;
      }
      continue;
    }
    if (a.type == ValueType::kNumeric &&
        a.value.numeric_value.Scale() != b.value.numeric_value.Scale()) {
      return false;
    }
    if (a != b) {
      return false;
    }
  }
  return true;
}

[[nodiscard]] inline bool MatchesEntry(const CompiledPlanPtr& plan,
                                       const Database* db, uint64_t epoch,
                                       uint64_t opt_bits,
                                       const PlanMemorySettings& mem) noexcept {
  return plan != nullptr && plan->database == db && plan->epoch == epoch &&
         plan->opt_bits == opt_bits && plan->memory_settings == mem;
}

}  // namespace plan_cache_detail

// All-or-nothing validation and in-place rebind of mutable ParameterSlots.
[[nodiscard]] inline bool RebindPlanParameters(
    const CompiledPlan& plan, const std::vector<Value>& parameters) noexcept {
  if (plan.program != nullptr) {
    return false;
  }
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
    if (!plan_cache_detail::ValidateSlotBinding(slot, plan, parameters, true)) {
      return false;
    }
    slots[i] = slot;
  }
  for (size_t i = 0; i < n; ++i) {
    slots[i]->Bind(parameters[slots[i]->Index()]);
  }
  return true;
}

[[nodiscard]] inline std::shared_ptr<const CompiledPlan::SelectShape>
CloneSelectShapeForExecution(
    const CompiledPlan::SelectShape& shape,
    const std::shared_ptr<const PreparedValues>& values) {
  auto cloned = std::make_shared<CompiledPlan::SelectShape>(shape);
  for (Expression& e : cloned->column_name_expressions) {
    e = CloneWithPreparedValues(e, values);
  }
  if (cloned->ce_feedback.has_value()) {
    for (Expression& e : cloned->ce_feedback->conjuncts) {
      e = CloneWithPreparedValues(e, values, /*bind_literal=*/true);
    }
  }
  for (auto& node : cloned->ce_feedback_nodes) {
    for (Expression& e : node.spec.conjuncts) {
      e = CloneWithPreparedValues(e, values, /*bind_literal=*/true);
    }
  }
  return cloned;
}

[[nodiscard]] inline CompiledPlanPtr CloneCompiledPlanForExecution(
    const CompiledPlan& plan, const std::vector<Value>& parameters) {
  if (plan.kind != CompiledPlan::Kind::kInsert &&
      !AreParameterSlotsImmutable(plan)) {
    return nullptr;
  }
  for (const Expression& expr : plan.parameter_slots) {
    if (!plan_cache_detail::ValidateSlotBinding(
            dynamic_cast<const ParameterSlot*>(expr.get()), plan, parameters,
            false)) {
      return nullptr;
    }
  }
  auto values = std::make_shared<const PreparedValues>(parameters);
  auto copy = std::make_shared<CompiledPlan>();
  copy->kind = plan.kind;
  copy->database = plan.database;
  copy->catalog_instance_id = plan.catalog_instance_id;
  copy->epoch = plan.epoch;
  copy->opt_bits = plan.opt_bits;
  copy->table_stats_epochs = plan.table_stats_epochs;
  copy->memory_settings = plan.memory_settings;
  copy->parameters = parameters;
  copy->parameter_slots.reserve(plan.parameter_slots.size());
  for (const Expression& s : plan.parameter_slots) {
    copy->parameter_slots.push_back(CloneWithPreparedValues(s, values));
  }
  copy->immutable_exact_read = plan.immutable_exact_read;
  copy->plan = plan.plan;
  copy->program = plan.program;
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

extern thread_local std::unordered_map<std::string, CompiledPlanPtr>
    thread_compiled_plans;
inline constexpr size_t kThreadCompiledPlanCapacity = 256;
inline constexpr size_t kSessionCompiledPlanMaxBytes = size_t{16} << 20;
inline constexpr size_t kVolatileFingerprintCapacity = 1024;

namespace plan_cache_detail {

template <typename List, typename Index, typename KeyFn>
inline void RebuildViewIndex(List& lru, Index& index, KeyFn&& key_of) {
  index.clear();
  index.reserve(lru.size());
  for (auto it = lru.begin(); it != lru.end(); ++it) {
    index.emplace(std::string_view(key_of(*it)), it);
  }
}

class VolatileFingerprintLru {
 public:
  VolatileFingerprintLru() = default;
  VolatileFingerprintLru(const VolatileFingerprintLru& o) : lru_(o.lru_) {
    Rebuild();
  }
  VolatileFingerprintLru& operator=(const VolatileFingerprintLru& o) {
    if (this != &o) {
      index_.clear();
      lru_ = o.lru_;
      Rebuild();
    }
    return *this;
  }
  VolatileFingerprintLru(VolatileFingerprintLru&&) noexcept = default;
  VolatileFingerprintLru& operator=(VolatileFingerprintLru&&) noexcept =
      default;
  ~VolatileFingerprintLru() = default;

  [[nodiscard]] bool TouchAndContains(std::string_view fp) noexcept {
    const auto it = index_.find(fp);
    if (it == index_.end()) {
      return false;
    }
    lru_.splice(lru_.begin(), lru_, it->second);
    return true;
  }
  bool InsertBounded(const std::string& fp, size_t capacity) {
    if (capacity == 0 || TouchAndContains(fp)) {
      return false;
    }
    while (lru_.size() >= capacity) {
      const auto victim = std::prev(lru_.end());
      index_.erase(std::string_view(*victim));
      lru_.erase(victim);
    }
    lru_.push_front(fp);
    try {
      index_.emplace(std::string_view(lru_.front()), lru_.begin());
    } catch (...) {
      lru_.pop_front();
      throw;
    }
    return true;
  }
  bool Erase(std::string_view fp) noexcept {
    const auto it = index_.find(fp);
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
  void Rebuild() {
    RebuildViewIndex(lru_, index_,
                     [](const std::string& s) -> const auto& { return s; });
  }
  std::list<std::string> lru_;
  std::unordered_map<std::string_view, std::list<std::string>::iterator> index_;
};

struct SessionLruEntry {
  std::string key;
  size_t estimated_bytes{0};
};

struct SessionPlanLruState {
  std::list<SessionLruEntry> lru;
  std::unordered_map<std::string_view, std::list<SessionLruEntry>::iterator>
      index;
  size_t cached_bytes{0};
  size_t max_bytes{kSessionCompiledPlanMaxBytes};

  SessionPlanLruState() = default;
  SessionPlanLruState(const SessionPlanLruState& o)
      : lru(o.lru), cached_bytes(o.cached_bytes), max_bytes(o.max_bytes) {
    Rebuild();
  }
  SessionPlanLruState& operator=(const SessionPlanLruState& o) {
    if (this != &o) {
      index.clear();
      lru = o.lru;
      cached_bytes = o.cached_bytes;
      max_bytes = o.max_bytes;
      Rebuild();
    }
    return *this;
  }
  SessionPlanLruState(SessionPlanLruState&& o) noexcept
      : lru(std::move(o.lru)),
        index(std::move(o.index)),
        cached_bytes(std::exchange(o.cached_bytes, 0)),
        max_bytes(o.max_bytes) {}
  SessionPlanLruState& operator=(SessionPlanLruState&& o) noexcept {
    if (this != &o) {
      index.clear();
      lru = std::move(o.lru);
      index = std::move(o.index);
      cached_bytes = std::exchange(o.cached_bytes, 0);
      max_bytes = o.max_bytes;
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
    const auto node = it->second;
    const size_t bytes = node->estimated_bytes;
    index.erase(it);
    lru.erase(node);
    cached_bytes -= std::min(cached_bytes, bytes);
  }
  bool EvictLruVictim(
      std::unordered_map<std::string, CompiledPlanPtr>& plans) noexcept {
    while (!lru.empty()) {
      auto victim = std::prev(lru.end());
      const size_t bytes = victim->estimated_bytes;
      if (auto idx = index.find(std::string_view(victim->key));
          idx != index.end()) {
        index.erase(idx);
      }
      const std::string key = std::move(victim->key);
      lru.erase(victim);
      cached_bytes -= std::min(cached_bytes, bytes);
      if (plans.erase(key) > 0) {
        Bump(PlanCacheStats().evictions);
        return true;
      }
    }
    if (!plans.empty()) {
      plans.erase(plans.begin());
      Bump(PlanCacheStats().evictions);
      return true;
    }
    return false;
  }

 private:
  void Rebuild() {
    RebuildViewIndex(lru, index, [](const SessionLruEntry& e) -> const auto& {
      return e.key;
    });
  }
};

}  // namespace plan_cache_detail

inline thread_local plan_cache_detail::SessionPlanLruState
    thread_compiled_plans_lru;
inline thread_local plan_cache_detail::VolatileFingerprintLru
    thread_volatile_specialized_plans;

inline constexpr size_t kMaxPspPredicates = 6;
inline constexpr size_t kMaxPspInListParams = 16;
inline constexpr size_t kMaxPspVariantsPerTemplate = 8;
inline constexpr double kPspHysteresisFactor = 4.0;

struct PspPredicateInfo {
  enum class Op : uint8_t { kEq, kLt, kLe, kGt, kGe, kRange, kInList };
  std::string table;                 // lowercase canonical physical table name
  std::string relation_alias;        // disambiguates self-joins (d1 vs d2)
  std::string column;                // column name in table schema
  size_t param_index{0};             // single-bound or lower-bound param index
  size_t upper_param_index{0};       // for kRange: upper-bound param index
  bool lower_inclusive{true};        // for kRange
  bool upper_inclusive{true};        // for kRange
  std::optional<Value> fixed_bound;  // when one side of kRange is a literal
  bool fixed_is_upper{false};
  std::vector<size_t> extra_params;  // additional param indices for kInList
  Op op{Op::kEq};
};

struct PspTemplateMeta {
  const Database* database{nullptr};
  uint64_t catalog_instance_id{0};
  uint64_t schema_epoch{0};
  std::vector<std::pair<std::string, uint64_t>> table_stats_epochs;
  std::vector<PspPredicateInfo> predicates;
  // MRU-ordered active PSP buckets capped at kMaxPspVariantsPerTemplate.
  std::vector<uint16_t> variant_buckets;
  // Last observed row count per bucket for 4x hysteresis.
  std::unordered_map<uint16_t, double> bucket_last_rows;
  // Caps hysteresis-triggered replans at once per (bucket, stats_epoch).
  std::unordered_set<uint16_t> replanned_buckets;
};

[[nodiscard]] inline bool ShouldSwitchPspPlan(double baseline_rows,
                                              double observed_rows) noexcept {
  if (!std::isfinite(baseline_rows) || !std::isfinite(observed_rows) ||
      baseline_rows < 0.0 || observed_rows < 0.0) {
    return false;
  }
  if (baseline_rows == 0.0) {
    return observed_rows >= kPspHysteresisFactor;
  }
  if (observed_rows == 0.0) {
    return baseline_rows >= kPspHysteresisFactor;
  }
  const double lo = std::min(baseline_rows, observed_rows);
  const double hi = std::max(baseline_rows, observed_rows);
  return hi >= kPspHysteresisFactor * lo;
}

class PspTemplateRegistry {
 public:
  void Clear() noexcept {
    index_.clear();
    lru_.clear();
  }
  void SyncIfPlansCleared(
      const std::unordered_map<std::string, CompiledPlanPtr>& plans) noexcept {
    if (plans.empty() && !lru_.empty()) {
      Clear();
    }
  }
  [[nodiscard]] PspTemplateMeta* Find(std::string_view key) noexcept {
    const auto it = index_.find(key);
    if (it == index_.end()) {
      return nullptr;
    }
    lru_.splice(lru_.begin(), lru_, it->second);
    return &it->second->meta;
  }
  PspTemplateMeta& Put(const std::string& key, PspTemplateMeta meta) {
    if (const auto it = index_.find(key); it != index_.end()) {
      it->second->meta = std::move(meta);
      lru_.splice(lru_.begin(), lru_, it->second);
      return it->second->meta;
    }
    while (lru_.size() >= kThreadCompiledPlanCapacity) {
      index_.erase(std::string_view(lru_.back().key));
      lru_.pop_back();
    }
    lru_.push_front(Entry{.key = key, .meta = std::move(meta)});
    try {
      index_.emplace(std::string_view(lru_.front().key), lru_.begin());
    } catch (...) {
      lru_.pop_front();
      throw;
    }
    return lru_.front().meta;
  }
  void Erase(std::string_view key) noexcept {
    const auto it = index_.find(key);
    if (it == index_.end()) {
      return;
    }
    const auto node = it->second;
    index_.erase(it);
    lru_.erase(node);
  }
  template <typename Pred>
  void EraseIf(Pred&& pred) {
    for (auto it = lru_.begin(); it != lru_.end();) {
      auto cur = it++;
      if (pred(cur->meta)) {
        index_.erase(std::string_view(cur->key));
        lru_.erase(cur);
      }
    }
  }
  static std::optional<uint16_t> TouchVariantAndEvictOverflow(
      PspTemplateMeta* meta, uint16_t bucket,
      size_t max_variants = kMaxPspVariantsPerTemplate) noexcept {
    if (meta == nullptr || max_variants == 0) {
      return std::nullopt;
    }
    auto& v = meta->variant_buckets;
    if (const auto it = std::find(v.begin(), v.end(), bucket); it != v.end()) {
      v.erase(it);
      v.insert(v.begin(), bucket);
      return std::nullopt;
    }
    v.insert(v.begin(), bucket);
    if (v.size() > max_variants) {
      const uint16_t victim = v.back();
      v.pop_back();
      meta->bucket_last_rows.erase(victim);
      return victim;
    }
    return std::nullopt;
  }
  [[nodiscard]] size_t Size() const noexcept { return lru_.size(); }

  PspTemplateRegistry() = default;
  PspTemplateRegistry(const PspTemplateRegistry& o) : lru_(o.lru_) {
    Rebuild();
  }
  PspTemplateRegistry& operator=(const PspTemplateRegistry& o) {
    if (this != &o) {
      index_.clear();
      lru_ = o.lru_;
      Rebuild();
    }
    return *this;
  }
  PspTemplateRegistry(PspTemplateRegistry&&) noexcept = default;
  PspTemplateRegistry& operator=(PspTemplateRegistry&&) noexcept = default;
  ~PspTemplateRegistry() = default;

 private:
  struct Entry {
    std::string key;
    PspTemplateMeta meta;
  };
  void Rebuild() {
    plan_cache_detail::RebuildViewIndex(
        lru_, index_, [](const Entry& e) -> const auto& { return e.key; });
  }
  std::list<Entry> lru_;
  std::unordered_map<std::string_view, std::list<Entry>::iterator> index_;
};

struct PreparedPlanSessionCache {
  std::unordered_map<std::string, CompiledPlanPtr> plans;
  plan_cache_detail::SessionPlanLruState lru_state;
  plan_cache_detail::VolatileFingerprintLru volatile_fingerprints;
  PspTemplateRegistry psp_templates;

  void SetMaxBytesForTest(size_t max_bytes) noexcept {
    lru_state.max_bytes =
        max_bytes == 0 ? kSessionCompiledPlanMaxBytes : max_bytes;
  }
};

inline thread_local PspTemplateRegistry thread_psp_templates;

inline thread_local PreparedPlanSessionCache* active_plan_session = nullptr;

class ScopedPreparedPlanSession {
 public:
  explicit ScopedPreparedPlanSession(PreparedPlanSessionCache* session)
      : previous_(std::exchange(active_plan_session, session)) {}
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
  return active_plan_session != nullptr ? active_plan_session->plans
                                        : thread_compiled_plans;
}
inline auto& CurrentCompiledPlansLru() {
  return active_plan_session != nullptr ? active_plan_session->lru_state
                                        : thread_compiled_plans_lru;
}
inline auto& CurrentVolatileFingerprints() {
  return active_plan_session != nullptr
             ? active_plan_session->volatile_fingerprints
             : thread_volatile_specialized_plans;
}
inline auto& CurrentPspTemplates() {
  return active_plan_session != nullptr ? active_plan_session->psp_templates
                                        : thread_psp_templates;
}

inline constexpr uint64_t kSelectReuseLatencyFloorNs = 50'000'000ULL;
inline constexpr uint64_t kSelectReuseLatencyFactor = 8;

inline bool SelectReuseExceededThreshold(uint64_t elapsed_ns,
                                         uint64_t baseline_ns) {
  return baseline_ns != 0 && elapsed_ns > kSelectReuseLatencyFloorNs &&
         baseline_ns <=
             std::numeric_limits<uint64_t>::max() / kSelectReuseLatencyFactor &&
         elapsed_ns > baseline_ns * kSelectReuseLatencyFactor;
}

inline bool IsVolatileSpecializedPlan(const std::string& fingerprint) {
  return CurrentVolatileFingerprints().TouchAndContains(fingerprint);
}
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

class ScopedFoldFingerprint {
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
  ScopedFoldFingerprint(ScopedFoldFingerprint&&) = delete;
  ScopedFoldFingerprint& operator=(ScopedFoldFingerprint&&) = delete;

 private:
  const std::string& fingerprint_;
  const bool& folded_;
  const bool fresh_;
};

namespace plan_cache_detail {

[[nodiscard]] inline uint64_t ComputePlanOptToggleBits(
    bool stage_eval_enabled) noexcept {
  uint64_t bits = 0;
  if (!stage_eval_enabled) {
    bits |= uint64_t{1} << 8U;
  }
  enum class M : uint8_t { kOn, kEq0, kTruthy };
  struct Entry {
    constexpr Entry(const char* n, uint8_t b, M m) : name(n), bit(b), mode(m) {}
    const char* name;
    uint8_t bit;
    M mode;
  };
  static constexpr std::array<Entry, 16> kToggles = {{
      {"TINYLAMB_DISABLE_FILTER_ORDER", 2, M::kTruthy},
      {"TINYLAMB_DISABLE_QUALIFY_PUSHDOWN", 9, M::kOn},
      {"TINYLAMB_DISABLE_DISTINCT_ON_TOP1", 10, M::kTruthy},
      {"TINYLAMB_DISABLE_OUTER_FETCH_TIES", 12, M::kTruthy},
      {"TINYLAMB_DISABLE_PACKED_ORDER_KEY", 21, M::kTruthy},
      {"TINYLAMB_DISABLE_WINDOW_HALO", 22, M::kTruthy},
      {"TINYLAMB_FUSE_SIBLING_AGG", 26, M::kEq0},
      {"TINYLAMB_DISABLE_LPBOUND", 30, M::kTruthy},
      {"TINYLAMB_DISABLE_GROUPED_PIPELINE", 34, M::kTruthy},
      {"TINYLAMB_DISABLE_PARALLEL_SCAN", 38, M::kTruthy},
      {"TINYLAMB_DISABLE_RPT", 39, M::kTruthy},
      {"TINYLAMB_DISABLE_RPT_BACKWARD", 40, M::kTruthy},
      {"TINYLAMB_DISABLE_RPT_DYNAMIC", 41, M::kTruthy},
      {"TINYLAMB_DISABLE_SPLIT_VECTOR_SCAN", 42, M::kTruthy},
      {"TINYLAMB_DISABLE_WORKER_SCAN_FILTER", 43, M::kTruthy},
      {"TINYLAMB_DISABLE_SEARCH_INDEX", 44, M::kTruthy},
  }};
  for (const Entry& e : kToggles) {
    bool hit = false;
    if (e.mode == M::kTruthy) {
      hit = ::tinylamb::platform::EnvTruthy(e.name);
    } else if (const char* v = ::tinylamb::platform::GetEnv(e.name);
               v != nullptr) {
      hit = (e.mode == M::kOn && v[0] != '\0' && v[0] != '0') ||
            (e.mode == M::kEq0 && std::string_view(v) == "0");
    }
    if (hit) {
      bits |= uint64_t{1} << e.bit;
    }
  }
  return bits;
}

struct CachedPlanOptToggleBits {
  bool valid{false};
  uint64_t env_gen{0};
  bool stage_eval_enabled{true};
  uint64_t bits{0};
};

[[nodiscard]] inline uint64_t LookupOrComputePlanOptToggleBits(
    CachedPlanOptToggleBits* cache, std::optional<uint64_t> env_gen,
    bool stage_eval_enabled) noexcept {
  if (env_gen.has_value() && cache->valid && cache->env_gen == *env_gen &&
      cache->stage_eval_enabled == stage_eval_enabled) {
    return cache->bits;
  }
  const uint64_t bits = ComputePlanOptToggleBits(stage_eval_enabled);
  if (env_gen.has_value()) {
    *cache = {.valid = true,
              .env_gen = *env_gen,
              .stage_eval_enabled = stage_eval_enabled,
              .bits = bits};
  }
  return bits;
}

}  // namespace plan_cache_detail

// Lean proof: lean/TinylambOpt/Optimizer/PlanCacheToggleInvalidation.lean
[[nodiscard]] inline uint64_t CurrentPlanOptToggleBits() noexcept {
  thread_local plan_cache_detail::CachedPlanOptToggleBits tl_cache;
  return plan_cache_detail::LookupOrComputePlanOptToggleBits(
      &tl_cache, ::tinylamb::platform::EnvGeneration(), StageEvalEnabled());
}

[[nodiscard]] inline std::string PlanCacheKeyWithOptBits(
    const std::string& fingerprint, uint64_t opt_bits) {
  return opt_bits == 0 ? fingerprint
                       : fingerprint + "\x1fopt:" + std::to_string(opt_bits);
}

// Phase 7A: Parameter-Sensitive Plan (PSP) selectivity bucket (4 log-scale
// tiers) so skewed parameter values (e.g. 0.01% vs 50% selectivity) can
// maintain distinct compiled plans without thrashing the plan cache.
[[nodiscard]] inline uint8_t PspSelectivityBucket(double selectivity) noexcept {
  if (!std::isfinite(selectivity) || selectivity < 0.001) {
    return 0;
  }
  if (selectivity < 0.01) {
    return 1;
  }
  if (selectivity < 0.1) {
    return 2;
  }
  return 3;
}

[[nodiscard]] inline std::string PlanCacheKeyWithPspBucket(
    const std::string& fingerprint, uint16_t psp_bucket) {
  return fingerprint + "\x1fpsp:" + std::to_string(psp_bucket);
}

[[nodiscard]] inline std::string PlanCacheKeyWithSettings(
    const std::string& fingerprint, uint64_t opt_bits,
    const PlanMemorySettings& mem) {
  return PlanCacheKeyWithOptBits(fingerprint, opt_bits) +
         "\x1fmem:" + std::to_string(mem.process_limit) + ',' +
         std::to_string(mem.operator_limit) + ',' +
         (mem.always_spill ? '1' : '0') + ',' +
         std::to_string(mem.query_memory_limit) + ',' +
         std::to_string(mem.effective_dop);
}

inline CompiledPlanPtr FindThreadCompiledPlan(
    const std::string& fingerprint, const Database* database, uint64_t epoch,
    uint64_t opt_bits = CurrentPlanOptToggleBits(),
    PlanMemorySettings memory_settings = PlanMemorySettings::Current()) {
  auto& plans = CurrentCompiledPlans();
  auto& lru = CurrentCompiledPlansLru();
  lru.SyncIfMapCleared(plans);
  const auto found = plans.find(
      PlanCacheKeyWithSettings(fingerprint, opt_bits, memory_settings));
  if (found == plans.end()) {
    return nullptr;
  }
  if (!plan_cache_detail::MatchesEntry(found->second, database, epoch, opt_bits,
                                       memory_settings)) {
    lru.Erase(found->first);
    plans.erase(found);
    plan_cache_detail::Bump(PlanCacheStats().epoch_invalidations);
    plan_cache_detail::Bump(PlanCacheStats().misses);
    return nullptr;
  }
  lru.Touch(found->first);
  plan_cache_detail::Bump(PlanCacheStats().hits);
  return found->second;
}

inline void RememberThreadCompiledPlan(const std::string& fingerprint,
                                       CompiledPlanPtr plan) {
  auto& plans = CurrentCompiledPlans();
  auto& lru = CurrentCompiledPlansLru();
  lru.SyncIfMapCleared(plans);
  const uint64_t opt_bits = plan ? plan->opt_bits : CurrentPlanOptToggleBits();
  const PlanMemorySettings mem =
      plan ? plan->memory_settings : PlanMemorySettings::Current();
  const std::string key = PlanCacheKeyWithSettings(fingerprint, opt_bits, mem);
  if (plan == nullptr) {
    lru.Erase(key);
    plans.erase(key);
    return;
  }
  const size_t entry_bytes = EstimateCompiledPlanBytes(fingerprint, *plan);
  if (entry_bytes > lru.max_bytes) {
    lru.Erase(key);
    plans.erase(key);
    return;
  }
  if (const auto existing = lru.index.find(key); existing != lru.index.end()) {
    const auto node = existing->second;
    lru.cached_bytes = lru.cached_bytes -
                       std::min(lru.cached_bytes, node->estimated_bytes) +
                       entry_bytes;
    node->estimated_bytes = entry_bytes;
    lru.lru.splice(lru.lru.begin(), lru.lru, node);
    plans.insert_or_assign(key, std::move(plan));
    while (lru.cached_bytes > lru.max_bytes && lru.lru.size() > 1 &&
           lru.EvictLruVictim(plans)) {
    }
    return;
  }
  const size_t spare = lru.max_bytes - entry_bytes;
  while ((plans.size() >= kThreadCompiledPlanCapacity ||
          lru.cached_bytes > spare) &&
         !plans.empty() && lru.EvictLruVictim(plans)) {
  }
  lru.lru.push_front({.key = key, .estimated_bytes = entry_bytes});
  const auto node = lru.lru.begin();
  try {
    lru.index.emplace(std::string_view(node->key), node);
    plans.insert_or_assign(key, std::move(plan));
  } catch (...) {
    if (auto idx = lru.index.find(std::string_view(node->key));
        idx != lru.index.end()) {
      lru.index.erase(idx);
    }
    lru.lru.pop_front();
    throw;
  }
  lru.cached_bytes += entry_bytes;
}

inline void StoreThreadCompiledPlan(const std::string& fingerprint,
                                    CompiledPlanPtr plan) {
  RememberThreadCompiledPlan(fingerprint, std::move(plan));
  plan_cache_detail::Bump(PlanCacheStats().fills);
}

inline void ForgetThreadCompiledPlan(
    const std::string& fingerprint,
    uint64_t opt_bits = CurrentPlanOptToggleBits(),
    PlanMemorySettings memory_settings = PlanMemorySettings::Current()) {
  auto& plans = CurrentCompiledPlans();
  auto& lru = CurrentCompiledPlansLru();
  lru.SyncIfMapCleared(plans);
  const std::string key =
      PlanCacheKeyWithSettings(fingerprint, opt_bits, memory_settings);
  lru.Erase(key);
  plans.erase(key);
}

namespace plan_cache_detail {

template <typename Str>
struct PlanCacheKeyT {
  Str fingerprint;
  uint64_t opt_bits{0};
  PlanMemorySettings memory_settings{};
  bool operator==(const PlanCacheKeyT&) const = default;
};
using PlanCacheKey = PlanCacheKeyT<std::string>;
using PlanCacheKeyView = PlanCacheKeyT<std::string_view>;

struct PlanCacheKeyHash {
  using is_transparent = void;
  template <typename K>
  size_t operator()(const K& k) const noexcept {
    size_t h = std::hash<std::string_view>{}(k.fingerprint);
    auto mix = [&h](uint64_t v) noexcept {
      h ^= std::hash<uint64_t>{}(v) + 0x9e3779b97f4a7c15ULL + (h << 6U) +
           (h >> 2U);
    };
    mix(k.opt_bits);
    mix(static_cast<uint64_t>(k.memory_settings.process_limit));
    mix(static_cast<uint64_t>(k.memory_settings.operator_limit));
    mix(k.memory_settings.always_spill ? 1U : 0U);
    mix(static_cast<uint64_t>(k.memory_settings.query_memory_limit));
    mix(static_cast<uint64_t>(k.memory_settings.effective_dop));
    return h;
  }
};

struct PlanCacheKeyEqual {
  using is_transparent = void;
  template <typename A, typename B>
  bool operator()(const A& a, const B& b) const noexcept {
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
  static constexpr size_t kMaxBytes = size_t{64} << 20;
  static constexpr size_t kMaxBytesPerShard = kMaxBytes / kShards;

  static PreparedPlanCache& Instance() {
    static PreparedPlanCache cache;
    return cache;
  }
  PreparedPlanCache(const PreparedPlanCache&) = delete;
  PreparedPlanCache& operator=(const PreparedPlanCache&) = delete;
  PreparedPlanCache(PreparedPlanCache&&) = delete;
  PreparedPlanCache& operator=(PreparedPlanCache&&) = delete;

  // Lean proof:
  // lean/TinylambOpt/Optimizer/PlanCacheToggleInvalidation.lean
  CompiledPlanPtr Find(std::string_view fingerprint, const Database* database,
                       uint64_t epoch,
                       uint64_t opt_bits = CurrentPlanOptToggleBits(),
                       PlanMemorySettings mem = PlanMemorySettings::Current()) {
    const KeyView kv{fingerprint, opt_bits, mem};
    Shard& shard = shard_for(kv);
    std::scoped_lock lock(shard.mutex);
    const auto found = shard.index.find(kv);
    if (found == shard.index.end()) {
      plan_cache_detail::Bump(PlanCacheStats().misses);
      return nullptr;
    }
    const auto it = found->second;
    if (!plan_cache_detail::MatchesEntry(it->plan, database, epoch, opt_bits,
                                         mem)) {
      EraseEntryLocked(shard, it);
      plan_cache_detail::Bump(PlanCacheStats().epoch_invalidations);
      plan_cache_detail::Bump(PlanCacheStats().misses);
      return nullptr;
    }
    shard.lru.splice(shard.lru.begin(), shard.lru, it);
    plan_cache_detail::Bump(PlanCacheStats().hits);
    return it->plan;
  }

  void Store(std::string_view fingerprint, CompiledPlanPtr plan,
             bool count_fill = true) {
    if (plan == nullptr ||
        (plan->select_shape &&
         !plan->select_shape->bounded_search_sql.empty()) ||
        (plan->kind != CompiledPlan::Kind::kInsert &&
         !AreParameterSlotsImmutable(*plan) &&
         !IsImmutableProgramPlan(*plan))) {
      return;
    }
    const size_t entry_bytes = EstimateCompiledPlanBytes(fingerprint, *plan);
    const size_t cap = max_bytes_per_shard_.load(std::memory_order_acquire);
    const KeyView kv{fingerprint, plan->opt_bits, plan->memory_settings};
    Shard& shard = shard_for(kv);
    std::scoped_lock lock(shard.mutex);
    const auto found = shard.index.find(kv);
    if (entry_bytes > cap) {
      if (found != shard.index.end()) {
        EraseEntryLocked(shard, found->second);
      }
      return;
    }
    auto evict_until = [&](auto&& cond) {
      while (cond()) {
        EraseEntryLocked(shard, std::prev(shard.lru.end()));
        plan_cache_detail::Bump(PlanCacheStats().evictions);
      }
    };
    if (found != shard.index.end()) {
      const auto it = found->second;
      const size_t old_bytes = it->charged_bytes;
      shard.lru.splice(shard.lru.begin(), shard.lru, it);
      if (entry_bytes > old_bytes) {
        const size_t delta = entry_bytes - old_bytes;
        evict_until([&] {
          return shard.cached_bytes > cap - delta && shard.lru.size() > 1;
        });
        if (!ProcessMemoryBudget::Global().TryReserveNoFault(
                MemoryPoolKind::kColumnar, delta)) {
          EraseEntryLocked(shard, it);
          return;
        }
        shard.cached_bytes += delta;
      } else {
        const size_t refund = old_bytes - entry_bytes;
        shard.cached_bytes -= std::min(shard.cached_bytes, refund);
        ProcessMemoryBudget::Global().Release(MemoryPoolKind::kColumnar,
                                              refund);
      }
      it->plan = std::move(plan);
      it->charged_bytes = entry_bytes;
      if (count_fill) {
        plan_cache_detail::Bump(PlanCacheStats().fills);
      }
      return;
    }
    evict_until([&] {
      return !shard.lru.empty() && (shard.lru.size() >= kCapacityPerShard ||
                                    shard.cached_bytes > cap - entry_bytes);
    });
    if (!ProcessMemoryBudget::Global().TryReserveNoFault(
            MemoryPoolKind::kColumnar, entry_bytes)) {
      return;
    }
    bool pushed = false;
    try {
      shard.lru.push_front(
          {.key = {std::string(fingerprint), kv.opt_bits, kv.memory_settings},
           .plan = std::move(plan),
           .charged_bytes = entry_bytes});
      pushed = true;
      const auto it = shard.lru.begin();
      shard.index.emplace(KeyView{it->key.fingerprint, it->key.opt_bits,
                                  it->key.memory_settings},
                          it);
    } catch (...) {
      if (pushed) {
        shard.lru.pop_front();
      }
      ProcessMemoryBudget::Global().Release(MemoryPoolKind::kColumnar,
                                            entry_bytes);
      throw;
    }
    shard.cached_bytes += entry_bytes;
    if (count_fill) {
      plan_cache_detail::Bump(PlanCacheStats().fills);
    }
  }

  bool Erase(std::string_view fingerprint,
             uint64_t opt_bits = CurrentPlanOptToggleBits(),
             PlanMemorySettings mem = PlanMemorySettings::Current()) {
    const KeyView kv{fingerprint, opt_bits, mem};
    Shard& shard = shard_for(kv);
    std::scoped_lock lock(shard.mutex);
    const auto found = shard.index.find(kv);
    if (found == shard.index.end()) {
      return false;
    }
    EraseEntryLocked(shard, found->second);
    return true;
  }

  size_t EvictDatabase(const Database* db) {
    if (db == nullptr) {
      return 0;
    }
    size_t evicted = 0;
    for (Shard& shard : shards_) {
      std::scoped_lock lock(shard.mutex);
      for (auto it = shard.lru.begin(); it != shard.lru.end();) {
        auto cur = it++;
        if (cur->plan == nullptr || cur->plan->database == db) {
          EraseEntryLocked(shard, cur);
          ++evicted;
        }
      }
    }
    {
      std::scoped_lock lock(psp_mutex_);
      psp_templates_.EraseIf(
          [db](const PspTemplateMeta& m) { return m.database == db; });
    }
    return evicted;
  }

  void Clear() {
    for (Shard& shard : shards_) {
      std::scoped_lock lock(shard.mutex);
      const size_t bytes = std::exchange(shard.cached_bytes, 0);
      shard.index.clear();
      shard.lru.clear();
      ProcessMemoryBudget::Global().Release(MemoryPoolKind::kColumnar, bytes);
    }
    std::scoped_lock lock(psp_mutex_);
    psp_templates_.Clear();
  }

  // Shares immutable PSP predicate-order descriptors across sessions so newly
  // connected sessions resolve the same bucket suffix as the filling session.
  // Per-session bucket LRU and hysteresis state are never stored here.
  [[nodiscard]] std::optional<PspTemplateMeta> FindPspTemplate(
      uint64_t catalog_instance_id, std::string_view meta_key,
      const Database* database, uint64_t schema_epoch) {
    if (database == nullptr || catalog_instance_id == 0 || meta_key.empty()) {
      return std::nullopt;
    }
    const std::string scoped = ScopedPspKey(catalog_instance_id, meta_key);
    std::scoped_lock lock(psp_mutex_);
    PspTemplateMeta* found = psp_templates_.Find(scoped);
    if (found == nullptr) {
      return std::nullopt;
    }
    if (found->database != database ||
        found->catalog_instance_id != catalog_instance_id ||
        found->schema_epoch != schema_epoch) {
      psp_templates_.Erase(scoped);
      return std::nullopt;
    }
    PspTemplateMeta copy;
    copy.database = found->database;
    copy.catalog_instance_id = found->catalog_instance_id;
    copy.schema_epoch = found->schema_epoch;
    copy.table_stats_epochs = found->table_stats_epochs;
    copy.predicates = found->predicates;
    return copy;
  }

  void StorePspTemplate(std::string_view meta_key,
                        const PspTemplateMeta& meta) {
    if (meta.database == nullptr || meta.catalog_instance_id == 0 ||
        meta_key.empty() || meta.predicates.empty()) {
      return;
    }
    PspTemplateMeta copy;
    copy.database = meta.database;
    copy.catalog_instance_id = meta.catalog_instance_id;
    copy.schema_epoch = meta.schema_epoch;
    copy.table_stats_epochs = meta.table_stats_epochs;
    copy.predicates = meta.predicates;
    const std::string scoped = ScopedPspKey(meta.catalog_instance_id, meta_key);
    std::scoped_lock lock(psp_mutex_);
    (void)psp_templates_.Put(scoped, std::move(copy));
  }

  void ErasePspTemplate(uint64_t catalog_instance_id,
                        std::string_view meta_key) {
    if (catalog_instance_id == 0 || meta_key.empty()) {
      return;
    }
    const std::string scoped = ScopedPspKey(catalog_instance_id, meta_key);
    std::scoped_lock lock(psp_mutex_);
    psp_templates_.Erase(scoped);
  }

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
      while (lock.owns_lock() && !shard.lru.empty() && freed < target_bytes) {
        auto victim = std::prev(shard.lru.end());
        freed += victim->charged_bytes;
        EraseEntryLocked(shard, victim);
        plan_cache_detail::Bump(PlanCacheStats().evictions);
      }
    }
    return freed;
  }

  [[nodiscard]] size_t CachedBytes() const {
    return SumShards([](const Shard& s) { return s.cached_bytes; });
  }
  [[nodiscard]] size_t CachedCount() const {
    return SumShards([](const Shard& s) { return s.lru.size(); });
  }
  void SetMaxBytesForTest(size_t total_bytes) noexcept {
    max_bytes_per_shard_.store(total_bytes == 0
                                   ? kMaxBytesPerShard
                                   : std::max<size_t>(1, total_bytes / kShards),
                               std::memory_order_release);
  }

 private:
  using KeyView = plan_cache_detail::PlanCacheKeyView;
  struct CacheEntry {
    plan_cache_detail::PlanCacheKey key;
    CompiledPlanPtr plan;
    size_t charged_bytes{0};
  };
  struct alignas(64) Shard {
    mutable std::mutex mutex;
    std::list<CacheEntry> lru;
    std::unordered_map<KeyView, std::list<CacheEntry>::iterator,
                       plan_cache_detail::PlanCacheKeyHash,
                       plan_cache_detail::PlanCacheKeyEqual>
        index;
    size_t cached_bytes{0};
  };

  PreparedPlanCache()
      : reclaim_hook_(ReclaimStage::kQueryMetadataCache,
                      [this](size_t n) { return Reclaim(n); }) {}
  ~PreparedPlanCache() {
    reclaim_hook_.Reset();
    Clear();
  }

  size_t SumShards(auto&& fn) const {
    size_t total = 0;
    for (const Shard& shard : shards_) {
      std::scoped_lock lock(shard.mutex);
      total += fn(shard);
    }
    return total;
  }

  static void EraseEntryLocked(Shard& shard,
                               std::list<CacheEntry>::iterator it) noexcept {
    const KeyView view{it->key.fingerprint, it->key.opt_bits,
                       it->key.memory_settings};
    if (auto idx = shard.index.find(view); idx != shard.index.end()) {
      shard.index.erase(idx);
    }
    const size_t bytes = it->charged_bytes;
    shard.lru.erase(it);
    shard.cached_bytes -= std::min(shard.cached_bytes, bytes);
    ProcessMemoryBudget::Global().Release(MemoryPoolKind::kColumnar, bytes);
  }

  static std::string ScopedPspKey(uint64_t catalog_instance_id,
                                  std::string_view meta_key) {
    std::string out = std::to_string(catalog_instance_id);
    out.push_back('\x1f');
    out.append(meta_key);
    return out;
  }

  Shard& shard_for(const KeyView& key) {
    return shards_[plan_cache_detail::PlanCacheKeyHash{}(key) % kShards];
  }

  std::array<Shard, kShards> shards_{};
  std::mutex psp_mutex_;
  PspTemplateRegistry psp_templates_;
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
