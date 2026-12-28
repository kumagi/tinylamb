/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

// Direct unit tests for the plan-cache expression plumbing in
// query/plan_cache.hpp: ParameterSlot evaluation metadata and rebinding,
// the bindable-literal classifier, and the CloneWithPreparedValues tree
// walker across every expression node kind.

#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <cstdlib>
#include <memory>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/platform/process.hpp"
#include "common/query_parallelism.hpp"
#include "common/unwind_guard.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/interval_expression.hpp"
#include "expression/lambda_expression.hpp"
#include "expression/query_expression.hpp"
#include "expression/statement.hpp"
#include "expression/unary_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "query/plan_cache.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {

namespace {

std::shared_ptr<const PreparedValues> Vals(std::vector<Value> values) {
  return std::make_shared<const PreparedValues>(std::move(values));
}

}  // namespace

TEST(VolatileFingerprintTest, EvictsLruAtCapacityWithoutPermanentSaturation) {
  PreparedPlanSessionCache session;
  ScopedPreparedPlanSession scope(&session);
  for (size_t i = 0; i < kVolatileFingerprintCapacity; ++i) {
    EXPECT_TRUE(MarkFingerprintVolatile("fold-" + std::to_string(i)));
  }
  EXPECT_EQ(session.volatile_fingerprints.size(), kVolatileFingerprintCapacity);

  // Touching fold-0 keeps it hot so overflowing evicts fold-1 instead.
  EXPECT_TRUE(IsVolatileSpecializedPlan("fold-0"));
  EXPECT_TRUE(MarkFingerprintVolatile("overflow"));
  EXPECT_EQ(session.volatile_fingerprints.size(), kVolatileFingerprintCapacity);
  EXPECT_TRUE(IsVolatileSpecializedPlan("fold-0"));
  EXPECT_FALSE(IsVolatileSpecializedPlan("fold-1"));
  EXPECT_TRUE(IsVolatileSpecializedPlan("overflow"));

  PreparedPlanSessionCache other;
  ScopedPreparedPlanSession other_scope(&other);
  EXPECT_FALSE(IsVolatileSpecializedPlan("fold-0"));
  EXPECT_TRUE(MarkFingerprintVolatile("temporary"));
  DemoteVolatileFingerprint("temporary", true);
  EXPECT_FALSE(IsVolatileSpecializedPlan("temporary"));
}

TEST(VolatileFingerprintTest, FailedCompileKeepsOnlyAppliedFoldsVolatile) {
  PreparedPlanSessionCache session;
  ScopedPreparedPlanSession scope(&session);
  const std::string key = "failed-statement";
  for (const bool apply_fold : {false, true}) {
    bool folded = false;
    const auto compile = [&] {
      ScopedFoldFingerprint guard(key, folded);
      EXPECT_TRUE(IsVolatileSpecializedPlan(key));
      folded = apply_fold;
      throw std::runtime_error("compile failed");
    };
    EXPECT_THROW(compile(), std::runtime_error);
    EXPECT_EQ(IsVolatileSpecializedPlan(key), apply_fold);
  }
}

TEST(PlanCacheOptTogglesTest, RuntimeOptimizerEnvVarsAffectToggleBits) {
  struct ScopedEnv {
    std::string name;
    std::optional<std::string> prev;
    ScopedEnv(const char* n, const char* v) : name(n) {
      if (const char* p = ::tinylamb::platform::GetEnv(n); p != nullptr) {
        prev = p;
      }
      if (v != nullptr) {
        ::tinylamb::platform::SetEnv(n, v, 1);
      } else {
        ::tinylamb::platform::UnsetEnv(n);
      }
    }
    ScopedEnv(const ScopedEnv&) = delete;
    ScopedEnv& operator=(const ScopedEnv&) = delete;
    ScopedEnv(ScopedEnv&&) = delete;
    ScopedEnv& operator=(ScopedEnv&&) = delete;
    ~ScopedEnv() {
      if (prev.has_value()) {
        ::tinylamb::platform::SetEnv(name.c_str(), prev->c_str(), 1);
      } else {
        ::tinylamb::platform::UnsetEnv(name.c_str());
      }
    }
  };
  constexpr auto split = "TINYLAMB_DISABLE_SPLIT_VECTOR_SCAN";
  const ScopedEnv clear_split(split, nullptr);
  const ScopedEnv clear_parallel("TINYLAMB_DISABLE_PARALLEL_SCAN", nullptr);
  const ScopedEnv clear_dis("TINYLAMB_DISABLE_GROUPED_PIPELINE", nullptr);
  const uint64_t baseline = CurrentPlanOptToggleBits();

  {
    const ScopedEnv disable(split, "1");
    const uint64_t disabled = CurrentPlanOptToggleBits();
    EXPECT_NE(disabled, baseline);
    const ScopedEnv enable(split, "off");
    EXPECT_EQ(CurrentPlanOptToggleBits(), baseline);
  }
  EXPECT_EQ(CurrentPlanOptToggleBits(), baseline);

  {
    const ScopedEnv e("TINYLAMB_DISABLE_PARALLEL_SCAN", "1");
    EXPECT_NE(CurrentPlanOptToggleBits(), baseline);
  }
  {
    const ScopedEnv e("TINYLAMB_DISABLE_GROUPED_PIPELINE", "1");
    EXPECT_NE(CurrentPlanOptToggleBits(), baseline);
  }
}

TEST(PlanCacheParameterSlotTest, EvaluateReturnsSlotValue) {
  auto values = Vals({Value(int64_t{7}), Value(std::string("s"))});
  const ParameterSlot slot(1, ValueType::kVarChar, values);

  Row row({});
  Schema schema("t", {Column("a", ValueType::kInt64)});
  EXPECT_EQ(slot.Type(), TypeTag::kConstantValue);
  EXPECT_EQ(slot.Index(), 1U);
  EXPECT_EQ(slot.Evaluate(row, schema), Value(std::string("s")));
  EXPECT_EQ(slot.Evaluate(&row, schema, nullptr, schema),
            Value(std::string("s")));
  EXPECT_EQ(slot.ResultType(schema).GetType(), TypeTag::kVarChar);
  EXPECT_EQ(slot.ResultType(schema, schema).GetType(), TypeTag::kVarChar);
  EXPECT_TRUE(slot.TouchedColumns().empty());
  EXPECT_EQ(slot.ToString(), "<?1>");
  std::ostringstream dump;
  slot.Dump(dump);
  EXPECT_EQ(dump.str(), "<?1>");
}

TEST(PlanCacheParameterSlotTest, ResultTypeCoversAllValueTypes) {
  auto values = Vals({});
  const std::vector<std::pair<ValueType, TypeTag>> cases = {
      {ValueType::kInt64, TypeTag::kBigInt},
      {ValueType::kDouble, TypeTag::kDouble},
      {ValueType::kVarChar, TypeTag::kVarChar},
      {ValueType::kDate, TypeTag::kDate},
      {ValueType::kArray, TypeTag::kArray},
      {ValueType::kNull, TypeTag::kBigInt},
  };
  for (const auto& [value_type, tag] : cases) {
    const ParameterSlot slot(0, value_type, values);
    SCOPED_TRACE(static_cast<int>(value_type));
    EXPECT_EQ(slot.ResultType(Schema("t", {})).GetType(), tag);
    EXPECT_EQ(slot.ResultType(Schema("t", {}), Schema("t", {})).GetType(), tag);
  }
}

TEST(PlanCacheParameterSlotTest, BindUpdatesSniffedValue) {
  ParameterSlot slot(0, Value(int64_t{1}));
  Row row({});
  EXPECT_EQ(slot.Evaluate(row, Schema("t", {})), Value(int64_t{1}));
  EXPECT_EQ(slot.AsConstantValue().GetValue(), Value(int64_t{1}));
  slot.Bind(Value(int64_t{9}));
  EXPECT_EQ(slot.Evaluate(row, Schema("t", {})), Value(int64_t{9}));
  EXPECT_EQ(slot.AsConstantValue().GetValue(), Value(int64_t{9}));
  EXPECT_EQ(slot.ToString(), "9");
}

TEST(SelectReuseThresholdTest, RetiresOnlyExtremeRegressions) {
  EXPECT_FALSE(SelectReuseExceededThreshold(1'000'000, 0));
  EXPECT_FALSE(SelectReuseExceededThreshold(10'000'000, 1'000'000));
  EXPECT_FALSE(SelectReuseExceededThreshold(40'000'000, 5'000'000));
  EXPECT_TRUE(SelectReuseExceededThreshold(80'000'000, 5'000'000));
  EXPECT_FALSE(
      SelectReuseExceededThreshold(6'000'000'000ULL, 5'000'000'000ULL));
}

TEST(PlanCacheParameterSlotTest, RebindPointsAtNewValues) {
  auto first = Vals({Value(int64_t{1})});
  auto second = Vals({Value(int64_t{2})});
  const ParameterSlot slot(0, ValueType::kInt64, first);
  Expression rebound = slot.Rebind(second);
  ASSERT_EQ(rebound->Type(), TypeTag::kConstantValue);
  Row row({});
  EXPECT_EQ(rebound->Evaluate(row, Schema("t", {})), Value(int64_t{2}));
}

TEST(PlanCacheParameterSlotTest, IsBindableLiteralClassifiesValueTypes) {
  EXPECT_TRUE(IsBindableLiteral(Value(int64_t{1})));
  EXPECT_TRUE(IsBindableLiteral(Value(1.5)));
  EXPECT_TRUE(IsBindableLiteral(Value(std::string("s"))));
  EXPECT_TRUE(IsBindableLiteral(Value::Date("2026-01-02")));
  EXPECT_FALSE(IsBindableLiteral(Value()));
  EXPECT_FALSE(IsBindableLiteral(Value::Array({Value(int64_t{1})}, "INT64")));
}

TEST(PlanCacheParameterSlotTest, StructSlotsFollowFieldLayout) {
  for (bool has_flags : {false, true}) {
    SCOPED_TRACE(has_flags);
    const size_t width = has_flags ? 3 : 2;
    const std::vector<Value> parameters{Value(11), Value(22), Value(33)};
    std::vector<Expression> args;
    for (size_t field = 0; field < parameters.size(); ++field) {
      args.push_back(ConstantValueExp(Value("field" + std::to_string(field))));
      args.push_back(ConstantValueExp(parameters[field]));
      if (has_flags) {
        args.push_back(ConstantValueExp(Value(0)));
      }
    }
    const auto expression = FunctionCallExp("__struct_json__", args);
    size_t cursor = 0;
    bool ok = true;
    const auto numbered =
        SlotizeLiterals(expression, &cursor, &ok, &parameters);
    ASSERT_TRUE(ok);
    ASSERT_EQ(cursor, parameters.size());
    const auto& numbered_args = numbered->AsFunctionCallExpression().Args();
    for (size_t field = 0; field < parameters.size(); ++field) {
      const size_t index = field * width;
      EXPECT_EQ(numbered_args[index], args[index]);
      const auto* slot =
          dynamic_cast<const ParameterSlot*>(numbered_args[index + 1].get());
      ASSERT_NE(slot, nullptr);
      EXPECT_EQ(slot->Index(), field);
      if (has_flags) {
        EXPECT_EQ(numbered_args[index + 2], args[index + 2]);
      }
    }
  }
}

TEST(PlanCacheParameterSlotTest, ContainsParameterSlotWalksEveryNodeKind) {
  auto values = Vals({Value(int64_t{1})});
  Schema schema("t", {Column("a", ValueType::kInt64)});

  Expression plain_slot =
      std::make_shared<ParameterSlot>(0, ValueType::kInt64, values);
  EXPECT_TRUE(ContainsParameterSlot(plain_slot));
  EXPECT_FALSE(ContainsParameterSlot(Expression{}));
  EXPECT_FALSE(ContainsParameterSlot(ConstantValueExp(Value(int64_t{1}))));
  EXPECT_FALSE(ContainsParameterSlot(ColumnValueExp("a")));

  const auto slot = [] {
    return std::make_shared<ParameterSlot>(0, ValueType::kInt64,
                                           Vals({Value(int64_t{1})}));
  };

  EXPECT_TRUE(ContainsParameterSlot(
      BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kAdd, slot())));
  EXPECT_TRUE(
      ContainsParameterSlot(UnaryExpressionExp(slot(), UnaryOperation::kNot)));
  EXPECT_TRUE(ContainsParameterSlot(
      UnaryExpressionExp(slot(), UnaryOperation::kIsNull)));
  EXPECT_TRUE(ContainsParameterSlot(
      AggregateExpressionExp(AggregationType::kSum, slot(), false)));
  EXPECT_TRUE(ContainsParameterSlot(CaseExpressionExp(
      {{slot(), ConstantValueExp(Value(int64_t{1}))}}, ColumnValueExp("a"))));
  EXPECT_TRUE(ContainsParameterSlot(
      InExpressionExp(slot(), {ConstantValueExp(Value(int64_t{1}))})));
  EXPECT_TRUE(ContainsParameterSlot(
      FunctionCallExp("concat", {ColumnValueExp("a"), slot()})));
  // The walkers descend into cast nodes: SlotizeLiterals still refuses to
  // parameterize inside a CAST today, but a slot that reaches one (hand-built
  // IR, a future slotizer) must be found and rebound, not silently kept.
  EXPECT_TRUE(ContainsParameterSlot(CastExpressionExp(slot(), "INT64", false)));
  // Nested two levels deep.
  EXPECT_TRUE(ContainsParameterSlot(
      BinaryExpressionExp(UnaryExpressionExp(slot(), UnaryOperation::kNot),
                          BinaryOperation::kAdd, ColumnValueExp("a"))));
}

TEST(PlanCacheParameterSlotTest, CloneWithPreparedValuesRewritesSlotsInPlace) {
  auto values = Vals({Value(int64_t{42})});
  Schema schema("t", {Column("a", ValueType::kInt64)});
  Row row({Value(int64_t{1})});

  const auto slot = [&values] {
    return std::make_shared<ParameterSlot>(0, ValueType::kInt64, values);
  };

  Expression binary =
      BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kAdd, slot());
  Expression cloned = CloneWithPreparedValues(binary, values);
  EXPECT_EQ(cloned->Evaluate(row, schema), Value(int64_t{43}));

  Expression unary = UnaryExpressionExp(slot(), UnaryOperation::kMinus);
  EXPECT_EQ(CloneWithPreparedValues(unary, values)->Evaluate(row, schema),
            Value(int64_t{-42}));

  Expression aggregate =
      AggregateExpressionExp(AggregationType::kSum, slot(), false);
  // Slots are rebound (not removed), so a successful descent is observed as
  // the node being rebuilt rather than returned untouched.
  Expression cloned_aggregate = CloneWithPreparedValues(aggregate, values);
  EXPECT_NE(cloned_aggregate.get(), aggregate.get());
  EXPECT_TRUE(ContainsParameterSlot(cloned_aggregate));

  Expression searched = CaseExpressionExp(
      {{slot(), ConstantValueExp(Value(int64_t{9}))}}, slot());
  Expression cloned_case = CloneWithPreparedValues(searched, values);
  EXPECT_EQ(cloned_case->Evaluate(row, schema), Value(int64_t{9}));

  Expression in_list =
      InExpressionExp(slot(), {slot(), ConstantValueExp(Value(int64_t{5}))});
  Expression cloned_in_list = CloneWithPreparedValues(in_list, values);
  EXPECT_NE(cloned_in_list.get(), in_list.get());
  EXPECT_TRUE(ContainsParameterSlot(cloned_in_list));

  // A slot under a CAST is rebound too: CAST(42 AS INT64) evaluates to 42.
  Expression cast = CastExpressionExp(slot(), "INT64", false);
  EXPECT_EQ(CloneWithPreparedValues(cast, values)->Evaluate(row, schema),
            Value(int64_t{42}));

  // Trees without slots are returned untouched.
  Expression plain = ConstantValueExp(Value(int64_t{3}));
  EXPECT_EQ(CloneWithPreparedValues(plain, values), plain);
}

// P295: ContainsParameterSlot descends into the WHERE filter, HAVING
// condition, inner ORDER BY / GROUP BY, and secondary/trailing arguments of
// an aggregate, but CloneWithPreparedValues rebuilt aggregates as
// (type, child, distinct) only.  A slot sitting in one of those attributes
// was reported as present and then silently deleted together with the
// attribute; every attribute must survive the rebuild and rebind.
TEST(PlanCacheParameterSlotTest,
     CloneWithPreparedValuesKeepsAggregateAttributes) {
  auto values = Vals({Value(int64_t{0})});
  const auto slot = [&values] {
    return std::make_shared<ParameterSlot>(0, ValueType::kInt64, values);
  };

  auto aggregate = std::make_shared<AggregateExpression>(
      AggregationType::kSum, ColumnValueExp("a"), false);
  aggregate->SetIgnoreNulls(true);
  aggregate->SetWhereFilter(BinaryExpressionExp(
      ColumnValueExp("a"), BinaryOperation::kGreaterThan, slot()));
  aggregate->SetHaving(AggregateHavingModifier::kMax, slot());
  WindowOrderTerm term;
  term.expression = slot();
  aggregate->SetInnerOrderBy({term});
  aggregate->SetInnerGroupBy({ColumnValueExp("a")});
  ASSERT_TRUE(ContainsParameterSlot(Expression{aggregate}));

  Expression cloned = CloneWithPreparedValues(Expression{aggregate}, values);
  ASSERT_TRUE(cloned->Type() == TypeTag::kAggregateExp);
  const auto& out = cloned->AsAggregateExpression();
  EXPECT_TRUE(out.IgnoreNulls());
  ASSERT_TRUE(out.HasWhereFilter());
  ASSERT_TRUE(out.WhereFilter()->Type() == TypeTag::kBinaryExp);
  const Expression& bound_filter_rhs =
      out.WhereFilter()->AsBinaryExpression().Right();
  const auto* rhs_slot =
      dynamic_cast<const ParameterSlot*>(bound_filter_rhs.get());
  ASSERT_TRUE(rhs_slot != nullptr);
  EXPECT_EQ(rhs_slot->Evaluate(Row(), Schema()), Value(int64_t{0}));
  EXPECT_TRUE(out.Having() == AggregateHavingModifier::kMax);
  EXPECT_TRUE(out.HavingCondition() != nullptr);
  EXPECT_EQ(out.InnerOrderBy().size(), 1U);
  EXPECT_TRUE(out.InnerOrderBy()[0].expression != nullptr);
  EXPECT_EQ(out.InnerGroupBy().size(), 1U);
}

// Lean proof: lean/TinylambOpt/Optimizer/PlanCacheToggleInvalidation.lean
// (sound)
TEST(PlanCacheToggleInvalidationTest, BothCachesCheckAllMemorySettings) {
  PreparedPlanSessionCache session;
  ScopedPreparedPlanSession scope(&session);
  const auto settings = PlanMemorySettings::Current();
  auto expect_miss = [&](PlanMemorySettings old) {
    auto plan = std::make_shared<CompiledPlan>();
    plan->memory_settings = old;
    plan->opt_bits = CurrentPlanOptToggleBits();
    const std::string sql = "memory-settings-test";
    StoreThreadCompiledPlan(sql, plan);
    PreparedPlanCache::Instance().Store(sql, plan);
    EXPECT_EQ(FindThreadCompiledPlan(sql, nullptr, 0), nullptr);
    EXPECT_EQ(PreparedPlanCache::Instance().Find(sql, nullptr, 0), nullptr);
  };
  expect_miss({.process_limit = settings.process_limit ^ 1U,
               .operator_limit = settings.operator_limit,
               .always_spill = settings.always_spill,
               .query_memory_limit = settings.query_memory_limit,
               .effective_dop = settings.effective_dop});
  expect_miss({.process_limit = settings.process_limit,
               .operator_limit = settings.operator_limit ^ 1U,
               .always_spill = settings.always_spill,
               .query_memory_limit = settings.query_memory_limit,
               .effective_dop = settings.effective_dop});
  expect_miss({.process_limit = settings.process_limit,
               .operator_limit = settings.operator_limit,
               .always_spill = !settings.always_spill,
               .query_memory_limit = settings.query_memory_limit,
               .effective_dop = settings.effective_dop});
  expect_miss({.process_limit = settings.process_limit,
               .operator_limit = settings.operator_limit,
               .always_spill = settings.always_spill,
               .query_memory_limit = settings.query_memory_limit ^ 1U,
               .effective_dop = settings.effective_dop});
  expect_miss({.process_limit = settings.process_limit,
               .operator_limit = settings.operator_limit,
               .always_spill = settings.always_spill,
               .query_memory_limit = settings.query_memory_limit,
               .effective_dop = settings.effective_dop + 1U});
}

static void CheckPlanToggleIsolation(const char* toggle,
                                     const std::string& fp) {
  struct ScopedUnset {  // NOLINT(cppcoreguidelines-special-member-functions):
                        // scope-owned cleanup.
    const char* name;
    std::string prev;
    bool had_prev{false};
    explicit ScopedUnset(const char* n) : name(n) {
      if (const char* cur = ::tinylamb::platform::GetEnv(name)) {
        prev = cur;
        had_prev = true;
      }
      ::tinylamb::platform::UnsetEnv(name);
    }
    ~ScopedUnset() {
      if (had_prev) {
        ::tinylamb::platform::SetEnv(name, prev.c_str(), 1);
      } else {
        ::tinylamb::platform::UnsetEnv(name);
      }
    }
  };

  SCOPED_TRACE(toggle);
  ScopedUnset guard(toggle);
  PreparedPlanSessionCache session;
  ScopedPreparedPlanSession session_scope(&session);

  const auto* dummy_db = reinterpret_cast<const Database*>(0x123456);
  const uint64_t epoch = 42;

  const uint64_t bits_on = CurrentPlanOptToggleBits();
  auto plan_on = std::make_shared<CompiledPlan>();
  plan_on->database = dummy_db;
  plan_on->epoch = epoch;
  plan_on->opt_bits = bits_on;
  StoreThreadCompiledPlan(fp, plan_on);
  PreparedPlanCache::Instance().Store(fp, plan_on);

  EXPECT_EQ(FindThreadCompiledPlan(fp, dummy_db, epoch, bits_on), plan_on);
  EXPECT_EQ(PreparedPlanCache::Instance().Find(fp, dummy_db, epoch, bits_on),
            plan_on);

  ::tinylamb::platform::SetEnv(toggle, "1", 1);
  const uint64_t bits_off = CurrentPlanOptToggleBits();
  EXPECT_NE(bits_off, bits_on);
  EXPECT_NE(PlanCacheKeyWithOptBits(fp, bits_off),
            PlanCacheKeyWithOptBits(fp, bits_on));

  // Changing the toggle must NOT hit the stale ON-mode plan.
  EXPECT_EQ(FindThreadCompiledPlan(fp, dummy_db, epoch), nullptr);
  EXPECT_EQ(PreparedPlanCache::Instance().Find(fp, dummy_db, epoch), nullptr);

  auto plan_off = std::make_shared<CompiledPlan>();
  plan_off->database = dummy_db;
  plan_off->epoch = epoch;
  plan_off->opt_bits = bits_off;
  StoreThreadCompiledPlan(fp, plan_off);
  PreparedPlanCache::Instance().Store(fp, plan_off);

  EXPECT_EQ(FindThreadCompiledPlan(fp, dummy_db, epoch), plan_off);
  EXPECT_EQ(FindThreadCompiledPlan(fp, dummy_db, epoch, bits_on), plan_on);
  EXPECT_EQ(PreparedPlanCache::Instance().Find(fp, dummy_db, epoch), plan_off);
  EXPECT_EQ(PreparedPlanCache::Instance().Find(fp, dummy_db, epoch, bits_on),
            plan_on);

  ForgetThreadCompiledPlan(fp, bits_on);
  EXPECT_EQ(FindThreadCompiledPlan(fp, dummy_db, epoch, bits_on), nullptr);
  EXPECT_EQ(FindThreadCompiledPlan(fp, dummy_db, epoch, bits_off), plan_off);
  ForgetThreadCompiledPlan(fp, bits_off);
}

TEST(PlanCacheToggleInvalidationTest, OptBitsIsolateCachedPlansPerToggle) {
  CheckPlanToggleIsolation("TINYLAMB_DISABLE_FILTER_ORDER",
                           "SELECT * FROM t WHERE a = 1 AND b = 2");
  CheckPlanToggleIsolation("TINYLAMB_DISABLE_SPLIT_VECTOR_SCAN",
                           "SELECT * FROM t WHERE COSINE_DISTANCE(a,b) < 0.1");
  CheckPlanToggleIsolation("TINYLAMB_DISABLE_SEARCH_INDEX",
                           "SELECT * FROM t WHERE s LIKE '%abc%'");
}

TEST(PlanCacheToggleInvalidationTest, EnvTruthyTogglesMatchConsumers) {
  struct ScopedEnv {
    std::string name;
    std::optional<std::string> prev;
    ScopedEnv(const char* n, const char* v) : name(n) {
      if (const char* cur = ::tinylamb::platform::GetEnv(n); cur != nullptr) {
        prev = cur;
      }
      if (v != nullptr) {
        ::tinylamb::platform::SetEnv(n, v, 1);
      } else {
        ::tinylamb::platform::UnsetEnv(n);
      }
    }
    ~ScopedEnv() {
      if (prev.has_value()) {
        ::tinylamb::platform::SetEnv(name.c_str(), prev->c_str(), 1);
      } else {
        ::tinylamb::platform::UnsetEnv(name.c_str());
      }
    }
  };
  for (const char* name : {
           "TINYLAMB_DISABLE_FILTER_ORDER",
           "TINYLAMB_DISABLE_DISTINCT_ON_TOP1",
           "TINYLAMB_DISABLE_OUTER_FETCH_TIES",
           "TINYLAMB_DISABLE_PACKED_ORDER_KEY",
           "TINYLAMB_DISABLE_WINDOW_HALO",
           "TINYLAMB_DISABLE_SEARCH_INDEX",
       }) {
    SCOPED_TRACE(name);
    const ScopedEnv clear(name, nullptr);
    const uint64_t base = CurrentPlanOptToggleBits();
    for (const char* falsy : {"", "0", "false", "FALSE", "off", "no"}) {
      const ScopedEnv e(name, falsy);
      EXPECT_EQ(CurrentPlanOptToggleBits(), base) << falsy;
    }
    uint64_t on_bits = 0;
    {
      const ScopedEnv e(name, "1");
      on_bits = CurrentPlanOptToggleBits();
      EXPECT_NE(on_bits, base);
    }
    for (const char* truthy : {"true", "yes", "on"}) {
      const ScopedEnv e(name, truthy);
      EXPECT_EQ(CurrentPlanOptToggleBits(), on_bits) << truthy;
    }
  }
}

TEST(PlanCacheToggleInvalidationTest,
     MemorySettingsIsolateCachedPlansWithoutErasing) {
  PreparedPlanSessionCache session;
  ScopedPreparedPlanSession session_scope(&session);

  const auto* dummy_db = reinterpret_cast<const Database*>(0x234567);
  const uint64_t epoch = 7;
  const uint64_t opt_bits = CurrentPlanOptToggleBits();
  const std::string fp = "SELECT * FROM mem_cache_test";

  const PlanMemorySettings settings_a{
      .process_limit = size_t{64} * 1024U * 1024U,
      .operator_limit = size_t{8} * 1024U * 1024U,
      .always_spill = false,
  };
  const PlanMemorySettings settings_b{
      .process_limit = size_t{16} * 1024U * 1024U,
      .operator_limit = size_t{2} * 1024U * 1024U,
      .always_spill = true,
  };

  auto plan_a = std::make_shared<CompiledPlan>();
  plan_a->database = dummy_db;
  plan_a->epoch = epoch;
  plan_a->opt_bits = opt_bits;
  plan_a->memory_settings = settings_a;
  StoreThreadCompiledPlan(fp, plan_a);
  PreparedPlanCache::Instance().Store(fp, plan_a);

  // Looking up under different memory settings misses without evicting plan_a.
  EXPECT_EQ(FindThreadCompiledPlan(fp, dummy_db, epoch, opt_bits, settings_b),
            nullptr);
  EXPECT_EQ(PreparedPlanCache::Instance().Find(fp, dummy_db, epoch, opt_bits,
                                               settings_b),
            nullptr);
  EXPECT_EQ(FindThreadCompiledPlan(fp, dummy_db, epoch, opt_bits, settings_a),
            plan_a);
  EXPECT_EQ(PreparedPlanCache::Instance().Find(fp, dummy_db, epoch, opt_bits,
                                               settings_a),
            plan_a);

  auto plan_b = std::make_shared<CompiledPlan>();
  plan_b->database = dummy_db;
  plan_b->epoch = epoch;
  plan_b->opt_bits = opt_bits;
  plan_b->memory_settings = settings_b;
  StoreThreadCompiledPlan(fp, plan_b);
  PreparedPlanCache::Instance().Store(fp, plan_b);

  EXPECT_EQ(FindThreadCompiledPlan(fp, dummy_db, epoch, opt_bits, settings_a),
            plan_a);
  EXPECT_EQ(FindThreadCompiledPlan(fp, dummy_db, epoch, opt_bits, settings_b),
            plan_b);
  EXPECT_EQ(PreparedPlanCache::Instance().Find(fp, dummy_db, epoch, opt_bits,
                                               settings_a),
            plan_a);
  EXPECT_EQ(PreparedPlanCache::Instance().Find(fp, dummy_db, epoch, opt_bits,
                                               settings_b),
            plan_b);

  ForgetThreadCompiledPlan(fp, opt_bits, settings_a);
  EXPECT_EQ(FindThreadCompiledPlan(fp, dummy_db, epoch, opt_bits, settings_a),
            nullptr);
  EXPECT_EQ(FindThreadCompiledPlan(fp, dummy_db, epoch, opt_bits, settings_b),
            plan_b);
  ForgetThreadCompiledPlan(fp, opt_bits, settings_b);
}

TEST(PlanCacheToggleInvalidationTest, EnvGenerationCacheHitsAndInvalidates) {
  const char* prev_lp =
      ::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_LPBOUND");
  const std::optional<std::string> saved_lp =
      prev_lp != nullptr ? std::optional<std::string>(prev_lp) : std::nullopt;
  const char* prev_tier = ::tinylamb::platform::GetEnv("TINYLAMB_JIT_TIER");
  const std::optional<std::string> saved_tier =
      prev_tier != nullptr ? std::optional<std::string>(prev_tier)
                           : std::nullopt;
  const UnwindGuard restore([&] {
    SetStageEvalDisabledForProcess(false);
    if (saved_lp.has_value()) {
      ::tinylamb::platform::SetEnv("TINYLAMB_DISABLE_LPBOUND",
                                   saved_lp->c_str(), 1);
    } else {
      ::tinylamb::platform::UnsetEnv("TINYLAMB_DISABLE_LPBOUND");
    }
    if (saved_tier.has_value()) {
      ::tinylamb::platform::SetEnv("TINYLAMB_JIT_TIER", saved_tier->c_str(), 1);
    } else {
      ::tinylamb::platform::UnsetEnv("TINYLAMB_JIT_TIER");
    }
  });
  ::tinylamb::platform::UnsetEnv("TINYLAMB_DISABLE_LPBOUND");
  ::tinylamb::platform::UnsetEnv("TINYLAMB_JIT_TIER");
  plan_cache_detail::CachedPlanOptToggleBits cache;

  const uint64_t initial = plan_cache_detail::LookupOrComputePlanOptToggleBits(
      &cache, uint64_t{0}, true);
  ::tinylamb::platform::SetEnv("TINYLAMB_DISABLE_LPBOUND", "1", 1);
  const uint64_t same_gen_hit =
      plan_cache_detail::LookupOrComputePlanOptToggleBits(&cache, uint64_t{0},
                                                          true);
  const uint64_t bumped_gen =
      plan_cache_detail::LookupOrComputePlanOptToggleBits(&cache, uint64_t{1},
                                                          true);
  const uint64_t stage_off =
      plan_cache_detail::LookupOrComputePlanOptToggleBits(&cache, uint64_t{1},
                                                          false);
  ::tinylamb::platform::UnsetEnv("TINYLAMB_DISABLE_LPBOUND");
  const uint64_t uncached_live =
      plan_cache_detail::LookupOrComputePlanOptToggleBits(&cache, std::nullopt,
                                                          true);

  EXPECT_TRUE(cache.valid);
  EXPECT_EQ(same_gen_hit, initial);
  EXPECT_NE(bumped_gen, initial);
  EXPECT_EQ(bumped_gen & (uint64_t{1} << 30U), uint64_t{1} << 30U);
  EXPECT_EQ(stage_off & (uint64_t{1} << 8U), uint64_t{1} << 8U);
  EXPECT_EQ(uncached_live, initial);

  const uint64_t live_on = CurrentPlanOptToggleBits();
  SetStageEvalDisabledForProcess(true);
  const uint64_t live_off = CurrentPlanOptToggleBits();
  EXPECT_NE(live_on, live_off);
  EXPECT_EQ(live_off & (uint64_t{1} << 8U), uint64_t{1} << 8U);
  SetStageEvalDisabledForProcess(false);
  ::tinylamb::platform::SetEnv("TINYLAMB_JIT_TIER", "ast", 1);
  const uint64_t env_ast_off = CurrentPlanOptToggleBits();
  EXPECT_EQ(env_ast_off & (uint64_t{1} << 8U), uint64_t{1} << 8U);
}

TEST(PreparedPlanCacheTest, EraseAndEvictDatabasePurgeTargetedEntries) {
  auto& cache = PreparedPlanCache::Instance();
  cache.Clear();
  const UnwindGuard cleanup([&] { cache.Clear(); });
  const auto* db_a = reinterpret_cast<const Database*>(0x100100);
  const auto* db_b = reinterpret_cast<const Database*>(0x200200);
  const uint64_t epoch = 11;
  const uint64_t opt_bits = CurrentPlanOptToggleBits();
  const PlanMemorySettings mem = PlanMemorySettings::Current();
  auto make_plan = [&](const Database* db) {
    auto plan = std::make_shared<CompiledPlan>();
    plan->database = db;
    plan->epoch = epoch;
    plan->opt_bits = opt_bits;
    plan->memory_settings = mem;
    return plan;
  };
  auto plan_a1 = make_plan(db_a);
  auto plan_a2 = make_plan(db_a);
  auto plan_b1 = make_plan(db_b);
  cache.Store("erase_fp_a1", plan_a1);
  cache.Store("erase_fp_a2", plan_a2);
  cache.Store("erase_fp_b1", plan_b1);

  const bool erased_first = cache.Erase("erase_fp_a1", opt_bits, mem);
  const bool erased_second = cache.Erase("erase_fp_a1", opt_bits, mem);
  const size_t evicted_a = cache.EvictDatabase(db_a);

  EXPECT_TRUE(erased_first);
  EXPECT_FALSE(erased_second);
  EXPECT_EQ(cache.Find("erase_fp_a1", db_a, epoch, opt_bits, mem), nullptr);
  EXPECT_EQ(evicted_a, 1U);
  EXPECT_EQ(cache.Find("erase_fp_a2", db_a, epoch, opt_bits, mem), nullptr);
  EXPECT_EQ(cache.Find("erase_fp_b1", db_b, epoch, opt_bits, mem), plan_b1);
}

TEST(PreparedPlanCacheTest, ByteBudgetedLruAndColumnarReclaimKeepZeroDrift) {
  auto& cache = PreparedPlanCache::Instance();
  auto& budget = ProcessMemoryBudget::Global();
  const size_t saved_columnar_limit = budget.ColumnarPoolLimit();
  const UnwindGuard cleanup([&] {
    cache.Clear();
    cache.SetMaxBytesForTest(0);
    budget.SetColumnarPoolLimitForTest(saved_columnar_limit);
  });
  cache.Clear();
  const size_t baseline_columnar = budget.ColumnarUsed();
  const auto* db = reinterpret_cast<const Database*>(0x300300);
  const uint64_t epoch = 5;
  const uint64_t opt_bits = CurrentPlanOptToggleBits();
  const PlanMemorySettings mem = PlanMemorySettings::Current();
  auto make_big_plan = [&](size_t idx) {
    auto plan = std::make_shared<CompiledPlan>();
    plan->database = db;
    plan->epoch = epoch;
    plan->opt_bits = opt_bits;
    plan->memory_settings = mem;
    plan->parameters.emplace_back(std::string(size_t{16} << 10, 'p'));
    return std::pair<std::string, CompiledPlanPtr>{
        "reclaim_plan_" + std::to_string(idx), std::move(plan)};
  };

  for (size_t i = 0; i < 8; ++i) {
    auto [fp, plan] = make_big_plan(i);
    cache.Store(fp, std::move(plan));
  }
  const size_t cached_after_fill = cache.CachedBytes();
  const size_t columnar_after_fill = budget.ColumnarUsed();
  budget.SetColumnarPoolLimitForTest(baseline_columnar + cached_after_fill +
                                     4096U);
  const bool reclaimed_ok = budget.TryReserveWithReclaim(
      MemoryPoolKind::kColumnar, cached_after_fill);
  if (reclaimed_ok) {
    budget.Release(MemoryPoolKind::kColumnar, cached_after_fill);
  }
  const size_t cached_after_reclaim = cache.CachedBytes();
  cache.Clear();
  const size_t cached_after_clear = cache.CachedBytes();
  const size_t columnar_after_clear = budget.ColumnarUsed();
  budget.SetColumnarPoolLimitForTest(baseline_columnar + 16U);
  auto [tight_fp, tight_plan] = make_big_plan(99);
  cache.Store(tight_fp, std::move(tight_plan));
  const size_t cached_under_tight = cache.CachedCount();
  const size_t columnar_under_tight = budget.ColumnarUsed();

  EXPECT_GT(cached_after_fill, size_t{100} << 10);
  EXPECT_EQ(columnar_after_fill, baseline_columnar + cached_after_fill);
  EXPECT_TRUE(reclaimed_ok);
  EXPECT_LT(cached_after_reclaim, cached_after_fill);
  EXPECT_EQ(cached_after_clear, 0U);
  EXPECT_EQ(columnar_after_clear, baseline_columnar);
  EXPECT_EQ(cached_under_tight, 0U);
  EXPECT_EQ(columnar_under_tight, baseline_columnar);
}

TEST(PreparedPlanCacheTest, SessionCacheEvictsTrueLruWithinByteCap) {
  PreparedPlanSessionCache session;
  ScopedPreparedPlanSession scope(&session);
  const auto* db = reinterpret_cast<const Database*>(0x400400);
  const uint64_t epoch = 3;
  const uint64_t opt_bits = CurrentPlanOptToggleBits();
  const PlanMemorySettings mem = PlanMemorySettings::Current();
  auto make_plan = [&] {
    auto plan = std::make_shared<CompiledPlan>();
    plan->database = db;
    plan->epoch = epoch;
    plan->opt_bits = opt_bits;
    plan->memory_settings = mem;
    plan->parameters.emplace_back(std::string(4096U, 's'));
    return plan;
  };
  auto plan1 = make_plan();
  auto plan2 = make_plan();
  auto plan3 = make_plan();
  const size_t one_plan_bytes = EstimateCompiledPlanBytes("sess_fp_1", *plan1);
  session.SetMaxBytesForTest((one_plan_bytes * 2U) + 256U);
  const uint64_t evictions_before = PlanCacheStats().evictions.load();

  StoreThreadCompiledPlan("sess_fp_1", plan1);
  StoreThreadCompiledPlan("sess_fp_2", plan2);
  const CompiledPlanPtr touched =
      FindThreadCompiledPlan("sess_fp_1", db, epoch, opt_bits, mem);
  StoreThreadCompiledPlan("sess_fp_3", plan3);

  EXPECT_EQ(touched, plan1);
  EXPECT_EQ(FindThreadCompiledPlan("sess_fp_1", db, epoch, opt_bits, mem),
            plan1);
  EXPECT_EQ(FindThreadCompiledPlan("sess_fp_2", db, epoch, opt_bits, mem),
            nullptr);
  EXPECT_EQ(FindThreadCompiledPlan("sess_fp_3", db, epoch, opt_bits, mem),
            plan3);
  EXPECT_GE(PlanCacheStats().evictions.load(), evictions_before + 1U);
}

TEST(PlanCacheParameterSlotTest,
     CloneWithPreparedValuesLinearReusesUnchangedSubtreesOnDeepTree) {
  auto initial = Vals({Value(int64_t{1})});
  auto bound = Vals({Value(int64_t{10})});
  constexpr int kDepth = 200;
  Expression deep_with_slot =
      std::make_shared<ParameterSlot>(0, ValueType::kInt64, initial);
  Expression deep_slot_free = ConstantValueExp(Value(int64_t{1}));
  for (int i = 0; i < kDepth; ++i) {
    deep_with_slot = BinaryExpressionExp(deep_with_slot, BinaryOperation::kAdd,
                                         ConstantValueExp(Value(int64_t{1})));
    deep_slot_free = BinaryExpressionExp(deep_slot_free, BinaryOperation::kAdd,
                                         ConstantValueExp(Value(int64_t{1})));
  }
  const Expression root = BinaryExpressionExp(
      deep_with_slot, BinaryOperation::kAdd, deep_slot_free);

  const Expression cloned = CloneWithPreparedValues(root, bound);
  const Value evaluated =
      cloned->Evaluate(Row({}), Schema("t", {Column("a", ValueType::kInt64)}));

  ASSERT_NE(cloned.get(), root.get());
  EXPECT_NE(cloned->AsBinaryExpression().Left().get(), deep_with_slot.get());
  EXPECT_EQ(cloned->AsBinaryExpression().Right().get(), deep_slot_free.get());
  EXPECT_EQ(evaluated, Value(int64_t{10 + kDepth + (1 + kDepth)}));
}

TEST(PlanCacheParameterSlotTest,
     ContainsNonDeterministicCallHandlesLambdaWindowAndQuery) {
  const Expression pure_lambda = std::make_shared<LambdaExpression>(
      std::vector<std::string>{"x"},
      BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kAdd,
                          ConstantValueExp(Value(int64_t{1}))));
  const Expression volatile_lambda = std::make_shared<LambdaExpression>(
      std::vector<std::string>{"x"}, FunctionCallExp("RAND", {}));
  const Expression pure_window = WindowFunctionCallExp(
      "SUM", {ColumnValueExp("a")}, {ColumnValueExp("b")}, {});
  const Expression volatile_arg_window = WindowFunctionCallExp(
      "SUM", {FunctionCallExp("RAND", {})}, {ColumnValueExp("b")}, {});
  auto volatile_filter_window =
      std::make_shared<WindowFunctionCallExpression>();
  volatile_filter_window->function = "SUM";
  volatile_filter_window->args = {ColumnValueExp("a")};
  volatile_filter_window->where_filter = FunctionCallExp("CURRENT_DATE", {});
  const Expression subquery =
      QueryExpressionExp(std::make_shared<SelectStatement>());
  const Expression interval = IntervalExpressionExp(1, "DAY");

  const bool pure_lambda_nd = ContainsNonDeterministicCall(pure_lambda);
  const bool volatile_lambda_nd = ContainsNonDeterministicCall(volatile_lambda);
  const bool pure_window_nd = ContainsNonDeterministicCall(pure_window);
  const bool volatile_arg_window_nd =
      ContainsNonDeterministicCall(volatile_arg_window);
  const bool volatile_filter_window_nd =
      ContainsNonDeterministicCall(Expression{volatile_filter_window});
  const bool subquery_nd = ContainsNonDeterministicCall(subquery);
  const bool interval_nd = ContainsNonDeterministicCall(interval);

  EXPECT_FALSE(pure_lambda_nd);
  EXPECT_TRUE(volatile_lambda_nd);
  EXPECT_FALSE(pure_window_nd);
  EXPECT_TRUE(volatile_arg_window_nd);
  EXPECT_TRUE(volatile_filter_window_nd);
  EXPECT_TRUE(subquery_nd);
  EXPECT_FALSE(interval_nd);
}

TEST(PlanCacheParameterSlotTest,
     RebindPlanParametersAndCloneCompiledPlanRespectSlotMutability) {
  auto mutable_plan = std::make_shared<CompiledPlan>();
  mutable_plan->kind = CompiledPlan::Kind::kSelect;
  mutable_plan->database = reinterpret_cast<const Database*>(0x500501);
  mutable_plan->epoch = 9;
  mutable_plan->opt_bits = CurrentPlanOptToggleBits();
  mutable_plan->memory_settings = PlanMemorySettings::Current();
  mutable_plan->parameters = {Value(int64_t{1}), Value(std::string("a"))};
  auto slot0 = std::make_shared<ParameterSlot>(0, Value(int64_t{1}));
  auto slot1 = std::make_shared<ParameterSlot>(1, Value(std::string("a")));
  mutable_plan->parameter_slots = {slot0, slot1};
  auto immutable_plan = std::make_shared<CompiledPlan>();
  immutable_plan->kind = CompiledPlan::Kind::kSelect;
  immutable_plan->database = reinterpret_cast<const Database*>(0x500500);
  immutable_plan->epoch = 9;
  immutable_plan->opt_bits = CurrentPlanOptToggleBits();
  immutable_plan->memory_settings = PlanMemorySettings::Current();
  immutable_plan->parameters = {Value(int64_t{5})};
  auto imm_slot =
      std::make_shared<ParameterSlot>(0, ValueType::kInt64, Vals({Value(5)}));
  immutable_plan->parameter_slots = {imm_slot};
  auto shape = std::make_shared<CompiledPlan::SelectShape>();
  shape->column_name_expressions = {imm_slot};
  immutable_plan->select_shape = shape;
  auto& cache = PreparedPlanCache::Instance();
  cache.Clear();
  const UnwindGuard cleanup([&] { cache.Clear(); });

  const bool bad_rebind = RebindPlanParameters(
      *mutable_plan, {Value(int64_t{42}), Value(int64_t{99})});
  const Value slot0_after_bad = slot0->GetValue();
  const bool good_rebind = RebindPlanParameters(
      *mutable_plan, {Value(int64_t{42}), Value(std::string("b"))});
  const CompiledPlanPtr mutable_clone = CloneCompiledPlanForExecution(
      *mutable_plan, {Value(int64_t{7}), Value(std::string("c"))});
  cache.Store("mutable_no_program_fp", mutable_plan);
  EXPECT_EQ(cache.Find("mutable_no_program_fp", mutable_plan->database,
                       mutable_plan->epoch, mutable_plan->opt_bits,
                       mutable_plan->memory_settings),
            nullptr);
  mutable_plan->program = std::make_shared<const HighQuery>(
      HighQuery{.program = HighProgram(std::vector<LambOp>{}),
                .transfers = {},
                .memory = {}});
  EXPECT_FALSE(RebindPlanParameters(
      *mutable_plan, {Value(int64_t{99}), Value(std::string("z"))}));
  EXPECT_EQ(slot0->GetValue(), Value(int64_t{42}));
  cache.Store("imm_select_fp", immutable_plan);
  const CompiledPlanPtr fetched = cache.Find(
      "imm_select_fp", immutable_plan->database, immutable_plan->epoch,
      immutable_plan->opt_bits, immutable_plan->memory_settings);
  const CompiledPlanPtr exec_copy =
      CloneCompiledPlanForExecution(*immutable_plan, {Value(int64_t{77})});

  EXPECT_FALSE(bad_rebind);
  EXPECT_EQ(slot0_after_bad, Value(int64_t{1}));
  EXPECT_TRUE(good_rebind);
  EXPECT_EQ(slot0->GetValue(), Value(int64_t{42}));
  EXPECT_EQ(slot1->GetValue(), Value(std::string("b")));
  EXPECT_EQ(mutable_clone, nullptr);
  EXPECT_EQ(fetched, immutable_plan);
  ASSERT_NE(exec_copy, nullptr);
  ASSERT_NE(exec_copy->select_shape, nullptr);
  EXPECT_EQ(exec_copy->select_shape->column_name_expressions[0]->Evaluate(
                Row({}), Schema("t", {})),
            Value(int64_t{77}));
}

TEST(PlanCacheParameterSlotTest,
     ExactParametersMatchHandlesNativeTemporalAndIntervalText) {
  using plan_cache_detail::ExactParametersMatch;
  const Value ts1 = Value::TryTimestamp(100, 500).Value();
  const Value ts2 = Value::TryTimestamp(100, 501).Value();
  const Value dt1 = Value::TryDatetime(100, 500).Value();
  const Value tm1 = Value::TryTimeFromNanos(1234).Value();
  const Value tm2 = Value::TryTimeFromNanos(1235).Value();
  const Value iv1 =
      Value::Interval(IntervalValue{.months = 1, .days = 2, .nanos = 3});
  const Value iv2 =
      Value::Interval(IntervalValue{.months = 0, .days = 32, .nanos = 3});
  const Value text_a(std::string("0-0 1 0:0:0"));
  const Value text_b(std::string("1 day"));

  EXPECT_TRUE(ExactParametersMatch({ts1, dt1, tm1, iv1}, {ts1, dt1, tm1, iv1}));
  EXPECT_FALSE(ExactParametersMatch({ts1}, {ts2}));
  EXPECT_FALSE(ExactParametersMatch({ts1}, {dt1}));
  EXPECT_FALSE(ExactParametersMatch({tm1}, {tm2}));
  EXPECT_FALSE(ExactParametersMatch({tm1}, {Value(int64_t{1234})}));
  EXPECT_FALSE(ExactParametersMatch({iv1}, {iv2}));
  EXPECT_FALSE(ExactParametersMatch({Value::Interval(IntervalValue{.days = 1})},
                                    {text_a}));
  EXPECT_TRUE(ExactParametersMatch({text_a}, {text_a}));
  EXPECT_FALSE(ExactParametersMatch({text_a}, {text_b}));
}

TEST(PlanCachePspTest, BucketLruCapAndHysteresis) {
  EXPECT_EQ(PspSelectivityBucket(0.0005), 0U);
  EXPECT_EQ(PspSelectivityBucket(0.005), 1U);
  EXPECT_EQ(PspSelectivityBucket(0.05), 2U);
  EXPECT_EQ(PspSelectivityBucket(0.5), 3U);

  EXPECT_FALSE(ShouldSwitchPspPlan(100.0, 399.0));
  EXPECT_TRUE(ShouldSwitchPspPlan(100.0, 400.0));
  EXPECT_TRUE(ShouldSwitchPspPlan(400.0, 100.0));
  EXPECT_FALSE(ShouldSwitchPspPlan(0.0, 3.0));
  EXPECT_TRUE(ShouldSwitchPspPlan(0.0, 4.0));
  EXPECT_FALSE(
      ShouldSwitchPspPlan(std::numeric_limits<double>::quiet_NaN(), 10));

  PspTemplateRegistry reg;
  PspTemplateMeta meta;
  meta.bucket_last_rows[0] = 10.0;
  PspTemplateMeta& stored = reg.Put("fp", std::move(meta));
  std::optional<uint16_t> evicted;
  for (uint16_t b = 0; b < 8; ++b) {
    evicted = PspTemplateRegistry::TouchVariantAndEvictOverflow(&stored, b);
    EXPECT_FALSE(evicted.has_value());
  }
  // Touch bucket 0 so bucket 1 becomes LRU victim.
  EXPECT_FALSE(PspTemplateRegistry::TouchVariantAndEvictOverflow(&stored, 0)
                   .has_value());
  evicted = PspTemplateRegistry::TouchVariantAndEvictOverflow(&stored, 8);
  ASSERT_TRUE(evicted.has_value());
  EXPECT_EQ(*evicted, 1U);
  EXPECT_EQ(stored.variant_buckets.size(), 8U);

  // 6 predicates pack into 12 bits of uint16_t (> uint8_t max).
  EXPECT_EQ(kMaxPspPredicates, 6U);
  const uint16_t wide_bucket =
      static_cast<uint16_t>((3U << 10U) | (2U << 8U) | (1U << 4U) | 3U);
  EXPECT_GT(wide_bucket, 255U);
  EXPECT_EQ(PlanCacheKeyWithPspBucket("fp", wide_bucket),
            "fp\x1fpsp:" + std::to_string(wide_bucket));
  stored.replanned_buckets.insert(wide_bucket);
  EXPECT_TRUE(stored.replanned_buckets.contains(wide_bucket));
}

TEST(PlanCacheParameterSlotTest,
     ValidateSlotBindingChecksNullUnsignedJsonVectorCollationAndNumericScale) {
  const auto check = [](const Value& fill, const Value& in) {
    CompiledPlan plan;
    plan.parameters = {fill};
    plan.parameter_slots = {std::make_shared<ParameterSlot>(0, fill)};
    const auto* slot =
        dynamic_cast<const ParameterSlot*>(plan.parameter_slots[0].get());
    return plan_cache_detail::ValidateSlotBinding(slot, plan, {in}, false);
  };

  const Value i1(int64_t{1});
  const Value u1 = Value(int64_t{1}).WithUnsigned();
  const Value s_bin(std::string("abc"));
  const Value s_ci =
      Value(std::string("abc"))
          .WithCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Value s_json = Value(std::string("{\"a\":1}")).WithJson();
  const Value v_vec = Value::VectorFromPayload(std::string(4, '\0'));
  const Value n1 = Value::Numeric(Numeric128::FromInt64(1, 1));
  const Value n2 = Value::Numeric(Numeric128::FromInt64(1, 2));

  EXPECT_TRUE(check(i1, Value(int64_t{2})));
  EXPECT_FALSE(check(i1, u1));
  EXPECT_FALSE(check(i1, Value()));
  EXPECT_FALSE(check(s_bin, s_ci));
  EXPECT_FALSE(check(s_bin, s_json));
  EXPECT_TRUE(check(s_json, Value(std::string("{\"b\":2}")).WithJson()));
  EXPECT_FALSE(check(Value::Bytes(std::string(4, '\0')), v_vec));
  EXPECT_FALSE(check(n1, n2));
  EXPECT_TRUE(check(n1, Value::Numeric(Numeric128::FromInt64(5, 1))));
}

TEST(PlanCacheToggleInvalidationTest,
     EffectiveDopIgnoresTransientConcurrencyAndTracksConfiguredCap) {
  std::string saved_max;
  bool had_saved_max = false;
  if (const char* cur = platform::GetEnv("TINYLAMB_MAX_THREADS")) {
    saved_max = cur;
    had_saved_max = true;
  }
  const UnwindGuard restore_env([&] {
    if (had_saved_max) {
      (void)platform::SetEnv("TINYLAMB_MAX_THREADS", saved_max.c_str(), 1);
    } else {
      (void)platform::UnsetEnv("TINYLAMB_MAX_THREADS");
    }
  });
  PreparedPlanSessionCache session;
  ScopedPreparedPlanSession scope(&session);
  auto& global = PreparedPlanCache::Instance();
  global.Clear();
  const UnwindGuard cleanup([&] { global.Clear(); });

  ASSERT_EQ(platform::SetEnv("TINYLAMB_MAX_THREADS", "1", 1), 0);
  const PlanMemorySettings mem_1 = PlanMemorySettings::Current();
  EXPECT_EQ(mem_1.effective_dop, 1U);

  ASSERT_EQ(platform::SetEnv("TINYLAMB_MAX_THREADS", "8", 1), 0);
  const size_t hw_cap_8 = ParallelWorkerCount(8);
  const PlanMemorySettings mem_8 = PlanMemorySettings::Current();
  EXPECT_EQ(mem_8.effective_dop, hw_cap_8);
  if (hw_cap_8 >= 2U) {
    EXPECT_NE(mem_1, mem_8);
    EXPECT_NE(PlanCacheKeyWithSettings("dop-fp", 0, mem_1),
              PlanCacheKeyWithSettings("dop-fp", 0, mem_8));
  }

  // Transient active/snapshot_reads fluctuations inside a fixed coordinator
  // budget must leave effective_dop and cache lookups unchanged.
  std::atomic<size_t> outstanding{1};
  std::atomic<size_t> reads{1};
  {
    ScopedQueryParallelismBudget budget(&outstanding, 8, &reads);
    const PlanMemorySettings solo = PlanMemorySettings::Current();
    EXPECT_EQ(solo.effective_dop, hw_cap_8);

    auto plan = std::make_shared<CompiledPlan>();
    plan->memory_settings = solo;
    plan->opt_bits = CurrentPlanOptToggleBits();
    StoreThreadCompiledPlan("dop-fp", plan);
    global.Store("dop-fp", plan);

    for (const auto [act, rd] : std::vector<std::pair<size_t, size_t>>{
             {1, 1}, {2, 2}, {5, 4}, {8, 8}, {16, 4}, {3, 1}, {4, 4}}) {
      outstanding.store(act, std::memory_order_relaxed);
      reads.store(rd, std::memory_order_relaxed);
      EXPECT_EQ(PlanMemorySettings::Current(), solo)
          << "act=" << act << " rd=" << rd;
      EXPECT_EQ(FindThreadCompiledPlan("dop-fp", nullptr, 0), plan)
          << "act=" << act << " rd=" << rd;
      EXPECT_EQ(global.Find("dop-fp", nullptr, 0), plan)
          << "act=" << act << " rd=" << rd;
    }
  }

  // A tighter configured coordinator cpu_slots cap still yields a distinct key.
  if (hw_cap_8 >= 2U) {
    ScopedQueryParallelismBudget tight(&outstanding, 1, &reads);
    const PlanMemorySettings mem_slot1 = PlanMemorySettings::Current();
    EXPECT_EQ(mem_slot1.effective_dop, 1U);
    EXPECT_EQ(FindThreadCompiledPlan("dop-fp", nullptr, 0), nullptr);
    EXPECT_EQ(global.Find("dop-fp", nullptr, 0), nullptr);
  }
}

TEST(PlanCacheTest, CeFeedbackNodeSpecsAreSizedAndClonedImmutably) {
  auto slot = std::make_shared<ParameterSlot>(0, Value(int64_t{10}));
  Expression pred = BinaryExpressionExp(ColumnValueExp("a.k"),
                                        BinaryOperation::kEquals, slot);
  CompiledPlan base;
  base.select_shape = std::make_shared<CompiledPlan::SelectShape>();
  const size_t empty_bytes = EstimateCompiledPlanBytes("fp", base);

  CompiledPlan::SelectShape with_nodes;
  with_nodes.ce_feedback_nodes.push_back(
      CompiledPlan::SelectShape::CeFeedbackNodeSpec{
          .resource_id = 42,
          .spec = CompiledPlan::SelectShape::CeFeedbackSpec{
              .root_op = 1,
              .aliases = {"a", "b"},
              .phys_tables = {"t_a", "t_b"},
              .conjuncts = {pred},
              .estimated_rows = 12.0,
              .raw_estimated_rows = 15.0,
          },
          .exact_params_only = false,
      });
  CompiledPlan populated;
  populated.select_shape =
      std::make_shared<const CompiledPlan::SelectShape>(with_nodes);
  const size_t with_nodes_bytes = EstimateCompiledPlanBytes("fp", populated);
  EXPECT_GT(with_nodes_bytes, empty_bytes);

  const auto cloned =
      CloneSelectShapeForExecution(with_nodes, Vals({Value(int64_t{99})}));
  ASSERT_EQ(cloned->ce_feedback_nodes.size(), 1U);
  EXPECT_EQ(cloned->ce_feedback_nodes[0].resource_id, 42U);
  ASSERT_EQ(cloned->ce_feedback_nodes[0].spec.conjuncts.size(), 1U);
  const Expression& cloned_rhs = cloned->ce_feedback_nodes[0]
                                     .spec.conjuncts[0]
                                     ->AsBinaryExpression()
                                     .Right();
  EXPECT_NE(cloned_rhs.get(), slot.get());
  if (const auto* cloned_slot =
          dynamic_cast<const ParameterSlot*>(cloned_rhs.get());
      cloned_slot != nullptr) {
    EXPECT_FALSE(cloned_slot->UsesPreparedValues());
  }
  EXPECT_EQ(cloned_rhs->AsConstantValue().GetValue(), Value(int64_t{99}));
  EXPECT_EQ(slot->GetValue(), Value(int64_t{10}));
}

}  // namespace tinylamb
