/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/scalar_utils.hpp"

#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "common/platform/process.hpp"
#include "common/scope_exit.hpp"
#include "common/value_type.hpp"
#include "expression/binary_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "gtest/gtest.h"
#include "type/column.hpp"
#include "type/date.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

class ScopedEnvVar {
 public:
  ScopedEnvVar(const char* name, const char* value) : name_(name) {
    if (const char* prior = platform::GetEnv(name); prior != nullptr) {
      prior_ = prior;
    }
    if (value != nullptr) {
      platform::SetEnv(name, value);
    } else {
      platform::UnsetEnv(name);
    }
  }
  ~ScopedEnvVar() {
    if (prior_.has_value()) {
      platform::SetEnv(name_, prior_->c_str());
    } else {
      platform::UnsetEnv(name_);
    }
  }

 private:
  const char* name_;
  std::optional<std::string> prior_;
};

TEST(ScalarUtilsTest, CacheKeySnapshotsBindingsAndDeclinesVolatileOrDeferred) {
  const Schema schema("snapshot", {Column("k", ValueType::kInt64)});
  auto slot = std::make_shared<ParameterSlot>(0, Value(1));
  const Expression expr =
      BinaryExpressionExp(ColumnValueExp("k"), BinaryOperation::kEquals, slot);

  const auto first = ScalarExpressionCacheKey({expr}, schema);
  ASSERT_TRUE(first.has_value());
  const Expression frozen = FreezeScalarBindings(expr);
  slot->Bind(Value(2));
  const auto second = ScalarExpressionCacheKey({expr}, schema);
  ASSERT_TRUE(second.has_value());

  EXPECT_NE(first, second);
  EXPECT_EQ(frozen->Evaluate(Row({Value(1)}), schema), Value(true));
  EXPECT_EQ(expr->Evaluate(Row({Value(1)}), schema), Value(false));
  EXPECT_FALSE(ScalarExpressionCacheKey({FunctionCallExp("rand", {})}, schema));
  const auto prepared =
      std::make_shared<const PreparedValues>(std::vector<Value>{Value(9)});
  const Expression deferred =
      std::make_shared<ParameterSlot>(0, ValueType::kInt64, prepared);
  EXPECT_FALSE(ScalarExpressionCacheKey({deferred}, schema));
}

TEST(ScalarUtilsTest,
     CacheKeyTracksTimezoneAndRejectsSensitiveCastsAndOversize) {
  const Schema schema("tz", {Column("k", ValueType::kInt64)});
  const Expression date_cast = CastExpressionExp(ColumnValueExp("k"), "DATE");
  const Expression compound_cast =
      CastExpressionExp(ColumnValueExp("k"), "ARRAY<TIMESTAMP>");
  const Expression ts_vs_str = BinaryExpressionExp(
      ConstantValueExp(Value::Timestamp({0, 0})), BinaryOperation::kEquals,
      ConstantValueExp(Value("1970-01-01")));
  const Expression cast_ts_date =
      CastExpressionExp(ConstantValueExp(Value::Timestamp({0, 0})), "DATE");
  const std::string saved_tz = GetDefaultTimeZone();
  const ScopeExit restore_tz([&] { SetDefaultTimeZone(saved_tz); });

  SetDefaultTimeZone("UTC");
  const auto key_utc = ScalarExpressionCacheKey({date_cast}, schema);
  SetDefaultTimeZone("Asia/Tokyo");
  const auto key_tokyo = ScalarExpressionCacheKey({date_cast}, schema);

  ASSERT_TRUE(key_utc.has_value());
  ASSERT_TRUE(key_tokyo.has_value());
  EXPECT_NE(key_utc, key_tokyo);
  EXPECT_FALSE(ScalarExpressionCacheKey({compound_cast}, schema).has_value());
  EXPECT_FALSE(ScalarExpressionCacheKey({ts_vs_str}, schema).has_value());
  EXPECT_FALSE(ScalarExpressionCacheKey({cast_ts_date}, schema).has_value());

  constexpr size_t kLimit = std::numeric_limits<bin_size_t>::max();
  const Schema oversized(std::string(kLimit + 1U, 'a'),
                         {Column("k", ValueType::kInt64)});
  EXPECT_FALSE(ScalarExpressionCacheKey({ColumnValueExp("k")}, oversized));
}

TEST(ScalarUtilsTest, AuditIsErrorFreePredicateForOrderingGuardsCollations) {
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("s", ValueType::kVarChar)});
  const Expression conflicting_in =
      InExpressionExp(ConstantValueExp(Value("a").WithCollation(1)),
                      {ConstantValueExp(Value("a").WithCollation(2))});
  const Expression plain_in =
      InExpressionExp(ColumnValueExp("s"), {ConstantValueExp(Value("a"))});
  const Expression literal_in = InExpressionExp(
      ColumnValueExp("k"), {ConstantValueExp(Value(int64_t{1})),
                            ConstantValueExp(Value(int64_t{2}))});
  const Expression interval_eq = BinaryExpressionExp(
      FunctionCallExp("make_interval", {ConstantValueExp(Value(int64_t{1}))}),
      BinaryOperation::kEquals, ConstantValueExp(Value("1")));

  EXPECT_FALSE(AuditIsErrorFreePredicateForOrdering(conflicting_in, schema));
  EXPECT_FALSE(AuditIsErrorFreePredicateForOrdering(plain_in, schema));
  EXPECT_TRUE(AuditIsErrorFreePredicateForOrdering(literal_in, schema));
  EXPECT_FALSE(AuditIsErrorFreePredicateForOrdering(interval_eq, schema));
}

TEST(ScalarUtilsTest, StageEvalToggleHonorsAtomicOverrideAndJitTierAst) {
  const ScopeExit reset_override([] { SetStageEvalDisabledForProcess(false); });
  const ScopedEnvVar clear_tier("TINYLAMB_JIT_TIER", nullptr);

  const bool default_enabled = StageEvalEnabled();
  SetStageEvalDisabledForProcess(true);
  const bool forced_disabled = StageEvalEnabled();
  SetStageEvalDisabledForProcess(false);
  const bool restored_enabled = StageEvalEnabled();

  EXPECT_TRUE(default_enabled);
  EXPECT_FALSE(forced_disabled);
  EXPECT_TRUE(restored_enabled);
  for (const char* ast_val : {"ast", "AST", "Ast"}) {
    const ScopedEnvVar tier("TINYLAMB_JIT_TIER", ast_val);
    EXPECT_FALSE(StageEvalEnabled()) << ast_val;
  }
  for (const char* other : {"a", "b", "d", "A", "B", "D", "", "ast2"}) {
    const ScopedEnvVar tier("TINYLAMB_JIT_TIER", other);
    EXPECT_TRUE(StageEvalEnabled()) << other;
  }
}

TEST(ScalarUtilsTest, RetiredDisableBytecodeEnvIsIgnored) {
  const ScopeExit reset_override([] { SetStageEvalDisabledForProcess(false); });
  const ScopedEnvVar clear_tier("TINYLAMB_JIT_TIER", nullptr);
  const ScopedEnvVar retired("TINYLAMB_DISABLE_BYTECODE", "1");

  const bool enabled = StageEvalEnabled();

  EXPECT_TRUE(enabled);
}

}  // namespace
}  // namespace tinylamb
