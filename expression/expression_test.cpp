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

#include "expression/expression.hpp"

#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <numbers>
#include <optional>
#include <ostream>
#include <sstream>
#include <stdexcept>
#include <tuple>
#include <typeinfo>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/log_message.hpp"
#include "common/status_or.hpp"
#include "common/value_type.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/array_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/data_chunk.hpp"
#include "expression/evaluation_context.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/interval_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/proto_schema.hpp"
#include "expression/query_expression.hpp"
#include "expression/sql_udf.hpp"
#include "expression/statement.hpp"
#include "expression/unary_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "expression/zone_map.hpp"
#include "gtest/gtest.h"
#include "type/collation.hpp"
#include "type/column.hpp"
#include "type/date.hpp"
#include "type/interval.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"

namespace tinylamb {

TEST(ExpressionTest, ConstantValue_WhenConstructed_OutputsToString) {
  Expression cv_int = ConstantValueExp(Value(1));
  Expression cv_varchar = ConstantValueExp(Value("hello"));
  Expression cv_double = ConstantValueExp(Value(1.1));

  EXPECT_EQ(cv_int->ToString(), "1");
  EXPECT_EQ(cv_varchar->ToString(), "\"hello\"");
  EXPECT_EQ(cv_double->ToString(), "1.1");
}

TEST(ExpressionTest, ConstantValue_Evaluate_ReturnsConstantValue) {
  Expression cv_int = ConstantValueExp(Value(1));
  Expression cv_varchar = ConstantValueExp(Value("hello"));
  Expression cv_double = ConstantValueExp(Value(1.1));
  Row dummy({});
  Schema dummy_schema;

  ASSERT_EQ(cv_int->Evaluate(dummy, dummy_schema), Value(1));
  ASSERT_EQ(cv_varchar->Evaluate(dummy, dummy_schema), Value("hello"));
  ASSERT_EQ(cv_double->Evaluate(dummy, dummy_schema), Value(1.1));
}

TEST(ExpressionTest,
     BinaryAdd_WithIntVarcharAndDouble_ComputesSumOrConcatenates) {
  Expression int_plus =
      BinaryExpressionExp(ConstantValueExp(Value(1)), BinaryOperation::kAdd,
                          ConstantValueExp(Value(2)));
  Expression varchar_plus = BinaryExpressionExp(
      ConstantValueExp(Value("hello")), BinaryOperation::kAdd,
      ConstantValueExp(Value(" world")));
  Expression double_plus =
      BinaryExpressionExp(ConstantValueExp(Value(1.1)), BinaryOperation::kAdd,
                          ConstantValueExp(Value(2.2)));
  Row dummy({});
  Schema dummy_schema;

  ASSERT_EQ(int_plus->Evaluate(dummy, dummy_schema), Value(3));
  ASSERT_EQ(varchar_plus->Evaluate(dummy, dummy_schema), Value("hello world"));
  ASSERT_DOUBLE_EQ(
      double_plus->Evaluate(dummy, dummy_schema).value.double_value,
      Value(3.3).value.double_value);
}

TEST(ExpressionTest, BinarySubtract_WithIntAndDouble_ComputesDifference) {
  Expression int_minus = BinaryExpressionExp(ConstantValueExp(Value(1)),
                                             BinaryOperation::kSubtract,
                                             ConstantValueExp(Value(2)));
  Expression double_minus = BinaryExpressionExp(ConstantValueExp(Value(1.1)),
                                                BinaryOperation::kSubtract,
                                                ConstantValueExp(Value(2.2)));
  Row dummy({});
  Schema dummy_schema;

  ASSERT_EQ(int_minus->Evaluate(dummy, dummy_schema), Value(-1));
  ASSERT_DOUBLE_EQ(
      double_minus->Evaluate(dummy, dummy_schema).value.double_value,
      Value(-1.1).value.double_value);
}

TEST(ExpressionTest, BinaryMultiply_WithIntAndDouble_ComputesProduct) {
  Expression int_multiple = BinaryExpressionExp(ConstantValueExp(Value(1)),
                                                BinaryOperation::kMultiply,
                                                ConstantValueExp(Value(2)));
  Expression double_multiple = BinaryExpressionExp(
      ConstantValueExp(Value(1.1)), BinaryOperation::kMultiply,
      ConstantValueExp(Value(2.2)));
  Row dummy({});
  Schema dummy_schema;

  ASSERT_EQ(int_multiple->Evaluate(dummy, dummy_schema), Value(2));
  ASSERT_DOUBLE_EQ(
      double_multiple->Evaluate(dummy, dummy_schema).value.double_value,
      Value(2.42).value.double_value);
}

TEST(ExpressionTest, BinaryDivide_WithIntAndDouble_ComputesQuotient) {
  Expression int_div =
      BinaryExpressionExp(ConstantValueExp(Value(10)), BinaryOperation::kDivide,
                          ConstantValueExp(Value(2)));
  Expression double_div = BinaryExpressionExp(ConstantValueExp(Value(8.8)),
                                              BinaryOperation::kDivide,
                                              ConstantValueExp(Value(2.2)));
  Row dummy({});
  Schema dummy_schema;

  ASSERT_EQ(int_div->Evaluate(dummy, dummy_schema), Value(5.0));
  EXPECT_NEAR(double_div->Evaluate(dummy, dummy_schema).value.double_value, 4.0,
              1e-6);
}

TEST(ExpressionTest, BinaryModulo_WithInt_ComputesRemainder) {
  Expression int_mod =
      BinaryExpressionExp(ConstantValueExp(Value(13)), BinaryOperation::kModulo,
                          ConstantValueExp(Value(5)));
  Row dummy({});
  Schema dummy_schema;

  ASSERT_EQ(int_mod->Evaluate(dummy, dummy_schema), Value(3));
}

TEST(ExpressionTest, BinaryEquals_WithVariousTypes_ReturnsCorrectBoolean) {
  Expression int_eq = BinaryExpressionExp(ConstantValueExp(Value(120)),
                                          BinaryOperation::kEquals,
                                          ConstantValueExp(Value(120)));
  Expression int_ne =
      BinaryExpressionExp(ConstantValueExp(Value(13)), BinaryOperation::kEquals,
                          ConstantValueExp(Value(5)));
  Expression double_eq = BinaryExpressionExp(ConstantValueExp(Value(120.0)),
                                             BinaryOperation::kEquals,
                                             ConstantValueExp(Value(120.0)));
  Expression double_ne = BinaryExpressionExp(ConstantValueExp(Value(13.0)),
                                             BinaryOperation::kEquals,
                                             ConstantValueExp(Value(5.0)));
  Expression varchar_eq = BinaryExpressionExp(ConstantValueExp(Value("hello")),
                                              BinaryOperation::kEquals,
                                              ConstantValueExp(Value("hello")));
  Expression varchar_ne = BinaryExpressionExp(ConstantValueExp(Value("hello")),
                                              BinaryOperation::kEquals,
                                              ConstantValueExp(Value("world")));
  Row dummy({});
  Schema dummy_schema;

  ASSERT_EQ(int_eq->Evaluate(dummy, dummy_schema), Value(1));
  ASSERT_EQ(int_ne->Evaluate(dummy, dummy_schema), Value(0));
  ASSERT_EQ(double_eq->Evaluate(dummy, dummy_schema), Value(1));
  ASSERT_EQ(double_ne->Evaluate(dummy, dummy_schema), Value(0));
  ASSERT_EQ(varchar_eq->Evaluate(dummy, dummy_schema), Value(1));
  ASSERT_EQ(varchar_ne->Evaluate(dummy, dummy_schema), Value(0));
}

TEST(ExpressionTest, BinaryNotEquals_WithVariousTypes_ReturnsCorrectBoolean) {
  Expression int_eq = BinaryExpressionExp(ConstantValueExp(Value(120)),
                                          BinaryOperation::kNotEquals,
                                          ConstantValueExp(Value(120)));
  Expression int_ne = BinaryExpressionExp(ConstantValueExp(Value(13)),
                                          BinaryOperation::kNotEquals,
                                          ConstantValueExp(Value(5)));
  Expression double_eq = BinaryExpressionExp(ConstantValueExp(Value(120.0)),
                                             BinaryOperation::kNotEquals,
                                             ConstantValueExp(Value(120.0)));
  Expression double_ne = BinaryExpressionExp(ConstantValueExp(Value(13.0)),
                                             BinaryOperation::kNotEquals,
                                             ConstantValueExp(Value(5.0)));
  Expression varchar_eq = BinaryExpressionExp(ConstantValueExp(Value("hello")),
                                              BinaryOperation::kNotEquals,
                                              ConstantValueExp(Value("hello")));
  Expression varchar_ne = BinaryExpressionExp(ConstantValueExp(Value("hello")),
                                              BinaryOperation::kNotEquals,
                                              ConstantValueExp(Value("world")));
  Row dummy({});
  Schema dummy_schema;

  ASSERT_EQ(int_eq->Evaluate(dummy, dummy_schema), Value(0));
  ASSERT_EQ(int_ne->Evaluate(dummy, dummy_schema), Value(1));
  ASSERT_EQ(double_eq->Evaluate(dummy, dummy_schema), Value(0));
  ASSERT_EQ(double_ne->Evaluate(dummy, dummy_schema), Value(1));
  ASSERT_EQ(varchar_eq->Evaluate(dummy, dummy_schema), Value(0));
  ASSERT_EQ(varchar_ne->Evaluate(dummy, dummy_schema), Value(1));
}

TEST(ExpressionTest, BinaryLessThan_WithVariousTypes_ReturnsCorrectBoolean) {
  Expression int_lt = BinaryExpressionExp(ConstantValueExp(Value(100)),
                                          BinaryOperation::kLessThan,
                                          ConstantValueExp(Value(12312)));
  Expression int_eq = BinaryExpressionExp(ConstantValueExp(Value(120)),
                                          BinaryOperation::kLessThan,
                                          ConstantValueExp(Value(120)));
  Expression int_gt = BinaryExpressionExp(ConstantValueExp(Value(120)),
                                          BinaryOperation::kLessThan,
                                          ConstantValueExp(Value(-1)));
  Expression double_lt = BinaryExpressionExp(ConstantValueExp(Value(1.2)),
                                             BinaryOperation::kLessThan,
                                             ConstantValueExp(Value(2.2)));
  Expression double_eq = BinaryExpressionExp(ConstantValueExp(Value(120.0)),
                                             BinaryOperation::kLessThan,
                                             ConstantValueExp(Value(120.0)));
  Expression double_gt = BinaryExpressionExp(ConstantValueExp(Value(13.3)),
                                             BinaryOperation::kLessThan,
                                             ConstantValueExp(Value(5.0)));
  Expression varchar_lt = BinaryExpressionExp(ConstantValueExp(Value("aaa")),
                                              BinaryOperation::kLessThan,
                                              ConstantValueExp(Value("aaab")));
  Expression varchar_eq = BinaryExpressionExp(ConstantValueExp(Value("hello")),
                                              BinaryOperation::kLessThan,
                                              ConstantValueExp(Value("hello")));
  Expression varchar_gt = BinaryExpressionExp(ConstantValueExp(Value("b")),
                                              BinaryOperation::kLessThan,
                                              ConstantValueExp(Value("a")));
  Row dummy({});
  Schema dummy_schema;

  ASSERT_EQ(int_lt->Evaluate(dummy, dummy_schema), Value(1));
  ASSERT_EQ(int_eq->Evaluate(dummy, dummy_schema), Value(0));
  ASSERT_EQ(int_gt->Evaluate(dummy, dummy_schema), Value(0));
  ASSERT_EQ(double_lt->Evaluate(dummy, dummy_schema), Value(1));
  ASSERT_EQ(double_eq->Evaluate(dummy, dummy_schema), Value(0));
  ASSERT_EQ(double_gt->Evaluate(dummy, dummy_schema), Value(0));
  ASSERT_EQ(varchar_lt->Evaluate(dummy, dummy_schema), Value(1));
  ASSERT_EQ(varchar_eq->Evaluate(dummy, dummy_schema), Value(0));
  ASSERT_EQ(varchar_gt->Evaluate(dummy, dummy_schema), Value(0));
}

TEST(ExpressionTest,
     BinaryLessThanEquals_WithVariousTypes_ReturnsCorrectBoolean) {
  Expression int_lt = BinaryExpressionExp(ConstantValueExp(Value(100)),
                                          BinaryOperation::kLessThanEquals,
                                          ConstantValueExp(Value(12312)));
  Expression int_eq = BinaryExpressionExp(ConstantValueExp(Value(120)),
                                          BinaryOperation::kLessThanEquals,
                                          ConstantValueExp(Value(120)));
  Expression int_gt = BinaryExpressionExp(ConstantValueExp(Value(120)),
                                          BinaryOperation::kLessThanEquals,
                                          ConstantValueExp(Value(-1)));
  Expression double_lt = BinaryExpressionExp(ConstantValueExp(Value(1.2)),
                                             BinaryOperation::kLessThanEquals,
                                             ConstantValueExp(Value(2.2)));
  Expression double_eq = BinaryExpressionExp(ConstantValueExp(Value(120.0)),
                                             BinaryOperation::kLessThanEquals,
                                             ConstantValueExp(Value(120.0)));
  Expression double_gt = BinaryExpressionExp(ConstantValueExp(Value(13.3)),
                                             BinaryOperation::kLessThanEquals,
                                             ConstantValueExp(Value(5.0)));
  Expression varchar_lt = BinaryExpressionExp(ConstantValueExp(Value("aaa")),
                                              BinaryOperation::kLessThanEquals,
                                              ConstantValueExp(Value("aaab")));
  Expression varchar_eq = BinaryExpressionExp(ConstantValueExp(Value("hello")),
                                              BinaryOperation::kLessThanEquals,
                                              ConstantValueExp(Value("hello")));
  Expression varchar_gt = BinaryExpressionExp(ConstantValueExp(Value("b")),
                                              BinaryOperation::kLessThanEquals,
                                              ConstantValueExp(Value("a")));
  Row dummy({});
  Schema dummy_schema;

  ASSERT_EQ(int_lt->Evaluate(dummy, dummy_schema), Value(1));
  ASSERT_EQ(int_eq->Evaluate(dummy, dummy_schema), Value(1));
  ASSERT_EQ(int_gt->Evaluate(dummy, dummy_schema), Value(0));
  ASSERT_EQ(double_lt->Evaluate(dummy, dummy_schema), Value(1));
  ASSERT_EQ(double_eq->Evaluate(dummy, dummy_schema), Value(1));
  ASSERT_EQ(double_gt->Evaluate(dummy, dummy_schema), Value(0));
  ASSERT_EQ(varchar_lt->Evaluate(dummy, dummy_schema), Value(1));
  ASSERT_EQ(varchar_eq->Evaluate(dummy, dummy_schema), Value(1));
  ASSERT_EQ(varchar_gt->Evaluate(dummy, dummy_schema), Value(0));
}

TEST(ExpressionTest, BinaryGreaterThan_WithVariousTypes_ReturnsCorrectBoolean) {
  Expression int_lt = BinaryExpressionExp(ConstantValueExp(Value(100)),
                                          BinaryOperation::kGreaterThan,
                                          ConstantValueExp(Value(12312)));
  Expression int_eq = BinaryExpressionExp(ConstantValueExp(Value(120)),
                                          BinaryOperation::kGreaterThan,
                                          ConstantValueExp(Value(120)));
  Expression int_gt = BinaryExpressionExp(ConstantValueExp(Value(120)),
                                          BinaryOperation::kGreaterThan,
                                          ConstantValueExp(Value(-1)));
  Expression double_lt = BinaryExpressionExp(ConstantValueExp(Value(1.2)),
                                             BinaryOperation::kGreaterThan,
                                             ConstantValueExp(Value(2.2)));
  Expression double_eq = BinaryExpressionExp(ConstantValueExp(Value(120.0)),
                                             BinaryOperation::kGreaterThan,
                                             ConstantValueExp(Value(120.0)));
  Expression double_gt = BinaryExpressionExp(ConstantValueExp(Value(13.3)),
                                             BinaryOperation::kGreaterThan,
                                             ConstantValueExp(Value(5.0)));
  Expression varchar_lt = BinaryExpressionExp(ConstantValueExp(Value("aaa")),
                                              BinaryOperation::kGreaterThan,
                                              ConstantValueExp(Value("aaab")));
  Expression varchar_eq = BinaryExpressionExp(ConstantValueExp(Value("hello")),
                                              BinaryOperation::kGreaterThan,
                                              ConstantValueExp(Value("hello")));
  Expression varchar_gt = BinaryExpressionExp(ConstantValueExp(Value("b")),
                                              BinaryOperation::kGreaterThan,
                                              ConstantValueExp(Value("a")));
  Row dummy({});
  Schema dummy_schema;

  ASSERT_EQ(int_lt->Evaluate(dummy, dummy_schema), Value(0));
  ASSERT_EQ(int_eq->Evaluate(dummy, dummy_schema), Value(0));
  ASSERT_EQ(int_gt->Evaluate(dummy, dummy_schema), Value(1));
  ASSERT_EQ(double_lt->Evaluate(dummy, dummy_schema), Value(0));
  ASSERT_EQ(double_eq->Evaluate(dummy, dummy_schema), Value(0));
  ASSERT_EQ(double_gt->Evaluate(dummy, dummy_schema), Value(1));
  ASSERT_EQ(varchar_lt->Evaluate(dummy, dummy_schema), Value(0));
  ASSERT_EQ(varchar_eq->Evaluate(dummy, dummy_schema), Value(0));
  ASSERT_EQ(varchar_gt->Evaluate(dummy, dummy_schema), Value(1));
}

TEST(ExpressionTest,
     BinaryGreaterThanEquals_WithVariousTypes_ReturnsCorrectBoolean) {
  Expression int_lt = BinaryExpressionExp(ConstantValueExp(Value(100)),
                                          BinaryOperation::kGreaterThanEquals,
                                          ConstantValueExp(Value(12312)));
  Expression int_eq = BinaryExpressionExp(ConstantValueExp(Value(120)),
                                          BinaryOperation::kGreaterThanEquals,
                                          ConstantValueExp(Value(120)));
  Expression int_gt = BinaryExpressionExp(ConstantValueExp(Value(120)),
                                          BinaryOperation::kGreaterThanEquals,
                                          ConstantValueExp(Value(-1)));
  Expression double_lt = BinaryExpressionExp(
      ConstantValueExp(Value(1.2)), BinaryOperation::kGreaterThanEquals,
      ConstantValueExp(Value(2.2)));
  Expression double_eq = BinaryExpressionExp(
      ConstantValueExp(Value(120.0)), BinaryOperation::kGreaterThanEquals,
      ConstantValueExp(Value(120.0)));
  Expression double_gt = BinaryExpressionExp(
      ConstantValueExp(Value(13.3)), BinaryOperation::kGreaterThanEquals,
      ConstantValueExp(Value(5.0)));
  Expression varchar_lt = BinaryExpressionExp(
      ConstantValueExp(Value("aaa")), BinaryOperation::kGreaterThanEquals,
      ConstantValueExp(Value("aaab")));
  Expression varchar_eq = BinaryExpressionExp(
      ConstantValueExp(Value("hello")), BinaryOperation::kGreaterThanEquals,
      ConstantValueExp(Value("hello")));
  Expression varchar_gt = BinaryExpressionExp(
      ConstantValueExp(Value("b")), BinaryOperation::kGreaterThanEquals,
      ConstantValueExp(Value("a")));
  Row dummy({});
  Schema dummy_schema;

  ASSERT_EQ(int_lt->Evaluate(dummy, dummy_schema), Value(0));
  ASSERT_EQ(int_eq->Evaluate(dummy, dummy_schema), Value(1));
  ASSERT_EQ(int_gt->Evaluate(dummy, dummy_schema), Value(1));
  ASSERT_EQ(double_lt->Evaluate(dummy, dummy_schema), Value(0));
  ASSERT_EQ(double_eq->Evaluate(dummy, dummy_schema), Value(1));
  ASSERT_EQ(double_gt->Evaluate(dummy, dummy_schema), Value(1));
  ASSERT_EQ(varchar_lt->Evaluate(dummy, dummy_schema), Value(0));
  ASSERT_EQ(varchar_eq->Evaluate(dummy, dummy_schema), Value(1));
  ASSERT_EQ(varchar_gt->Evaluate(dummy, dummy_schema), Value(1));
}

TEST(ExpressionTest, ColumnValue_Evaluate_ResolvesColumnFromRow) {
  std::vector<Column> cols{
      Column("name", ValueType::kVarChar), Column("score", ValueType::kInt64),
      Column("flv", ValueType::kDouble), Column("date", ValueType::kInt64)};
  Schema sc("sc", cols);
  Row row({Value("foo"), Value(12), Value(132.3), Value(9)});

  ASSERT_EQ(ColumnValueExp("sc.name")->Evaluate(row, sc), Value("foo"));
  ASSERT_EQ(ColumnValueExp("score")->Evaluate(row, sc), Value(12));
  ASSERT_EQ(ColumnValueExp("flv")->Evaluate(row, sc), Value(132.3));
  ASSERT_EQ(ColumnValueExp("date")->Evaluate(row, sc), Value(9));
}

TEST(ExpressionTest, ColumnValue_TryEvaluate_RejectsOutOfRangeRow) {
  Schema sc("sc",
            {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  Row narrow({Value(1)});
  Row empty({});

  const StatusOr<Value> single = ColumnValueExp("b")->TryEvaluate(narrow, sc);
  const StatusOr<Value> joined_left =
      ColumnValueExp("b")->TryEvaluate(&narrow, sc, &empty, sc);
  const StatusOr<Value> joined_right = ColumnValueExp("b")->TryEvaluate(
      &empty, Schema("l", {Column("a", ValueType::kInt64)}), &narrow, sc);

  EXPECT_EQ(single.GetStatus(), Status::kInvalidArgument);
  EXPECT_EQ(joined_left.GetStatus(), Status::kInvalidArgument);
  EXPECT_EQ(joined_right.GetStatus(), Status::kInvalidArgument);
}

TEST(ExpressionTest, UnaryExpression_Evaluate_ComputesExpectedResults) {
  Row dummy({});
  Schema dummy_schema;

  Expression is_null_true =
      UnaryExpressionExp(ConstantValueExp(Value()), UnaryOperation::kIsNull);
  Expression is_null_false =
      UnaryExpressionExp(ConstantValueExp(Value(1)), UnaryOperation::kIsNull);
  ASSERT_EQ(is_null_true->Evaluate(dummy, dummy_schema), Value(true));
  ASSERT_EQ(is_null_false->Evaluate(dummy, dummy_schema), Value(false));

  Expression is_not_null_true = UnaryExpressionExp(ConstantValueExp(Value(1)),
                                                   UnaryOperation::kIsNotNull);
  Expression is_not_null_false =
      UnaryExpressionExp(ConstantValueExp(Value()), UnaryOperation::kIsNotNull);
  ASSERT_EQ(is_not_null_true->Evaluate(dummy, dummy_schema), Value(true));
  ASSERT_EQ(is_not_null_false->Evaluate(dummy, dummy_schema), Value(false));

  Expression not_true =
      UnaryExpressionExp(ConstantValueExp(Value(1)), UnaryOperation::kNot);
  Expression not_false =
      UnaryExpressionExp(ConstantValueExp(Value(0)), UnaryOperation::kNot);
  Expression not_null =
      UnaryExpressionExp(ConstantValueExp(Value()), UnaryOperation::kNot);
  ASSERT_EQ(not_true->Evaluate(dummy, dummy_schema), Value(false));
  ASSERT_EQ(not_false->Evaluate(dummy, dummy_schema), Value(true));
  ASSERT_TRUE(not_null->Evaluate(dummy, dummy_schema).IsNull());

  Expression int_minus =
      UnaryExpressionExp(ConstantValueExp(Value(1)), UnaryOperation::kMinus);
  Expression double_minus =
      UnaryExpressionExp(ConstantValueExp(Value(1.1)), UnaryOperation::kMinus);
  ASSERT_EQ(int_minus->Evaluate(dummy, dummy_schema), Value(-1));
  ASSERT_DOUBLE_EQ(
      double_minus->Evaluate(dummy, dummy_schema).value.double_value,
      Value(-1.1).value.double_value);
}

// P461/501: aggregate result-type declarations come from the canonical table
// (CanonicalAggregateResultKind in type/value.cpp) and must match what
// AggregateAccumulator::Finalize actually returns.  Pin the previously
// drifted arms: HLL_MERGE yields an INT64 cardinality (not DOUBLE, not sketch
// bytes); COUNTIF/APPROX_COUNT_DISTINCT yield INT64 regardless of child type;
// sketch init/merge_partial yield serialized VARCHAR; array-valued aggregates
// declare ARRAY; child-typed aggregates (SUM/MIN/MAX/PERCENTILE_DISC) still
// follow their child.
TEST(ExpressionTest, AggregateResultTypeFollowsCanonicalTable) {
  Schema schema;
  const Expression i64_child = ConstantValueExp(Value(int64_t{7}));
  const Expression str_child = ConstantValueExp(Value(std::string("x")));
  const auto tag_of = [&schema](AggregationType t, const Expression& child) {
    return AggregateExpressionExp(t, child)->ResultType(schema).GetType();
  };
  for (const AggregationType t :
       {AggregationType::kCount, AggregationType::kCountIf,
        AggregationType::kRegrCount, AggregationType::kApproxCountDistinct,
        AggregationType::kHllMerge}) {
    EXPECT_EQ(tag_of(t, str_child), TypeTag::kBigInt)
        << "aggregate type " << static_cast<int>(t);
  }
  for (const AggregationType t :
       {AggregationType::kAvg, AggregationType::kVarSamp,
        AggregationType::kStddevPop, AggregationType::kCorr,
        AggregationType::kPercentileCont, AggregationType::kRegrR2}) {
    EXPECT_EQ(tag_of(t, i64_child), TypeTag::kDouble)
        << "aggregate type " << static_cast<int>(t);
  }
  for (const AggregationType t :
       {AggregationType::kHllInit, AggregationType::kHllMergePartial,
        AggregationType::kKllMergePartial, AggregationType::kStringAgg}) {
    EXPECT_EQ(tag_of(t, str_child), TypeTag::kVarChar)
        << "aggregate type " << static_cast<int>(t);
  }
  for (const AggregationType t :
       {AggregationType::kArrayAgg, AggregationType::kArrayConcatAgg,
        AggregationType::kElementwiseSum, AggregationType::kApproxQuantiles,
        AggregationType::kApproxTopCount, AggregationType::kApproxTopSum}) {
    EXPECT_EQ(tag_of(t, i64_child), TypeTag::kArray)
        << "aggregate type " << static_cast<int>(t);
  }
  EXPECT_EQ(tag_of(AggregationType::kSum, i64_child), TypeTag::kBigInt);
  EXPECT_EQ(tag_of(AggregationType::kMin, str_child), TypeTag::kVarChar);
  EXPECT_EQ(tag_of(AggregationType::kPercentileDisc, i64_child),
            TypeTag::kBigInt);
  EXPECT_EQ(AggregateExpressionExp(AggregationType::kHllMerge, str_child)
                ->ResultType(schema, schema)
                .GetType(),
            TypeTag::kBigInt);
}

TEST(ExpressionTest, AggregateExpression_ToString_RendersSqlSyntax) {
  Row dummy({});
  Schema dummy_schema;
  Expression count_all =
      AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("*"));
  Expression count_col =
      AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("col"));
  Expression sum_col =
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("col"));
  Expression avg_col =
      AggregateExpressionExp(AggregationType::kAvg, ColumnValueExp("col"));
  Expression min_col =
      AggregateExpressionExp(AggregationType::kMin, ColumnValueExp("col"));
  Expression max_col =
      AggregateExpressionExp(AggregationType::kMax, ColumnValueExp("col"));

  ASSERT_EQ(count_all->ToString(), "COUNT(*)");
  ASSERT_EQ(count_col->ToString(), "COUNT(col)");
  ASSERT_EQ(sum_col->ToString(), "SUM(col)");
  ASSERT_EQ(avg_col->ToString(), "AVG(col)");
  ASSERT_EQ(min_col->ToString(), "MIN(col)");
  ASSERT_EQ(max_col->ToString(), "MAX(col)");
}

TEST(ExpressionTest, AggregateExpression_TouchedColumns_ChildlessIsEmpty) {
  // COUNT(*) built without a child (the childless form used by Cascades
  // rule construction) must not dereference null in TouchedColumns.
  Expression count_star = std::make_shared<AggregateExpression>(
      AggregationType::kCount, nullptr, false);
  EXPECT_TRUE(count_star->TouchedColumns().empty());

  Expression count_star_distinct = std::make_shared<AggregateExpression>(
      AggregationType::kCount, nullptr, true);
  EXPECT_TRUE(count_star_distinct->TouchedColumns().empty());
}

TEST(ExpressionTest, CaseExpression_Evaluate_EvaluatesMatchingBranchOrElse) {
  Row dummy({});
  Schema dummy_schema;
  Expression case_exp_true =
      CaseExpressionExp({{BinaryExpressionExp(ConstantValueExp(Value(1)),
                                              BinaryOperation::kEquals,
                                              ConstantValueExp(Value(1))),
                          ConstantValueExp(Value("one"))},
                         {BinaryExpressionExp(ConstantValueExp(Value(2)),
                                              BinaryOperation::kEquals,
                                              ConstantValueExp(Value(1))),
                          ConstantValueExp(Value("two"))}},
                        ConstantValueExp(Value("other")));

  Expression case_exp_false =
      CaseExpressionExp({{BinaryExpressionExp(ConstantValueExp(Value(2)),
                                              BinaryOperation::kEquals,
                                              ConstantValueExp(Value(1))),
                          ConstantValueExp(Value("one"))},
                         {BinaryExpressionExp(ConstantValueExp(Value(2)),
                                              BinaryOperation::kEquals,
                                              ConstantValueExp(Value(1))),
                          ConstantValueExp(Value("two"))}},
                        ConstantValueExp(Value("other")));

  ASSERT_EQ(case_exp_true->Evaluate(dummy, dummy_schema), Value("one"));
  ASSERT_EQ(case_exp_false->Evaluate(dummy, dummy_schema), Value("other"));
}

TEST(ExpressionTest, InExpression_Evaluate_ReturnsTrueIfContained) {
  Row dummy({});
  Schema dummy_schema;
  Expression in_exp_true =
      InExpressionExp(ConstantValueExp(Value(1)),
                      {ConstantValueExp(Value(1)), ConstantValueExp(Value(2)),
                       ConstantValueExp(Value(3))});
  Expression in_exp_false =
      InExpressionExp(ConstantValueExp(Value(4)),
                      {ConstantValueExp(Value(1)), ConstantValueExp(Value(2)),
                       ConstantValueExp(Value(3))});

  ASSERT_EQ(in_exp_true->Evaluate(dummy, dummy_schema), Value(true));
  ASSERT_EQ(in_exp_false->Evaluate(dummy, dummy_schema), Value(false));
}

TEST(ExpressionTest, BinaryExpression_WithNestedExpressions_ComputesCorrectly) {
  Row dummy({});
  Schema dummy_schema;

  Expression nested_product = BinaryExpressionExp(
      BinaryExpressionExp(ConstantValueExp(Value(1)), BinaryOperation::kAdd,
                          ConstantValueExp(Value(2))),
      BinaryOperation::kMultiply, ConstantValueExp(Value(3)));
  ASSERT_EQ(nested_product->Evaluate(dummy, dummy_schema), Value(9));

  Expression exp2 =
      BinaryExpressionExp(ConstantValueExp(Value(1)), BinaryOperation::kAdd,
                          BinaryExpressionExp(ConstantValueExp(Value(2)),
                                              BinaryOperation::kMultiply,
                                              ConstantValueExp(Value(3))));
  ASSERT_EQ(exp2->Evaluate(dummy, dummy_schema), Value(7));

  Expression exp3 = BinaryExpressionExp(
      BinaryExpressionExp(ConstantValueExp(Value(1)), BinaryOperation::kAnd,
                          ConstantValueExp(Value(0))),
      BinaryOperation::kOr, ConstantValueExp(Value(1)));
  ASSERT_EQ(exp3->Evaluate(dummy, dummy_schema), Value(true));

  Expression exp4 = BinaryExpressionExp(
      ConstantValueExp(Value(1)), BinaryOperation::kAnd,
      BinaryExpressionExp(ConstantValueExp(Value(0)), BinaryOperation::kOr,
                          ConstantValueExp(Value(1))));
  ASSERT_EQ(exp4->Evaluate(dummy, dummy_schema), Value(true));

  Expression exp5 = BinaryExpressionExp(
      BinaryExpressionExp(
          BinaryExpressionExp(BinaryExpressionExp(ConstantValueExp(Value(1)),
                                                  BinaryOperation::kAdd,
                                                  ConstantValueExp(Value(2))),
                              BinaryOperation::kMultiply,
                              ConstantValueExp(Value(3))),
          BinaryOperation::kSubtract,
          BinaryExpressionExp(ConstantValueExp(Value(4)),
                              BinaryOperation::kDivide,
                              ConstantValueExp(Value(2)))),
      BinaryOperation::kGreaterThan, ConstantValueExp(Value(5)));
  ASSERT_EQ(exp5->Evaluate(dummy, dummy_schema), Value(true));
}

TEST(ExpressionTest,
     BinaryExpression_WithNullOperands_FollowsThreeValuedLogic) {
  const Row row;
  const Schema schema;
  const Expression null_value = ConstantValueExp(Value());
  const Expression true_value = ConstantValueExp(Value(1));
  const Expression false_value = ConstantValueExp(Value(0));

  EXPECT_EQ(BinaryExpressionExp(null_value, BinaryOperation::kAnd, false_value)
                ->Evaluate(row, schema),
            Value(false));
  EXPECT_TRUE(BinaryExpressionExp(null_value, BinaryOperation::kAnd, true_value)
                  ->Evaluate(row, schema)
                  .IsNull());
  EXPECT_EQ(BinaryExpressionExp(null_value, BinaryOperation::kOr, true_value)
                ->Evaluate(row, schema),
            Value(true));
  EXPECT_TRUE(BinaryExpressionExp(null_value, BinaryOperation::kOr, false_value)
                  ->Evaluate(row, schema)
                  .IsNull());
  EXPECT_TRUE(BinaryExpressionExp(null_value, BinaryOperation::kEquals,
                                  ConstantValueExp(Value(1)))
                  ->Evaluate(row, schema)
                  .IsNull());
}

TEST(ExpressionTest, BinaryExpression_ArithmeticWithNull_PropagatesNull) {
  const Row row;
  const Schema schema;
  const Expression null_value = ConstantValueExp(Value());
  const Expression one = ConstantValueExp(Value(1));

  for (const BinaryOperation op :
       {BinaryOperation::kAdd, BinaryOperation::kSubtract,
        BinaryOperation::kMultiply, BinaryOperation::kDivide,
        BinaryOperation::kModulo}) {
    const Value result =
        BinaryExpressionExp(null_value, op, one)->Evaluate(row, schema);
    EXPECT_TRUE(result.IsNull()) << "op " << static_cast<int>(op);
  }
  for (const BinaryOperation op :
       {BinaryOperation::kLessThan, BinaryOperation::kLessThanEquals,
        BinaryOperation::kGreaterThan, BinaryOperation::kGreaterThanEquals}) {
    const Value result =
        BinaryExpressionExp(null_value, op, one)->Evaluate(row, schema);
    EXPECT_TRUE(result.IsNull()) << "op " << static_cast<int>(op);
  }
  const Value neg = UnaryExpressionExp(null_value, UnaryOperation::kMinus)
                        ->Evaluate(row, schema);
  EXPECT_TRUE(neg.IsNull());
}

TEST(ExpressionTest,
     BinaryExpression_WithMixedNumericTypes_InfersTypeAndComputes) {
  const Schema schema("numbers", {Column("integer", ValueType::kInt64),
                                  Column("floating", ValueType::kDouble)});
  const Row row({Value(2), Value(0.5)});
  const Expression expression =
      BinaryExpressionExp(ColumnValueExp("integer"), BinaryOperation::kAdd,
                          ColumnValueExp("floating"));

  const Value result = expression->Evaluate(row, schema);

  ASSERT_EQ(result.type, ValueType::kDouble);
  EXPECT_DOUBLE_EQ(result.value.double_value, 2.5);
  EXPECT_EQ(expression->ResultType(schema).GetType(), TypeTag::kDouble);
}

TEST(ExpressionTest, FunctionCall_WithTpchScalarFunctions_EvaluatesCorrectly) {
  const Row row;
  const Schema schema;
  const Expression date_add =
      FunctionCallExp("date_add", {ConstantValueExp(Value("1994-01-01")),
                                   IntervalExpressionExp(1, "year")});
  const Expression date_sub =
      FunctionCallExp("date_sub", {ConstantValueExp(Value("1998-12-01")),
                                   IntervalExpressionExp(74, "day")});
  const Expression substring = FunctionCallExp(
      "substr", {ConstantValueExp(Value("19-555-0100")),
                 ConstantValueExp(Value(1)), ConstantValueExp(Value(2))});
  const Expression year =
      FunctionCallExp("extract_year", {ConstantValueExp(Value("1996-07-15"))});

  EXPECT_EQ(date_add->Evaluate(row, schema), Value("1995-01-01"));
  EXPECT_EQ(date_sub->Evaluate(row, schema), Value("1998-09-18"));
  EXPECT_EQ(substring->Evaluate(row, schema), Value("19"));
  EXPECT_EQ(year->Evaluate(row, schema), Value(1996));
  EXPECT_EQ(date_add->ResultType(schema).GetType(), TypeTag::kVarChar);
  EXPECT_EQ(year->ResultType(schema).GetType(), TypeTag::kBigInt);
}

namespace {

class BareExpression : public ExpressionBase {
 public:
  using ExpressionBase::Evaluate;
  using ExpressionBase::ResultType;
  [[nodiscard]] TypeTag NodeKind() const override {
    return TypeTag::kConstantValue;
  }
  [[nodiscard]] Value Evaluate(const Row& /*row*/,
                               const Schema& /*schema*/) const override {
    return Value(1);
  }
  [[nodiscard]] std::string ToString() const override { return "bare"; }
  void Dump(std::ostream& o) const override { o << "bare"; }
};

}  // namespace

TEST(ExpressionTest,
     QueryExpression_Inspect_ReturnsTypeStringAndTouchedColumns) {
  std::shared_ptr<SelectStatement> no_query;
  Expression test = ColumnValueExp("x");
  Expression exists = QueryExpressionExp(no_query, test, true, false);
  Expression not_exists = QueryExpressionExp(no_query, test, true, true);
  Expression in = QueryExpressionExp(no_query, test, false, false);
  Expression not_in = QueryExpressionExp(no_query, test, false, true);
  Expression scalar = QueryExpressionExp(no_query, nullptr, false, false);

  EXPECT_EQ(exists->Type(), TypeTag::kQueryExp);
  EXPECT_EQ(exists->ToString(), "EXISTS(...)");
  EXPECT_EQ(not_exists->ToString(), "NOT EXISTS(...)");
  EXPECT_EQ(in->ToString(), "x IN(...)");
  EXPECT_EQ(not_in->ToString(), "x NOT IN(...)");
  EXPECT_EQ(scalar->ToString(), "SCALAR_SUBQUERY(...)");

  ASSERT_EQ(exists->TouchedColumns().size(), 1);
  EXPECT_EQ(scalar->TouchedColumns().size(), 0);

  const auto& query = exists->AsQueryExpression();
  EXPECT_EQ(query.Test()->Type(), TypeTag::kColumnValue);
  EXPECT_TRUE(query.Exists());
  EXPECT_FALSE(query.Negated());
  EXPECT_EQ(not_exists->AsQueryExpression().Negated(), true);
}

TEST(ExpressionTest,
     QueryExpression_EvaluateWithoutContext_ThrowsRuntimeError) {
  Row row;
  Schema schema;
  Expression scalar = QueryExpressionExp(std::shared_ptr<SelectStatement>(),
                                         ColumnValueExp("x"));

  EXPECT_THROW(static_cast<void>(scalar->Evaluate(row, schema)),
               std::runtime_error);

  std::ostringstream oss;
  scalar->Dump(oss);
  EXPECT_EQ(oss.str(), "x IN(...)");
}

TEST(ExpressionTest, AggregateExpression_EvaluateDirectly_ThrowsRuntimeError) {
  Schema schema("s", {Column("amount", ValueType::kInt64),
                      Column("rate", ValueType::kDouble)});
  Row row({Value(10), Value(0.5)});
  Expression count =
      AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("amount"));
  Expression avg =
      AggregateExpressionExp(AggregationType::kAvg, ColumnValueExp("rate"));
  Expression sum =
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("amount"));
  Expression min =
      AggregateExpressionExp(AggregationType::kMin, ColumnValueExp("rate"));
  Expression max =
      AggregateExpressionExp(AggregationType::kMax, ColumnValueExp("amount"));

  EXPECT_EQ(count->ResultType(schema).GetType(), TypeTag::kBigInt);
  EXPECT_EQ(avg->ResultType(schema).GetType(), TypeTag::kDouble);
  EXPECT_EQ(sum->ResultType(schema).GetType(), TypeTag::kBigInt);
  EXPECT_EQ(min->ResultType(schema).GetType(), TypeTag::kDouble);
  EXPECT_EQ(max->ResultType(schema).GetType(), TypeTag::kBigInt);
  EXPECT_EQ(count->ResultType(schema, schema).GetType(), TypeTag::kBigInt);
  EXPECT_EQ(avg->ResultType(schema, schema).GetType(), TypeTag::kDouble);

  // Direct evaluation of a non-scalar expression surfaces a runtime_error
  // through the throwing Evaluate wrapper.
  EXPECT_THROW(static_cast<void>(count->Evaluate(row, schema)),
               std::runtime_error);
  EXPECT_EQ(count->ToString(), "COUNT(amount)");
  EXPECT_EQ(AggregateExpressionExp(AggregationType::kCount,
                                   ColumnValueExp("amount"), true)
                ->ToString(),
            "COUNT(DISTINCT amount)");
  EXPECT_EQ(count->TouchedColumns().size(), 1);

  const auto& aggregate = count->AsAggregateExpression();
  EXPECT_EQ(aggregate.GetType(), AggregationType::kCount);
  EXPECT_EQ(aggregate.Child()->Type(), TypeTag::kColumnValue);
  EXPECT_FALSE(aggregate.Distinct());

  std::ostringstream oss;
  count->Dump(oss);
  EXPECT_EQ(oss.str(), "COUNT(amount)");
}

TEST(ExpressionTest,
     CaseExpression_WithNullConditionOrMissingElse_ReturnsNullOrElse) {
  Schema schema("s", {Column("v", ValueType::kInt64)});
  Row row({Value(5)});
  Expression no_else = CaseExpressionExp(
      {{BinaryExpressionExp(ColumnValueExp("v"), BinaryOperation::kEquals,
                            ConstantValueExp(Value(1))),
        ConstantValueExp(Value("one"))}},
      nullptr);
  Expression null_condition = CaseExpressionExp(
      {{ConstantValueExp(Value()), ConstantValueExp(Value("matched"))}},
      ConstantValueExp(Value("else")));

  EXPECT_TRUE(no_else->Evaluate(row, schema).IsNull());
  EXPECT_EQ(null_condition->Evaluate(&row, schema, nullptr, schema),
            Value("else"));
  EXPECT_EQ(null_condition->Evaluate(row, schema), Value("else"));
}

TEST(ExpressionTest, CaseExpression_ResultType_InfersCorrectType) {
  Schema schema;
  Expression with_when = CaseExpressionExp(
      {{ConstantValueExp(Value(1)), ConstantValueExp(Value(1))}},
      ConstantValueExp(Value(2)));
  Expression no_when_no_else = CaseExpressionExp({}, nullptr);

  EXPECT_EQ(with_when->ResultType(schema).GetType(), TypeTag::kBigInt);
  EXPECT_EQ(with_when->ResultType(schema, schema).GetType(), TypeTag::kBigInt);
  EXPECT_EQ(no_when_no_else->ResultType(schema).GetType(), TypeTag::kInvalid);
  EXPECT_EQ(no_when_no_else->ResultType(schema, schema).GetType(),
            TypeTag::kInvalid);
}

TEST(ExpressionTest, CaseResultTypeIgnoresOnlyLiteralNullBranches) {
  const Schema schema("", {Column("k", ValueType::kDouble)});
  const auto yes = ConstantValueExp(Value(true));
  const auto null = ConstantValueExp(Value());
  const auto number = ColumnValueExp("k");
  for (const auto& expression :
       {CaseExpressionExp({{yes, number}}, null),
        CaseExpressionExp({{yes, null}}, number),
        CaseExpressionExp({{yes, null}, {yes, number}}, nullptr)}) {
    EXPECT_EQ(expression->ResultType(schema).GetType(), TypeTag::kDouble);
    EXPECT_EQ(expression->ResultType(schema, Schema()).GetType(),
              TypeTag::kDouble);
  }
  const auto parameter = std::make_shared<ParameterSlot>(0, Value());
  const auto parameter_case = CaseExpressionExp({{yes, number}}, parameter);
  EXPECT_EQ(parameter_case->ResultType(schema).GetType(), TypeTag::kDouble);
  parameter->Bind(Value("text"));
  EXPECT_EQ(parameter_case->ResultType(schema).GetType(), TypeTag::kInvalid);
  EXPECT_EQ(
      CaseExpressionExp({{yes, null}}, null)->ResultType(schema).GetType(),
      TypeTag::kInvalid);
  EXPECT_EQ(CaseExpressionExp({{yes, number}}, ConstantValueExp(Value(0)))
                ->ResultType(schema)
                .GetType(),
            TypeTag::kDouble);
}

TEST(ExpressionTest, CaseExpression_Inspect_ReturnsTouchedColumnsAndString) {
  Row row;
  Schema schema;
  Expression case_exp = CaseExpressionExp(
      {{ColumnValueExp("a"), ColumnValueExp("b")}}, ColumnValueExp("c"));

  EXPECT_EQ(case_exp->Type(), TypeTag::kCaseExp);
  EXPECT_EQ(case_exp->TouchedColumns().size(), 3);
  EXPECT_EQ(case_exp->ToString(), "CASE WHEN a THEN b ELSE c END");

  std::ostringstream oss;
  case_exp->Dump(oss);
  EXPECT_EQ(oss.str(), "CASE WHEN a THEN b ELSE c END");
}

TEST(ExpressionTest, CaseExpression_NullClauseNodesDoNotCrash) {
  Schema schema("s", {Column("v", ValueType::kInt64)});
  Row row({Value(5)});
  const auto truthy = ConstantValueExp(Value(true));
  const auto value = ConstantValueExp(Value(7));

  // Damaged tree: null WHEN condition, null THEN expression.
  Expression damaged = CaseExpressionExp(
      {{nullptr, value}, {truthy, nullptr}, {nullptr, nullptr}}, value);

  EXPECT_NO_THROW(static_cast<void>(damaged->TouchedColumns()));
  EXPECT_NO_THROW(static_cast<void>(damaged->ToString()));
  EXPECT_EQ(damaged->ToString(),
            "CASE WHEN <null> THEN 7 WHEN 1 THEN <null> WHEN <null> THEN "
            "<null> ELSE 7 END");
  // Clause 2's condition is true but its THEN is missing -> NULL result.
  EXPECT_TRUE(damaged->Evaluate(row, schema).IsNull());
  EXPECT_EQ(damaged->ResultType(schema).GetType(), TypeTag::kBigInt);
  EXPECT_EQ(damaged->ResultType(schema, schema).GetType(), TypeTag::kBigInt);

  // A true condition with a missing THEN yields NULL, not the ELSE branch.
  Expression missing_then = CaseExpressionExp({{truthy, nullptr}}, value);
  EXPECT_TRUE(missing_then->Evaluate(row, schema).IsNull());

  // All branches damaged: type is invalid, evaluation falls through to ELSE.
  Expression all_damaged = CaseExpressionExp({{nullptr, nullptr}}, nullptr);
  EXPECT_EQ(all_damaged->ResultType(schema).GetType(), TypeTag::kInvalid);
  EXPECT_TRUE(all_damaged->Evaluate(row, schema).IsNull());
}

TEST(ExpressionTest,
     IntervalExpression_EvaluateAndToString_ReturnsFormattedInterval) {
  Row row;
  Schema schema;
  Expression interval = IntervalExpressionExp(3, "day");

  EXPECT_EQ(interval->Type(), TypeTag::kIntervalExp);
  EXPECT_EQ(interval->Evaluate(row, schema),
            Value::Interval(IntervalValue{.days = 3}));
  EXPECT_EQ(interval->Evaluate(&row, schema, &row, schema),
            Value::Interval(IntervalValue{.days = 3}));
  EXPECT_EQ(interval->ResultType(schema).GetType(), TypeTag::kInterval);
  EXPECT_EQ(interval->ResultType(schema, schema).GetType(), TypeTag::kInterval);
  // T2105: the numeric spelling round-trips (was the canonical "0-0 3 0:0:0").
  EXPECT_EQ(interval->ToString(), "INTERVAL 3 day");

  std::ostringstream oss;
  interval->Dump(oss);
  EXPECT_EQ(oss.str(), "INTERVAL 3 day");

  const auto& interval_expression = interval->AsIntervalExpression();
  EXPECT_EQ(interval_expression.Amount(), 3);
  EXPECT_EQ(interval_expression.Unit(), "day");
}

TEST(ExpressionTest, InExpression_WithNullValues_FollowsThreeValuedLogic) {
  Row row;
  Schema schema;
  Expression child_null =
      InExpressionExp(ConstantValueExp(Value()),
                      {ConstantValueExp(Value(1)), ConstantValueExp(Value(2))});
  Expression candidate_null =
      InExpressionExp(ConstantValueExp(Value(3)),
                      {ConstantValueExp(Value()), ConstantValueExp(Value(2))});
  Expression candidate_null_match =
      InExpressionExp(ConstantValueExp(Value(2)),
                      {ConstantValueExp(Value()), ConstantValueExp(Value(2))});

  EXPECT_TRUE(child_null->Evaluate(row, schema).IsNull());
  EXPECT_TRUE(candidate_null->Evaluate(row, schema).IsNull());
  EXPECT_EQ(candidate_null_match->Evaluate(row, schema), Value(true));
  EXPECT_TRUE(
      InExpressionExp(ConstantValueExp(Value(3)), {ConstantValueExp(Value())})
          ->Evaluate(&row, schema, &row, schema)
          .IsNull());
  EXPECT_EQ(
      InExpressionExp(ConstantValueExp(Value(1)), {ConstantValueExp(Value(1))})
          ->Evaluate(&row, schema, &row, schema),
      Value(true));

  const Value struct_probe =
      Value::Struct({{"f1", Value(int64_t{1})}, {"f2", Value()}});
  const Expression struct_miss = InExpressionExp(
      ConstantValueExp(struct_probe),
      {ConstantValueExp(Value::Struct(
           {{"f1", Value(int64_t{1})}, {"f2", Value(int64_t{1})}})),
       ConstantValueExp(Value::Struct(
           {{"f1", Value(int64_t{2})}, {"f2", Value(int64_t{1})}}))});
  const Expression struct_match = InExpressionExp(
      ConstantValueExp(struct_probe),
      {ConstantValueExp(
          Value::Struct({{"f1", Value(int64_t{1})}, {"f2", Value()}}))});
  EXPECT_TRUE(struct_miss->Evaluate(row, schema).IsNull());
  EXPECT_TRUE(struct_match->Evaluate(row, schema).IsNull());
  EXPECT_EQ(EvaluateBinary(BinaryOperation::kEquals,
                           Value(std::string(R"json({"f1":1,"f2":20})json")),
                           Value(std::string(R"json({"f1":1,"f2":10})json"))),
            Value(false));
}

TEST(ExpressionTest, InExpression_Inspect_ReturnsStringAndResultType) {
  Row row;
  Schema schema;
  Expression in =
      InExpressionExp(ColumnValueExp("x"),
                      {ConstantValueExp(Value(1)), ConstantValueExp(Value(2))});

  EXPECT_EQ(in->Type(), TypeTag::kInExp);
  EXPECT_EQ(in->ToString(), "x IN (1, 2)");
  EXPECT_EQ(in->ResultType(schema).GetType(), TypeTag::kBigInt);
  EXPECT_EQ(in->ResultType(schema, schema).GetType(), TypeTag::kBigInt);
  EXPECT_EQ(in->TouchedColumns().size(), 1);

  std::ostringstream oss;
  in->Dump(oss);
  EXPECT_EQ(oss.str(), "x IN (1, 2)");
}

// Plain VARCHAR comparisons use pure byte order (U3); explicit zone offsets
// are converted to UTC when comparing a typed TIMESTAMP against a string.
TEST(ExpressionTest, TimestampStringComparisonAppliesZoneOffsets) {
  const Value ts_2021_utc = Value::Timestamp(
      {.seconds = ParseDateDays("2021-01-01") * kSecondsPerDay});
  const Value ts_2020_1830 = Value::Timestamp(
      {.seconds = (ParseDateDays("2020-12-31") * kSecondsPerDay) +
                  (18 * 3600LL) + (30 * 60LL)});
  const Value ts_2021_0800 = Value::Timestamp(
      {.seconds =
           (ParseDateDays("2021-01-01") * kSecondsPerDay) + (8 * 3600LL)});

  EXPECT_EQ(EvaluateBinary(BinaryOperation::kEquals,
                           Value(std::string("2021-01-01 00:00:00+05:30")),
                           Value(std::string("2020-12-31 18:30:00Z"))),
            Value(false));
  EXPECT_EQ(EvaluateBinary(BinaryOperation::kEquals,
                           Value(std::string("2021-01-01 00:00:00-08:00")),
                           Value(std::string("2021-01-01 08:00:00Z"))),
            Value(false));
  // 00:00+05:30 happens 5.5h BEFORE 00:00Z.
  EXPECT_EQ(EvaluateBinary(BinaryOperation::kEquals,
                           Value(std::string("2021-01-01 00:00:00+05:30")),
                           ts_2021_utc),
            Value(false));
  EXPECT_EQ(EvaluateBinary(BinaryOperation::kEquals,
                           Value(std::string("2021-01-01 00:00:00+05:30")),
                           ts_2020_1830),
            Value(true));
  EXPECT_EQ(EvaluateBinary(BinaryOperation::kLessThan,
                           Value(std::string("2021-01-01 00:00:00+05:30")),
                           ts_2021_utc),
            Value(true));
  // A negative offset shifts the other way.
  EXPECT_EQ(EvaluateBinary(BinaryOperation::kEquals,
                           Value(std::string("2021-01-01 00:00:00-08:00")),
                           ts_2021_0800),
            Value(true));
  EXPECT_EQ(EvaluateBinary(BinaryOperation::kGreaterThan, ts_2021_0800,
                           Value(std::string("2021-01-01 00:00:00+05:30"))),
            Value(true));
}

TEST(ExpressionTest, EvaluateBinary_WithBooleanLogic_FollowsThreeValuedLogic) {
  const Value vtrue(1);
  const Value vfalse(0);
  const Value vnull;

  EXPECT_EQ(EvaluateBinary(BinaryOperation::kAnd, vtrue, vtrue), Value(true));
  EXPECT_EQ(EvaluateBinary(BinaryOperation::kAnd, vfalse, vnull), Value(false));
  EXPECT_TRUE(EvaluateBinary(BinaryOperation::kAnd, vnull, vtrue).IsNull());
  EXPECT_EQ(EvaluateBinary(BinaryOperation::kOr, vnull, vtrue), Value(true));
  EXPECT_TRUE(EvaluateBinary(BinaryOperation::kOr, vnull, vfalse).IsNull());
  EXPECT_EQ(EvaluateBinary(BinaryOperation::kOr, vfalse, vfalse), Value(false));
  EXPECT_TRUE(EvaluateBinary(BinaryOperation::kXor, vnull, vtrue).IsNull());
  EXPECT_EQ(EvaluateBinary(BinaryOperation::kXor, vtrue, vfalse), Value(true));
  EXPECT_EQ(EvaluateBinary(BinaryOperation::kXor, vtrue, vtrue), Value(false));
}

TEST(ExpressionTest, EvaluateBinary_WithLikePattern_MatchesCorrectly) {
  EXPECT_EQ(EvaluateBinary(BinaryOperation::kLike, Value("hello"), Value("h%")),
            Value(true));
  EXPECT_EQ(
      EvaluateBinary(BinaryOperation::kLike, Value("hello"), Value("h_llo")),
      Value(true));
  EXPECT_EQ(
      EvaluateBinary(BinaryOperation::kLike, Value("hello"), Value("h%o")),
      Value(true));
  EXPECT_EQ(EvaluateBinary(BinaryOperation::kLike, Value("hello"), Value("H%")),
            Value(false));
  EXPECT_EQ(
      EvaluateBinary(BinaryOperation::kNotLike, Value("hello"), Value("z%")),
      Value(true));
  EXPECT_EQ(EvaluateBinary(BinaryOperation::kLike, Value("abc"), Value("abc")),
            Value(true));
  EXPECT_EQ(EvaluateBinary(BinaryOperation::kLike, Value("abc"), Value("%")),
            Value(true));
  EXPECT_TRUE(EvaluateBinary(BinaryOperation::kLike, Value("a"), Value("%b"))
                  .Truthy() == false);
}

TEST(ExpressionTest, EvaluateBinary_WithInvalidOperands_ThrowsOrReturnsNull) {
  EXPECT_THROW(std::ignore = EvaluateBinary(BinaryOperation::kLike, Value(1),
                                            Value("a%")),
               std::runtime_error);
  EXPECT_THROW(std::ignore =
                   EvaluateBinary(BinaryOperation::kLike, Value("a"), Value(1)),
               std::runtime_error);
  EXPECT_THROW(
      std::ignore = EvaluateBinary(BinaryOperation::kAdd, Value(1), Value("a")),
      std::runtime_error);
  EXPECT_TRUE(
      EvaluateBinary(BinaryOperation::kAdd, Value(1), Value()).IsNull());
}

TEST(ExpressionTest, EvaluateBinary_WithMixedNumeric_ComputesCorrectly) {
  const Value int_val(10);
  const Value double_val(2.5);

  EXPECT_DOUBLE_EQ(EvaluateBinary(BinaryOperation::kAdd, int_val, double_val)
                       .value.double_value,
                   12.5);
  EXPECT_DOUBLE_EQ(
      EvaluateBinary(BinaryOperation::kSubtract, int_val, double_val)
          .value.double_value,
      7.5);
  EXPECT_DOUBLE_EQ(
      EvaluateBinary(BinaryOperation::kMultiply, double_val, int_val)
          .value.double_value,
      25.0);
  EXPECT_DOUBLE_EQ(EvaluateBinary(BinaryOperation::kDivide, int_val, double_val)
                       .value.double_value,
                   4.0);
  EXPECT_DOUBLE_EQ(EvaluateBinary(BinaryOperation::kModulo, int_val, double_val)
                       .value.double_value,
                   0.0);
  EXPECT_EQ(EvaluateBinary(BinaryOperation::kEquals, int_val, double_val),
            Value(false));
  EXPECT_EQ(EvaluateBinary(BinaryOperation::kNotEquals, int_val, double_val),
            Value(true));
  EXPECT_EQ(EvaluateBinary(BinaryOperation::kLessThan, int_val, double_val),
            Value(false));
  EXPECT_EQ(
      EvaluateBinary(BinaryOperation::kLessThanEquals, int_val, double_val),
      Value(false));
  EXPECT_EQ(EvaluateBinary(BinaryOperation::kGreaterThan, int_val, double_val),
            Value(true));
  EXPECT_EQ(
      EvaluateBinary(BinaryOperation::kGreaterThanEquals, int_val, double_val),
      Value(true));
}

TEST(ExpressionTest, BinaryExpression_ResultType_InfersCorrectType) {
  Schema int_schema(
      "s", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  Schema double_schema(
      "s", {Column("a", ValueType::kDouble), Column("b", ValueType::kInt64)});
  Schema varchar_schema("s", {Column("a", ValueType::kVarChar),
                              Column("b", ValueType::kVarChar)});
  Expression add = BinaryExpressionExp(
      ColumnValueExp("a"), BinaryOperation::kAdd, ColumnValueExp("b"));

  EXPECT_EQ(add->ResultType(int_schema).GetType(), TypeTag::kBigInt);
  EXPECT_EQ(add->ResultType(double_schema).GetType(), TypeTag::kDouble);
  EXPECT_EQ(BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kAdd,
                                ColumnValueExp("b"))
                ->ResultType(varchar_schema)
                .GetType(),
            TypeTag::kVarChar);
  EXPECT_EQ(BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kEquals,
                                ColumnValueExp("b"))
                ->ResultType(int_schema)
                .GetType(),
            TypeTag::kBigInt);
  EXPECT_EQ(BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kLike,
                                ColumnValueExp("b"))
                ->ResultType(varchar_schema)
                .GetType(),
            TypeTag::kBigInt);
  EXPECT_EQ(BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kAnd,
                                ColumnValueExp("b"))
                ->ResultType(int_schema)
                .GetType(),
            TypeTag::kBigInt);
  EXPECT_EQ(add->ResultType(int_schema, int_schema).GetType(),
            TypeTag::kBigInt);
}

TEST(ExpressionTest,
     BinaryExpression_EvaluateWithTwoSchemas_ResolvesBothSchemas) {
  Schema left_schema("l", {Column("a", ValueType::kInt64)});
  Schema right_schema("r", {Column("b", ValueType::kInt64)});
  Row left_row({Value(1)});
  Row right_row({Value(2)});
  Expression expr = BinaryExpressionExp(
      ColumnValueExp("a"), BinaryOperation::kAdd, ColumnValueExp("b"));

  EXPECT_EQ(expr->Evaluate(&left_row, left_schema, &right_row, right_schema),
            Value(3));
  EXPECT_EQ(expr->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(expr->TouchedColumns().size(), 2);
  EXPECT_EQ(expr->ToString(), "(a + b)");

  std::ostringstream oss;
  expr->Dump(oss);
  EXPECT_EQ(oss.str(), "(a + b)");
}

TEST(ExpressionTest, FunctionCall_CoalesceAndConcat_EvaluatesCorrectly) {
  Row row;
  Schema schema;
  Expression coalesce = FunctionCallExp(
      "coalesce", {ConstantValueExp(Value()), ConstantValueExp(Value("b")),
                   ConstantValueExp(Value(3))});
  Expression all_null = FunctionCallExp(
      "coalesce", {ConstantValueExp(Value()), ConstantValueExp(Value())});
  Expression concat = FunctionCallExp(
      "concat", {ConstantValueExp(Value("a")), ConstantValueExp(Value("b")),
                 ConstantValueExp(Value("c"))});
  Expression concat_null = FunctionCallExp(
      "concat", {ConstantValueExp(Value("a")), ConstantValueExp(Value())});

  EXPECT_EQ(coalesce->TryEvaluate(row, schema).GetStatus(),
            Status::kInvalidArgument);
  EXPECT_TRUE(all_null->Evaluate(row, schema).IsNull());
  EXPECT_EQ(concat->Evaluate(row, schema), Value("abc"));
  EXPECT_TRUE(concat_null->Evaluate(row, schema).IsNull());
  // GoogleSQL implicitly casts scalar arguments to STRING (same as the batch
  // evaluator): the AST must agree with SELECT / INSERT ... VALUES.
  EXPECT_EQ(FunctionCallExp("concat", {ConstantValueExp(Value(1)),
                                       ConstantValueExp(Value("a"))})
                ->Evaluate(row, schema),
            Value("1a"));
}

TEST(ExpressionTest, FunctionCall_Substr_EvaluatesCorrectly) {
  Row row;
  Schema schema;
  Expression substr2 = FunctionCallExp(
      "substr", {ConstantValueExp(Value("hello")), ConstantValueExp(Value(2))});
  Expression substring3 = FunctionCallExp(
      "substring", {ConstantValueExp(Value("hello")),
                    ConstantValueExp(Value(2)), ConstantValueExp(Value(3))});
  Expression substr_start_one = FunctionCallExp(
      "substr", {ConstantValueExp(Value("hello")), ConstantValueExp(Value(1)),
                 ConstantValueExp(Value(2))});
  Expression substr_out_of_range = FunctionCallExp(
      "substr",
      {ConstantValueExp(Value("hello")), ConstantValueExp(Value(99))});
  Expression substr_null = FunctionCallExp(
      "substr", {ConstantValueExp(Value("hello")), ConstantValueExp(Value())});

  EXPECT_EQ(substr2->Evaluate(row, schema), Value("ello"));
  EXPECT_EQ(substring3->Evaluate(row, schema), Value("ell"));
  EXPECT_EQ(substr_start_one->Evaluate(row, schema), Value("he"));
  EXPECT_EQ(substr_out_of_range->Evaluate(row, schema), Value(std::string()));
  EXPECT_TRUE(substr_null->Evaluate(row, schema).IsNull());
  EXPECT_THROW(static_cast<void>(
                   FunctionCallExp("substr", {ConstantValueExp(Value("hello"))})
                       ->Evaluate(row, schema)),
               std::runtime_error);
  EXPECT_THROW(static_cast<void>(
                   FunctionCallExp("substr", {ConstantValueExp(Value("hello")),
                                              ConstantValueExp(Value("x"))})
                       ->Evaluate(row, schema)),
               std::runtime_error);

  Expression substr_negative_length = FunctionCallExp(
      "substr", {ConstantValueExp(Value("abc")), ConstantValueExp(Value(1)),
                 ConstantValueExp(Value(-1))});
  EXPECT_THROW(static_cast<void>(substr_negative_length->Evaluate(row, schema)),
               std::runtime_error);
  Expression substr_zero_length = FunctionCallExp(
      "substr", {ConstantValueExp(Value("abc")), ConstantValueExp(Value(2)),
                 ConstantValueExp(Value(0))});
  EXPECT_EQ(substr_zero_length->Evaluate(row, schema), Value(std::string()));

  Expression substr_start_zero = FunctionCallExp(
      "substr", {ConstantValueExp(Value("abc")), ConstantValueExp(Value(0))});
  EXPECT_EQ(substr_start_zero->Evaluate(row, schema), Value("abc"));
  // A negative start counts from the end (GoogleSQL); -5 on "abc" lands
  // before the first character, so the result starts at the first byte.
  Expression substr_start_negative = FunctionCallExp(
      "substr", {ConstantValueExp(Value("abc")), ConstantValueExp(Value(-5))});
  EXPECT_EQ(substr_start_negative->Evaluate(row, schema), Value("abc"));
  Expression substr_start_negative_tail = FunctionCallExp(
      "substr",
      {ConstantValueExp(Value("abcde")), ConstantValueExp(Value(-2))});
  EXPECT_EQ(substr_start_negative_tail->Evaluate(row, schema), Value("de"));
  EXPECT_EQ(substr2->ToString(), "substr(\"hello\", 2)");

  std::ostringstream oss;
  substr2->Dump(oss);
  EXPECT_EQ(oss.str(), "substr(\"hello\", 2)");
  EXPECT_EQ(substr2->AsFunctionCallExpression().Args().size(), 2);
}

TEST(ExpressionTest, FunctionCall_Extract_EvaluatesCorrectly) {
  Row row;
  Schema schema;
  Expression year = FunctionCallExp(
      "extract_year", {ConstantValueExp(Value::Date("1996-07-15"))});
  Expression month = FunctionCallExp(
      "extract_month", {ConstantValueExp(Value::Date("1996-07-15"))});
  Expression day =
      FunctionCallExp("extract_day", {ConstantValueExp(Value("1996-07-15"))});
  Expression null_extract =
      FunctionCallExp("extract_year", {ConstantValueExp(Value())});

  EXPECT_EQ(year->Evaluate(row, schema), Value(1996));
  EXPECT_EQ(month->Evaluate(row, schema), Value(7));
  EXPECT_EQ(day->Evaluate(row, schema), Value(15));
  EXPECT_TRUE(null_extract->Evaluate(row, schema).IsNull());
  EXPECT_THROW(static_cast<void>(
                   FunctionCallExp("extract_year", {})->Evaluate(row, schema)),
               std::runtime_error);
  EXPECT_THROW(
      static_cast<void>(
          FunctionCallExp("extract_year", {ConstantValueExp(Value("bad"))})
              ->Evaluate(row, schema)),
      std::runtime_error);
}

TEST(ExpressionTest,
     FunctionCall_CurrentTimestampAndResultType_EvaluatesAndInfersType) {
  Row row;
  Schema schema;

  EXPECT_EQ(
      FunctionCallExp("current_timestamp", {})->Evaluate(row, schema).type,
      ValueType::kTimestamp);
  EXPECT_EQ(FunctionCallExp("current_timestamp", {ConstantValueExp(Value(1))})
                ->Evaluate(row, schema)
                .type,
            ValueType::kTimestamp);
  EXPECT_THROW(static_cast<void>(FunctionCallExp("current_timestamp",
                                                 {ConstantValueExp(Value(10))})
                                     ->Evaluate(row, schema)),
               std::runtime_error);
  EXPECT_THROW(static_cast<void>(FunctionCallExp("current_timestamp",
                                                 {ConstantValueExp(Value(1)),
                                                  ConstantValueExp(Value(2))})
                                     ->Evaluate(row, schema)),
               std::runtime_error);
  EXPECT_THROW(static_cast<void>(
                   FunctionCallExp("unknown_func", {})->Evaluate(row, schema)),
               std::runtime_error);
  EXPECT_EQ(FunctionCallExp("unknown_func", {})->ToString(), "unknown_func()");
  EXPECT_EQ(FunctionCallExp("COALESCE", {ConstantValueExp(Value(1)),
                                         ConstantValueExp(Value(2))})
                ->AsFunctionCallExpression()
                .FuncName(),
            "coalesce");
  EXPECT_EQ(FunctionCallExp("coalesce", {ConstantValueExp(Value(1))})
                ->ResultType(schema)
                .GetType(),
            TypeTag::kBigInt);
  EXPECT_EQ(FunctionCallExp("concat", {})->ResultType(schema).GetType(),
            TypeTag::kVarChar);
  EXPECT_EQ(FunctionCallExp("substr", {})->ResultType(schema).GetType(),
            TypeTag::kVarChar);
  EXPECT_EQ(
      FunctionCallExp("current_timestamp", {})->ResultType(schema).GetType(),
      TypeTag::kTimestamp);
  EXPECT_EQ(FunctionCallExp("extract_year", {})->ResultType(schema).GetType(),
            TypeTag::kBigInt);
  EXPECT_EQ(FunctionCallExp("unknown_func", {})->ResultType(schema).GetType(),
            TypeTag::kVarChar);
  EXPECT_EQ(
      FunctionCallExp("coalesce", {ColumnValueExp("x"), ColumnValueExp("y")})
          ->TouchedColumns()
          .size(),
      2);
}

TEST(ExpressionTest, FunctionCall_DateAddSub_EvaluatesCorrectly) {
  Row row;
  Schema schema;
  Expression date_add =
      FunctionCallExp("date_add", {ConstantValueExp(Value::Date("1994-01-01")),
                                   IntervalExpressionExp(1, "year")});
  Expression date_sub =
      FunctionCallExp("date_sub", {ConstantValueExp(Value("1998-12-01")),
                                   IntervalExpressionExp(74, "day")});
  Expression date_add_4 =
      FunctionCallExp("date_add", {ConstantValueExp(Value("1994-01-01")),
                                   IntervalExpressionExp(1, "year")});
  Expression date_add_null = FunctionCallExp(
      "date_add", {ConstantValueExp(Value()), IntervalExpressionExp(1, "day")});

  EXPECT_EQ(date_add->Evaluate(row, schema), Value::Date("1995-01-01"));
  EXPECT_EQ(date_sub->Evaluate(row, schema), Value("1998-09-18"));
  EXPECT_EQ(date_add_4->Evaluate(&row, schema, &row, schema),
            Value("1995-01-01"));
  EXPECT_TRUE(date_add_null->Evaluate(row, schema).IsNull());
  EXPECT_THROW(
      static_cast<void>(
          FunctionCallExp("date_add", {ConstantValueExp(Value("1994-01-01"))})
              ->Evaluate(row, schema)),
      std::runtime_error);
  EXPECT_THROW(
      static_cast<void>(
          FunctionCallExp("date_add", {ConstantValueExp(Value("1994-01-01")),
                                       ConstantValueExp(Value(1))})
              ->Evaluate(row, schema)),
      std::runtime_error);
}

TEST(ExpressionTest, DateBinaryArithmetic_InterAndUnaryShapes) {
  Row row;
  Schema schema;
  const Value d = Value::Date("2020-01-01");
  const Expression dt = ConstantValueExp(d);
  const auto eval = [&](const Expression& e) {
    return e->Evaluate(row, schema);
  };

  // DATE ± INTERVAL (both interval text shapes: canonical and amount+unit).
  EXPECT_EQ(eval(BinaryExpressionExp(dt, BinaryOperation::kAdd,
                                     IntervalExpressionExp(3, "day"))),
            Value::Date("2020-01-04"));
  EXPECT_EQ(eval(BinaryExpressionExp(dt, BinaryOperation::kSubtract,
                                     IntervalExpressionExp(1, "month"))),
            Value::Date("2019-12-01"));
  EXPECT_EQ(eval(BinaryExpressionExp(dt, BinaryOperation::kAdd,
                                     IntervalExpressionExp(2, "year"))),
            Value::Date("2022-01-01"));
  EXPECT_EQ(
      eval(BinaryExpressionExp(dt, BinaryOperation::kSubtract,
                               IntervalExpressionExp(0, "", "0-0 3 0:0:0"))),
      Value::Date("2019-12-29"));
  // Month-end clamping matches DATE_ADD: 2020-03-31 + 1 month → 2020-04-30.
  EXPECT_EQ(eval(BinaryExpressionExp(
                ConstantValueExp(Value::Date("2020-03-31")),
                BinaryOperation::kAdd, IntervalExpressionExp(1, "month"))),
            Value::Date("2020-04-30"));

  // DATE ± INT64 (days) and INT64 + DATE.
  EXPECT_EQ(eval(BinaryExpressionExp(dt, BinaryOperation::kAdd,
                                     ConstantValueExp(Value(3)))),
            Value::Date("2020-01-04"));
  EXPECT_EQ(eval(BinaryExpressionExp(ConstantValueExp(Value(3)),
                                     BinaryOperation::kAdd, dt)),
            Value::Date("2020-01-04"));
  EXPECT_EQ(eval(BinaryExpressionExp(dt, BinaryOperation::kSubtract,
                                     ConstantValueExp(Value(1)))),
            Value::Date("2019-12-31"));

  // DATE - DATE → INT64 day difference, including the string-cell coercion.
  EXPECT_EQ(
      eval(BinaryExpressionExp(dt, BinaryOperation::kSubtract,
                               ConstantValueExp(Value::Date("2019-12-25")))),
      Value(7));
  EXPECT_EQ(eval(BinaryExpressionExp(dt, BinaryOperation::kSubtract,
                                     ConstantValueExp(Value("2019-12-25")))),
            Value(7));

  // NULL propagates through DATE arithmetic.
  EXPECT_TRUE(eval(BinaryExpressionExp(dt, BinaryOperation::kAdd,
                                       ConstantValueExp(Value())))
                  .IsNull());

  // T381 (bug 444): negating INT64_MIN is UB in C++, so DATE - <INT64_MIN
  // offset> must route through checked negation and surface the explicit
  // range error (pre-fix the raw `-x` only *appeared* right on wrapping
  // two's-complement hardware).
  const auto expect_offset_range = [&](const Expression& e) {
    try {
      (void)e->Evaluate(row, schema);
      FAIL() << "expected DATE offset range error";
    } catch (const std::exception& ex) {
      EXPECT_NE(std::string(ex.what()).find("DATE arithmetic offset"),
                std::string::npos)
          << ex.what();
    }
  };
  expect_offset_range(BinaryExpressionExp(
      dt, BinaryOperation::kSubtract,
      ConstantValueExp(Value(std::numeric_limits<int64_t>::min()))));
  IntervalValue min_months;
  min_months.months = std::numeric_limits<int64_t>::min();
  ASSERT_TRUE(min_months.TryToString().HasValue());
  expect_offset_range(
      BinaryExpressionExp(dt, BinaryOperation::kSubtract,
                          ConstantValueExp(Value::Interval(min_months))));

  // Result types follow the runtime values.
  const Schema date_schema(
      "t", {Column("dt", ValueType::kDate), Column("n", ValueType::kInt64)});
  EXPECT_EQ(BinaryExpressionExp(ColumnValueExp("dt"), BinaryOperation::kAdd,
                                ColumnValueExp("n"))
                ->ResultType(date_schema)
                .GetType(),
            TypeTag::kDate);
  EXPECT_EQ(
      BinaryExpressionExp(ColumnValueExp("dt"), BinaryOperation::kSubtract,
                          ColumnValueExp("dt"))
          ->ResultType(date_schema)
          .GetType(),
      TypeTag::kBigInt);

  // Signatures that do not exist stay errors: DATE + DATE, INT64 - DATE,
  // DATE * anything, DATE + unparsable text.
  EXPECT_THROW(static_cast<void>(eval(BinaryExpressionExp(
                   dt, BinaryOperation::kAdd,
                   ConstantValueExp(Value::Date("2020-01-01"))))),
               std::runtime_error);
  EXPECT_THROW(
      static_cast<void>(eval(BinaryExpressionExp(
          ConstantValueExp(Value(1)), BinaryOperation::kSubtract, dt))),
      std::runtime_error);
  EXPECT_THROW(
      static_cast<void>(eval(BinaryExpressionExp(dt, BinaryOperation::kMultiply,
                                                 ConstantValueExp(Value(2))))),
      std::runtime_error);
  EXPECT_THROW(
      static_cast<void>(eval(BinaryExpressionExp(
          dt, BinaryOperation::kAdd, ConstantValueExp(Value("not a date"))))),
      std::runtime_error);
}

TEST(ExpressionTest, ColumnValue_CaseInsensitiveLookup_ResolvesColumn) {
  std::vector<Column> cols{Column("Name", ValueType::kVarChar),
                           Column("Score", ValueType::kInt64)};
  Schema sc("sc", cols);
  Row row({Value("foo"), Value(12)});

  EXPECT_EQ(ColumnValueExp("name")->Evaluate(row, sc), Value("foo"));
  EXPECT_EQ(ColumnValueExp("SCORE")->Evaluate(row, sc), Value(12));
  EXPECT_EQ(ColumnValueExp("sc.NAME")->Evaluate(row, sc), Value("foo"));
  EXPECT_THROW(static_cast<void>(ColumnValueExp("missing")->Evaluate(row, sc)),
               std::runtime_error);
}

TEST(ExpressionTest, ColumnValue_ResultType_InfersCorrectType) {
  std::vector<Column> cols{
      Column("i", ValueType::kInt64), Column("d", ValueType::kDouble),
      Column("s", ValueType::kVarChar), Column("dt", ValueType::kDate),
      Column("n", ValueType::kNull)};
  Schema sc("sc", cols);

  EXPECT_EQ(ColumnValueExp("i")->ResultType(sc).GetType(), TypeTag::kBigInt);
  EXPECT_EQ(ColumnValueExp("d")->ResultType(sc).GetType(), TypeTag::kDouble);
  EXPECT_EQ(ColumnValueExp("s")->ResultType(sc).GetType(), TypeTag::kVarChar);
  EXPECT_EQ(ColumnValueExp("dt")->ResultType(sc).GetType(), TypeTag::kDate);
  EXPECT_EQ(ColumnValueExp("n")->ResultType(sc).GetType(), TypeTag::kInvalid);
  EXPECT_THROW(static_cast<void>(ColumnValueExp("zzz")->ResultType(sc)),
               std::runtime_error);
  // T371 (bug 372): the type-resolution failure must name the column, in
  // both the single-schema overload and the two-schema one that delegates.
  try {
    (void)ColumnValueExp("zzz")->ResultType(sc);
    FAIL() << "expected std::runtime_error";
  } catch (const std::runtime_error& e) {
    EXPECT_NE(std::string(e.what()).find("zzz"), std::string::npos) << e.what();
  }
  Schema other("o", {Column("q", ValueType::kInt64)});
  try {
    (void)ColumnValueExp("missing_col")->ResultType(sc, other);
    FAIL() << "expected std::runtime_error";
  } catch (const std::runtime_error& e) {
    EXPECT_NE(std::string(e.what()).find("missing_col"), std::string::npos)
        << e.what();
  }
}

TEST(ExpressionTest, ColumnValue_EvaluateWithTwoSchemas_ResolvesCorrectSchema) {
  Schema left_schema("l", {Column("a", ValueType::kInt64)});
  Schema right_schema("r", {Column("b", ValueType::kVarChar)});
  Row left_row({Value(1)});
  Row right_row({Value("two")});

  EXPECT_EQ(ColumnValueExp("a")->Evaluate(&left_row, left_schema, &right_row,
                                          right_schema),
            Value(1));
  EXPECT_EQ(ColumnValueExp("b")->Evaluate(&left_row, left_schema, &right_row,
                                          right_schema),
            Value("two"));
  EXPECT_THROW(static_cast<void>(ColumnValueExp("zzz")->Evaluate(
                   &left_row, left_schema, &right_row, right_schema)),
               std::runtime_error);
  EXPECT_EQ(
      ColumnValueExp("b")->ResultType(left_schema, right_schema).GetType(),
      TypeTag::kVarChar);
  EXPECT_EQ(
      ColumnValueExp("a")->ResultType(left_schema, right_schema).GetType(),
      TypeTag::kBigInt);
  EXPECT_THROW(static_cast<void>(ColumnValueExp("zzz")->ResultType(
                   left_schema, right_schema)),
               std::runtime_error);
}

TEST(ExpressionTest, ColumnValueSkipsSchemaForMissingRow) {
  Schema left_schema("l", {Column("shared", ValueType::kInt64)});
  Schema right_schema("r", {Column("shared", ValueType::kInt64)});
  Row left({Value(1)}), right({Value(2)});
  Expression column = ColumnValueExp("shared");
  EXPECT_EQ(column->Evaluate(nullptr, left_schema, &right, right_schema),
            Value(2));
  EXPECT_EQ(column->Evaluate(&left, left_schema, nullptr, right_schema),
            Value(1));
  EXPECT_FALSE(column->TryEvaluate(nullptr, left_schema, nullptr, right_schema)
                   .HasValue());
}

TEST(ExpressionTest, ColumnValue_Accessors_ReturnExpectedProperties) {
  Expression column = ColumnValueExp("col");

  EXPECT_EQ(column->Type(), TypeTag::kColumnValue);
  EXPECT_EQ(column->TouchedColumns().size(), 1);

  auto& cv = column->AsColumnValue();
  cv.SetSchemaName("schema");
  EXPECT_EQ(cv.GetName(), "col");
  EXPECT_EQ(cv.ToString(), "schema.col");
  EXPECT_EQ(cv.GetColumnName().name, "col");

  std::ostringstream oss;
  column->Dump(oss);
  EXPECT_EQ(oss.str(), "schema.col");
}

TEST(ExpressionTest,
     UnaryExpression_WithInvalidOrNullOperands_HandlesCorrectly) {
  Row row;
  Schema schema;

  EXPECT_TRUE(
      UnaryExpressionExp(ConstantValueExp(Value()), UnaryOperation::kMinus)
          ->Evaluate(row, schema)
          .IsNull());
  EXPECT_THROW(
      static_cast<void>(UnaryExpressionExp(ConstantValueExp(Value("x")),
                                           UnaryOperation::kMinus)
                            ->Evaluate(row, schema)),
      std::runtime_error);
  EXPECT_EQ(EvaluateUnary(UnaryOperation::kMinus, Value(5)), Value(-5));
  EXPECT_DOUBLE_EQ(
      EvaluateUnary(UnaryOperation::kMinus, Value(2.5)).value.double_value,
      -2.5);
  EXPECT_TRUE(EvaluateUnary(UnaryOperation::kMinus, Value()).IsNull());
  EXPECT_EQ(EvaluateUnary(UnaryOperation::kMinus,
                          Value(static_cast<uint64_t>(0)).WithUnsigned()),
            Value(int64_t{0}));
  EXPECT_FALSE(EvaluateUnary(UnaryOperation::kMinus,
                             Value(static_cast<uint64_t>(0)).WithUnsigned())
                   .IsUnsigned());
  EXPECT_THROW(
      (void)EvaluateUnary(UnaryOperation::kMinus,
                          Value(static_cast<uint64_t>(5)).WithUnsigned()),
      std::runtime_error);
  EXPECT_THROW((void)EvaluateUnary(
                   UnaryOperation::kMinus,
                   Value(std::numeric_limits<uint64_t>::max()).WithUnsigned()),
               std::runtime_error);
  EXPECT_THROW((void)EvaluateUnary(UnaryOperation::kMinus,
                                   Value(std::numeric_limits<int64_t>::min())),
               std::runtime_error);
  EXPECT_TRUE(EvaluateUnary(UnaryOperation::kNot, Value()).IsNull());
  EXPECT_EQ(EvaluateUnary(UnaryOperation::kIsNull, Value(1)), Value(false));
  EXPECT_EQ(EvaluateUnary(UnaryOperation::kIsNotNull, Value()), Value(false));
  EXPECT_EQ(EvaluateUnary(UnaryOperation::kNot, Value(true)), Value(false));
  EXPECT_EQ(EvaluateUnary(UnaryOperation::kBitwiseNot, Value(0)), Value(-1));
  EXPECT_EQ(EvaluateUnary(UnaryOperation::kBitwiseNot, Value(1)), Value(-2));
  EXPECT_EQ(EvaluateUnary(UnaryOperation::kBitwiseNot, Value(-1)), Value(0));
  EXPECT_TRUE(EvaluateUnary(UnaryOperation::kBitwiseNot, Value()).IsNull());
  EXPECT_EQ(EvaluateUnary(UnaryOperation::kBitwiseNot,
                          Value(static_cast<uint64_t>(0)).WithUnsigned()),
            Value(std::numeric_limits<uint64_t>::max()).WithUnsigned());
  EXPECT_TRUE(EvaluateUnary(UnaryOperation::kBitwiseNot,
                            Value(static_cast<uint64_t>(0)).WithUnsigned())
                  .IsUnsigned());
  EXPECT_THROW((void)EvaluateUnary(UnaryOperation::kBitwiseNot, Value("str")),
               std::runtime_error);
  EXPECT_THROW((void)EvaluateUnary(UnaryOperation::kBitwiseNot, Value(1.5)),
               std::runtime_error);

  EXPECT_EQ(EvaluateBinary(BinaryOperation::kShiftLeft, Value(1), Value(64)),
            Value(0));
  EXPECT_EQ(EvaluateBinary(BinaryOperation::kShiftRight, Value(1), Value(64)),
            Value(0));
  EXPECT_EQ(EvaluateBinary(BinaryOperation::kShiftLeft, Value(1).WithUnsigned(),
                           Value(64)),
            Value(0).WithUnsigned());
  EXPECT_TRUE(EvaluateBinary(BinaryOperation::kShiftLeft,
                             Value(1).WithUnsigned(), Value(64))
                  .IsUnsigned());
  EXPECT_THROW(
      (void)EvaluateBinary(BinaryOperation::kShiftLeft, Value(1), Value(-1)),
      std::runtime_error);
}

//  an UNSIGNED shift count >= 2^63 is a huge positive amount
// (result 0), not a "negative offset" error; only a signed count can be
// negative. The __shift_* function path already behaved this way.
TEST(ExpressionTest, UnsignedHugeShiftCountYieldsZeroInOperatorPath) {
  const Value huge =
      Value(std::numeric_limits<int64_t>::min()).WithUnsigned();  // 2^63
  EXPECT_EQ(EvaluateBinary(BinaryOperation::kShiftLeft, Value(1).WithUnsigned(),
                           huge),
            Value(0).WithUnsigned());
  EXPECT_EQ(EvaluateBinary(BinaryOperation::kShiftRight,
                           Value(1).WithUnsigned(), huge),
            Value(0).WithUnsigned());
  EXPECT_EQ(EvaluateBinary(BinaryOperation::kShiftLeft, Value(1).WithUnsigned(),
                           Value(3).WithUnsigned()),
            Value(8).WithUnsigned());
}

//  mixed INT64/UINT64 add/sub/mul whose exact result
// is negative must not wrap to a huge UINT64 on the AST fast path.
TEST(ExpressionTest, MixedSignednessArithmeticKeepsNegativeResults) {
  const Value neg5(-5);
  const Value u2 = Value(2).WithUnsigned();
  const Value u3 = Value(3).WithUnsigned();
  EXPECT_EQ(EvaluateBinary(BinaryOperation::kAdd, neg5, u2), Value(-3));
  EXPECT_EQ(EvaluateBinary(BinaryOperation::kAdd, u2, neg5), Value(-3));
  EXPECT_EQ(EvaluateBinary(BinaryOperation::kMultiply, neg5, u3), Value(-15));
  EXPECT_EQ(EvaluateBinary(BinaryOperation::kSubtract, u3, Value(5)),
            Value(-2));
  EXPECT_EQ(EvaluateBinary(BinaryOperation::kSubtract, Value(3),
                           Value(5).WithUnsigned()),
            Value(-2));
  // Non-negative exact results keep working.
  EXPECT_EQ(EvaluateBinary(BinaryOperation::kSubtract, u3, neg5), Value(8));
  EXPECT_EQ(
      EvaluateBinary(BinaryOperation::kAdd, Value(3), Value(5).WithUnsigned()),
      Value(8));
}

TEST(ExpressionTest, UnaryExpression_ResultType_InfersCorrectType) {
  Schema schema(
      "s", {Column("v", ValueType::kInt64), Column("d", ValueType::kDouble)});

  EXPECT_EQ(UnaryExpressionExp(ColumnValueExp("v"), UnaryOperation::kIsNull)
                ->ResultType(schema)
                .GetType(),
            TypeTag::kBigInt);
  EXPECT_EQ(UnaryExpressionExp(ColumnValueExp("v"), UnaryOperation::kIsNotNull)
                ->ResultType(schema)
                .GetType(),
            TypeTag::kBigInt);
  EXPECT_EQ(UnaryExpressionExp(ColumnValueExp("v"), UnaryOperation::kNot)
                ->ResultType(schema)
                .GetType(),
            TypeTag::kBigInt);
  EXPECT_EQ(UnaryExpressionExp(ColumnValueExp("v"), UnaryOperation::kMinus)
                ->ResultType(schema)
                .GetType(),
            TypeTag::kBigInt);
  EXPECT_EQ(UnaryExpressionExp(ColumnValueExp("v"), UnaryOperation::kBitwiseNot)
                ->ResultType(schema)
                .GetType(),
            TypeTag::kBigInt);
  EXPECT_EQ(UnaryExpressionExp(ColumnValueExp("d"), UnaryOperation::kMinus)
                ->ResultType(schema, schema)
                .GetType(),
            TypeTag::kDouble);
}

TEST(ExpressionTest, UnaryExpression_Inspect_ReturnsStringAndDump) {
  Row row;
  Schema schema;
  Expression minus =
      UnaryExpressionExp(ColumnValueExp("x"), UnaryOperation::kMinus);
  Expression not_exp =
      UnaryExpressionExp(ColumnValueExp("x"), UnaryOperation::kNot);
  Expression bitnot =
      UnaryExpressionExp(ColumnValueExp("x"), UnaryOperation::kBitwiseNot);

  EXPECT_EQ(minus->ToString(), "(-x)");
  EXPECT_EQ(not_exp->ToString(), "(NOT x)");
  EXPECT_EQ(bitnot->ToString(), "(~x)");

  std::ostringstream oss;
  minus->Dump(oss);
  EXPECT_EQ(oss.str(), "(-x)");

  std::ostringstream oss2;
  not_exp->Dump(oss2);
  EXPECT_EQ(oss2.str(), "(NOT x)");

  std::ostringstream oss3;
  bitnot->Dump(oss3);
  EXPECT_EQ(oss3.str(), "(~x)");

  EXPECT_EQ(minus->Type(), TypeTag::kUnaryExp);
  EXPECT_EQ(minus->TouchedColumns().size(), 1);
  EXPECT_EQ(minus->AsUnaryExpression().Op(), UnaryOperation::kMinus);
  EXPECT_EQ(minus->AsUnaryExpression().Child()->Type(), TypeTag::kColumnValue);

  Schema schema2("s", {Column("x", ValueType::kInt64)});
  Row row2({Value(7)});
  EXPECT_EQ(UnaryExpressionExp(ColumnValueExp("x"), UnaryOperation::kMinus)
                ->Evaluate(&row2, schema2, nullptr, schema2),
            Value(-7));
  EXPECT_EQ(UnaryExpressionExp(ColumnValueExp("x"), UnaryOperation::kBitwiseNot)
                ->Evaluate(&row2, schema2, nullptr, schema2),
            Value(~int64_t{7}));
}

TEST(ExpressionTest, ExpressionBase_DynamicCasts_CastSuccessfully) {
  Expression column = ColumnValueExp("c");
  EXPECT_NO_THROW((void)column->AsColumnValue());

  Expression binary =
      BinaryExpressionExp(ConstantValueExp(Value(1)), BinaryOperation::kAdd,
                          ConstantValueExp(Value(2)));
  EXPECT_NO_THROW((void)binary->AsBinaryExpression());

  Expression constant = ConstantValueExp(Value(1));
  EXPECT_NO_THROW((void)constant->AsConstantValue());

  Expression unary = UnaryExpressionExp(constant, UnaryOperation::kNot);
  EXPECT_NO_THROW((void)unary->AsUnaryExpression());

  Expression aggregate =
      AggregateExpressionExp(AggregationType::kCount, constant);
  EXPECT_NO_THROW((void)aggregate->AsAggregateExpression());

  Expression case_exp =
      CaseExpressionExp({{ConstantValueExp(Value(1)), constant}}, constant);
  EXPECT_NO_THROW((void)case_exp->AsCaseExpression());

  Expression in = InExpressionExp(constant, {constant});
  EXPECT_NO_THROW((void)in->AsInExpression());

  Expression func = FunctionCallExp("coalesce", {constant});
  EXPECT_NO_THROW((void)func->AsFunctionCallExpression());

  Expression interval = IntervalExpressionExp(1, "day");
  EXPECT_NO_THROW((void)interval->AsIntervalExpression());

  Expression query =
      QueryExpressionExp(std::shared_ptr<SelectStatement>(), constant);
  EXPECT_NO_THROW((void)query->AsQueryExpression());
}

TEST(ExpressionTest, ExpressionCastsKeepDerivedNodesAndRejectFalseTags) {
  Expression column = ColumnValueExp("c");
  const ExpressionBase& constant_view = *column;
  EXPECT_EQ(&column->AsColumnValue(), &constant_view.AsColumnValue());
  EXPECT_THROW((void)column->AsConstantValue(), std::bad_cast);

  const auto parameter = std::make_shared<ParameterSlot>(0, Value(42));
  const ExpressionBase& parameter_view = *parameter;
  EXPECT_EQ(&parameter_view.AsConstantValue(),
            static_cast<const ConstantValue*>(parameter.get()));
  EXPECT_EQ(parameter_view.AsConstantValue().Evaluate(Row(), Schema()),
            Value(42));
  EXPECT_THROW((void)parameter_view.AsBinaryExpression(), std::bad_cast);

  // The public TypeTag alone is not evidence for a downcast: extensions may
  // report the same semantic category without inheriting its concrete class.
  BareExpression extension;
  EXPECT_EQ(extension.Type(), TypeTag::kConstantValue);
  EXPECT_THROW((void)extension.AsConstantValue(), std::bad_cast);
  EXPECT_THROW((void)extension.AsColumnValue(), std::bad_cast);
}

TEST(ExpressionTest, ExpressionBase_DefaultEvaluationAndTypeInference) {
  BareExpression bare;
  Row row;
  Schema schema;

  EXPECT_EQ(bare.Evaluate(&row, schema, &row, schema),
            bare.Evaluate(row, schema));
  EXPECT_TRUE(bare.Evaluate(nullptr, schema, &row, schema).IsNull());
  EXPECT_EQ(bare.ResultType(schema).GetType(), TypeTag::kInvalid);
  EXPECT_EQ(bare.ResultType(schema, schema).GetType(), TypeTag::kInvalid);
  EXPECT_TRUE(bare.TouchedColumns().empty());
}

TEST(ExpressionTest, NamedExpression_OutputOperator_StreamsExpectedFormat) {
  std::ostringstream with_alias;
  with_alias << NamedExpression("alias", ConstantValueExp(Value(1)));
  EXPECT_EQ(with_alias.str(), "1 AS alias");

  std::ostringstream no_alias;
  no_alias << NamedExpression(std::string_view(""), ConstantValueExp(Value(1)));
  EXPECT_EQ(no_alias.str(), "1");

  std::ostringstream same_as_expr;
  same_as_expr << NamedExpression("1", ConstantValueExp(Value(1)));
  EXPECT_EQ(same_as_expr.str(), "1");

  // T2108: placeholder carriers hold a null expression (every consumer loop
  // guards it); the stream form used to dereference it and crash.
  std::ostringstream nulls;
  nulls << NamedExpression("ph", Expression());
  EXPECT_EQ(nulls.str(), "<null> AS ph");

  // T2107: EXCEPT / REPLACE must not dump as a bare star.
  StarModifiers mods;
  mods.except_columns = {"b"};
  mods.replace_items = {
      StarReplaceItem{.column = "c", .expression = ConstantValueExp(Value(9))}};
  NamedExpression star("s", ColumnValueExp("*"));
  star.star_modifiers = std::make_shared<const StarModifiers>(std::move(mods));
  std::ostringstream star_out;
  star_out << star;
  EXPECT_EQ(star_out.str(), "* AS s EXCEPT (b) REPLACE (9 AS c)");
}

// T2104: the stream form of a constant must match ToString()/Dump(),
// including the INTERVAL keyword, on every debug path.
TEST(ExpressionTest, ConstantValueIntervalStreamMatchesToString) {
  Expression interval =
      ConstantValueExp(Value::Interval(IntervalValue::Parse("0-0 3 0:0:0")));
  std::ostringstream oss;
  oss << interval->AsConstantValue();
  EXPECT_EQ(oss.str(), interval->AsConstantValue().ToString());
  EXPECT_EQ(oss.str().rfind("INTERVAL ", 0), 0U);

  Expression plain = ConstantValueExp(Value("x"));
  std::ostringstream pos;
  pos << plain->AsConstantValue();
  EXPECT_EQ(pos.str(), plain->AsConstantValue().ToString());
}

TEST(ExpressionTest, FunctionCall_EvaluateWithTwoRows_ResolvesBothRows) {
  Schema left(
      "", {Column("x", ValueType::kVarChar), Column("b", ValueType::kInt64)});
  Row left_row({Value("hello"), Value(2)});
  Schema right("", {Column("d", ValueType::kVarChar)});
  Row right_row({Value("1996-07-15")});

  EXPECT_EQ(
      FunctionCallExp("coalesce", {ColumnValueExp("d"), ColumnValueExp("x")})
          ->Evaluate(&left_row, left, &right_row, right),
      Value("1996-07-15"));
  EXPECT_EQ(FunctionCallExp("extract_day", {ColumnValueExp("d")})
                ->Evaluate(&left_row, left, &right_row, right),
            Value(15));
  EXPECT_EQ(
      FunctionCallExp("substr", {ColumnValueExp("x"), ColumnValueExp("b")})
          ->Evaluate(&left_row, left, &right_row, right),
      Value("ello"));
  EXPECT_EQ(
      FunctionCallExp("concat", {ColumnValueExp("x"), ColumnValueExp("x")})
          ->Evaluate(&left_row, left, &right_row, right),
      Value("hellohello"));
  EXPECT_EQ(FunctionCallExp("current_timestamp", {})
                ->Evaluate(&left_row, left, &right_row, right)
                .type,
            ValueType::kTimestamp);
}

TEST(ExpressionTest, FunctionCall_ResultTypeWithTwoSchemas_InfersCorrectType) {
  Schema left(
      "", {Column("i", ValueType::kInt64), Column("v", ValueType::kVarChar)});
  Schema right("", {Column("v", ValueType::kVarChar)});

  EXPECT_EQ(
      FunctionCallExp("coalesce", {ColumnValueExp("i"), ColumnValueExp("v")})
          ->ResultType(left, right)
          .GetType(),
      TypeTag::kInvalid);
  EXPECT_EQ(FunctionCallExp("concat", {})->ResultType(left, right).GetType(),
            TypeTag::kVarChar);
  EXPECT_EQ(FunctionCallExp("substr", {})->ResultType(left, right).GetType(),
            TypeTag::kVarChar);
  EXPECT_EQ(FunctionCallExp("substring", {})->ResultType(left, right).GetType(),
            TypeTag::kVarChar);
  EXPECT_EQ(FunctionCallExp("current_timestamp", {})
                ->ResultType(left, right)
                .GetType(),
            TypeTag::kTimestamp);
  EXPECT_EQ(FunctionCallExp("date_add", {ColumnValueExp("v"),
                                         IntervalExpressionExp(1, "day")})
                ->ResultType(left, right)
                .GetType(),
            TypeTag::kVarChar);
  EXPECT_EQ(FunctionCallExp("date_sub", {ColumnValueExp("i"),
                                         IntervalExpressionExp(1, "day")})
                ->ResultType(left, right)
                .GetType(),
            TypeTag::kBigInt);
  EXPECT_EQ(FunctionCallExp("extract_month", {ColumnValueExp("v")})
                ->ResultType(left, right)
                .GetType(),
            TypeTag::kBigInt);
  EXPECT_EQ(
      FunctionCallExp("unknown_func", {})->ResultType(left, right).GetType(),
      TypeTag::kVarChar);
}

TEST(ExpressionTest,
     FunctionCall_WithNestedFunctions_TouchesAllColumnsAndRendersString) {
  Row row;
  Schema schema;

  Expression nested = FunctionCallExp(
      "concat", {FunctionCallExp("substr", {ConstantValueExp(Value("hello")),
                                            ConstantValueExp(Value(2))}),
                 ConstantValueExp(Value("!"))});

  EXPECT_EQ(nested->Evaluate(row, schema), Value("ello!"));
  EXPECT_EQ(nested->ToString(), "concat(substr(\"hello\", 2), \"!\")");

  std::ostringstream oss;
  nested->Dump(oss);
  EXPECT_EQ(oss.str(), "concat(substr(\"hello\", 2), \"!\")");

  Expression substring3 = FunctionCallExp(
      "substring", {ConstantValueExp(Value("hello")),
                    ConstantValueExp(Value(2)), ConstantValueExp(Value(3))});
  EXPECT_EQ(substring3->ToString(), "substring(\"hello\", 2, 3)");

  Expression columns = FunctionCallExp(
      "coalesce", {ColumnValueExp("a"),
                   FunctionCallExp("substr", {ColumnValueExp("b"),
                                              ConstantValueExp(Value(1))})});

  EXPECT_EQ(columns->TouchedColumns().size(), 2);
  EXPECT_EQ(columns->Type(), TypeTag::kFunctionCallExp);
}

TEST(ExpressionTest,
     FunctionCall_DateAddSubWithInvalidArgs_ThrowsRuntimeError) {
  Row row;
  Schema schema;

  EXPECT_THROW(
      static_cast<void>(
          FunctionCallExp("date_add", {ConstantValueExp(Value("1994-01-01")),
                                       ConstantValueExp(Value(1))})
              ->Evaluate(&row, schema, &row, schema)),
      std::runtime_error);
  EXPECT_THROW(
      static_cast<void>(
          FunctionCallExp("date_add", {ConstantValueExp(Value("1994-01-01"))})
              ->Evaluate(&row, schema, &row, schema)),
      std::runtime_error);
  EXPECT_THROW(
      static_cast<void>(
          FunctionCallExp("date_sub", {ConstantValueExp(Value("1998-12-01")),
                                       ConstantValueExp(Value(1))})
              ->Evaluate(&row, schema, &row, schema)),
      std::runtime_error);
}

class FakeEvaluationContext : public EvaluationContext {
 public:
  FakeEvaluationContext() = default;
  explicit FakeEvaluationContext(std::vector<std::vector<Value>> results)
      : results_(std::move(results)) {}

  StatusOr<std::vector<Value>> RunSubquery(const SelectStatement& /*statement*/,
                                           const Row* /*outer_row*/) override {
    ++subquery_calls_;
    if (!subquery_status.ok()) return subquery_status;
    if (next_result_ < results_.size()) {
      return {results_[next_result_++]};
    }
    return {std::vector<Value>{}};
  }
  [[nodiscard]] const AggregateResultMap* CurrentAggregates() const override {
    return nullptr;
  }
  Status GetOrAddFunction(std::string_view name, int argument_count) override {
    registered.emplace_back(std::string(name), argument_count);
    return registration_status;
  }

  std::vector<std::pair<std::string, int>> registered{};
  int subquery_calls_{0};
  Status subquery_status = Status::kSuccess;
  Status registration_status = Status::kSuccess;

 private:
  std::vector<std::vector<Value>> results_{};
  size_t next_result_{0};
};

TEST(ExpressionTest, ErrorHandlersPropagateResourceFailures) {
  const Schema schema("s", {Column("i", ValueType::kInt64)});
  const Row row({Value(7)});
  const auto query = QueryExpressionExp(std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{NamedExpression("v")},
      std::vector<std::string>{"t"}, nullptr));
  const auto safe = CastExpressionExp(query, "INT64", true);
  const auto recover = FunctionCallExp("iferror", {safe, query});

  for (auto code : {Status::kMemoryLimitExceeded, Status::kQueryCanceled,
                    Status::kTooBigData, Status::kNoSpace}) {
    for (const auto& expression :
         {safe, recover, FunctionCallExp("iserror", {recover}),
          FunctionCallExp("nulliferror", {safe})}) {
      FakeEvaluationContext context;
      context.subquery_status = code;

      const auto result = expression->TryEvaluate(row, schema, context);

      EXPECT_EQ(result.GetStatus(), code);
      EXPECT_EQ(context.subquery_calls_, 1);
    }
  }
}

TEST(ExpressionTest, UnsignedDateAdditionChecksBothOperandOrders) {
  const Value date = Value::DateFromDays(0);
  const Value too_large = Value(INT64_MIN).WithUnsigned();
  EXPECT_EQ(
      TryEvaluateBinary(BinaryOperation::kAdd, too_large, date).GetStatus(),
      Status::kInvalidArgument);
  EXPECT_EQ(
      TryEvaluateBinary(BinaryOperation::kAdd, date, too_large).GetStatus(),
      Status::kInvalidArgument);
  const auto valid =
      TryEvaluateBinary(BinaryOperation::kAdd, Value(1).WithUnsigned(), date);
  ASSERT_TRUE(valid.HasValue());
  EXPECT_EQ(valid.Value(), Value::DateFromDays(1));
}

TEST(ExpressionTest, ContextBinaryRejectsMissingOperands) {
  FakeEvaluationContext context;
  const Schema schema("s", {});
  const Row row;
  const auto constant = ConstantValueExp(Value(1));
  for (const auto& expression :
       {BinaryExpressionExp(Expression(), BinaryOperation::kAdd, constant),
        BinaryExpressionExp(constant, BinaryOperation::kAdd, Expression())}) {
    const auto result = expression->TryEvaluate(row, schema, context);
    EXPECT_EQ(result.GetStatus(), Status::kInvalidArgument);
  }
}

TEST(ExpressionTest, FunctionCall_Validate_RegistersThroughEvaluationContext) {
  Schema schema("s", {Column("a", ValueType::kVarChar)});
  Expression concat = FunctionCallExp(
      "concat", {ColumnValueExp("a"), ConstantValueExp(Value("x"))});

  FakeEvaluationContext ctx;
  EXPECT_EQ(concat->Validate(ctx, schema), Status::kSuccess);
  EXPECT_EQ(concat->Validate(ctx, schema), Status::kSuccess);
  ASSERT_EQ(ctx.registered.size(), 2U);
  EXPECT_EQ(ctx.registered[0], std::make_pair(std::string("concat"), 2));
  EXPECT_EQ(ctx.registered[1], std::make_pair(std::string("concat"), 2));

  FakeEvaluationContext failing_ctx;
  failing_ctx.registration_status = Status::kNotExists;
  Expression custom = FunctionCallExp("my_udf", {ConstantValueExp(Value(1))});
  EXPECT_EQ(custom->Validate(failing_ctx, schema), Status::kNotExists);
  EXPECT_EQ(failing_ctx.registered.size(), 1U);

  FakeEvaluationContext arg_ctx;
  arg_ctx.registration_status = Status::kSuccess;
  Expression nested = FunctionCallExp(
      "concat", {FunctionCallExp("inner", {}), ConstantValueExp(Value("y"))});
  EXPECT_EQ(nested->Validate(arg_ctx, schema), Status::kSuccess);
  ASSERT_EQ(arg_ctx.registered.size(), 2U);
  EXPECT_EQ(arg_ctx.registered[0], std::make_pair(std::string("inner"), 0));
  EXPECT_EQ(arg_ctx.registered[1], std::make_pair(std::string("concat"), 2));
}

TEST(ExpressionTest, QueryExpression_EvaluateWithContext_ExecutesSubquery) {
  Schema schema("s", {Column("i", ValueType::kInt64)});
  Row row({Value(int64_t{7})});
  auto statement = std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{NamedExpression("v")},
      std::vector<std::string>{"t"}, nullptr);

  FakeEvaluationContext empty_ctx;
  const Expression exists_empty =
      QueryExpressionExp(statement, nullptr, true, false);
  EXPECT_EQ(exists_empty->Evaluate(row, schema, empty_ctx), Value(false));
  const Expression not_exists_empty =
      QueryExpressionExp(statement, nullptr, true, true);
  EXPECT_EQ(not_exists_empty->Evaluate(row, schema, empty_ctx), Value(true));
  EXPECT_EQ(empty_ctx.subquery_calls_, 2);

  FakeEvaluationContext filled_ctx({{Value(int64_t{7}), Value(int64_t{9})},
                                    {Value(int64_t{7}), Value(int64_t{9})}});
  const Expression exists = QueryExpressionExp(statement, nullptr, true, false);
  EXPECT_EQ(exists->Evaluate(row, schema, filled_ctx), Value(true));
  const Expression not_exists =
      QueryExpressionExp(statement, nullptr, true, true);
  EXPECT_EQ(not_exists->Evaluate(row, schema, filled_ctx), Value(false));

  FakeEvaluationContext scalar_ctx({{Value(int64_t{42})}});
  const Expression scalar =
      QueryExpressionExp(statement, nullptr, false, false);
  EXPECT_EQ(scalar->Evaluate(row, schema, scalar_ctx), Value(int64_t{42}));
  EXPECT_EQ(scalar->Evaluate(row, schema, empty_ctx), Value());

  const Expression in_subquery = QueryExpressionExp(
      statement, ConstantValueExp(Value(int64_t{7})), false, false);
  FakeEvaluationContext hit_ctx({{Value(int64_t{7}), Value()}});
  EXPECT_EQ(in_subquery->Evaluate(row, schema, hit_ctx), Value(true));
  const Expression miss_subquery = QueryExpressionExp(
      statement, ConstantValueExp(Value(int64_t{8})), false, false);
  FakeEvaluationContext null_list_ctx(
      {{Value(int64_t{1}), Value()}, {Value(int64_t{1}), Value()}});
  EXPECT_EQ(miss_subquery->Evaluate(row, schema, null_list_ctx), Value());
  FakeEvaluationContext plain_miss_ctx(
      {{Value(int64_t{1})}, {Value(int64_t{1})}});
  EXPECT_EQ(miss_subquery->Evaluate(row, schema, plain_miss_ctx), Value(false));
  const Expression struct_in_subquery = QueryExpressionExp(
      statement,
      ConstantValueExp(
          Value::Struct({{"f1", Value(int64_t{1})}, {"f2", Value()}})),
      false, false);
  FakeEvaluationContext struct_miss_ctx(
      {{Value::Struct({{"f1", Value(int64_t{1})}, {"f2", Value(int64_t{1})}})},
       {Value::Struct(
           {{"f1", Value(int64_t{2})}, {"f2", Value(int64_t{1})}})}});
  EXPECT_TRUE(
      struct_in_subquery->Evaluate(row, schema, struct_miss_ctx).IsNull());
  const Expression null_test_subquery =
      QueryExpressionExp(statement, ConstantValueExp(Value()), false, false);
  FakeEvaluationContext fresh_ctx({{Value(int64_t{1})}});
  EXPECT_EQ(null_test_subquery->Evaluate(row, schema, fresh_ctx), Value());

  const Expression not_in_subquery = QueryExpressionExp(
      statement, ConstantValueExp(Value(int64_t{8})), false, true);
  EXPECT_EQ(not_in_subquery->Evaluate(row, schema, null_list_ctx), Value());
  EXPECT_EQ(not_in_subquery->Evaluate(row, schema, plain_miss_ctx),
            Value(true));
}

TEST(ExpressionTest, UnaryExpression_EvaluateWithContext_ThreadsContext) {
  // P437: without a context-aware TryEvaluate override the base default
  // drops the context into the plain 2-arg evaluator, so a subquery under
  // NOT / IS NULL failed with "query expression requires relational
  // evaluation" even at a context root.
  Schema schema("s", {Column("i", ValueType::kInt64)});
  Row row({Value(int64_t{7})});
  auto statement = std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{NamedExpression("v")},
      std::vector<std::string>{"t"}, nullptr);

  FakeEvaluationContext filled_ctx({{Value(int64_t{7})}});
  const Expression not_exists =
      UnaryExpressionExp(QueryExpressionExp(statement, nullptr, true, false),
                         UnaryOperation::kNot);
  const StatusOr<Value> not_result =
      not_exists->TryEvaluate(row, schema, filled_ctx);
  ASSERT_TRUE(not_result.HasValue()) << ToString(not_result.GetStatus());
  EXPECT_EQ(not_result.Value(), Value(false));
  EXPECT_EQ(filled_ctx.subquery_calls_, 1);

  FakeEvaluationContext empty_ctx;
  const Expression scalar_is_null =
      UnaryExpressionExp(QueryExpressionExp(statement, nullptr, false, false),
                         UnaryOperation::kIsNull);
  const StatusOr<Value> is_null_result =
      scalar_is_null->TryEvaluate(row, schema, empty_ctx);
  ASSERT_TRUE(is_null_result.HasValue())
      << ToString(is_null_result.GetStatus());
  EXPECT_EQ(is_null_result.Value(), Value(true));
}

TEST(ExpressionTest, Expression_EvaluateWithContext_MatchesPlainEvaluator) {
  Schema schema("s", {Column("i", ValueType::kInt64)});
  Row row({Value(int64_t{5})});
  FakeEvaluationContext ctx;
  const Expression binary =
      BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kAdd,
                          ConstantValueExp(Value(int64_t{3})));
  const Expression negated = UnaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{3}))),
      UnaryOperation::kNot);
  const Expression case_expr = CaseExpressionExp(
      {{BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kGreaterThan,
                            ConstantValueExp(Value(int64_t{3}))),
        ConstantValueExp(Value(int64_t{10}))}},
      ConstantValueExp(Value(int64_t{20})));
  const Expression in_expr = InExpressionExp(
      ColumnValueExp("i"), {ConstantValueExp(Value(int64_t{4})),
                            ConstantValueExp(Value(int64_t{5}))});
  const Expression call = FunctionCallExp(
      "substr",
      {ConstantValueExp(Value("hello")), ConstantValueExp(Value(int64_t{2}))});

  EXPECT_EQ(binary->Evaluate(row, schema, ctx), binary->Evaluate(row, schema));
  EXPECT_EQ(negated->Evaluate(row, schema, ctx),
            negated->Evaluate(row, schema));
  EXPECT_EQ(case_expr->Evaluate(row, schema, ctx),
            case_expr->Evaluate(row, schema));
  EXPECT_EQ(in_expr->Evaluate(row, schema, ctx),
            in_expr->Evaluate(row, schema));
  EXPECT_EQ(call->Evaluate(row, schema, ctx), call->Evaluate(row, schema));
}

TEST(ExpressionTest, CastExpression_EvaluateAndResultType_HandlesTimestamps) {
  Row dummy({});
  Schema dummy_schema;

  Expression ts_cast = std::make_shared<CastExpression>(
      ConstantValueExp(Value("2023-06-15 10:00:00")), "TIMESTAMP");
  Value ts_val = ts_cast->Evaluate(dummy, dummy_schema);
  EXPECT_EQ(ts_val.type, ValueType::kTimestamp);

  Expression ts_cast_utc = std::make_shared<CastExpression>(
      ConstantValueExp(Value("2023-06-15 10:00:00 UTC+0530")), "TIMESTAMP");
  Value ts_val_utc = ts_cast_utc->Evaluate(dummy, dummy_schema);
  EXPECT_EQ(ts_val_utc.type, ValueType::kTimestamp);

  Expression ts_cast_gmt = std::make_shared<CastExpression>(
      ConstantValueExp(Value("2023-06-15 10:00:00 GMT-08")), "TIMESTAMP");
  Value ts_val_gmt = ts_cast_gmt->Evaluate(dummy, dummy_schema);
  EXPECT_EQ(ts_val_gmt.type, ValueType::kTimestamp);

  FakeEvaluationContext ctx;
  EXPECT_EQ(ts_cast->Evaluate(&dummy, dummy_schema, &dummy, dummy_schema),
            ts_cast->Evaluate(dummy, dummy_schema));
  EXPECT_EQ(ts_cast->Evaluate(dummy, dummy_schema, ctx),
            ts_cast->Evaluate(dummy, dummy_schema));
  EXPECT_EQ(ts_cast->ResultType(dummy_schema).GetType(), TypeTag::kTimestamp);
  EXPECT_EQ(ts_cast->ResultType(dummy_schema, dummy_schema).GetType(),
            TypeTag::kTimestamp);
  EXPECT_FALSE(ts_cast->ToString().empty());
}

TEST(ExpressionTest, CivilCastUsesTheSessionOffsetAtTheConvertedInstant) {
  struct RestoreZone {  // NOLINT(cppcoreguidelines-special-member-functions)
    std::string previous = GetDefaultTimeZone();
    ~RestoreZone() { SetDefaultTimeZone(previous); }
  } restore;
  const auto cast = [](const char* input, const char* target) {
    return CastExpressionExp(ConstantValueExp(Value(input)), target)
        ->Evaluate(Row(), Schema());
  };

  SetDefaultTimeZone("America/Los_Angeles");
  EXPECT_EQ(cast("0001-01-01 00:00:01.5", "TIMESTAMP"),
            Value::Timestamp(
                {.seconds = (ParseDateDays("0001-01-01") * kSecondsPerDay) +
                            (7 * 3600LL) + (52 * 60LL) + 59,
                 .nanos = 500'000'000}));
  // At the UTC instant 08:30, the first 01:30 is still in summer time.
  EXPECT_EQ(cast("2026-11-01 08:30:00+0000", "DATETIME"),
            Value::Datetime(
                {.seconds = (ParseDateDays("2026-11-01") * kSecondsPerDay) +
                            3600LL + (30 * 60LL)}));

  SetDefaultTimeZone("+09:00");
  EXPECT_EQ(cast("2026-01-02 23:45:00 UTC", "DATE"), Value::Date("2026-01-03"));
  EXPECT_EQ(cast("2026-01-02 23:45:00", "DATE"), Value::Date("2026-01-02"));
}

TEST(ExpressionTest, BinaryExpression_SpecialOperations_EvaluatesCorrectly) {
  Row dummy({});
  Schema dummy_schema;

  Expression bin_cols = BinaryExpressionExp(
      ColumnValueExp("col1"), BinaryOperation::kAdd, ColumnValueExp("col2"));
  EXPECT_EQ(bin_cols->TouchedColumns().size(), 2U);

  Expression like_nomatch = BinaryExpressionExp(
      ConstantValueExp(Value("hello")), BinaryOperation::kLike,
      ConstantValueExp(Value("world")));
  EXPECT_EQ(like_nomatch->Evaluate(dummy, dummy_schema), Value(false));

  Expression div_nan =
      BinaryExpressionExp(ConstantValueExp(Value(0.0)),
                          BinaryOperation::kDivide, ConstantValueExp(Value(0)));
  EXPECT_THROW(static_cast<void>((void)div_nan->Evaluate(dummy, dummy_schema)),
               std::runtime_error);

  Expression div_mixed =
      BinaryExpressionExp(ConstantValueExp(Value(10)), BinaryOperation::kDivide,
                          ConstantValueExp(Value(2.0)));
  EXPECT_DOUBLE_EQ(div_mixed->Evaluate(dummy, dummy_schema).value.double_value,
                   5.0);

  Expression mult_iv = BinaryExpressionExp(
      ConstantValueExp(Value(int64_t{3})), BinaryOperation::kMultiply,
      ConstantValueExp(Value("1-0 0:0:0")));
  EXPECT_EQ(mult_iv->Evaluate(dummy, dummy_schema).type, ValueType::kInterval);
  EXPECT_EQ(mult_iv->ResultType(dummy_schema).GetType(), TypeTag::kInterval);

  Expression date_cmp = BinaryExpressionExp(
      ConstantValueExp(Value("2023-01-01")), BinaryOperation::kEquals,
      ConstantValueExp(
          Value(Value::DateFromDays(ParseDateDays("2023-01-01")))));
  EXPECT_EQ(date_cmp->Evaluate(dummy, dummy_schema), Value(true));

  Expression div_zero_double = BinaryExpressionExp(
      ConstantValueExp(Value(1.0)), BinaryOperation::kDivide,
      ConstantValueExp(Value(0.0)));
  EXPECT_THROW(
      static_cast<void>((void)div_zero_double->Evaluate(dummy, dummy_schema)),
      std::runtime_error);

  Expression div_overflow_double = BinaryExpressionExp(
      ConstantValueExp(Value(std::numeric_limits<double>::max())),
      BinaryOperation::kDivide, ConstantValueExp(Value(1e-300)));
  EXPECT_THROW(static_cast<void>(
                   (void)div_overflow_double->Evaluate(dummy, dummy_schema)),
               std::runtime_error);

  Expression and_short =
      BinaryExpressionExp(ConstantValueExp(Value(0)), BinaryOperation::kAnd,
                          ColumnValueExp("unresolved"));
  EXPECT_EQ(and_short->Evaluate(&dummy, dummy_schema, &dummy, dummy_schema),
            Value(false));

  Expression or_short =
      BinaryExpressionExp(ConstantValueExp(Value(1)), BinaryOperation::kOr,
                          ColumnValueExp("unresolved"));
  EXPECT_EQ(or_short->Evaluate(&dummy, dummy_schema, &dummy, dummy_schema),
            Value(true));
}

TEST(ExpressionTest,
     ArrayExpression_EvaluateAndResultType_HandlesVariousTypes) {
  Row dummy({});
  Schema dummy_schema;

  auto arr_str = std::make_shared<ArrayExpression>(
      std::vector<Expression>{ConstantValueExp(Value("hello")),
                              ConstantValueExp(Value("world"))},
      "");
  Value v_str = arr_str->Evaluate(dummy, dummy_schema);
  EXPECT_TRUE(v_str.IsArray());

  auto arr_dbl = std::make_shared<ArrayExpression>(
      std::vector<Expression>{ConstantValueExp(Value(1.5)),
                              ConstantValueExp(Value(2.5))},
      "");
  Value v_dbl = arr_dbl->Evaluate(dummy, dummy_schema);
  EXPECT_TRUE(v_dbl.IsArray());

  auto arr_date = std::make_shared<ArrayExpression>(
      std::vector<Expression>{ConstantValueExp(
          Value(Value::DateFromDays(ParseDateDays("2023-01-01"))))},
      "");
  Value v_date = arr_date->Evaluate(dummy, dummy_schema);
  EXPECT_TRUE(v_date.IsArray());

  auto arr_bool = std::make_shared<ArrayExpression>(
      std::vector<Expression>{ConstantValueExp(Value(int64_t{1}))}, "BOOL");
  Value v_bool = arr_bool->Evaluate(dummy, dummy_schema);
  EXPECT_TRUE(v_bool.IsArray());

  auto arr_flt = std::make_shared<ArrayExpression>(
      std::vector<Expression>{ConstantValueExp(Value(int64_t{2}))}, "FLOAT64");
  Value v_flt = arr_flt->Evaluate(dummy, dummy_schema);
  EXPECT_TRUE(v_flt.IsArray());

  auto arr_date_coerce = std::make_shared<ArrayExpression>(
      std::vector<Expression>{ConstantValueExp(Value("2023-06-15"))}, "DATE");
  Value v_date_coerce = arr_date_coerce->Evaluate(dummy, dummy_schema);
  EXPECT_TRUE(v_date_coerce.IsArray());

  FakeEvaluationContext ctx;
  EXPECT_TRUE(
      arr_str->Evaluate(&dummy, dummy_schema, &dummy, dummy_schema).IsArray());
  EXPECT_TRUE(arr_str->Evaluate(dummy, dummy_schema, ctx).IsArray());
  EXPECT_EQ(arr_str->ResultType(dummy_schema).GetType(), TypeTag::kArray);
  EXPECT_EQ(arr_str->ResultType(dummy_schema, dummy_schema).GetType(),
            TypeTag::kArray);
  EXPECT_FALSE(arr_str->ToString().empty());
}

TEST(ExpressionTest,
     WindowFunctionExpression_EvaluateAndInspect_ThrowsOnEvaluateAndRenders) {
  auto node = std::make_shared<WindowFunctionCallExpression>();
  node->function = "SUM";
  node->args = {ColumnValueExp("x")};
  node->inner_order_by = {{ColumnValueExp("y"), true, std::nullopt}};
  node->inner_limit = 10;
  node->partition_by = {ColumnValueExp("p")};
  node->order_by = {{ColumnValueExp("o"), false, std::optional<bool>(true)}};
  node->has_frame = true;
  node->frame_unit = WindowFrameUnit::kRows;
  node->frame_start = {.type = WindowFrameBoundType::kUnboundedPreceding,
                       .offset = nullptr};
  node->frame_end = {.type = WindowFrameBoundType::kUnboundedFollowing,
                     .offset = nullptr};

  Row dummy({});
  Schema dummy_schema;
  EXPECT_THROW(static_cast<void>((void)node->Evaluate(dummy, dummy_schema)),
               std::runtime_error);
  EXPECT_EQ(node->TouchedColumns().size(), 4U);
  std::string s = node->ToString();
  EXPECT_NE(s.find("ORDER BY"), std::string::npos);
  EXPECT_NE(s.find("LIMIT"), std::string::npos);
  EXPECT_NE(s.find("UNBOUNDED FOLLOWING"), std::string::npos);
}

TEST(ExpressionTest, FunctionCall_VariousBuiltinFunctions_EvaluatesCorrectly) {
  Row dummy({});
  Schema dummy_schema;

  auto eval = [&](const std::string& name, const std::vector<Value>& args) {
    std::vector<Expression> exprs;
    exprs.reserve(args.size());
    for (const auto& a : args) {
      exprs.push_back(ConstantValueExp(a));
    }
    return FunctionCallExp(name, std::move(exprs))
        ->Evaluate(dummy, dummy_schema);
  };

  EXPECT_EQ(eval("coalesce", {Value(), Value(42)}), Value(42));
  EXPECT_EQ(eval("coalesce", {Value(), Value()}), Value());
  EXPECT_EQ(eval("concat", {Value("foo"), Value("bar")}), Value("foobar"));
  EXPECT_EQ(eval("concat", {Value(), Value("bar")}), Value());

  EXPECT_EQ(eval("substr", {Value("hello"), Value(int64_t{2})}), Value("ello"));
  EXPECT_EQ(
      eval("substr", {Value("hello"), Value(int64_t{2}), Value(int64_t{3})}),
      Value("ell"));
  EXPECT_EQ(
      eval("substr", {Value("hello"), Value(int64_t{2}), Value(int64_t{0})}),
      Value(""));
  EXPECT_EQ(eval("substr", {Value("hello"), Value(int64_t{10})}), Value(""));

  EXPECT_EQ(eval("extract_year", {Value("2023-08-25")}), Value(int64_t{2023}));
  EXPECT_EQ(eval("extract_month", {Value("2023-08-25")}), Value(int64_t{8}));
  EXPECT_EQ(eval("extract_day", {Value("2023-08-25")}), Value(int64_t{25}));

  EXPECT_FALSE(eval("current_timestamp", {}).IsNull());
  EXPECT_FALSE(eval("current_datetime", {}).IsNull());
  EXPECT_FALSE(eval("current_datetime", {Value("UTC")}).IsNull());
  EXPECT_FALSE(eval("current_date", {}).IsNull());
  EXPECT_FALSE(eval("current_date", {Value("UTC")}).IsNull());

  EXPECT_EQ(eval("string", {Value("2023-01-01"), Value("UTC+0530")}).type,
            ValueType::kVarChar);
  EXPECT_EQ(eval("string", {Value(Value::DateFromDays(100))}),
            Value("1970-04-11"));
  EXPECT_EQ(eval("string", {Value(int64_t{123})}), Value("123"));

  EXPECT_EQ(
      eval("format_timestamp",
           {Value("%Y-%m-%d"), Value("2023-06-15 10:00:00"), Value("UTC")}),
      Value("2023-06-15"));
  // FORMAT_TIMESTAMP resolves the zone's offset at the TIMESTAMP instant,
  // not at its UTC fields read as local wall time: 2020-03-08 06:30 UTC is
  // still before the 10:00 UTC PST->PDT transition, so America/Los_Angeles
  // is PST (-08:00) and the render is 22:30 on 03-07 (an instant, unlike a
  // local 06:30 which would already be PDT).
  EXPECT_EQ(
      eval("format_timestamp", {Value("%F %T"), Value("2020-03-08 06:30:00+00"),
                                Value("America/Los_Angeles")}),
      Value("2020-03-07 22:30:00"));
  // The PDT->PST fall-back on 2020-11-01 is symmetric: 08:30 UTC is still
  // PDT (-07:00), so the render is 01:30, not 00:30.
  EXPECT_EQ(
      eval("format_timestamp", {Value("%F %T"), Value("2020-11-01 08:30:00+00"),
                                Value("America/Los_Angeles")}),
      Value("2020-11-01 01:30:00"));
  EXPECT_EQ(eval("format_datetime",
                 {Value("%Y/%m/%d"), Value("2023-06-15 10:00:00")}),
            Value("2023/06/15"));
  EXPECT_EQ(eval("format_date", {Value("%Y"), Value("2023-06-15")}),
            Value("2023"));

  EXPECT_EQ(
      eval("parse_timestamp", {Value("%Y-%m-%d %H:%M:%S"),
                               Value("2023-06-15 10:00:00"), Value("UTC")}),
      Value::Timestamp(
          {.seconds = (ParseDateDays("2023-06-15") * kSecondsPerDay) +
                      (10 * 3600LL)}));
  EXPECT_EQ(eval("parse_timestamp",
                 {Value("%%%z %Y-%m-%d"), Value("%+0000 2000-01-01"),
                  Value("Asia/Tokyo")}),
            Value::Timestamp(
                {.seconds = ParseDateDays("2000-01-01") * kSecondsPerDay}));
  EXPECT_EQ(
      eval("parse_timestamp", {Value("%%z %Y-%m-%d"), Value("%z 2000-01-01"),
                               Value("Asia/Tokyo")}),
      Value::Timestamp(
          {.seconds = (ParseDateDays("1999-12-31") * kSecondsPerDay) +
                      (15 * 3600LL)}));
}

TEST(ExpressionTest,
     CaseExpression_WithTwoRowsAndUnifiedType_EvaluatesAndInfersType) {
  Schema left_schema("L", {Column("a", ValueType::kInt64)});
  Schema right_schema("R", {Column("b", ValueType::kInt64)});
  Row left_row({Value(int64_t{10})});
  Row right_row({Value(int64_t{20})});

  CaseExpression case_exp(
      {std::make_pair(
          BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kEquals,
                              ConstantValueExp(Value(int64_t{10}))),
          ColumnValueExp("b"))},
      ConstantValueExp(Value(int64_t{99})));
  EXPECT_EQ(case_exp.Evaluate(&left_row, left_schema, &right_row, right_schema),
            Value(int64_t{20}));

  CaseExpression case_mismatch(
      {std::make_pair(ConstantValueExp(Value(1)),
                      ConstantValueExp(Value(int64_t{1})))},
      ConstantValueExp(Value(std::string("str"))));
  EXPECT_EQ(case_mismatch.ResultType(left_schema).GetType(), TypeTag::kInvalid);
  EXPECT_EQ(case_mismatch.ResultType(left_schema, right_schema).GetType(),
            TypeTag::kInvalid);

  CaseExpression case_empty({}, nullptr);
  EXPECT_EQ(case_empty.ResultType(left_schema).GetType(), TypeTag::kInvalid);
}

TEST(ExpressionTest, InExpression_EvaluateWithTwoRows_EvaluatesCorrectly) {
  Schema left_schema("L", {Column("a", ValueType::kInt64)});
  Schema right_schema("R", {Column("b", ValueType::kInt64)});
  Row left_row({Value(int64_t{10})});
  Row right_row({Value(int64_t{20})});

  InExpression in_exp(
      ColumnValueExp("a"),
      {ColumnValueExp("b"), ConstantValueExp(Value(int64_t{10}))});
  EXPECT_EQ(in_exp.Evaluate(&left_row, left_schema, &right_row, right_schema),
            Value(true));

  InExpression in_nomatch(ColumnValueExp("a"), {ColumnValueExp("b")});
  EXPECT_EQ(
      in_nomatch.Evaluate(&left_row, left_schema, &right_row, right_schema),
      Value(false));
}

TEST(ExpressionTest, Expression_PathologicalPatterns_EvaluatesCorrectly) {
  Row dummy({});
  Schema dummy_schema;

  Expression current = ConstantValueExp(Value(int64_t{1}));
  for (int i = 0; i < 30; ++i) {
    current = BinaryExpressionExp(std::move(current), BinaryOperation::kAdd,
                                  ConstantValueExp(Value(int64_t{1})));
  }
  EXPECT_EQ(current->Evaluate(dummy, dummy_schema), Value(int64_t{31}));

  double nan_val = std::numeric_limits<double>::quiet_NaN();
  double inf_val = std::numeric_limits<double>::infinity();
  double min_subnormal = std::numeric_limits<double>::denorm_min();

  Expression exp_nan_cmp = BinaryExpressionExp(
      ConstantValueExp(Value(nan_val)), BinaryOperation::kEquals,
      ConstantValueExp(Value(nan_val)));
  EXPECT_EQ(exp_nan_cmp->Evaluate(dummy, dummy_schema), Value(int64_t{0}));

  Expression exp_inf_arith = BinaryExpressionExp(
      ConstantValueExp(Value(inf_val)), BinaryOperation::kSubtract,
      ConstantValueExp(Value(1e300)));
  Value inf_res = exp_inf_arith->Evaluate(dummy, dummy_schema);
  EXPECT_EQ(inf_res.type, ValueType::kDouble);
  EXPECT_TRUE(std::isinf(inf_res.value.double_value));
  EXPECT_GT(inf_res.value.double_value, 0.0);

  Expression exp_inf_minus_inf = BinaryExpressionExp(
      ConstantValueExp(Value(inf_val)), BinaryOperation::kSubtract,
      ConstantValueExp(Value(inf_val)));
  Value nan_res = exp_inf_minus_inf->Evaluate(dummy, dummy_schema);
  EXPECT_EQ(nan_res.type, ValueType::kDouble);
  EXPECT_TRUE(std::isnan(nan_res.value.double_value));

  Expression exp_subnorm = BinaryExpressionExp(
      ConstantValueExp(Value(min_subnormal)), BinaryOperation::kMultiply,
      ConstantValueExp(Value(2.0)));
  EXPECT_EQ(exp_subnorm->Evaluate(dummy, dummy_schema),
            Value(min_subnormal * 2.0));

  int64_t int_min = std::numeric_limits<int64_t>::min();
  int64_t int_max = std::numeric_limits<int64_t>::max();

  Expression exp_int_min_plus_zero = BinaryExpressionExp(
      ConstantValueExp(Value(int_min)), BinaryOperation::kAdd,
      ConstantValueExp(Value(int64_t{0})));
  EXPECT_EQ(exp_int_min_plus_zero->Evaluate(dummy, dummy_schema),
            Value(int_min));

  Expression exp_int_max_minus_zero = BinaryExpressionExp(
      ConstantValueExp(Value(int_max)), BinaryOperation::kSubtract,
      ConstantValueExp(Value(int64_t{0})));
  EXPECT_EQ(exp_int_max_minus_zero->Evaluate(dummy, dummy_schema),
            Value(int_max));

  Expression case_safe = CaseExpressionExp(
      {{ConstantValueExp(Value(1)), ConstantValueExp(Value(int64_t{42}))}},
      BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                          BinaryOperation::kDivide,
                          ConstantValueExp(Value(int64_t{0}))));
  EXPECT_EQ(case_safe->Evaluate(dummy, dummy_schema), Value(42.0));

  Expression and_safe = BinaryExpressionExp(
      ConstantValueExp(Value(0)), BinaryOperation::kAnd,
      BinaryExpressionExp(ConstantValueExp(Value(int64_t{10})),
                          BinaryOperation::kDivide,
                          ConstantValueExp(Value(int64_t{0}))));
  EXPECT_EQ(and_safe->Evaluate(dummy, dummy_schema), Value(false));

  Expression or_safe = BinaryExpressionExp(
      ConstantValueExp(Value(1)), BinaryOperation::kOr,
      BinaryExpressionExp(ConstantValueExp(Value(int64_t{10})),
                          BinaryOperation::kDivide,
                          ConstantValueExp(Value(int64_t{0}))));
  EXPECT_EQ(or_safe->Evaluate(dummy, dummy_schema), Value(true));

  Expression mixed_eq = BinaryExpressionExp(ConstantValueExp(Value("123")),
                                            BinaryOperation::kEquals,
                                            ConstantValueExp(Value("123")));
  EXPECT_EQ(mixed_eq->Evaluate(dummy, dummy_schema), Value(int64_t{1}));

  Expression unary_chain = ConstantValueExp(Value(int64_t{7}));
  for (int i = 0; i < 10; ++i) {
    unary_chain =
        UnaryExpressionExp(std::move(unary_chain), UnaryOperation::kMinus);
  }
  EXPECT_EQ(unary_chain->Evaluate(dummy, dummy_schema), Value(int64_t{7}));
}

TEST(ExpressionTest, IsDistinctFromSemantics) {
  Row row;
  Schema schema;
  const double nan_val = std::numeric_limits<double>::quiet_NaN();

  auto eval = [&](const Value& left, BinaryOperation op, const Value& right) {
    return BinaryExpressionExp(ConstantValueExp(left), op,
                               ConstantValueExp(right))
        ->Evaluate(row, schema);
  };

  // 1. Mixed int64 and double
  EXPECT_EQ(
      eval(Value(int64_t{5}), BinaryOperation::kIsDistinctFrom, Value(5.0)),
      Value(false));
  EXPECT_EQ(
      eval(Value(int64_t{5}), BinaryOperation::kIsNotDistinctFrom, Value(5.0)),
      Value(true));
  EXPECT_EQ(
      eval(Value(int64_t{5}), BinaryOperation::kIsDistinctFrom, Value(5.1)),
      Value(true));
  EXPECT_EQ(
      eval(Value(int64_t{5}), BinaryOperation::kIsNotDistinctFrom, Value(5.1)),
      Value(false));

  // 2. Signed vs unsigned integers
  const Value uint64_max =
      Value(static_cast<int64_t>(18446744073709551615ULL)).WithUnsigned();
  const Value int64_neg1 = Value(int64_t{-1});
  EXPECT_EQ(eval(uint64_max, BinaryOperation::kIsDistinctFrom, int64_neg1),
            Value(true));
  EXPECT_EQ(eval(uint64_max, BinaryOperation::kIsNotDistinctFrom, int64_neg1),
            Value(false));
  const Value uint64_one = Value(static_cast<int64_t>(1)).WithUnsigned();
  const Value int64_one = Value(int64_t{1});
  EXPECT_EQ(eval(uint64_one, BinaryOperation::kIsDistinctFrom, int64_one),
            Value(false));
  EXPECT_EQ(eval(uint64_one, BinaryOperation::kIsNotDistinctFrom, int64_one),
            Value(true));

  // 3. NaNs
  EXPECT_EQ(
      eval(Value(nan_val), BinaryOperation::kIsDistinctFrom, Value(nan_val)),
      Value(false));
  EXPECT_EQ(
      eval(Value(nan_val), BinaryOperation::kIsNotDistinctFrom, Value(nan_val)),
      Value(true));
  EXPECT_EQ(eval(Value(nan_val), BinaryOperation::kIsDistinctFrom, Value(1.0)),
            Value(true));
  EXPECT_EQ(
      eval(Value(nan_val), BinaryOperation::kIsNotDistinctFrom, Value(1.0)),
      Value(false));
  EXPECT_EQ(
      eval(Value(nan_val), BinaryOperation::kIsDistinctFrom, Value(int64_t{1})),
      Value(true));
  EXPECT_EQ(eval(Value(nan_val), BinaryOperation::kIsNotDistinctFrom,
                 Value(int64_t{1})),
            Value(false));

  // 4. NULLs
  EXPECT_EQ(eval(Value(), BinaryOperation::kIsDistinctFrom, Value()),
            Value(false));
  EXPECT_EQ(eval(Value(), BinaryOperation::kIsNotDistinctFrom, Value()),
            Value(true));
  EXPECT_EQ(eval(Value(int64_t{1}), BinaryOperation::kIsDistinctFrom, Value()),
            Value(true));
  EXPECT_EQ(
      eval(Value(int64_t{1}), BinaryOperation::kIsNotDistinctFrom, Value()),
      Value(false));
  EXPECT_EQ(eval(Value(), BinaryOperation::kIsDistinctFrom, Value(nan_val)),
            Value(true));
  EXPECT_EQ(eval(Value(), BinaryOperation::kIsNotDistinctFrom, Value(nan_val)),
            Value(false));

  // 5. Date and string coercion
  EXPECT_EQ(eval(Value::Date("2023-01-01"), BinaryOperation::kIsDistinctFrom,
                 Value("2023-01-01")),
            Value(false));
  EXPECT_EQ(eval(Value::Date("2023-01-01"), BinaryOperation::kIsNotDistinctFrom,
                 Value("2023-01-01")),
            Value(true));
  EXPECT_EQ(eval(Value::Date("2023-01-01"), BinaryOperation::kIsDistinctFrom,
                 Value("2023-01-02")),
            Value(true));

  // 6. Incompatible types raise error
  EXPECT_THROW(eval(Value("hello"), BinaryOperation::kIsDistinctFrom,
                    Value(int64_t{123})),
               std::runtime_error);
}

TEST(ExpressionTest, UnsignedInt64_BinaryOperations) {
  Row dummy_row;
  Schema dummy_schema;
  const Value umax =
      Value(static_cast<int64_t>(std::numeric_limits<uint64_t>::max()))
          .WithUnsigned();
  const Value u10 = Value(int64_t{10}).WithUnsigned();

  // Modulo on UINT64
  auto mod_expr = BinaryExpressionExp(
      ConstantValueExp(umax), BinaryOperation::kModulo, ConstantValueExp(u10));
  auto mod_res = mod_expr->Evaluate(dummy_row, dummy_schema);
  EXPECT_TRUE(mod_res.IsUnsigned());
  EXPECT_EQ(static_cast<uint64_t>(mod_res.value.int_value), 5ULL);

  // Divide on UINT64 and Double
  auto div_expr =
      BinaryExpressionExp(ConstantValueExp(umax), BinaryOperation::kDivide,
                          ConstantValueExp(Value(2.0)));
  auto div_res = div_expr->Evaluate(dummy_row, dummy_schema);
  EXPECT_EQ(div_res.type, ValueType::kDouble);
  EXPECT_GT(div_res.value.double_value, 9.0e18);

  // Mixed comparison between UINT64 and Double
  auto cmp_gt =
      BinaryExpressionExp(ConstantValueExp(umax), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(0.0)));
  EXPECT_EQ(cmp_gt->Evaluate(dummy_row, dummy_schema), Value(true));

  auto cmp_lt =
      BinaryExpressionExp(ConstantValueExp(Value(0.0)),
                          BinaryOperation::kLessThan, ConstantValueExp(umax));
  EXPECT_EQ(cmp_lt->Evaluate(dummy_row, dummy_schema), Value(true));

  auto cmp_neg =
      BinaryExpressionExp(ConstantValueExp(umax), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(-5.0)));
  EXPECT_EQ(cmp_neg->Evaluate(dummy_row, dummy_schema), Value(true));
}

TEST(ExpressionTest, CastExpression_UnsignedInt64) {
  Row dummy_row;
  Schema dummy_schema;
  const Value umax =
      Value(static_cast<int64_t>(std::numeric_limits<uint64_t>::max()))
          .WithUnsigned();
  const Value u10 = Value(int64_t{10}).WithUnsigned();

  // 1. UINT64 -> INT64: umax exceeds INT64_MAX -> throws out of range
  auto cast_umax_int64 =
      CastExpressionExp(ConstantValueExp(umax), "INT64", false);
  EXPECT_THROW(static_cast<void>(
                   (void)cast_umax_int64->Evaluate(dummy_row, dummy_schema)),
               std::runtime_error);

  // 2. SAFE_CAST UINT64 -> INT64: umax returns NULL
  auto safe_cast_umax_int64 =
      CastExpressionExp(ConstantValueExp(umax), "INT64", true);
  EXPECT_TRUE(safe_cast_umax_int64->Evaluate(dummy_row, dummy_schema).IsNull());

  // 3. UINT64 -> INT64: in-range value converts to signed INT64
  auto cast_u10_int64 =
      CastExpressionExp(ConstantValueExp(u10), "INT64", false);
  Value res_u10_int64 = cast_u10_int64->Evaluate(dummy_row, dummy_schema);
  EXPECT_FALSE(res_u10_int64.IsUnsigned());
  EXPECT_EQ(res_u10_int64.value.int_value, 10LL);

  // 4. UINT64 -> INT32: umax throws out of range
  auto cast_umax_int32 =
      CastExpressionExp(ConstantValueExp(umax), "INT32", false);
  EXPECT_THROW(static_cast<void>(
                   (void)cast_umax_int32->Evaluate(dummy_row, dummy_schema)),
               std::runtime_error);

  // 5. UINT64 -> UINT32: umax throws out of range
  auto cast_umax_uint32 =
      CastExpressionExp(ConstantValueExp(umax), "UINT32", false);
  EXPECT_THROW(static_cast<void>(
                   (void)cast_umax_uint32->Evaluate(dummy_row, dummy_schema)),
               std::runtime_error);

  // 6. UINT64 -> DOUBLE: umax converts to positive float >= 1.8e19
  auto cast_umax_double =
      CastExpressionExp(ConstantValueExp(umax), "DOUBLE", false);
  Value res_double = cast_umax_double->Evaluate(dummy_row, dummy_schema);
  EXPECT_EQ(res_double.type, ValueType::kDouble);
  EXPECT_GT(res_double.value.double_value, 1.8e19);

  // 7. UINT64 -> STRING: umax formats as "18446744073709551615"
  auto cast_umax_str =
      CastExpressionExp(ConstantValueExp(umax), "STRING", false);
  Value res_str = cast_umax_str->Evaluate(dummy_row, dummy_schema);
  EXPECT_EQ(res_str.type, ValueType::kVarChar);
  EXPECT_EQ(std::string(res_str.value.varchar_value), "18446744073709551615");

  // 8. STRING -> UINT64: dec string >= 2^63 parses accurately into UINT64
  auto cast_str_umax = CastExpressionExp(
      ConstantValueExp(Value("18446744073709551615")), "UINT64", false);
  Value res_str_umax = cast_str_umax->Evaluate(dummy_row, dummy_schema);
  EXPECT_TRUE(res_str_umax.IsUnsigned());
  EXPECT_EQ(static_cast<uint64_t>(res_str_umax.value.int_value),
            std::numeric_limits<uint64_t>::max());

  // 9. STRING -> UINT64: negative decimal string throws
  auto cast_neg_str_u64 =
      CastExpressionExp(ConstantValueExp(Value("-1")), "UINT64", false);
  EXPECT_THROW(static_cast<void>(
                   (void)cast_neg_str_u64->Evaluate(dummy_row, dummy_schema)),
               std::runtime_error);

  // 10. FLOAT -> UINT64: 1e19 (between 2^63 and 2^64-1) converts accurately
  auto cast_float_u64 =
      CastExpressionExp(ConstantValueExp(Value(1e19)), "UINT64", false);
  Value res_float_u64 = cast_float_u64->Evaluate(dummy_row, dummy_schema);
  EXPECT_TRUE(res_float_u64.IsUnsigned());
  EXPECT_EQ(static_cast<uint64_t>(res_float_u64.value.int_value),
            static_cast<uint64_t>(1e19));

  // 11. INT64 -> INT8: 300 is out of range
  auto cast_300_int8 =
      CastExpressionExp(ConstantValueExp(Value(int64_t{300})), "INT8", false);
  EXPECT_THROW(
      static_cast<void>((void)cast_300_int8->Evaluate(dummy_row, dummy_schema)),
      std::runtime_error);

  // 12. INT64 -> UINT32: -1 is out of range
  auto cast_neg_uint32 =
      CastExpressionExp(ConstantValueExp(Value(int64_t{-1})), "UINT32", false);
  EXPECT_THROW(static_cast<void>(
                   (void)cast_neg_uint32->Evaluate(dummy_row, dummy_schema)),
               std::runtime_error);
}

TEST(ExpressionTest, CastExpression_ValidationAndSafeCast) {
  Row dummy_row;
  Schema dummy_schema;

  // 1. Invalid DATETIME strings
  auto cast_bad_dt =
      CastExpressionExp(ConstantValueExp(Value("abc")), "DATETIME", false);
  EXPECT_THROW(
      static_cast<void>((void)cast_bad_dt->Evaluate(dummy_row, dummy_schema)),
      std::runtime_error);
  auto safe_cast_bad_dt =
      CastExpressionExp(ConstantValueExp(Value("abc")), "DATETIME", true);
  EXPECT_TRUE(safe_cast_bad_dt->Evaluate(dummy_row, dummy_schema).IsNull());

  auto cast_invalid_dt_month = CastExpressionExp(
      ConstantValueExp(Value("2024-13-45 00:00:00")), "DATETIME", false);
  EXPECT_THROW(static_cast<void>((void)cast_invalid_dt_month->Evaluate(
                   dummy_row, dummy_schema)),
               std::runtime_error);
  auto safe_cast_invalid_dt_month = CastExpressionExp(
      ConstantValueExp(Value("2024-13-45 00:00:00")), "DATETIME", true);
  EXPECT_TRUE(
      safe_cast_invalid_dt_month->Evaluate(dummy_row, dummy_schema).IsNull());

  auto cast_invalid_feb30 = CastExpressionExp(
      ConstantValueExp(Value("2024-02-30 00:00:00")), "DATETIME", false);
  EXPECT_THROW(static_cast<void>(
                   (void)cast_invalid_feb30->Evaluate(dummy_row, dummy_schema)),
               std::runtime_error);

  auto cast_valid_dt = CastExpressionExp(
      ConstantValueExp(Value("2024-01-01 12:30:00")), "DATETIME", false);
  Value valid_dt = cast_valid_dt->Evaluate(dummy_row, dummy_schema);
  EXPECT_EQ(valid_dt.type, ValueType::kDatetime);
  EXPECT_EQ(valid_dt.AsString(), "2024-01-01 12:30:00");

  // 2. Invalid TIMESTAMP strings
  auto cast_bad_ts =
      CastExpressionExp(ConstantValueExp(Value("abc")), "TIMESTAMP", false);
  EXPECT_THROW(
      static_cast<void>((void)cast_bad_ts->Evaluate(dummy_row, dummy_schema)),
      std::runtime_error);
  auto safe_cast_bad_ts =
      CastExpressionExp(ConstantValueExp(Value("abc")), "TIMESTAMP", true);
  EXPECT_TRUE(safe_cast_bad_ts->Evaluate(dummy_row, dummy_schema).IsNull());

  auto cast_invalid_ts = CastExpressionExp(
      ConstantValueExp(Value("2024-13-45 00:00:00 UTC")), "TIMESTAMP", false);
  EXPECT_THROW(static_cast<void>(
                   (void)cast_invalid_ts->Evaluate(dummy_row, dummy_schema)),
               std::runtime_error);

  // 3. Invalid TIME strings
  auto cast_bad_tm =
      CastExpressionExp(ConstantValueExp(Value("abc")), "TIME", false);
  EXPECT_THROW(
      static_cast<void>((void)cast_bad_tm->Evaluate(dummy_row, dummy_schema)),
      std::runtime_error);
  auto safe_cast_bad_tm =
      CastExpressionExp(ConstantValueExp(Value("abc")), "TIME", true);
  EXPECT_TRUE(safe_cast_bad_tm->Evaluate(dummy_row, dummy_schema).IsNull());

  auto cast_invalid_tm_hour =
      CastExpressionExp(ConstantValueExp(Value("25:00:00")), "TIME", false);
  EXPECT_THROW(static_cast<void>((void)cast_invalid_tm_hour->Evaluate(
                   dummy_row, dummy_schema)),
               std::runtime_error);
  auto safe_cast_invalid_tm_hour =
      CastExpressionExp(ConstantValueExp(Value("25:00:00")), "TIME", true);
  EXPECT_TRUE(
      safe_cast_invalid_tm_hour->Evaluate(dummy_row, dummy_schema).IsNull());

  auto cast_valid_tm =
      CastExpressionExp(ConstantValueExp(Value("12:34:56")), "TIME", false);
  Value valid_tm = cast_valid_tm->Evaluate(dummy_row, dummy_schema);
  EXPECT_EQ(valid_tm.type, ValueType::kTime);
  EXPECT_EQ(valid_tm.AsString(), "12:34:56");

  // 4. Out-of-range INT64 -> DATE
  auto cast_huge_days = CastExpressionExp(
      ConstantValueExp(Value(int64_t{20000000})), "DATE", false);
  EXPECT_THROW(static_cast<void>(
                   (void)cast_huge_days->Evaluate(dummy_row, dummy_schema)),
               std::runtime_error);
  auto safe_cast_huge_days = CastExpressionExp(
      ConstantValueExp(Value(int64_t{20000000})), "DATE", true);
  EXPECT_TRUE(safe_cast_huge_days->Evaluate(dummy_row, dummy_schema).IsNull());

  auto cast_valid_days =
      CastExpressionExp(ConstantValueExp(Value(int64_t{0})), "DATE", false);
  Value valid_days = cast_valid_days->Evaluate(dummy_row, dummy_schema);
  EXPECT_EQ(valid_days.type, ValueType::kDate);
  EXPECT_EQ(valid_days.DateDays(), 0);

  // 5. Overflowing FLOAT32
  auto cast_overflow_f32 =
      CastExpressionExp(ConstantValueExp(Value(1e100)), "FLOAT32", false);
  EXPECT_THROW(static_cast<void>(
                   (void)cast_overflow_f32->Evaluate(dummy_row, dummy_schema)),
               std::runtime_error);
  auto safe_cast_overflow_f32 =
      CastExpressionExp(ConstantValueExp(Value(1e100)), "FLOAT32", true);
  EXPECT_TRUE(
      safe_cast_overflow_f32->Evaluate(dummy_row, dummy_schema).IsNull());

  auto cast_overflow_str_f32 =
      CastExpressionExp(ConstantValueExp(Value("1e100")), "FLOAT32", false);
  EXPECT_THROW(static_cast<void>((void)cast_overflow_str_f32->Evaluate(
                   dummy_row, dummy_schema)),
               std::runtime_error);
  auto safe_cast_overflow_str_f32 =
      CastExpressionExp(ConstantValueExp(Value("1e100")), "FLOAT32", true);
  EXPECT_TRUE(
      safe_cast_overflow_str_f32->Evaluate(dummy_row, dummy_schema).IsNull());
}

TEST(ExpressionTest,
     AggregateExpressionToStringIncludesFilterAndSecondaryArgument) {
  auto filtered_count = std::make_shared<AggregateExpression>(
      AggregationType::kCount, ColumnValueExp("x"), false);
  filtered_count->SetWhereFilter(
      BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{0}))));
  Expression unfiltered_count =
      AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("x"));
  EXPECT_NE(filtered_count->ToString(), unfiltered_count->ToString());
  EXPECT_EQ(filtered_count->ToString(), "COUNT(x WHERE (x > 0))");
}

TEST(ExpressionTest, CastStringWithHyphensToBytesPreservesRawBytes) {
  Row dummy_row;
  Schema dummy_schema;
  auto cast_date_str =
      CastExpressionExp(ConstantValueExp(Value("2026-01-02")), "BYTES", false);
  Value date_bytes = cast_date_str->Evaluate(dummy_row, dummy_schema);
  ASSERT_EQ(date_bytes.type, ValueType::kBytes);
  EXPECT_EQ(std::string(date_bytes.value.varchar_value), "2026-01-02");

  auto cast_uuid_str = CastExpressionExp(
      ConstantValueExp(Value("550e8400-e29b-41d4-a716-446655440000")), "BYTES",
      false);
  Value uuid_bytes = cast_uuid_str->Evaluate(dummy_row, dummy_schema);
  ASSERT_EQ(uuid_bytes.type, ValueType::kBytes);
  EXPECT_EQ(std::string(uuid_bytes.value.varchar_value),
            "550e8400-e29b-41d4-a716-446655440000");
}

TEST(ExpressionTest, StrposAndInstrUseUtf8CodePointPositionsInAstEvaluation) {
  Row dummy_row;
  Schema dummy_schema;
  // "あいう" is 3 UTF-8 code points (9 bytes). "い" is at code point 2, "う"
  // at 3.
  auto strpos_expr = FunctionCallExp(
      "strpos",
      {ConstantValueExp(Value("あいう")), ConstantValueExp(Value("う"))});
  Value strpos_val = strpos_expr->Evaluate(dummy_row, dummy_schema);
  EXPECT_EQ(strpos_val, Value(int64_t{3}));

  auto instr_expr =
      FunctionCallExp("instr", {ConstantValueExp(Value("あいうあい")),
                                ConstantValueExp(Value("い")),
                                ConstantValueExp(Value(int64_t{1})),
                                ConstantValueExp(Value(int64_t{2}))});
  Value instr_val = instr_expr->Evaluate(dummy_row, dummy_schema);
  EXPECT_EQ(instr_val, Value(int64_t{5}));
}

TEST(ExpressionTest, UnixTimestampsBefore1677AndAfter2262DoNotWrapInt64Nanos) {
  Row dummy_row;
  Schema dummy_schema;
  auto pre_1677 = FunctionCallExp(
      "unix_seconds", {ConstantValueExp(Value("0001-01-01 00:00:00+00"))});
  Value pre_val = pre_1677->Evaluate(dummy_row, dummy_schema);
  EXPECT_EQ(pre_val, Value(int64_t{-62135596800LL}));

  auto post_2262 = FunctionCallExp(
      "unix_seconds", {ConstantValueExp(Value("9999-12-31 23:59:59+00"))});
  Value post_val = post_2262->Evaluate(dummy_row, dummy_schema);
  EXPECT_EQ(post_val, Value(int64_t{253402300799LL}));
}

TEST(ExpressionTest, IferrorJoinContextOverloadNormalizesBranchesToDouble) {
  Row empty_row;
  Schema empty_schema;
  auto iferror_expr = FunctionCallExp(
      "iferror",
      {ConstantValueExp(Value(int64_t{42})), ConstantValueExp(Value(1.5))});
  StatusOr<Value> single_eval =
      iferror_expr->TryEvaluate(empty_row, empty_schema);
  StatusOr<Value> join_eval = iferror_expr->TryEvaluate(
      &empty_row, empty_schema, &empty_row, empty_schema);
  ASSERT_TRUE(single_eval.HasValue());
  ASSERT_TRUE(join_eval.HasValue());
  EXPECT_EQ(single_eval.Value().type, ValueType::kDouble);
  EXPECT_EQ(join_eval.Value().type, ValueType::kDouble);
  EXPECT_EQ(single_eval.Value(), join_eval.Value());
}

TEST(ExpressionTest, TimestampShapedTextIsNotIntervalArithmetic) {
  Row row;
  Schema schema;
  const Expression ts = ConstantValueExp(Value("2020-01-01 00:00:00"));
  // A timestamp spelling also has '-' before ' ', but it is not an interval.
  // With two untagged operands the VARCHAR+VARCHAR add/sub fast path used to
  // misparse both as intervals and return an interval-tagged value instead of
  // reporting the unsupported operation.
  for (const BinaryOperation op :
       {BinaryOperation::kAdd, BinaryOperation::kSubtract}) {
    EXPECT_THROW(static_cast<void>(
                     BinaryExpressionExp(ts, op, ts)->Evaluate(row, schema)),
                 std::runtime_error);
  }
}

// P369: an explicit collation conflict must reject, not silently fold both
// sides to CI.  The IN arm had the gate; ANY/ALL shared the quantified kernel
// without it.
TEST(ExpressionTest, QuantifiedComparisonRejectsExplicitCollationConflict) {
  const Value probe =
      Value(std::string("A")).WithCollation(static_cast<uint8_t>(1));
  const Value ci =
      Value(std::string("a")).WithCollation(static_cast<uint8_t>(2));
  const Value plain = Value(std::string("a"));

  const StatusOr<Value> conflict_any = TryEvaluateQuantifiedComparison(
      BinaryOperation::kEquals, QuantifierMode::kAny, probe, {ci});
  ASSERT_FALSE(conflict_any.HasValue());
  EXPECT_NE(conflict_any.GetStatus().GetMessage().find("Collation conflict"),
            std::string::npos);
  const StatusOr<Value> conflict_all = TryEvaluateQuantifiedComparison(
      BinaryOperation::kNotEquals, QuantifierMode::kAll, probe, {ci, plain});
  EXPECT_FALSE(conflict_all.HasValue());

  // Unchanged behaviour: one-sided CI still resolves to case-insensitive,
  // and no-CI comparisons stay binary.
  const StatusOr<Value> folded = TryEvaluateQuantifiedComparison(
      BinaryOperation::kEquals, QuantifierMode::kAny, plain, {ci});
  ASSERT_TRUE(folded.HasValue()) << ToString(folded.GetStatus());
  EXPECT_TRUE(folded.Value().Truthy());
  const StatusOr<Value> binary = TryEvaluateQuantifiedComparison(
      BinaryOperation::kEquals, QuantifierMode::kAny, plain,
      {Value(std::string("A"))});
  ASSERT_TRUE(binary.HasValue());
  EXPECT_FALSE(binary.Value().Truthy());
}

// Bug 10781: quantified comparisons short-circuit on the first decisive row,
// so a collation conflict in a later, never-examined candidate must not turn a
// decided TRUE (ANY) / FALSE (ALL) into an error — matching IN's
// `if (found) break;` rule.
TEST(ExpressionTest, QuantifiedComparisonShortCircuitsBeforeLaterConflict) {
  const Value probe = Value(std::string("A")).WithCollation(1);
  const Value matching = Value(std::string("A")).WithCollation(1);
  const Value binary_other = Value(std::string("b")).WithCollation(1);
  const Value ci_conflict = Value(std::string("b")).WithCollation(2);

  // ANY: the first row already equals the probe, so the conflicting second
  // row is never examined and the result stays TRUE.
  const StatusOr<Value> any = TryEvaluateQuantifiedComparison(
      BinaryOperation::kEquals, QuantifierMode::kAny, probe,
      {matching, ci_conflict});
  ASSERT_TRUE(any.HasValue()) << ToString(any.GetStatus());
  EXPECT_TRUE(any.Value().Truthy());

  // ALL: the first row already differs, so the conflicting second row is
  // never examined and the result stays FALSE.
  const StatusOr<Value> all = TryEvaluateQuantifiedComparison(
      BinaryOperation::kEquals, QuantifierMode::kAll, probe,
      {binary_other, ci_conflict});
  ASSERT_TRUE(all.HasValue()) << ToString(all.GetStatus());
  EXPECT_FALSE(all.Value().Truthy());
}

TEST(ExpressionTest, QuantifiedComparisonPreservesComparisonFailure) {
  const Value array = Value::Array({Value(3)}, "INT64");
  const auto checked = TryEvaluateQuantifiedComparison(
      BinaryOperation::kLessThan, QuantifierMode::kAny, Value(2), {array});
  ASSERT_FALSE(checked.HasValue());
  EXPECT_EQ(checked.GetStatus().GetCode(), StatusCode::kInvalidArgument);

  const auto decided = TryEvaluateQuantifiedComparison(
      BinaryOperation::kLessThan, QuantifierMode::kAny, Value(2),
      {Value(3), array});
  ASSERT_TRUE(decided.HasValue()) << decided.GetStatus();
  EXPECT_TRUE(decided.Value().Truthy());
}

// Bug 10783: bare enum member-name lookups are case sensitive (like
// EnumValueForMember); only the enum *type* name folds case. Lowercase
// spellings must not be accepted as member names.
TEST(ExpressionTest, OrdinalForEnumMemberNameIsCaseSensitive) {
  EXPECT_EQ(OrdinalForEnumMemberName("TESTENUMNEGATIVE"), -1);
  EXPECT_EQ(OrdinalForEnumMemberName("FIRSTENUM_WITHALIAS"), 0);
  EXPECT_FALSE(OrdinalForEnumMemberName("testenumnegative").has_value());
  EXPECT_FALSE(OrdinalForEnumMemberName("firstenum_withalias").has_value());
  EXPECT_FALSE(OrdinalForEnumMemberName("TeStEnUmNeGaTiVe").has_value());
}

// Bug 10785: STRUCT canonical text is JSON, which has no bare NaN/Infinity
// literals. std::to_chars renders non-finite doubles as "nan"/"inf"/"-inf";
// they must be quoted (the json_text::ToJsonText convention) so the text stays
// parseable and both rendering paths agree.
TEST(ExpressionTest, StructJsonQuotesNonFiniteDoubles) {
  const double nan = std::numeric_limits<double>::quiet_NaN();
  const double inf = std::numeric_limits<double>::infinity();
  const std::vector<std::pair<std::string, Value>> fields = {
      {"nan", Value(nan)},
      {"pos_inf", Value(inf)},
      {"neg_inf", Value(-inf)},
      {"finite", Value(3.0)},
  };
  EXPECT_EQ(
      EncodeStructJson(fields),
      R"({"nan":"NaN","pos_inf":"Infinity","neg_inf":"-Infinity","finite":3})");
}

// Bug 10787: a window call's static type must match the values the executor
// produces, so consumers that read ResultType ahead of execution (UNION
// coercion, ORDER BY encoding, server type reporting) do not see a blanket
// VARCHAR for e.g. ROW_NUMBER (INT64) or PERCENT_RANK (FLOAT64).
TEST(ExpressionTest, WindowFunctionResultTypeDeclaredFromFunctionName) {
  const Schema schema(
      "t", {Column("x", ValueType::kInt64), Column("s", ValueType::kVarChar)});
  auto win = [](std::string fn, Expression arg = nullptr) {
    auto w = std::make_shared<WindowFunctionCallExpression>();
    w->function = std::move(fn);
    if (arg) {
      w->args.push_back(std::move(arg));
    }
    return w;
  };

  EXPECT_EQ(win("ROW_NUMBER")->ResultType(schema).GetType(), TypeTag::kBigInt);
  EXPECT_EQ(win("rank")->ResultType(schema).GetType(), TypeTag::kBigInt);
  EXPECT_EQ(win("PERCENT_RANK")->ResultType(schema).GetType(),
            TypeTag::kDouble);
  EXPECT_EQ(win("AVG")->ResultType(schema).GetType(), TypeTag::kDouble);
  EXPECT_EQ(win("LAG", ColumnValueExp("x"))->ResultType(schema).GetType(),
            TypeTag::kBigInt);
  EXPECT_EQ(
      win("FIRST_VALUE", ColumnValueExp("s"))->ResultType(schema).GetType(),
      TypeTag::kVarChar);
  EXPECT_EQ(win("STRING_AGG")->ResultType(schema).GetType(), TypeTag::kVarChar);
  // Array-valued window aggregates produce Value::Array at runtime; the
  // static type must be kArray, not the element type or VARCHAR.
  EXPECT_EQ(win("ARRAY_AGG", ColumnValueExp("x"))->ResultType(schema).GetType(),
            TypeTag::kArray);
  EXPECT_EQ(win("ARRAY_CONCAT_AGG", ColumnValueExp("x"))
                ->ResultType(schema)
                .GetType(),
            TypeTag::kArray);
  EXPECT_EQ(win("APPROX_QUANTILES")->ResultType(schema).GetType(),
            TypeTag::kArray);
  // The two-schema overload stays in sync.
  EXPECT_EQ(win("ROW_NUMBER")->ResultType(schema, schema).GetType(),
            TypeTag::kBigInt);
}

// Issue 1314: TypeTag carries both SQL type tags and expression node kinds;
// the canonical node-kind accessor is NodeKind(), and the legacy Type()
// alias must keep answering the same dispatch (engine-wide `->Type()` call
// sites depend on it).  ResultType() remains the SQL-type accessor.
TEST(ExpressionTest, NodeKindIsCanonicalAndTypeAliasAgrees) {
  Expression constant = ConstantValueExp(Value(1));
  Expression column = ColumnValueExp("score");
  Expression binary =
      BinaryExpressionExp(ConstantValueExp(Value(1)), BinaryOperation::kAdd,
                          ConstantValueExp(Value(2)));
  Expression unary =
      UnaryExpressionExp(ConstantValueExp(Value()), UnaryOperation::kIsNull);

  EXPECT_EQ(constant->NodeKind(), TypeTag::kConstantValue);
  EXPECT_EQ(column->NodeKind(), TypeTag::kColumnValue);
  EXPECT_EQ(binary->NodeKind(), TypeTag::kBinaryExp);
  EXPECT_EQ(unary->NodeKind(), TypeTag::kUnaryExp);

  // Alias equivalence: every legacy `->Type()` answer is the NodeKind.
  EXPECT_EQ(constant->Type(), constant->NodeKind());
  EXPECT_EQ(column->Type(), column->NodeKind());
  EXPECT_EQ(binary->Type(), binary->NodeKind());
  EXPECT_EQ(unary->Type(), unary->NodeKind());

  // Node kinds are the tree-shape domain, NOT the data-type domain: the
  // data type of these expressions comes from ResultType() and never
  // collides with a node-kind tag.
  Schema schema;
  const tinylamb::Type result_type = binary->ResultType(schema);
  EXPECT_EQ(result_type.GetType(), TypeTag::kBigInt);
  EXPECT_NE(result_type.GetType(), binary->NodeKind());
}

TEST(ExpressionTest, TimestampComparisonMatchesCastForLowercaseTAndWhitespace) {
  auto eq_lowercase_t = TryEvaluateBinary(BinaryOperation::kEquals,
                                          Value("2020-01-01t00:00:00+00"),
                                          Value("2020-01-01t00:00:00Z"));
  auto eq_trailing_space =
      TryEvaluateBinary(BinaryOperation::kEquals, Value("2020-01-01 00:00:00 "),
                        Value("2020-01-01 00:00:00Z"));
  auto eq_both = TryEvaluateBinary(BinaryOperation::kEquals,
                                   Value(" 2020-01-01t00:00:00+00 "),
                                   Value("2020-01-01 00:00:00Z"));

  const Value ts_2020 = Value::Timestamp(
      {.seconds = ParseDateDays("2020-01-01") * kSecondsPerDay});
  auto typed_lowercase_t = TryEvaluateBinary(BinaryOperation::kEquals, ts_2020,
                                             Value("2020-01-01t00:00:00+00"));
  auto typed_trailing_space = TryEvaluateBinary(
      BinaryOperation::kEquals, ts_2020, Value("2020-01-01 00:00:00 "));
  auto typed_both = TryEvaluateBinary(
      BinaryOperation::kEquals, Value(" 2020-01-01t00:00:00+00 "), ts_2020);

  ASSERT_TRUE(eq_lowercase_t.HasValue());
  EXPECT_EQ(eq_lowercase_t.Value(), Value(false));
  ASSERT_TRUE(eq_trailing_space.HasValue());
  EXPECT_EQ(eq_trailing_space.Value(), Value(false));
  ASSERT_TRUE(eq_both.HasValue());
  EXPECT_EQ(eq_both.Value(), Value(false));
  ASSERT_TRUE(typed_lowercase_t.HasValue());
  EXPECT_EQ(typed_lowercase_t.Value(), Value(true));
  ASSERT_TRUE(typed_trailing_space.HasValue());
  EXPECT_EQ(typed_trailing_space.Value(), Value(true));
  ASSERT_TRUE(typed_both.HasValue());
  EXPECT_EQ(typed_both.Value(), Value(true));
}

TEST(ExpressionTest, CastStringToFloat64RejectsNonGoogleSqlSpellings) {
  const Row empty_row;
  const Schema empty_schema;
  auto cast_float = [&](const char* s) {
    return CastExpressionExp(ConstantValueExp(Value(s)), "FLOAT64")
        ->TryEvaluate(empty_row, empty_schema);
  };

  auto hex_p = cast_float("0x1p2");
  auto hex_int = cast_float("0x123");
  auto nan_payload = cast_float("nan(foo)");
  auto valid_sci = cast_float("1.5e-2");
  auto valid_dot = cast_float("+.5");
  auto valid_inf = cast_float("-infinity");
  auto valid_nan = cast_float("NaN");

  EXPECT_FALSE(hex_p.HasValue());
  EXPECT_FALSE(hex_int.HasValue());
  EXPECT_FALSE(nan_payload.HasValue());
  ASSERT_TRUE(valid_sci.HasValue());
  EXPECT_DOUBLE_EQ(valid_sci.Value().value.double_value, 0.015);
  ASSERT_TRUE(valid_dot.HasValue());
  EXPECT_DOUBLE_EQ(valid_dot.Value().value.double_value, 0.5);
  ASSERT_TRUE(valid_inf.HasValue());
  EXPECT_TRUE(std::isinf(valid_inf.Value().value.double_value));
  ASSERT_TRUE(valid_nan.HasValue());
  EXPECT_TRUE(std::isnan(valid_nan.Value().value.double_value));
}

TEST(ExpressionTest, CollatedLikeAllowsEscapedUnderscoreAndRejectsUnescaped) {
  const auto ci = static_cast<uint8_t>(Collation::kCaseInsensitive);
  const Value lhs = Value("Foo_").WithCollation(ci);
  const Value escaped_pat = Value("%foo\\_%").WithCollation(ci);
  const Value unescaped_pat = Value("%f_o%").WithCollation(ci);
  const Value escaped_backslash_pat = Value("%foo\\\\%").WithCollation(ci);
  const Value escaped_backslash_then_underscore =
      Value("%foo\\\\_%").WithCollation(ci);

  auto escaped_res =
      TryEvaluateBinary(BinaryOperation::kLike, lhs, escaped_pat);
  auto unescaped_res =
      TryEvaluateBinary(BinaryOperation::kLike, lhs, unescaped_pat);
  auto backslash_res =
      TryEvaluateBinary(BinaryOperation::kLike, lhs, escaped_backslash_pat);
  auto backslash_underscore_res = TryEvaluateBinary(
      BinaryOperation::kLike, lhs, escaped_backslash_then_underscore);

  ASSERT_TRUE(escaped_res.HasValue());
  EXPECT_EQ(escaped_res.Value(), Value(true));
  EXPECT_FALSE(unescaped_res.HasValue());
  ASSERT_TRUE(backslash_res.HasValue());
  EXPECT_EQ(backslash_res.Value(), Value(false));
  EXPECT_FALSE(backslash_underscore_res.HasValue());
}

TEST(ExpressionTest, LogicalNotRejectsNonBoolOperands) {
  auto not_zero = TryEvaluateUnary(UnaryOperation::kNot, Value(int64_t{0}));
  auto not_one = TryEvaluateUnary(UnaryOperation::kNot, Value(int64_t{1}));
  auto not_null = TryEvaluateUnary(UnaryOperation::kNot, Value());
  auto not_two = TryEvaluateUnary(UnaryOperation::kNot, Value(int64_t{2}));
  auto not_neg = TryEvaluateUnary(UnaryOperation::kNot, Value(int64_t{-1}));
  auto not_str = TryEvaluateUnary(UnaryOperation::kNot, Value("abc"));
  auto not_dbl = TryEvaluateUnary(UnaryOperation::kNot, Value(1.5));

  ASSERT_TRUE(not_zero.HasValue());
  EXPECT_EQ(not_zero.Value(), Value(true));
  ASSERT_TRUE(not_one.HasValue());
  EXPECT_EQ(not_one.Value(), Value(false));
  ASSERT_TRUE(not_null.HasValue());
  EXPECT_TRUE(not_null.Value().IsNull());
  EXPECT_FALSE(not_two.HasValue());
  EXPECT_FALSE(not_neg.HasValue());
  EXPECT_FALSE(not_str.HasValue());
  EXPECT_FALSE(not_dbl.HasValue());
}

TEST(ExpressionTest, CastEnforcesTypeParametersAndFloat32) {
  const Row empty_row;
  const Schema empty_schema;

  // FLOAT32 / REAL rounds to single precision and rejects > FLT_MAX.
  {
    CastExpression c_round(ConstantValueExp(Value(1.234567890123456)),
                           "FLOAT32", false);
    auto r = c_round.TryEvaluate(empty_row, empty_schema);
    ASSERT_TRUE(r.HasValue());
    EXPECT_DOUBLE_EQ(
        r.Value().value.double_value,
        static_cast<double>(static_cast<float>(1.234567890123456)));

    CastExpression c_ovf(ConstantValueExp(Value(1e40)), "REAL", false);
    EXPECT_FALSE(c_ovf.TryEvaluate(empty_row, empty_schema).HasValue());

    CastExpression c_safe_ovf(ConstantValueExp(Value(1e40)), "FLOAT32", true);
    auto rs = c_safe_ovf.TryEvaluate(empty_row, empty_schema);
    ASSERT_TRUE(rs.HasValue());
    EXPECT_TRUE(rs.Value().IsNull());
  }

  // NUMERIC(5, 2) and BIGNUMERIC(MAX, 3).
  {
    CastExpression c_num(ConstantValueExp(Value(12.346)), "NUMERIC(5, 2)",
                         false);
    auto r = c_num.TryEvaluate(empty_row, empty_schema);
    ASSERT_TRUE(r.HasValue());
    EXPECT_EQ(r.Value().type, ValueType::kNumeric);
    EXPECT_EQ(r.Value().AsNumeric().ToString(), "12.35");

    CastExpression c_ovf(ConstantValueExp(Value(1000.0)), "NUMERIC(5, 2)",
                         false);
    EXPECT_FALSE(c_ovf.TryEvaluate(empty_row, empty_schema).HasValue());

    CastExpression c_nan(
        ConstantValueExp(Value(std::numeric_limits<double>::quiet_NaN())),
        "NUMERIC(5, 2)", false);
    EXPECT_FALSE(c_nan.TryEvaluate(empty_row, empty_schema).HasValue());

    CastExpression c_bn(ConstantValueExp(Value(std::numbers::pi)),
                        "BIGNUMERIC(MAX, 3)", false);
    auto rb = c_bn.TryEvaluate(empty_row, empty_schema);
    ASSERT_TRUE(rb.HasValue());
    EXPECT_EQ(rb.Value().type, ValueType::kNumeric);
    EXPECT_EQ(rb.Value().AsNumeric().ToString(), "3.142");
  }

  // STRING(3) UTF-8 code points and BYTES(4) byte length.
  {
    CastExpression c_ok(ConstantValueExp(Value("あいう")), "STRING(3)", false);
    ASSERT_TRUE(c_ok.TryEvaluate(empty_row, empty_schema).HasValue());

    CastExpression c_too_long(ConstantValueExp(Value("あいうえ")), "STRING(3)",
                              false);
    EXPECT_FALSE(c_too_long.TryEvaluate(empty_row, empty_schema).HasValue());

    CastExpression c_bytes_ok(ConstantValueExp(Value::Bytes("abcd")),
                              "BYTES(4)", false);
    ASSERT_TRUE(c_bytes_ok.TryEvaluate(empty_row, empty_schema).HasValue());

    CastExpression c_bytes_bad(ConstantValueExp(Value::Bytes("abcde")),
                               "BYTES(4)", false);
    EXPECT_FALSE(c_bytes_bad.TryEvaluate(empty_row, empty_schema).HasValue());
  }

  // Invalid type parameter declarations are rejected even on SAFE_CAST.
  {
    CastExpression bad_len(ConstantValueExp(Value("a")), "STRING(0)", false);
    EXPECT_FALSE(bad_len.TryEvaluate(empty_row, empty_schema).HasValue());

    CastExpression bad_scale(ConstantValueExp(Value(1.0)), "NUMERIC(5, 6)",
                             false);
    EXPECT_FALSE(bad_scale.TryEvaluate(empty_row, empty_schema).HasValue());
  }
}

TEST(ExpressionTest, ArrayExpressionHandlesStructElementsAndEquality) {
  Row row;
  Schema schema;
  const Value sx = Value::Struct({{"x", Value(int64_t{5})}});
  const Value sy = Value::Struct({{"y", Value(int64_t{5})}});

  auto arr_typed = ArrayExpressionExp({ConstantValueExp(sx)}, "STRUCT<x INT64>")
                       ->TryEvaluate(row, schema);
  auto arr_bare = ArrayExpressionExp({ConstantValueExp(sy)}, "STRUCT")
                      ->TryEvaluate(row, schema);
  auto arr_inferred =
      ArrayExpressionExp({ConstantValueExp(sy)}, "")->TryEvaluate(row, schema);
  auto arr_mismatch =
      ArrayExpressionExp({ConstantValueExp(Value(int64_t{5}))}, "STRUCT")
          ->TryEvaluate(row, schema);

  ASSERT_TRUE(arr_typed.HasValue());
  ASSERT_TRUE(arr_bare.HasValue());
  ASSERT_TRUE(arr_inferred.HasValue());
  EXPECT_EQ(arr_typed.Value(), arr_bare.Value());
  EXPECT_EQ(arr_typed.Value(), arr_inferred.Value());
  EXPECT_FALSE(arr_mismatch.HasValue());
}

TEST(ExpressionTest, CastExpressionFormatHexAndBase64) {
  Row row;
  Schema schema;
  const std::string raw_bytes("\x00\x01\xef\xff", 4);

  auto b64_enc = CastExpression(ConstantValueExp(Value::Bytes("Hello")),
                                "STRING FORMAT BASE64", false)
                     .TryEvaluate(row, schema);
  auto b64_dec = CastExpression(ConstantValueExp(Value("SGVsbG8=")),
                                "BYTES FORMAT BASE64", false)
                     .TryEvaluate(row, schema);
  auto hex_enc = CastExpression(ConstantValueExp(Value::Bytes(raw_bytes)),
                                "STRING FORMAT HEX", false)
                     .TryEvaluate(row, schema);
  auto hex_dec = CastExpression(ConstantValueExp(Value("0001efff")),
                                "BYTES FORMAT HEX", false)
                     .TryEvaluate(row, schema);
  auto hex_odd =
      CastExpression(ConstantValueExp(Value("a")), "BYTES FORMAT HEX", false)
          .TryEvaluate(row, schema);
  auto hex_bad =
      CastExpression(ConstantValueExp(Value("zzzz")), "BYTES FORMAT HEX", false)
          .TryEvaluate(row, schema);
  auto hex_safe_bad =
      CastExpression(ConstantValueExp(Value("zzzz")), "BYTES FORMAT HEX", true)
          .TryEvaluate(row, schema);
  auto b64_safe_bad = CastExpression(ConstantValueExp(Value("!!!")),
                                     "BYTES FORMAT BASE64", true)
                          .TryEvaluate(row, schema);

  ASSERT_TRUE(b64_enc.HasValue());
  EXPECT_EQ(b64_enc.Value(), Value("SGVsbG8="));
  ASSERT_TRUE(b64_dec.HasValue());
  EXPECT_EQ(b64_dec.Value(), Value::Bytes("Hello"));
  ASSERT_TRUE(hex_enc.HasValue());
  EXPECT_EQ(hex_enc.Value(), Value("0001efff"));
  ASSERT_TRUE(hex_dec.HasValue());
  EXPECT_EQ(hex_dec.Value(), Value::Bytes(raw_bytes));
  ASSERT_TRUE(hex_odd.HasValue());
  EXPECT_EQ(hex_odd.Value(), Value::Bytes(std::string("\x0a", 1)));
  EXPECT_FALSE(hex_bad.HasValue());
  ASSERT_TRUE(hex_safe_bad.HasValue());
  EXPECT_TRUE(hex_safe_bad.Value().IsNull());
  ASSERT_TRUE(b64_safe_bad.HasValue());
  EXPECT_TRUE(b64_safe_bad.Value().IsNull());
}

TEST(ExpressionTest, CastToJsonEncodesValuesAndRejectsNonFiniteDoubles) {
  Row row;
  Schema schema;

  auto str_json = CastExpression(ConstantValueExp(Value("a")), "JSON", false)
                      .TryEvaluate(row, schema);
  auto num_str_json =
      CastExpression(ConstantValueExp(Value("123")), "JSON", false)
          .TryEvaluate(row, schema);
  auto passthrough_json =
      CastExpression(ConstantValueExp(Value(R"({"k":1})").WithJson()), "JSON",
                     false)
          .TryEvaluate(row, schema);
  auto bool_json =
      CastExpression(ConstantValueExp(Value(int64_t{1}).WithCollation(4)),
                     "JSON", false)
          .TryEvaluate(row, schema);
  auto date_json =
      CastExpression(ConstantValueExp(Value::TryDate("1970-01-02").MoveValue()),
                     "JSON", false)
          .TryEvaluate(row, schema);
  auto bytes_json =
      CastExpression(ConstantValueExp(Value::Bytes("abc")), "JSON", false)
          .TryEvaluate(row, schema);
  auto nan_json =
      CastExpression(
          ConstantValueExp(Value(std::numeric_limits<double>::quiet_NaN())),
          "JSON", false)
          .TryEvaluate(row, schema);
  auto safe_inf_json =
      CastExpression(
          ConstantValueExp(Value(std::numeric_limits<double>::infinity())),
          "JSON", true)
          .TryEvaluate(row, schema);

  ASSERT_TRUE(str_json.HasValue());
  EXPECT_TRUE(str_json.Value().IsJson());
  EXPECT_EQ(str_json.Value(), Value("\"a\"").WithJson());
  ASSERT_TRUE(num_str_json.HasValue());
  EXPECT_TRUE(num_str_json.Value().IsJson());
  EXPECT_EQ(num_str_json.Value(), Value("\"123\"").WithJson());
  ASSERT_TRUE(passthrough_json.HasValue());
  EXPECT_TRUE(passthrough_json.Value().IsJson());
  EXPECT_EQ(passthrough_json.Value(), Value(R"({"k":1})").WithJson());
  ASSERT_TRUE(bool_json.HasValue());
  EXPECT_TRUE(bool_json.Value().IsJson());
  EXPECT_EQ(bool_json.Value(), Value("true").WithJson());
  ASSERT_TRUE(date_json.HasValue());
  EXPECT_TRUE(date_json.Value().IsJson());
  EXPECT_EQ(date_json.Value(), Value("\"1970-01-02\"").WithJson());
  ASSERT_TRUE(bytes_json.HasValue());
  EXPECT_TRUE(bytes_json.Value().IsJson());
  EXPECT_EQ(bytes_json.Value(), Value("\"YWJj\"").WithJson());
  EXPECT_FALSE(nan_json.HasValue());
  ASSERT_TRUE(safe_inf_json.HasValue());
  EXPECT_TRUE(safe_inf_json.Value().IsNull());
}

TEST(ExpressionTest, CastToDateRejectsOutOfRangeYearsWithoutClamping) {
  Row row;
  Schema schema;

  auto max_valid =
      CastExpression(ConstantValueExp(Value("32086-12-23")), "DATE", false)
          .TryEvaluate(row, schema);
  auto one_day_past =
      CastExpression(ConstantValueExp(Value("32086-12-24")), "DATE", false)
          .TryEvaluate(row, schema);
  auto year_32767 =
      CastExpression(ConstantValueExp(Value("32767-01-01")), "DATE", false)
          .TryEvaluate(row, schema);
  auto safe_year_32767 =
      CastExpression(ConstantValueExp(Value("32767-01-01")), "DATE", true)
          .TryEvaluate(row, schema);

  ASSERT_TRUE(max_valid.HasValue());
  EXPECT_EQ(max_valid.Value(), Value::DateFromDays(kDateMaxDays));
  EXPECT_FALSE(one_day_past.HasValue());
  EXPECT_FALSE(year_32767.HasValue());
  ASSERT_TRUE(safe_year_32767.HasValue());
  EXPECT_TRUE(safe_year_32767.Value().IsNull());
}

TEST(ExpressionTest, CastToStructWithDateFieldPreservesDateMarker) {
  Row row;
  Schema schema;

  auto casted = CastExpression(ConstantValueExp(Value(R"({"d":"2020-01-01"})")),
                               "STRUCT<d DATE>", false)
                    .TryEvaluate(row, schema);
  ASSERT_TRUE(casted.HasValue());
  auto field = FunctionCallExp("get_field", {ConstantValueExp(casted.Value()),
                                             ConstantValueExp(Value("d"))})
                   ->TryEvaluate(row, schema);
  auto recasted =
      CastExpression(ConstantValueExp(casted.Value()), "STRUCT<d DATE>", false)
          .TryEvaluate(row, schema);

  ASSERT_TRUE(field.HasValue());
  EXPECT_EQ(field.Value().type, ValueType::kDate);
  EXPECT_EQ(field.Value(), Value::TryDate("2020-01-01").MoveValue());
  ASSERT_TRUE(recasted.HasValue());
  EXPECT_EQ(recasted.Value(), casted.Value());
}

TEST(ExpressionTest, CastVectorToStringUsesFormatVectorText) {
  Row row;
  Schema schema;
  const Expression vec_expr =
      FunctionCallExp("__cast_vector", {ConstantValueExp(Value("[1.5,-2]")),
                                        ConstantValueExp(Value(int64_t{2}))});
  ASSIGN_OR_ASSERT_FAIL(Value, vec, vec_expr->TryEvaluate(row, schema));

  auto as_str = CastExpression(ConstantValueExp(vec), "STRING", false)
                    .TryEvaluate(row, schema);
  auto as_safe_str = CastExpression(ConstantValueExp(vec), "STRING", true)
                         .TryEvaluate(row, schema);
  auto as_json_str = FunctionCallExp("to_json_string", {ConstantValueExp(vec)})
                         ->TryEvaluate(row, schema);

  ASSERT_TRUE(as_str.HasValue());
  EXPECT_EQ(as_str.Value(), Value("[1.5,-2]"));
  ASSERT_TRUE(as_safe_str.HasValue());
  EXPECT_EQ(as_safe_str.Value(), Value("[1.5,-2]"));
  ASSERT_TRUE(as_json_str.HasValue());
  EXPECT_EQ(as_json_str.Value(), Value("\"[1.5,-2]\""));
}

TEST(ExpressionTest, IntegerArithmeticOverflowReturnsIsInfinity) {
  const Value max_i64(std::numeric_limits<int64_t>::max());
  const Value min_i64(std::numeric_limits<int64_t>::min());
  const Value max_u64 = Value(int64_t{-1}).WithUnsigned();

  const auto add_ovf =
      TryEvaluateBinary(BinaryOperation::kAdd, max_i64, Value(int64_t{1}));
  const auto sub_ovf =
      TryEvaluateBinary(BinaryOperation::kSubtract, min_i64, Value(int64_t{1}));
  const auto mul_ovf =
      TryEvaluateBinary(BinaryOperation::kMultiply, max_i64, Value(int64_t{2}));
  const auto mod_ovf =
      TryEvaluateBinary(BinaryOperation::kModulo, min_i64, Value(int64_t{-1}));
  const auto uadd_ovf = TryEvaluateBinary(BinaryOperation::kAdd, max_u64,
                                          Value(int64_t{1}).WithUnsigned());

  ASSERT_FALSE(add_ovf.HasValue());
  EXPECT_EQ(add_ovf.GetStatus().GetCode(), StatusCode::kIsInfinity);
  EXPECT_EQ(SqlStateForStatus(add_ovf.GetStatus()), "22003");
  ASSERT_FALSE(sub_ovf.HasValue());
  EXPECT_EQ(sub_ovf.GetStatus().GetCode(), StatusCode::kIsInfinity);
  EXPECT_EQ(SqlStateForStatus(sub_ovf.GetStatus()), "22003");
  ASSERT_FALSE(mul_ovf.HasValue());
  EXPECT_EQ(mul_ovf.GetStatus().GetCode(), StatusCode::kIsInfinity);
  EXPECT_EQ(SqlStateForStatus(mul_ovf.GetStatus()), "22003");
  ASSERT_FALSE(mod_ovf.HasValue());
  EXPECT_EQ(mod_ovf.GetStatus().GetCode(), StatusCode::kIsInfinity);
  EXPECT_EQ(SqlStateForStatus(mod_ovf.GetStatus()), "22003");
  ASSERT_FALSE(uadd_ovf.HasValue());
  EXPECT_EQ(uadd_ovf.GetStatus().GetCode(), StatusCode::kIsInfinity);
  EXPECT_EQ(SqlStateForStatus(uadd_ovf.GetStatus()), "22003");
}

TEST(ExpressionTest, SubNanosecondTimestampStringsDoNotCollapseInComparison) {
  const Value ts9("2026-01-01 00:00:00.123456789+00");
  const Value ts12("2026-01-01 00:00:00.123456789123+00");
  const Value ts_short("2026-01-01 00:00:00.5+00");
  const Value ts_padded("2026-01-01 00:00:00.500+00");
  const Value ts_trailing_dot("2026-01-01 00:00:00.+00");
  const Value ts_zero("2026-01-01 00:00:00+00");

  const auto eq_sub_ns = TryEvaluateBinary(BinaryOperation::kEquals, ts12, ts9);
  const auto eq_canonical =
      TryEvaluateBinary(BinaryOperation::kEquals, ts_short, ts_padded);
  const auto eq_trailing_dot =
      TryEvaluateBinary(BinaryOperation::kEquals, ts_trailing_dot, ts_zero);

  const Value typed_half =
      Value::Timestamp({.seconds = ParseDateDays("2026-01-01") * kSecondsPerDay,
                        .nanos = 500'000'000});
  const auto typed_short =
      TryEvaluateBinary(BinaryOperation::kEquals, typed_half, ts_short);
  const auto typed_padded =
      TryEvaluateBinary(BinaryOperation::kEquals, typed_half, ts_padded);
  const auto typed_sub_ns =
      TryEvaluateBinary(BinaryOperation::kEquals, typed_half, ts12);
  const auto typed_trailing_dot =
      TryEvaluateBinary(BinaryOperation::kEquals, typed_half, ts_trailing_dot);

  ASSERT_TRUE(eq_sub_ns.HasValue());
  EXPECT_EQ(eq_sub_ns.Value(), Value(false));
  ASSERT_TRUE(eq_canonical.HasValue());
  EXPECT_EQ(eq_canonical.Value(), Value(false));
  ASSERT_TRUE(eq_trailing_dot.HasValue());
  EXPECT_EQ(eq_trailing_dot.Value(), Value(false));
  ASSERT_TRUE(typed_short.HasValue());
  EXPECT_EQ(typed_short.Value(), Value(true));
  ASSERT_TRUE(typed_padded.HasValue());
  EXPECT_EQ(typed_padded.Value(), Value(true));
  EXPECT_FALSE(typed_sub_ns.HasValue());
  EXPECT_FALSE(typed_trailing_dot.HasValue());
}

TEST(ExpressionTest, LogicalBinaryOpsRequireBoolOperands) {
  const Row row;
  const Schema schema;
  const Expression div_zero = BinaryExpressionExp(
      ConstantValueExp(Value(int64_t{1})), BinaryOperation::kDivide,
      ConstantValueExp(Value(int64_t{0})));

  const auto str_and =
      BinaryExpressionExp(ConstantValueExp(Value("abc")), BinaryOperation::kAnd,
                          ConstantValueExp(Value(true)))
          ->TryEvaluate(row, schema);
  const auto int_or =
      BinaryExpressionExp(ConstantValueExp(Value(int64_t{2})),
                          BinaryOperation::kOr, ConstantValueExp(Value(false)))
          ->TryEvaluate(row, schema);
  const auto str_xor =
      BinaryExpressionExp(ConstantValueExp(Value("a")), BinaryOperation::kXor,
                          ConstantValueExp(Value("b")))
          ->TryEvaluate(row, schema);
  const auto date_and =
      BinaryExpressionExp(ConstantValueExp(Value::DateFromDays(0)),
                          BinaryOperation::kAnd, ConstantValueExp(Value(true)))
          ->TryEvaluate(row, schema);
  const auto str_or_err = BinaryExpressionExp(ConstantValueExp(Value("abc")),
                                              BinaryOperation::kOr, div_zero)
                              ->TryEvaluate(row, schema);
  const auto false_and_err =
      BinaryExpressionExp(ConstantValueExp(Value(false)), BinaryOperation::kAnd,
                          div_zero)
          ->TryEvaluate(row, schema);

  ASSERT_FALSE(str_and.HasValue());
  EXPECT_EQ(str_and.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  ASSERT_FALSE(int_or.HasValue());
  EXPECT_EQ(int_or.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  ASSERT_FALSE(str_xor.HasValue());
  EXPECT_EQ(str_xor.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  ASSERT_FALSE(date_and.HasValue());
  EXPECT_EQ(date_and.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  ASSERT_FALSE(str_or_err.HasValue());
  EXPECT_EQ(str_or_err.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  ASSERT_TRUE(false_and_err.HasValue());
  EXPECT_EQ(false_and_err.Value(), Value(false));
}

TEST(ExpressionTest, DoubleBinaryArithmeticFiniteOverflowMatchesGoogleSql) {
  const Value big(1e308);
  const Value neg_big(-1e308);
  const Value ten(10.0);
  const Value tiny(1e-308);
  const Value inf(std::numeric_limits<double>::infinity());

  const auto add_ovf = TryEvaluateBinary(BinaryOperation::kAdd, big, big);
  const auto sub_ovf =
      TryEvaluateBinary(BinaryOperation::kSubtract, big, neg_big);
  const auto mul_ovf = TryEvaluateBinary(BinaryOperation::kMultiply, big, ten);
  const auto div_ovf = TryEvaluateBinary(BinaryOperation::kDivide, big, tiny);
  const auto mixed_mul_ovf =
      TryEvaluateBinary(BinaryOperation::kMultiply, big, Value(int64_t{10}));
  const auto inf_add = TryEvaluateBinary(BinaryOperation::kAdd, inf, ten);
  const auto inf_div = TryEvaluateBinary(BinaryOperation::kDivide, inf, ten);

  ASSERT_FALSE(add_ovf.HasValue());
  EXPECT_EQ(add_ovf.GetStatus().GetCode(), StatusCode::kIsInfinity);
  ASSERT_FALSE(sub_ovf.HasValue());
  EXPECT_EQ(sub_ovf.GetStatus().GetCode(), StatusCode::kIsInfinity);
  ASSERT_FALSE(mul_ovf.HasValue());
  EXPECT_EQ(mul_ovf.GetStatus().GetCode(), StatusCode::kIsInfinity);
  ASSERT_FALSE(div_ovf.HasValue());
  EXPECT_EQ(div_ovf.GetStatus().GetCode(), StatusCode::kIsInfinity);
  ASSERT_FALSE(mixed_mul_ovf.HasValue());
  EXPECT_EQ(mixed_mul_ovf.GetStatus().GetCode(), StatusCode::kIsInfinity);
  ASSERT_TRUE(inf_add.HasValue());
  EXPECT_TRUE(std::isinf(inf_add.Value().value.double_value));
  ASSERT_TRUE(inf_div.HasValue());
  EXPECT_TRUE(std::isinf(inf_div.Value().value.double_value));
}

TEST(ExpressionTest, CaseExpressionCoercesVarcharToDate) {
  const Schema schema("t", {Column("flag", ValueType::kInt64)});
  const Value d1 = Value::DateFromDays(ParseDateDays("2024-01-01"));
  const Value d2 = Value::DateFromDays(ParseDateDays("2024-06-01"));
  const Expression case_expr =
      CaseExpressionExp({{ColumnValueExp("flag"), ConstantValueExp(d1)}},
                        ConstantValueExp(Value("2024-06-01")));
  const Expression bad_case =
      CaseExpressionExp({{ColumnValueExp("flag"), ConstantValueExp(d1)}},
                        ConstantValueExp(Value("not-a-date")));

  const auto res_true =
      case_expr->TryEvaluate(Row({Value(int64_t{1})}), schema);
  const auto res_false =
      case_expr->TryEvaluate(Row({Value(int64_t{0})}), schema);
  const auto res_bad = bad_case->TryEvaluate(Row({Value(int64_t{0})}), schema);

  EXPECT_EQ(case_expr->ResultType(schema).GetType(), TypeTag::kDate);
  ASSERT_TRUE(res_true.HasValue());
  EXPECT_EQ(res_true.Value(), d1);
  ASSERT_TRUE(res_false.HasValue());
  EXPECT_EQ(res_false.Value().type, ValueType::kDate);
  EXPECT_EQ(res_false.Value(), d2);
  EXPECT_FALSE(res_bad.HasValue());
}

TEST(ExpressionTest, StructComparisonRejectsArityMismatchAndStaysPositional) {
  const Value s1a = Value::Struct({{"a", Value(int64_t{1})}});
  const Value s1b = Value::Struct({{"b", Value(int64_t{1})}});
  const Value s2 =
      Value::Struct({{"a", Value(int64_t{1})}, {"b", Value(int64_t{2})}});

  const auto eq_renamed = TryEvaluateBinary(BinaryOperation::kEquals, s1a, s1b);
  const auto eq_arity = TryEvaluateBinary(BinaryOperation::kEquals, s1a, s2);
  const auto ne_arity = TryEvaluateBinary(BinaryOperation::kNotEquals, s1a, s2);
  const auto lt_arity = TryEvaluateBinary(BinaryOperation::kLessThan, s1a, s2);
  const auto df_arity =
      TryEvaluateBinary(BinaryOperation::kIsDistinctFrom, s1a, s2);

  ASSERT_TRUE(eq_renamed.HasValue());
  EXPECT_EQ(eq_renamed.Value(), Value(true));
  ASSERT_FALSE(eq_arity.HasValue());
  EXPECT_EQ(eq_arity.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  ASSERT_FALSE(ne_arity.HasValue());
  EXPECT_EQ(ne_arity.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  ASSERT_FALSE(lt_arity.HasValue());
  EXPECT_EQ(lt_arity.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  ASSERT_FALSE(df_arity.HasValue());
  EXPECT_EQ(df_arity.GetStatus().GetCode(), StatusCode::kInvalidArgument);
}

TEST(ExpressionTest, CastRejectsDateToFloat64DateOnlyToTimeAndScalarToBytes) {
  const Value d = Value::DateFromDays(ParseDateDays("1970-01-02"));

  const auto date_to_f64 =
      TryCastValue(d, "FLOAT64", ValueType::kDouble, /*safe=*/false);
  const auto date_str_to_time = TryCastValue(Value("2024-01-01"), "TIME",
                                             ValueType::kTime, /*safe=*/false);
  const auto date_to_time =
      TryCastValue(d, "TIME", ValueType::kTime, /*safe=*/false);
  const auto datetime_to_time = TryCastValue(
      Value("2024-01-01 12:34:56"), "TIME", ValueType::kTime, /*safe=*/false);
  const auto dbl_to_bytes =
      TryCastValue(Value(1.5), "BYTES", ValueType::kBytes, /*safe=*/false);
  const auto date_to_bytes =
      TryCastValue(d, "BYTES", ValueType::kBytes, /*safe=*/false);
  const auto int_to_bytes = TryCastValue(Value(int64_t{1}), "BYTES",
                                         ValueType::kBytes, /*safe=*/false);
  const auto str_to_bytes =
      TryCastValue(Value("abc"), "BYTES", ValueType::kBytes, /*safe=*/false);

  EXPECT_FALSE(date_to_f64.HasValue());
  EXPECT_FALSE(date_str_to_time.HasValue());
  EXPECT_FALSE(date_to_time.HasValue());
  ASSERT_TRUE(datetime_to_time.HasValue()) << datetime_to_time.GetStatus();
  EXPECT_EQ(datetime_to_time.Value(),
            Value::TimeFromNanos(((12 * 3600LL) + (34 * 60LL) + 56) *
                                 int64_t{kNanosPerSecond}));
  EXPECT_FALSE(dbl_to_bytes.HasValue());
  EXPECT_FALSE(date_to_bytes.HasValue());
  EXPECT_FALSE(int_to_bytes.HasValue());
  ASSERT_TRUE(str_to_bytes.HasValue()) << str_to_bytes.GetStatus();
  EXPECT_EQ(str_to_bytes.Value(), Value::Bytes("abc"));
}

TEST(ExpressionTest, IsDistinctFromNanRejectsIncompatibleTypes) {
  const Value nan_v(std::numeric_limits<double>::quiet_NaN());

  const auto nan_vs_str_ndf =
      TryEvaluateBinary(BinaryOperation::kIsNotDistinctFrom, nan_v, Value("a"));
  const auto nan_vs_str_df =
      TryEvaluateBinary(BinaryOperation::kIsDistinctFrom, nan_v, Value("a"));
  const auto nan_vs_date_df =
      TryEvaluateBinary(BinaryOperation::kIsDistinctFrom, nan_v,
                        Value::DateFromDays(ParseDateDays("2024-01-01")));
  const auto nan_vs_nan =
      TryEvaluateBinary(BinaryOperation::kIsNotDistinctFrom, nan_v, nan_v);
  const auto nan_vs_int = TryEvaluateBinary(BinaryOperation::kIsDistinctFrom,
                                            nan_v, Value(int64_t{1}));

  ASSERT_FALSE(nan_vs_str_ndf.HasValue());
  EXPECT_EQ(nan_vs_str_ndf.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  ASSERT_FALSE(nan_vs_str_df.HasValue());
  EXPECT_EQ(nan_vs_str_df.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  ASSERT_FALSE(nan_vs_date_df.HasValue());
  EXPECT_EQ(nan_vs_date_df.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  ASSERT_TRUE(nan_vs_nan.HasValue());
  EXPECT_EQ(nan_vs_nan.Value(), Value(true));
  ASSERT_TRUE(nan_vs_int.HasValue());
  EXPECT_EQ(nan_vs_int.Value(), Value(true));
}

TEST(ExpressionTest, ExplicitCollationOverridesImplicitColumnCollation) {
  Column ci_col("name", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  Column bin_col("bin_col", ValueType::kVarChar);
  bin_col.SetCollation(static_cast<uint8_t>(Collation::kBinary));
  const Column plain_col("plain", ValueType::kVarChar);
  const Schema schema("users", {ci_col, bin_col, plain_col});
  const Row alice_row({Value("Alice").WithCollation(2),
                       Value("Alice").WithCollation(1),
                       Value("Alice").WithCollation(1)});
  const Row upper_row({Value("ALICE").WithCollation(2),
                       Value("ALICE").WithCollation(1),
                       Value("ALICE").WithCollation(1)});
  const Expression explicit_alice =
      ConstantValueExp(Value("Alice").WithCollation(1));
  const Expression explicit_eq = BinaryExpressionExp(
      ColumnValueExp("name"), BinaryOperation::kEquals, explicit_alice);
  const Expression flipped_eq = BinaryExpressionExp(
      explicit_alice, BinaryOperation::kEquals, ColumnValueExp("name"));
  const Expression dynamic_collate_eq = BinaryExpressionExp(
      ColumnValueExp("name"), BinaryOperation::kEquals,
      FunctionCallExp("collate", {ColumnValueExp("bin_col"),
                                  ConstantValueExp(Value("binary"))}));
  const Expression explicit_in =
      InExpressionExp(ColumnValueExp("name"), {explicit_alice});
  const Expression two_explicit = BinaryExpressionExp(
      FunctionCallExp("collate", {ColumnValueExp("name"),
                                  ConstantValueExp(Value("und:ci"))}),
      BinaryOperation::kEquals, explicit_alice);
  const Expression two_columns =
      BinaryExpressionExp(ColumnValueExp("name"), BinaryOperation::kEquals,
                          ColumnValueExp("bin_col"));
  const Expression untagged_runtime_conflict =
      BinaryExpressionExp(ColumnValueExp("plain"), BinaryOperation::kEquals,
                          ConstantValueExp(Value("Alice").WithCollation(2)));

  const auto exact_res = explicit_eq->TryEvaluate(alice_row, schema);
  const auto upper_res = explicit_eq->TryEvaluate(upper_row, schema);
  const auto flipped_res = flipped_eq->TryEvaluate(alice_row, schema);
  const auto dyn_res = dynamic_collate_eq->TryEvaluate(alice_row, schema);
  const auto in_exact = explicit_in->TryEvaluate(alice_row, schema);
  const auto in_upper = explicit_in->TryEvaluate(upper_row, schema);
  const auto both_explicit_res = two_explicit->TryEvaluate(alice_row, schema);
  const auto two_cols_res = two_columns->TryEvaluate(alice_row, schema);
  const auto runtime_tag_res =
      untagged_runtime_conflict->TryEvaluate(alice_row, schema);

  ASSERT_TRUE(exact_res.HasValue()) << ToString(exact_res.GetStatus());
  EXPECT_EQ(exact_res.Value(), Value(true));
  ASSERT_TRUE(upper_res.HasValue()) << ToString(upper_res.GetStatus());
  EXPECT_EQ(upper_res.Value(), Value(false));
  ASSERT_TRUE(flipped_res.HasValue()) << ToString(flipped_res.GetStatus());
  EXPECT_EQ(flipped_res.Value(), Value(true));
  ASSERT_TRUE(dyn_res.HasValue()) << ToString(dyn_res.GetStatus());
  EXPECT_EQ(dyn_res.Value(), Value(true));
  ASSERT_TRUE(in_exact.HasValue()) << ToString(in_exact.GetStatus());
  EXPECT_EQ(in_exact.Value(), Value(true));
  ASSERT_TRUE(in_upper.HasValue()) << ToString(in_upper.GetStatus());
  EXPECT_EQ(in_upper.Value(), Value(false));
  ASSERT_FALSE(both_explicit_res.HasValue());
  EXPECT_EQ(both_explicit_res.GetStatus().GetCode(),
            StatusCode::kInvalidArgument);
  ASSERT_FALSE(two_cols_res.HasValue());
  EXPECT_EQ(two_cols_res.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  ASSERT_FALSE(runtime_tag_res.HasValue());
  EXPECT_EQ(runtime_tag_res.GetStatus().GetCode(),
            StatusCode::kInvalidArgument);
}

TEST(ExpressionTest, NativeTemporalStructJsonAndZoneMapPruning) {
  const Value ts1 =
      Value::Timestamp(TimestampValue{.seconds = 100, .nanos = 0});
  const Value ts2 =
      Value::Timestamp(TimestampValue{.seconds = 200, .nanos = 0});
  const Value dt1 = Value::Datetime(TimestampValue{.seconds = 100, .nanos = 0});
  const Value dt2 = Value::Datetime(TimestampValue{.seconds = 200, .nanos = 0});
  const Value tm1 = Value::TimeFromNanos(10 * int64_t{kNanosPerSecond});
  const Value tm2 = Value::TimeFromNanos(20 * int64_t{kNanosPerSecond});
  const Value iv1 = Value::Interval(IntervalValue{.days = 2});
  const Value iv2 = Value::Interval(IntervalValue{.days = 10});

  const std::string encoded =
      EncodeStructJson({{"ts", ts1}, {"dt", dt1}, {"tm", tm1}, {"iv", iv1}});

  EXPECT_EQ(encoded,
            R"({"ts":"1970-01-01 00:01:40+00","dt":"1970-01-01 00:01:40",)"
            R"("tm":"00:00:10","iv":"0-0 2 0:0:0"})");

  auto check_zone = [](const Value& lo, const Value& hi, const Value& below,
                       const Value& mid, const Value& above) {
    ZoneMap zm;
    zm.Add(lo);
    zm.Add(hi);
    EXPECT_FALSE(zm.MayMatch(BinaryOperation::kEquals, below));
    EXPECT_TRUE(zm.MayMatch(BinaryOperation::kEquals, mid));
    EXPECT_FALSE(zm.MayMatch(BinaryOperation::kEquals, above));
    EXPECT_FALSE(zm.MayMatch(BinaryOperation::kLessThan, lo));
    EXPECT_FALSE(zm.MayMatch(BinaryOperation::kGreaterThan, hi));
    EXPECT_TRUE(zm.MayMatch(BinaryOperation::kLessThanEquals, lo));
    EXPECT_TRUE(zm.MayMatch(BinaryOperation::kGreaterThanEquals, hi));
  };
  check_zone(ts1, ts2, Value::Timestamp({.seconds = 50}),
             Value::Timestamp({.seconds = 150}),
             Value::Timestamp({.seconds = 250}));
  check_zone(dt1, dt2, Value::Datetime({.seconds = 50}),
             Value::Datetime({.seconds = 150}),
             Value::Datetime({.seconds = 250}));
  check_zone(tm1, tm2, Value::TimeFromNanos(0),
             Value::TimeFromNanos(15 * int64_t{kNanosPerSecond}),
             Value::TimeFromNanos(30 * int64_t{kNanosPerSecond}));
  check_zone(iv1, iv2, Value::Interval(IntervalValue{.days = 1}),
             Value::Interval(IntervalValue{.days = 5}),
             Value::Interval(IntervalValue{.days = 11}));
}

TEST(ExpressionTest, NativeTemporalBinaryComparisonsAndArithmetic) {
  struct RestoreZone {  // NOLINT(cppcoreguidelines-special-member-functions)
    std::string previous = GetDefaultTimeZone();
    ~RestoreZone() { SetDefaultTimeZone(previous); }
  } restore;
  SetDefaultTimeZone("UTC");

  const auto check_ordered = [](const Value& lo, const Value& hi) {
    EXPECT_EQ(EvaluateBinary(BinaryOperation::kEquals, lo, lo), Value(true));
    EXPECT_EQ(EvaluateBinary(BinaryOperation::kEquals, lo, hi), Value(false));
    EXPECT_EQ(EvaluateBinary(BinaryOperation::kNotEquals, lo, hi), Value(true));
    EXPECT_EQ(EvaluateBinary(BinaryOperation::kLessThan, lo, hi), Value(true));
    EXPECT_EQ(EvaluateBinary(BinaryOperation::kLessThanEquals, lo, lo),
              Value(true));
    EXPECT_EQ(EvaluateBinary(BinaryOperation::kGreaterThan, hi, lo),
              Value(true));
    EXPECT_EQ(EvaluateBinary(BinaryOperation::kGreaterThanEquals, lo, hi),
              Value(false));
  };
  check_ordered(Value::Timestamp({.seconds = -1, .nanos = 100}),
                Value::Timestamp({.seconds = -1, .nanos = 200}));
  check_ordered(Value::Datetime({.seconds = -86400, .nanos = 0}),
                Value::Datetime({.seconds = 0, .nanos = 0}));
  check_ordered(Value::TimeFromNanos(100), Value::TimeFromNanos(200));
  check_ordered(Value::Interval(IntervalValue{.days = 2}),
                Value::Interval(IntervalValue{.days = 10}));

  const Value epoch_ts = Value::Timestamp({.seconds = 0});
  const Value epoch_dt = Value::Datetime({.seconds = 0});
  const Value noon_tm = Value::TimeFromNanos(12 * 3600LL * kNanosPerSecond);
  EXPECT_EQ(
      EvaluateBinary(BinaryOperation::kEquals, epoch_ts, Value("1970-01-01")),
      Value(true));
  EXPECT_EQ(EvaluateBinary(BinaryOperation::kEquals, epoch_ts,
                           Value("1970-01-01T00:00:00Z")),
            Value(true));
  EXPECT_EQ(EvaluateBinary(BinaryOperation::kEquals,
                           Value("1970-01-01 09:00:00+09:00"), epoch_ts),
            Value(true));
  EXPECT_EQ(EvaluateBinary(BinaryOperation::kEquals, epoch_ts,
                           Value("1970-01-01 00:00:00 UTC")),
            Value(true));
  EXPECT_EQ(
      EvaluateBinary(BinaryOperation::kEquals, epoch_dt, Value("1970-01-01")),
      Value(true));
  EXPECT_EQ(
      EvaluateBinary(BinaryOperation::kEquals, noon_tm, Value("12:00:00")),
      Value(true));
  EXPECT_EQ(EvaluateBinary(BinaryOperation::kEquals,
                           Value::TimeFromNanos(9 * 3600LL * kNanosPerSecond),
                           Value("9:00:00")),
            Value(true));

  SetDefaultTimeZone("+09:00");
  EXPECT_EQ(EvaluateBinary(BinaryOperation::kEquals, epoch_ts,
                           Value("1970-01-01 09:00:00")),
            Value(true));
  SetDefaultTimeZone("UTC");

  EXPECT_FALSE(TryEvaluateBinary(BinaryOperation::kEquals, epoch_ts,
                                 Value("0001-01-01 00:00:00+01:00"))
                   .HasValue());
  EXPECT_FALSE(TryEvaluateBinary(BinaryOperation::kEquals, epoch_ts,
                                 Value("9999-12-31 23:30:00-01:00"))
                   .HasValue());
  EXPECT_FALSE(TryEvaluateBinary(BinaryOperation::kEquals, epoch_ts,
                                 Value("1970-01-01 00:00:00.1234567891Z"))
                   .HasValue());
  EXPECT_FALSE(TryEvaluateBinary(BinaryOperation::kEquals, epoch_dt,
                                 Value("1970-01-01 00:00:00Z"))
                   .HasValue());
  EXPECT_FALSE(TryEvaluateBinary(BinaryOperation::kEquals, epoch_dt,
                                 Value("0000-01-01 00:00:00"))
                   .HasValue());
  EXPECT_FALSE(
      TryEvaluateBinary(BinaryOperation::kEquals, noon_tm, Value("12:00:00Z"))
          .HasValue());
  EXPECT_FALSE(
      TryEvaluateBinary(BinaryOperation::kEquals, noon_tm, Value("12:00:60"))
          .HasValue());
  EXPECT_FALSE(TryEvaluateBinary(BinaryOperation::kEquals, epoch_ts, epoch_dt)
                   .HasValue());

  const Value iv_3d = Value::Interval(IntervalValue{.days = 3});
  const Value iv_1m = Value::Interval(IntervalValue{.months = 1});
  const auto iv_vs_str =
      TryEvaluateBinary(BinaryOperation::kEquals, iv_3d, Value("0-0 3 0:0:0"));
  EXPECT_FALSE(iv_vs_str.HasValue());
  EXPECT_EQ(
      EvaluateBinary(BinaryOperation::kEquals, iv_3d,
                     Value::Interval(IntervalValue::Parse("0-0 3 0:0:0"))),
      Value(true));

  const auto ts_plus_iv =
      TryEvaluateBinary(BinaryOperation::kAdd, epoch_ts, iv_3d);
  const auto dt_minus_iv =
      TryEvaluateBinary(BinaryOperation::kSubtract, epoch_dt, iv_3d);
  ASSERT_FALSE(ts_plus_iv.HasValue());
  EXPECT_EQ(ts_plus_iv.GetStatus().GetCode(), StatusCode::kNotImplemented);
  ASSERT_FALSE(dt_minus_iv.HasValue());
  EXPECT_EQ(dt_minus_iv.GetStatus().GetCode(), StatusCode::kNotImplemented);

  const Value d0 = Value::Date("2024-01-15");
  EXPECT_EQ(EvaluateBinary(BinaryOperation::kAdd, d0, iv_3d),
            Value::Date("2024-01-18"));
  EXPECT_EQ(EvaluateBinary(BinaryOperation::kAdd, iv_1m, d0),
            Value::Date("2024-02-15"));
  EXPECT_EQ(EvaluateBinary(BinaryOperation::kSubtract, d0, iv_3d),
            Value::Date("2024-01-12"));
  EXPECT_FALSE(TryEvaluateBinary(BinaryOperation::kAdd, d0,
                                 Value::Interval(IntervalValue{.nanos = 1}))
                   .HasValue());
  EXPECT_FALSE(
      TryEvaluateBinary(BinaryOperation::kSubtract, d0,
                        Value::Interval(IntervalValue{
                            .days = std::numeric_limits<int64_t>::min()}))
          .HasValue());

  EXPECT_EQ(EvaluateBinary(BinaryOperation::kAdd, iv_1m, iv_3d),
            Value::Interval(IntervalValue{.months = 1, .days = 3}));
  EXPECT_EQ(EvaluateBinary(BinaryOperation::kSubtract, iv_1m, iv_3d),
            Value::Interval(IntervalValue{.months = 1, .days = -3}));
  EXPECT_EQ(
      EvaluateBinary(BinaryOperation::kMultiply, iv_3d, Value(int64_t{4})),
      Value::Interval(IntervalValue{.days = 12}));
  EXPECT_EQ(
      EvaluateBinary(BinaryOperation::kMultiply, Value(int64_t{-2}), iv_3d),
      Value::Interval(IntervalValue{.days = -6}));
  EXPECT_FALSE(TryEvaluateBinary(BinaryOperation::kMultiply, iv_3d,
                                 Value(int64_t{-1}).WithUnsigned())
                   .HasValue());

  const Schema schema(
      "t", {Column("iv", ValueType::kInterval), Column("n", ValueType::kInt64),
            Column("s", ValueType::kVarChar)});
  EXPECT_EQ(BinaryExpressionExp(ColumnValueExp("iv"), BinaryOperation::kAdd,
                                ColumnValueExp("iv"))
                ->ResultType(schema)
                .GetType(),
            TypeTag::kInterval);
  EXPECT_EQ(BinaryExpressionExp(ColumnValueExp("iv"), BinaryOperation::kAdd,
                                ColumnValueExp("s"))
                ->ResultType(schema)
                .GetType(),
            TypeTag::kInterval);
  EXPECT_EQ(BinaryExpressionExp(ColumnValueExp("iv"),
                                BinaryOperation::kMultiply, ColumnValueExp("n"))
                ->ResultType(schema)
                .GetType(),
            TypeTag::kInterval);
}

TEST(ExpressionTest, NativeTemporalCastArrayAndCase) {
  struct RestoreZone {  // NOLINT(cppcoreguidelines-special-member-functions)
    std::string previous = GetDefaultTimeZone();
    ~RestoreZone() { SetDefaultTimeZone(previous); }
  } restore;
  SetDefaultTimeZone("UTC");

  const Row empty_row;
  const Schema empty_schema;
  const auto cast = [&](const Value& v, const char* target, bool safe = false) {
    return CastExpressionExp(ConstantValueExp(v), target, safe)
        ->TryEvaluate(empty_row, empty_schema);
  };

  const Value ts = Value::Timestamp(
      {.seconds =
           (ParseDateDays("2024-01-02") * kSecondsPerDay) + (20 * 3600LL),
       .nanos = 250'000'000});
  const Value dt = Value::Datetime(
      {.seconds =
           (ParseDateDays("2024-01-02") * kSecondsPerDay) + (3 * 3600LL)});
  const Value tm = Value::TimeFromNanos(3 * 3600LL * kNanosPerSecond);
  const Value iv = Value::Interval(IntervalValue{.months = 1, .days = 2});

  EXPECT_EQ(cast(ts, "STRING").Value(), Value("2024-01-02 20:00:00.250+00"));
  EXPECT_EQ(cast(dt, "STRING").Value(), Value("2024-01-02 03:00:00"));
  EXPECT_EQ(cast(tm, "STRING").Value(), Value("03:00:00"));
  EXPECT_EQ(cast(iv, "STRING").Value(), Value("0-1 2 0:0:0"));

  EXPECT_EQ(TryCastScalarText("2024-01-02 20:00:00.25Z", ValueType::kTimestamp)
                .Value(),
            ts);
  EXPECT_EQ(
      TryCastScalarText("2024-01-02 03:00:00", ValueType::kDatetime).Value(),
      dt);
  EXPECT_EQ(TryCastScalarText("03:00:00", ValueType::kTime).Value(), tm);
  EXPECT_EQ(TryCastScalarText("0-1 2 0:0:0", ValueType::kInterval).Value(), iv);

  SetDefaultTimeZone("+09:00");
  const auto ts_to_dt = cast(ts, "DATETIME");
  const auto ts_to_date = cast(ts, "DATE");
  const auto ts_to_tm = cast(ts, "TIME");
  ASSERT_TRUE(ts_to_dt.HasValue());
  EXPECT_EQ(ts_to_dt.Value(),
            Value::Datetime(
                {.seconds = (ParseDateDays("2024-01-03") * kSecondsPerDay) +
                            (5 * 3600LL),
                 .nanos = 250'000'000}));
  EXPECT_EQ(cast(ts_to_dt.Value(), "TIMESTAMP").Value(), ts);
  EXPECT_EQ(ts_to_date.Value(), Value::Date("2024-01-03"));
  EXPECT_EQ(ts_to_tm.Value(),
            Value::TimeFromNanos((5 * 3600LL * kNanosPerSecond) + 250'000'000));
  EXPECT_EQ(cast(Value::Date("2024-01-02"), "DATETIME").Value(),
            Value::Datetime(
                {.seconds = ParseDateDays("2024-01-02") * kSecondsPerDay}));
  EXPECT_EQ(cast(dt, "DATE").Value(), Value::Date("2024-01-02"));
  EXPECT_EQ(cast(dt, "TIME").Value(), tm);
  SetDefaultTimeZone("UTC");

  EXPECT_FALSE(cast(Value("0000-01-01 00:00:00Z"), "TIMESTAMP").HasValue());
  EXPECT_TRUE(
      cast(Value("0000-01-01 00:00:00Z"), "TIMESTAMP", true).Value().IsNull());
  EXPECT_FALSE(cast(tm, "DATE").HasValue());
  EXPECT_FALSE(cast(tm, "TIMESTAMP").HasValue());
  EXPECT_FALSE(cast(Value("2024-01-02 00:00:00Z"), "TIMESTAMP(6)").HasValue());
  for (const Value& v : {ts, dt, tm, iv}) {
    EXPECT_FALSE(cast(v, "BOOL").HasValue());
  }

  const auto ts_arr =
      ArrayExpressionExp({ConstantValueExp(ts),
                          ConstantValueExp(Value("2024-01-02 20:00:00.25Z"))},
                         "TIMESTAMP")
          ->TryEvaluate(empty_row, empty_schema);
  ASSERT_TRUE(ts_arr.HasValue()) << ts_arr.GetStatus();
  EXPECT_EQ(ts_arr.Value().ArrayElements(), (std::vector<Value>{ts, ts}));
  const auto iv_arr =
      ArrayExpressionExp(
          {ConstantValueExp(iv), ConstantValueExp(Value::Interval(
                                     IntervalValue::Parse("0-1 2 0:0:0")))},
          "INTERVAL")
          ->TryEvaluate(empty_row, empty_schema);
  ASSERT_TRUE(iv_arr.HasValue()) << iv_arr.GetStatus();
  EXPECT_EQ(iv_arr.Value().ArrayElements(), (std::vector<Value>{iv, iv}));
  EXPECT_FALSE(
      ArrayExpressionExp({ConstantValueExp(Value("0-1 2 0:0:0"))}, "INTERVAL")
          ->TryEvaluate(empty_row, empty_schema)
          .HasValue());
  EXPECT_FALSE(ArrayExpressionExp({ConstantValueExp(dt)}, "TIMESTAMP")
                   ->TryEvaluate(empty_row, empty_schema)
                   .HasValue());
  const Value bool_struct =
      Value::Struct({{"b", Value(int64_t{1}).WithCollation(4)}});
  const auto struct_arr =
      ArrayExpressionExp({ConstantValueExp(bool_struct)}, "")
          ->TryEvaluate(empty_row, empty_schema);
  ASSERT_TRUE(struct_arr.HasValue());
  EXPECT_EQ(struct_arr.Value().ArrayElementSqlType(), "STRUCT<BOOL>");

  const Schema flag_schema("t", {Column("flag", ValueType::kInt64)});
  const Expression case_ts =
      CaseExpressionExp({{ColumnValueExp("flag"), ConstantValueExp(ts)}},
                        ConstantValueExp(Value("2024-01-02 20:00:00.25Z")));
  const Expression case_dt =
      CaseExpressionExp({{ColumnValueExp("flag"), ConstantValueExp(dt)}},
                        ConstantValueExp(Value("2024-01-02 03:00:00")));
  const Expression case_tm =
      CaseExpressionExp({{ColumnValueExp("flag"), ConstantValueExp(tm)}},
                        ConstantValueExp(Value("03:00:00")));
  const Expression case_mixed = CaseExpressionExp(
      {{ColumnValueExp("flag"), ConstantValueExp(ts)}}, ConstantValueExp(dt));
  EXPECT_EQ(case_ts->ResultType(flag_schema).GetType(), TypeTag::kTimestamp);
  EXPECT_EQ(case_dt->ResultType(flag_schema).GetType(), TypeTag::kDatetime);
  EXPECT_EQ(case_tm->ResultType(flag_schema).GetType(), TypeTag::kTime);
  EXPECT_EQ(case_mixed->ResultType(flag_schema).GetType(), TypeTag::kInvalid);
  EXPECT_EQ(case_ts->TryEvaluate(Row({Value(int64_t{0})}), flag_schema).Value(),
            ts);
  EXPECT_EQ(case_dt->TryEvaluate(Row({Value(int64_t{0})}), flag_schema).Value(),
            dt);
  EXPECT_EQ(case_tm->TryEvaluate(Row({Value(int64_t{0})}), flag_schema).Value(),
            tm);

  const Schema vc_schema(
      "t", {Column("a", ValueType::kVarChar), Column("b", ValueType::kVarChar),
            Column("n", ValueType::kInt64)});
  EXPECT_EQ(BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kSubtract,
                                ColumnValueExp("b"))
                ->ResultType(vc_schema)
                .GetType(),
            TypeTag::kInterval);
  EXPECT_EQ(BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kMultiply,
                                ColumnValueExp("n"))
                ->ResultType(vc_schema)
                .GetType(),
            TypeTag::kInterval);
}

TEST(ExpressionTest, ZoneMapPrunesTimestampShapedVarcharByByteOrder) {
  ZoneMap zm;
  zm.Add(Value("2024-01-01 00:00:00+00"));
  zm.Add(Value("2024-01-01 12:00:00+00"));

  // ' ' (0x20) < 'T' (0x54): plain VARCHAR zone map prunes strictly by bytes.
  EXPECT_FALSE(
      zm.MayMatch(BinaryOperation::kEquals, Value("2024-01-01T00:00:00Z")));
  EXPECT_TRUE(
      zm.MayMatch(BinaryOperation::kEquals, Value("2024-01-01 06:00:00+00")));
}

TEST(ExpressionTest,
     DataChunkAdoptColumnsPreservesFixedNamesAndResizesUnnamed) {
  const Schema ab(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const Schema xy(
      "t", {Column("x", ValueType::kInt64), Column("y", ValueType::kInt64)});
  auto make_cols = [](size_t n) {
    std::vector<ColumnVector> cols;
    cols.reserve(n);
    for (size_t i = 0; i < n; ++i) {
      ColumnVector c(ValueType::kInt64, 1);
      c.Append(Value(static_cast<int64_t>(i)));
      cols.push_back(std::move(c));
    }
    return cols;
  };

  DataChunk named;
  named.Initialize(ab);
  named.AdoptColumns(make_cols(2), 1, nullptr, false);
  EXPECT_TRUE(named.HasNamedLayout(ab));
  EXPECT_FALSE(named.HasNamedLayout(xy));

  DataChunk fresh;
  fresh.AdoptColumns(make_cols(2), 1, nullptr, false);
  EXPECT_TRUE(fresh.HasNamedLayout(ab));
  EXPECT_TRUE(fresh.HasNamedLayout(xy));

  DataChunk reused;
  reused.Initialize(ab);
  reused.Reset();
  reused.AdoptColumns(make_cols(2), 1, nullptr, false);
  EXPECT_TRUE(reused.HasNamedLayout(xy));

  DataChunk resized;
  resized.Initialize(ab);
  resized.AdoptColumns(make_cols(1), 1, nullptr, false);
  const Schema single("t", {Column("z", ValueType::kInt64)});
  EXPECT_TRUE(resized.HasNamedLayout(single));
}

namespace {

std::string KllTestSketchHex(uint8_t type_code,
                             const std::vector<int64_t>& raw_values) {
  std::string raw("TLHX1");
  raw.push_back(static_cast<char>(type_code));
  const auto append_le = [&raw](uint64_t v, int bytes) {
    for (int i = 0; i < bytes; ++i) {
      raw.push_back(static_cast<char>((v >> (i * 8)) & 0xFFU));
    }
  };
  append_le(100, 8);
  append_le(raw_values.size(), 8);
  for (const int64_t v : raw_values) {
    append_le(sizeof(v), 4);
    append_le(static_cast<uint64_t>(v), 8);
  }
  static constexpr char kHex[] = "0123456789abcdef";
  std::string hex;
  for (const unsigned char c : raw) {
    hex.push_back(kHex[c >> 4]);
    hex.push_back(kHex[c & 0x0F]);
  }
  return hex;
}

}  // namespace

TEST(KllQuantilesExtractTest, Uint64SketchOrdersAboveInt64Max) {
  constexpr uint64_t kTop = std::numeric_limits<uint64_t>::max();
  constexpr uint64_t kHigh = uint64_t{1} << 63;
  const Value sketch(KllTestSketchHex(
      2,
      {static_cast<int64_t>(kTop), int64_t{1}, static_cast<int64_t>(kHigh)}));

  const auto got = ExecuteFunction("kll_quantiles.extract_uint64",
                                   {sketch, Value(int64_t{2})});

  ASSERT_TRUE(got.HasValue()) << got.GetStatus();
  ASSERT_TRUE(got.Value().IsArray());
  const std::vector<Value>& elems = got.Value().ArrayElements();
  ASSERT_EQ(elems.size(), 3U);
  for (const Value& e : elems) {
    EXPECT_TRUE(e.IsUnsigned());
  }
  EXPECT_EQ(elems[0], Value(int64_t{1}).WithUnsigned());
  EXPECT_EQ(elems[1], Value(static_cast<int64_t>(kHigh)).WithUnsigned());
  EXPECT_EQ(elems[2], Value(static_cast<int64_t>(kTop)).WithUnsigned());
}

TEST(KllQuantilesExtractTest, RejectsUnsupportedExtractVariants) {
  const Value sketch(KllTestSketchHex(1, {int64_t{30}, int64_t{10}}));
  const Value number(int64_t{2});

  const auto plain =
      ExecuteFunction("kll_quantiles.extract_int64", {sketch, number});
  const auto point =
      ExecuteFunction("kll_quantiles.extract_point_int64", {sketch, number});
  const auto rank = ExecuteFunction("kll_quantiles.extract_relative_rank_int64",
                                    {sketch, number});
  const auto bogus =
      ExecuteFunction("kll_quantiles.extract_whatever", {sketch, number});

  ASSERT_TRUE(plain.HasValue()) << plain.GetStatus();
  EXPECT_TRUE(plain.Value().IsArray());
  EXPECT_FALSE(point.HasValue());
  EXPECT_FALSE(rank.HasValue());
  EXPECT_FALSE(bogus.HasValue());
}

TEST(KllQuantilesExtractTest, RejectsMismatchedSketchTypeCode) {
  const Value i64_sketch(KllTestSketchHex(1, {int64_t{10}, int64_t{30}}));
  const Value u64_sketch(KllTestSketchHex(2, {int64_t{10}, int64_t{30}}));
  // IEEE-754 bit patterns for 1.5 and 3.0.
  const Value dbl_sketch(KllTestSketchHex(
      3, {int64_t{0x3ff8000000000000LL}, int64_t{0x4008000000000000LL}}));
  const Value date_sketch(KllTestSketchHex(6, {int64_t{1}, int64_t{2}}));
  const Value number(int64_t{2});

  EXPECT_TRUE(
      ExecuteFunction("kll_quantiles.extract_int64", {i64_sketch, number})
          .HasValue());
  EXPECT_TRUE(
      ExecuteFunction("kll_quantiles.extract_uint64", {u64_sketch, number})
          .HasValue());
  EXPECT_TRUE(
      ExecuteFunction("kll_quantiles.extract_double", {dbl_sketch, number})
          .HasValue());

  for (const Value& wrong : {u64_sketch, dbl_sketch, date_sketch}) {
    EXPECT_EQ(ExecuteFunction("kll_quantiles.extract_int64", {wrong, number})
                  .GetStatus()
                  .GetCode(),
              StatusCode::kInvalidArgument);
  }
  for (const Value& wrong : {i64_sketch, dbl_sketch, date_sketch}) {
    EXPECT_EQ(ExecuteFunction("kll_quantiles.extract_uint64", {wrong, number})
                  .GetStatus()
                  .GetCode(),
              StatusCode::kInvalidArgument);
  }
  for (const Value& wrong : {i64_sketch, u64_sketch, date_sketch}) {
    EXPECT_EQ(ExecuteFunction("kll_quantiles.extract_double", {wrong, number})
                  .GetStatus()
                  .GetCode(),
              StatusCode::kInvalidArgument);
  }
  for (const char* fn :
       {"kll_quantiles.extract_int64", "kll_quantiles.extract_uint64",
        "kll_quantiles.extract_double"}) {
    const auto null_res = ExecuteFunction(fn, {Value(), number});
    ASSERT_TRUE(null_res.HasValue()) << fn << ": " << null_res.GetStatus();
    EXPECT_TRUE(null_res.Value().IsNull()) << fn;
  }
}

}  // namespace tinylamb
