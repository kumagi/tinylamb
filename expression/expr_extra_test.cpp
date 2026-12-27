/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
// Semantic pins for the AST evaluator (the ground truth every other
// evaluation path mirrors): INT64 division promotes to double, modulo by
// zero fails rather than crashing, NULL propagates through arithmetic and
// three-valued comparisons, and string ordering follows the resolved
// collation (byte order when no COLLATE tag is present).
#include <gtest/gtest.h>

#include <cmath>
#include <cstdint>
#include <limits>
#include <memory>
#include <sstream>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/test_util.hpp"
#include "common/value_type.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/array_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/json_doc.hpp"
#include "expression/lambda_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/proto_text.hpp"
#include "expression/query_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/scalar_utils.hpp"
#include "expression/sql_udf.hpp"
#include "expression/table_sample_spec.hpp"
#include "expression/unary_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "type/collation.hpp"
#include "type/column.hpp"
#include "type/date.hpp"
#include "type/interval.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {

namespace {

const Schema& MixedSchema() {
  static const Schema schema(
      "mixed", {Column("i", ValueType::kInt64), Column("j", ValueType::kInt64),
                Column("s", ValueType::kVarChar)});
  return schema;
}

Value Eval(const Expression& expression) {
  return expression->Evaluate(
      Row({Value(int64_t{7}), Value(int64_t{2}), Value("abc")}), MixedSchema());
}

}  // namespace

TEST(ExprExtraTest, ArrayCastUsesScalarLengthParameters) {
  const auto input =
      ConstantValueExp(Value::Array({Value("abc"), Value()}, "STRING"));
  for (const auto* type : {"ARRAY<STRING(MAX)>", "ARRAY<BYTES(MAX)>"}) {
    const auto result =
        CastExpressionExp(input, type)->TryEvaluate(Row(), Schema());

    ASSERT_TRUE(result.HasValue()) << result.GetStatus();
    const auto& values = result.Value().ArrayElements();
    ASSERT_EQ(values.size(), 2U);
    EXPECT_EQ(values[0].value.varchar_value, "abc");
    EXPECT_TRUE(values[1].IsNull());
  }
  for (const auto* type : {"ARRAY<STRING(0)>", "ARRAY<BYTES(10x)>"}) {
    EXPECT_FALSE(CastExpressionExp(input, type)
                     ->TryEvaluate(Row(), Schema())
                     .HasValue());
    EXPECT_TRUE(CastExpressionExp(input, type, true)
                    ->Evaluate(Row(), Schema())
                    .IsNull());
  }
}

TEST(ExprExtraTest, Int64DividePromotesToDouble) {
  // INT64 `/` follows GoogleSQL semantics: exact division into FLOAT64, so
  // truncating integer division never hides fractional results.
  Expression div = BinaryExpressionExp(
      ColumnValueExp("i"), BinaryOperation::kDivide, ColumnValueExp("j"));
  const Value result = Eval(div);
  EXPECT_EQ(result.type, ValueType::kDouble);
  EXPECT_DOUBLE_EQ(result.value.double_value, 3.5);
}

TEST(ExprExtraTest, Int64ModuloStaysIntegralAndNullPropagates) {
  Expression mod = BinaryExpressionExp(
      ColumnValueExp("i"), BinaryOperation::kModulo, ColumnValueExp("j"));
  const Value result = Eval(mod);
  EXPECT_EQ(result.type, ValueType::kInt64);
  EXPECT_EQ(result.value.int_value, 1);

  // NULL on either side (or both) yields NULL, never zero.
  Expression null_left = BinaryExpressionExp(
      ConstantValueExp(Value()), BinaryOperation::kModulo, ColumnValueExp("j"));
  EXPECT_TRUE(Eval(null_left).IsNull());
  Expression null_right = BinaryExpressionExp(
      ColumnValueExp("i"), BinaryOperation::kModulo, ConstantValueExp(Value()));
  EXPECT_TRUE(Eval(null_right).IsNull());
  Expression both_null =
      BinaryExpressionExp(ConstantValueExp(Value()), BinaryOperation::kModulo,
                          ConstantValueExp(Value()));
  EXPECT_TRUE(Eval(both_null).IsNull());
}

TEST(ExprExtraTest, ModuloByZeroFailsWithoutCrashing) {
  Expression by_zero =
      BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kModulo,
                          ConstantValueExp(Value(int64_t{0})));
  EXPECT_THROW(Eval(by_zero), std::exception);
}

TEST(ExprExtraTest, ThreeValuedComparisonKeepsNullUnknown) {
  // NULL = NULL is UNKNOWN (NULL), not TRUE, and NOT UNKNOWN stays UNKNOWN.
  Expression null_equals_null =
      BinaryExpressionExp(ConstantValueExp(Value()), BinaryOperation::kEquals,
                          ConstantValueExp(Value()));
  EXPECT_TRUE(Eval(null_equals_null).IsNull());
  EXPECT_TRUE(
      Eval(UnaryExpressionExp(ConstantValueExp(Value()), UnaryOperation::kNot))
          .IsNull());

  const Value compared = Eval(
      BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{0}))));
  // BOOL folds into kInt64 (0/1) in this engine.
  EXPECT_EQ(compared.type, ValueType::kInt64);
  EXPECT_EQ(compared.value.int_value, 1);
}

TEST(ExprExtraTest, SignedOverflowIsDetectedNotWrapped) {
  // INT64 + INT64 stays INT64 and the evaluator rejects two's-complement
  // overflow with an error instead of silently wrapping.
  Expression wrap = BinaryExpressionExp(
      ConstantValueExp(Value(std::numeric_limits<int64_t>::max())),
      BinaryOperation::kAdd, ConstantValueExp(Value(int64_t{1})));
  EXPECT_THROW(Eval(wrap), std::exception);
  // The extreme in-range sum still evaluates exactly.
  Expression exact = BinaryExpressionExp(
      ConstantValueExp(Value(std::numeric_limits<int64_t>::max())),
      BinaryOperation::kAdd,
      ConstantValueExp(Value(std::numeric_limits<int64_t>::min())));
  EXPECT_EQ(Eval(exact).value.int_value, -1);
}

TEST(ExprExtraTest, VarcharComparisonFollowsByteOrder) {
  Expression less_than =
      BinaryExpressionExp(ColumnValueExp("s"), BinaryOperation::kLessThan,
                          ConstantValueExp(Value("abd")));
  const Value result = Eval(less_than);
  EXPECT_EQ(result.type, ValueType::kInt64);
  EXPECT_EQ(result.value.int_value, 1);

  Expression against_null =
      BinaryExpressionExp(ColumnValueExp("s"), BinaryOperation::kLessThan,
                          ConstantValueExp(Value()));
  EXPECT_TRUE(Eval(against_null).IsNull());
}

TEST(ExprExtraTest, CollationHelpersCoverOrdinalApplyReapplyAndOrdering) {
  const Expression col = ColumnValueExp("s");
  const Expression applied = ApplyCollationSpec(col, "und:ci");
  const Expression ordinal_ok =
      ApplyCollationSpec(ConstantValueExp(Value(int64_t{2})), "binary");
  const Expression ordinal_bad_type =
      ApplyCollationSpec(ConstantValueExp(Value("x")), "und:ci");

  const std::optional<CollatedOrdinal> parsed = AsCollatedOrdinal(ordinal_ok);
  const std::optional<CollatedOrdinal> rejected =
      AsCollatedOrdinal(ordinal_bad_type);
  const Expression reapplied = ReapplyCollation(ColumnValueExp("r"), applied);
  const Expression untouched = ReapplyCollation(ColumnValueExp("r"), col);
  const Collation ord_coll = CollationOfOrdering({col, applied, col});

  if (!parsed.has_value()) {
    FAIL() << "expected parsed ordinal";
  }
  EXPECT_EQ(parsed->ordinal, 2);
  EXPECT_EQ(parsed->spec, "binary");
  EXPECT_FALSE(rejected.has_value());
  EXPECT_FALSE(AsCollatedOrdinal(col).has_value());
  EXPECT_EQ(CollationOfExpression(reapplied), Collation::kCaseInsensitive);
  EXPECT_EQ(untouched->Type(), TypeTag::kColumnValue);
  EXPECT_EQ(ord_coll, Collation::kCaseInsensitive);
}

TEST(ExprExtraTest, LambdaExpressionAndTableSampleSpecCoverContracts) {
  const auto body =
      BinaryExpressionExp(ColumnValueExp("e"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(1)));
  const LambdaExpression lambda({"e", "idx"}, body);
  const LambdaExpression null_body({"x"}, nullptr);
  std::ostringstream lambda_out;
  std::ostringstream sample_out;

  TableSampleSpec spec;
  spec.method = TableSampleMethod::kReservoir;
  spec.unit = TableSampleUnit::kRows;
  spec.size = ConstantValueExp(Value(int64_t{50}));
  spec.partition_by = {ColumnValueExp("dept"), ColumnValueExp("region")};
  spec.repeatable_seed = ConstantValueExp(Value(int64_t{7}));
  spec.with_weight = true;
  spec.weight_alias = "w";

  lambda.Dump(lambda_out);
  spec.Dump(sample_out);

  EXPECT_EQ(lambda.NodeKind(), TypeTag::kLambdaExp);
  EXPECT_EQ(lambda.Parameters().size(), 2U);
  EXPECT_TRUE(lambda.Body() != nullptr);
  EXPECT_EQ(lambda.ResultType(MixedSchema()).GetType(), TypeTag::kInvalid);
  EXPECT_EQ(lambda.ResultType(MixedSchema(), MixedSchema()).GetType(),
            TypeTag::kInvalid);
  EXPECT_TRUE(lambda.TouchedColumns().empty());
  EXPECT_FALSE(lambda.TryEvaluate(Row({}), Schema()).HasValue());
  EXPECT_THROW((void)lambda.Evaluate(Row({}), Schema()), std::runtime_error);
  EXPECT_EQ(lambda_out.str(), "(e, idx) -> (e = 1)");
  EXPECT_EQ(null_body.ToString(), "(x) -> <null>");
  EXPECT_EQ(TableSampleMethodName(TableSampleMethod::kBernoulli),
            std::string_view("BERNOULLI"));
  EXPECT_EQ(TableSampleMethodName(TableSampleMethod::kSystem),
            std::string_view("SYSTEM"));
  EXPECT_EQ(TableSampleUnitName(TableSampleUnit::kPercent),
            std::string_view("PERCENT"));
  EXPECT_NE(
      sample_out.str().find("RESERVOIR(50 ROWS PARTITION BY dept, region"),
      std::string::npos);
  EXPECT_NE(sample_out.str().find("REPEATABLE(7) WITH WEIGHT AS w"),
            std::string::npos);
}

TEST(ExprExtraTest, AggregateAndWindowNodesCoverMetadataAndFormatting) {
  AggregateExpression agg(AggregationType::kSum, ColumnValueExp("i"), true);
  agg.SetIgnoreNulls(true);
  agg.SetSecondaryArg(ColumnValueExp("s"));
  agg.SetExtraArgs({ConstantValueExp(Value(int64_t{3}))});
  agg.SetWhereFilter(BinaryExpressionExp(ColumnValueExp("j"),
                                         BinaryOperation::kGreaterThan,
                                         ConstantValueExp(Value(0))));
  agg.SetHaving(AggregateHavingModifier::kMax, ColumnValueExp("k"));
  agg.SetInnerOrderBy({WindowOrderTerm{.expression = ColumnValueExp("i"),
                                       .ascending = false,
                                       .nulls_first = true}});
  agg.SetInnerLimit(size_t{4});
  agg.SetInnerGroupBy({ColumnValueExp("grp")});
  agg.SetArrayElementSqlType("INT64");
  std::ostringstream agg_out;
  agg.Dump(agg_out);

  AggregateExpression count_star(AggregationType::kCount, nullptr, false);
  EXPECT_TRUE(count_star.TouchedColumns().empty());
  EXPECT_EQ(count_star.ResultType(MixedSchema()).GetType(), TypeTag::kBigInt);
  EXPECT_EQ(count_star.ResultType(MixedSchema(), MixedSchema()).GetType(),
            TypeTag::kBigInt);
  EXPECT_EQ(agg.TouchedColumns().size(), 5U);
  EXPECT_EQ(agg.ResultType(MixedSchema()).GetType(), TypeTag::kBigInt);
  EXPECT_EQ(agg.ResultType(MixedSchema(), MixedSchema()).GetType(),
            TypeTag::kBigInt);
  EXPECT_FALSE(agg.TryEvaluate(Row({}), Schema()).HasValue());
  EXPECT_THROW((void)agg.Evaluate(Row({}), Schema()), std::runtime_error);
  EXPECT_NE(agg_out.str().find("IGNORE NULLS"), std::string::npos);
  EXPECT_NE(agg_out.str().find("LIMIT 4"), std::string::npos);

  WindowFunctionCallExpression win;
  win.function = "FIRST_VALUE";
  win.distinct = true;
  win.args = {ColumnValueExp("i"), nullptr};
  win.inner_order_by = {WindowOrderTerm{.expression = ColumnValueExp("j"),
                                        .ascending = true,
                                        .nulls_first = false}};
  win.inner_limit = size_t{2};
  win.partition_by = {ColumnValueExp("s"), nullptr};
  win.order_by = {WindowOrderTerm{.expression = ColumnValueExp("i"),
                                  .ascending = false,
                                  .nulls_first = true}};
  win.has_frame = true;
  win.frame_unit = WindowFrameUnit::kGroups;
  win.frame_start = {.type = WindowFrameBoundType::kOffsetPreceding,
                     .offset = ConstantValueExp(Value(1))};
  win.frame_end = {.type = WindowFrameBoundType::kOffsetFollowing,
                   .offset = ConstantValueExp(Value(2))};
  win.exclusion = WindowFrameExclusion::kGroup;
  win.respect_nulls = true;
  win.where_filter = ColumnValueExp("f");
  const std::string printed = win.ToString();

  EXPECT_EQ(win.TouchedColumns().size(), 4U);
  EXPECT_EQ(win.ResultType(MixedSchema()).GetType(), TypeTag::kBigInt);
  EXPECT_EQ(win.ResultType(MixedSchema(), MixedSchema()).GetType(),
            TypeTag::kBigInt);
  EXPECT_FALSE(win.TryEvaluate(Row({}), Schema()).HasValue());
  EXPECT_THROW((void)win.Evaluate(Row({}), Schema()), std::runtime_error);
  EXPECT_NE(printed.find("RESPECT NULLS"), std::string::npos);
  EXPECT_NE(printed.find("FILTER (WHERE f)"), std::string::npos);
  EXPECT_NE(printed.find("EXCLUDE GROUP"), std::string::npos);
  EXPECT_NE(printed.find("NULLS FIRST"), std::string::npos);
}

TEST(ExprExtraTest, QueryUdfArrayCaseAndBinaryBugfixes) {
  QueryExpression null_query(nullptr, nullptr, false, false);
  null_query.SetArrayResult(true);
  EXPECT_EQ(null_query.ToString(), "ARRAY_SUBQUERY(...)");
  EXPECT_FALSE(null_query.TryEvaluate(Row({}), Schema()).HasValue());

  const auto q_ci = TryEvaluateQuantifiedComparison(
      BinaryOperation::kEquals, QuantifierMode::kAny,
      Value(std::string("ABC")).WithCollation(2), {Value(std::string("abc"))});
  ASSERT_TRUE(q_ci.HasValue());
  EXPECT_EQ(q_ci.Value(), Value(true));

  const ArrayExpression mixed_num(
      {ConstantValueExp(Value(int64_t{1})), ConstantValueExp(Value(2.5))}, "");
  const Value arr_val = mixed_num.Evaluate(Row({}), Schema());
  ASSERT_TRUE(arr_val.IsArray());
  EXPECT_EQ(arr_val.ArrayElements()[0].type, ValueType::kDouble);
  const ArrayExpression int8_arr({ConstantValueExp(Value("bad"))}, "INT8");
  EXPECT_FALSE(int8_arr.TryEvaluate(Row({}), Schema()).HasValue());
  const ArrayExpression iv_arr({ConstantValueExp(Value("not-an-interval"))},
                               "INTERVAL");
  EXPECT_FALSE(iv_arr.TryEvaluate(Row({}), Schema()).HasValue());

  const CaseExpression str_case(
      {{BinaryExpressionExp(ColumnValueExp("s"), BinaryOperation::kEquals,
                            ConstantValueExp(Value("abc"))),
        ConstantValueExp(Value())},
       {ConstantValueExp(Value(false)), ColumnValueExp("missing_col")}},
      ConstantValueExp(Value("ok")));
  const auto case_res = str_case.TryEvaluate(
      Row({Value(1), Value(2), Value("abc")}), MixedSchema());
  ASSERT_TRUE(case_res.HasValue());
  EXPECT_TRUE(case_res.Value().IsNull());

  const Expression uadd = BinaryExpressionExp(
      ConstantValueExp(Value(int64_t{5})), BinaryOperation::kAdd,
      ConstantValueExp(Value(int64_t{6}).WithUnsigned()));
  EXPECT_EQ(uadd->Evaluate(Row({}), Schema()),
            Value(int64_t{11}).WithUnsigned());
  const Expression bad_scale = BinaryExpressionExp(
      ConstantValueExp(Value::Interval(IntervalValue::Parse("0-0 1 0:0:0"))),
      BinaryOperation::kMultiply, ConstantValueExp(Value(-1).WithUnsigned()));
  EXPECT_FALSE(bad_scale->TryEvaluate(Row({}), Schema()).HasValue());
  const Expression date_diff_const = BinaryExpressionExp(
      ConstantValueExp(Value::Date("2026-01-10")), BinaryOperation::kSubtract,
      ConstantValueExp(Value("2026-01-01")));
  EXPECT_EQ(date_diff_const->ResultType(Schema()).GetType(), TypeTag::kBigInt);
  EXPECT_EQ(date_diff_const->Evaluate(Row({}), Schema()), Value(int64_t{9}));
}

TEST(ExprExtraTest, FunctionCastAndJsonEdgeBugfixes) {
  const Value huge(1000.0);
  EXPECT_DOUBLE_EQ(FunctionCallExp("sech", {ConstantValueExp(huge)})
                       ->Evaluate(Row({}), Schema())
                       .value.double_value,
                   0.0);
  EXPECT_DOUBLE_EQ(FunctionCallExp("csch", {ConstantValueExp(huge)})
                       ->Evaluate(Row({}), Schema())
                       .value.double_value,
                   0.0);
  EXPECT_DOUBLE_EQ(
      FunctionCallExp(
          "coth",
          {ConstantValueExp(Value(std::numeric_limits<double>::infinity()))})
          ->Evaluate(Row({}), Schema())
          .value.double_value,
      1.0);

  EXPECT_EQ(FunctionCallExp("format", {ConstantValueExp(Value("%#x")),
                                       ConstantValueExp(Value(int64_t{0}))})
                ->Evaluate(Row({}), Schema()),
            Value("0x0"));
  EXPECT_EQ(FunctionCallExp("format", {ConstantValueExp(Value("%#o")),
                                       ConstantValueExp(Value(int64_t{0}))})
                ->Evaluate(Row({}), Schema()),
            Value("00"));
  EXPECT_FALSE(FunctionCallExp("format", {ConstantValueExp(Value("abc%")),
                                          ConstantValueExp(Value(int64_t{1}))})
                   ->TryEvaluate(Row({}), Schema())
                   .HasValue());
  EXPECT_FALSE(FunctionCallExp("format", {ConstantValueExp(Value("%q")),
                                          ConstantValueExp(Value())})
                   ->TryEvaluate(Row({}), Schema())
                   .HasValue());

  const Expression desc_u = FunctionCallExp(
      "generate_series", {ConstantValueExp(Value(int64_t{5}).WithUnsigned()),
                          ConstantValueExp(Value(int64_t{1}).WithUnsigned()),
                          ConstantValueExp(Value(int64_t{-2}))});
  const Value u_series = desc_u->Evaluate(Row({}), Schema());
  ASSERT_TRUE(u_series.IsArray());
  EXPECT_EQ(u_series.ArrayElements().size(), 3U);

  const Expression nested_struct_cast(CastExpressionExp(
      ConstantValueExp(Value(R"({"inner":{"a":1},"s":"hi"})")),
      "STRUCT<inner STRUCT<a INT64>, s STRING>"));
  EXPECT_TRUE(nested_struct_cast->TryEvaluate(Row({}), Schema()).HasValue());

  const Expression arity_mismatch_struct(CastExpressionExp(
      ConstantValueExp(Value("(1)")), "STRUCT<a INT64, b INT64>"));
  EXPECT_FALSE(
      arity_mismatch_struct->TryEvaluate(Row({}), Schema()).HasValue());

  const Expression safe_bad_arr(CastExpressionExp(
      ConstantValueExp(Value::Array({Value("123"), Value("abc")}, "STRING")),
      "ARRAY<INT64>", true));
  EXPECT_TRUE(safe_bad_arr->Evaluate(Row({}), Schema()).IsNull());

  const Expression len_checked_arr(CastExpressionExp(
      ConstantValueExp(Value::Array({Value("toolong")}, "STRING")),
      "ARRAY<STRING(3)>", false));
  EXPECT_FALSE(len_checked_arr->TryEvaluate(Row({}), Schema()).HasValue());

  EXPECT_TRUE(json_doc::family::IsJsonFamilyFunction("JSON_SET"));
  EXPECT_EQ(json_doc::family::Evaluate("lax_float64",
                                       {Value(std::string("{\"a\":1}"))})
                .MoveValue(),
            Value());
  EXPECT_FALSE(json_doc::lax::ParseNumberText("0x10").has_value());
  EXPECT_FALSE(json_doc::lax::ParseNumberText("Infinity").has_value());
  const auto doc = json_doc::ParseDocument("{\"a\":1}");
  if (!doc.has_value()) {
    FAIL() << "expected parsed JSON document";
  }
  EXPECT_EQ(json_doc::LaxToDouble(*doc->obj[0].second), Value(1.0));
  EXPECT_EQ(json_doc::family::Evaluate(
                "json_set", {Value("{}"), Value("$.a.b"), Value(int64_t{7})})
                .MoveValue(),
            Value("{\"a\":{\"b\":7}}"));
  EXPECT_EQ(json_doc::family::Evaluate(
                "json_remove", {Value("{\"a\":1,\"b\":2}"), Value("$.a")})
                .MoveValue(),
            Value("{\"b\":2}"));
  EXPECT_TRUE(
      json_doc::family::Evaluate("json_keys", {Value("{\"a\":1,\"b\":2}")})
          .MoveValue()
          .IsArray());
  EXPECT_EQ(json_doc::family::Evaluate("json_array_length", {Value("[1,2,3]")})
                .MoveValue(),
            Value(int64_t{3}));
  EXPECT_EQ(
      json_doc::family::Evaluate("json_type", {Value("true")}).MoveValue(),
      Value("boolean"));

  const Value proto_payload(
      "# comment line\nouter { nested: \"abc\" } val: \"hi\\\"there\" "
      "NUM: 42");
  EXPECT_EQ(FunctionCallExp("get_field", {ConstantValueExp(proto_payload),
                                          ConstantValueExp(Value("num"))})
                ->Evaluate(Row({}), Schema()),
            Value(int64_t{42}));
  EXPECT_EQ(
      FunctionCallExp(
          "get_field",
          {ConstantValueExp(Value::Array(
               {Value("{\"a\":1}"), Value("{\"a\":2}")}, "STRUCT<a INT64>")),
           ConstantValueExp(Value("a"))})
          ->Evaluate(Row({}), Schema())
          .ArrayElements()
          .size(),
      2U);

  const Value vt =
      FunctionCallExp(
          "__proto_new",
          {ConstantValueExp(Value("googlesql_test.TestExtraPB")),
           ConstantValueExp(Value(int64_t{7})),
           ConstantValueExp(Value("int32_val1")), ConstantValueExp(Value("hi")),
           ConstantValueExp(Value("str_value"))})
          ->Evaluate(Row({}), Schema());
  EXPECT_EQ(vt.type, ValueType::kVarChar);
  EXPECT_TRUE(
      FunctionCallExp("__value_table_proto",
                      {ConstantValueExp(Value("googlesql_test.TestExtraPB")),
                       ConstantValueExp(vt)})
          ->TryEvaluate(Row({}), Schema())
          .HasValue());
  EXPECT_TRUE(
      FunctionCallExp("__value_table_proto_existing",
                      {ConstantValueExp(Value("googlesql_test.TestExtraPB")),
                       ConstantValueExp(vt)})
          ->TryEvaluate(Row({}), Schema())
          .HasValue());
  EXPECT_EQ(FunctionCallExp("__value_table_value", {ConstantValueExp(Value(9))})
                ->Evaluate(Row({}), Schema()),
            Value(int64_t{9}));

  EXPECT_EQ(FunctionCallExp(
                "concat", {ConstantValueExp(Value::Array({Value(1)}, "INT64")),
                           ConstantValueExp(Value::Array({Value(2)}, "INT64"))})
                ->Evaluate(Row({}), Schema())
                .ArrayElements()
                .size(),
            2U);
  EXPECT_FALSE(
      FunctionCallExp("concat",
                      {ConstantValueExp(Value::Array({Value(1)}, "INT64")),
                       ConstantValueExp(Value::Array({Value("x")}, "STRING"))})
          ->TryEvaluate(Row({}), Schema())
          .HasValue());

  EXPECT_TRUE(CastExpressionExp(ConstantValueExp(Value("TESTENUM1000")),
                                "googlesql_test.TestEnum", true)
                  ->Evaluate(Row({}), Schema())
                  .IsNull());
  EXPECT_FALSE(CastExpressionExp(ConstantValueExp(Value("42")),
                                 "googlesql_test.TestEnum", false)
                   ->TryEvaluate(Row({}), Schema())
                   .HasValue());
  EXPECT_FALSE(CastExpressionExp(ConstantValueExp(Value("testenum1")),
                                 "googlesql_test.TestEnum", false)
                   ->TryEvaluate(Row({}), Schema())
                   .HasValue());
}

TEST(ExprExtraTest, Utf8AsciiUnicodeChrNormalizeAbsAndSignEdges) {
  EXPECT_TRUE(FunctionCallExp("ascii", {ConstantValueExp(Value())})
                  ->Evaluate(Row({}), Schema())
                  .IsNull());
  EXPECT_FALSE(FunctionCallExp("unicode", {ConstantValueExp(Value(int64_t{1}))})
                   ->TryEvaluate(Row({}), Schema())
                   .HasValue());
  EXPECT_EQ(FunctionCallExp("ascii",
                            {ConstantValueExp(Value(std::string("\x80\x81")))})
                ->TryEvaluate(Row({}), Schema())
                .GetStatus(),
            Status::kInvalidArgument);
  EXPECT_EQ(
      FunctionCallExp("unicode", {ConstantValueExp(Value(std::string("A")))})
          ->Evaluate(Row({}), Schema()),
      Value(int64_t{65}));
  EXPECT_EQ(FunctionCallExp("unicode",
                            {ConstantValueExp(Value(std::string("\xC3\xA9")))})
                ->Evaluate(Row({}), Schema()),
            Value(int64_t{0xE9}));
  EXPECT_EQ(
      FunctionCallExp("unicode",
                      {ConstantValueExp(Value(std::string("\xE3\x81\x82")))})
          ->Evaluate(Row({}), Schema()),
      Value(int64_t{0x3042}));
  EXPECT_EQ(
      FunctionCallExp(
          "unicode", {ConstantValueExp(Value(std::string("\xF0\x9F\x98\x80")))})
          ->Evaluate(Row({}), Schema()),
      Value(int64_t{0x1F600}));

  EXPECT_TRUE(FunctionCallExp("chr", {ConstantValueExp(Value())})
                  ->Evaluate(Row({}), Schema())
                  .IsNull());
  EXPECT_FALSE(FunctionCallExp("chr", {ConstantValueExp(Value("x"))})
                   ->TryEvaluate(Row({}), Schema())
                   .HasValue());
  EXPECT_EQ(FunctionCallExp("chr", {ConstantValueExp(Value(int64_t{65}))})
                ->Evaluate(Row({}), Schema()),
            Value("A"));
  EXPECT_EQ(FunctionCallExp("chr", {ConstantValueExp(Value(int64_t{0xE9}))})
                ->Evaluate(Row({}), Schema()),
            Value(std::string("\xC3\xA9")));
  EXPECT_EQ(FunctionCallExp("chr", {ConstantValueExp(Value(int64_t{0x3042}))})
                ->Evaluate(Row({}), Schema()),
            Value(std::string("\xE3\x81\x82")));
  EXPECT_EQ(FunctionCallExp("chr", {ConstantValueExp(Value(int64_t{0x1F600}))})
                ->Evaluate(Row({}), Schema()),
            Value(std::string("\xF0\x9F\x98\x80")));
  EXPECT_EQ(FunctionCallExp(
                "chr", {ConstantValueExp(Value(int64_t{66}).WithUnsigned())})
                ->Evaluate(Row({}), Schema()),
            Value("B"));
  EXPECT_FALSE(
      FunctionCallExp("chr",
                      {ConstantValueExp(Value(int64_t{0xD800}).WithUnsigned())})
          ->TryEvaluate(Row({}), Schema())
          .HasValue());
  EXPECT_FALSE(FunctionCallExp("chr", {ConstantValueExp(Value(int64_t{-1}))})
                   ->TryEvaluate(Row({}), Schema())
                   .HasValue());

  EXPECT_TRUE(FunctionCallExp("normalize", {ConstantValueExp(Value())})
                  ->Evaluate(Row({}), Schema())
                  .IsNull());
  EXPECT_FALSE(
      FunctionCallExp("normalize", {ConstantValueExp(Value(int64_t{1}))})
          ->TryEvaluate(Row({}), Schema())
          .HasValue());
  EXPECT_FALSE(
      FunctionCallExp("normalize", {ConstantValueExp(Value("a")),
                                    ConstantValueExp(Value(int64_t{1}))})
          ->TryEvaluate(Row({}), Schema())
          .HasValue());
  EXPECT_EQ(FunctionCallExp("normalize", {ConstantValueExp(Value("a")),
                                          ConstantValueExp(Value("NFD"))})
                ->Evaluate(Row({}), Schema()),
            Value("a"));
  EXPECT_EQ(FunctionCallExp("normalize",
                            {ConstantValueExp(Value(std::string("e\xCC\x81"))),
                             ConstantValueExp(Value("NFC"))})
                ->Evaluate(Row({}), Schema()),
            Value(std::string("\xC3\xA9")));
  EXPECT_EQ(FunctionCallExp("normalize",
                            {ConstantValueExp(Value(std::string("\xC3\xA9"))),
                             ConstantValueExp(Value("NFD"))})
                ->Evaluate(Row({}), Schema()),
            Value(std::string("e\xCC\x81")));
  EXPECT_EQ(
      FunctionCallExp("normalize",
                      {ConstantValueExp(Value(std::string("\xE2\x85\xA8"))),
                       ConstantValueExp(Value("NFKC"))})
          ->Evaluate(Row({}), Schema()),
      Value("IX"));
  EXPECT_EQ(
      FunctionCallExp("normalize",
                      {ConstantValueExp(Value(std::string("\xEF\xAC\x81"))),
                       ConstantValueExp(Value("NFKD"))})
          ->Evaluate(Row({}), Schema()),
      Value("fi"));
  EXPECT_FALSE(
      FunctionCallExp("normalize", {ConstantValueExp(Value("a")),
                                    ConstantValueExp(Value("INVALID_MODE"))})
          ->TryEvaluate(Row({}), Schema())
          .HasValue());
  EXPECT_EQ(FunctionCallExp("normalize", {ConstantValueExp(Value("Cafe")),
                                          ConstantValueExp(Value("NFKC"))})
                ->Evaluate(Row({}), Schema()),
            Value("Cafe"));
  EXPECT_EQ(FunctionCallExp("normalize_and_casefold",
                            {ConstantValueExp(Value("Cafe")),
                             ConstantValueExp(Value("NFC"))})
                ->Evaluate(Row({}), Schema()),
            Value("cafe"));
  EXPECT_EQ(
      FunctionCallExp("normalize_and_casefold",
                      {ConstantValueExp(Value(std::string("\xE2\x85\xA8"))),
                       ConstantValueExp(Value("NFKC"))})
          ->Evaluate(Row({}), Schema()),
      Value("ix"));
  EXPECT_EQ(FunctionCallExp("normalize_and_casefold",
                            {ConstantValueExp(Value(std::string("\xC3\x9F"))),
                             ConstantValueExp(Value("NFC"))})
                ->Evaluate(Row({}), Schema()),
            Value("ss"));

  // ICU full case mappings (#39073) and NFKC+casefold CONTAINS_SUBSTR (#39074).
  EXPECT_EQ(FunctionCallExp("upper",
                            {ConstantValueExp(Value(std::string("\xC3\x9F")))})
                ->Evaluate(Row({}), Schema()),
            Value("SS"));
  EXPECT_EQ(FunctionCallExp(
                "upper", {ConstantValueExp(Value(std::string("\xEF\xAC\x81")))})
                ->Evaluate(Row({}), Schema()),
            Value("FI"));
  EXPECT_EQ(FunctionCallExp("lower",
                            {ConstantValueExp(Value(std::string("\xC4\xB0")))})
                ->Evaluate(Row({}), Schema()),
            Value(std::string("i\xCC\x87")));
  EXPECT_EQ(
      FunctionCallExp("contains_substr",
                      {ConstantValueExp(Value(std::string("\xE2\x85\xA8"))),
                       ConstantValueExp(Value("ix"))})
          ->Evaluate(Row({}), Schema()),
      Value(int64_t{1}));
  EXPECT_EQ(FunctionCallExp("contains_substr",
                            {ConstantValueExp(Value(std::string("e\xCC\x81"))),
                             ConstantValueExp(Value(std::string("\xC3\x89")))})
                ->Evaluate(Row({}), Schema()),
            Value(int64_t{1}));
  EXPECT_EQ(
      FunctionCallExp("contains_substr",
                      {ConstantValueExp(Value(std::string("\xEF\xAC\x81le"))),
                       ConstantValueExp(Value("FI"))})
          ->Evaluate(Row({}), Schema()),
      Value(int64_t{1}));

  EXPECT_TRUE(FunctionCallExp("abs", {ConstantValueExp(Value())})
                  ->Evaluate(Row({}), Schema())
                  .IsNull());
  EXPECT_EQ(FunctionCallExp(
                "abs", {ConstantValueExp(Value(int64_t{42}).WithUnsigned())})
                ->Evaluate(Row({}), Schema()),
            Value(int64_t{42}).WithUnsigned());
  EXPECT_FALSE(
      FunctionCallExp(
          "abs", {ConstantValueExp(Value(std::numeric_limits<int64_t>::min()))})
          ->TryEvaluate(Row({}), Schema())
          .HasValue());
  EXPECT_DOUBLE_EQ(FunctionCallExp("abs", {ConstantValueExp(Value(-3.25))})
                       ->Evaluate(Row({}), Schema())
                       .value.double_value,
                   3.25);
  EXPECT_FALSE(FunctionCallExp("abs", {ConstantValueExp(Value("nope"))})
                   ->TryEvaluate(Row({}), Schema())
                   .HasValue());
  EXPECT_EQ(FunctionCallExp(
                "sign", {ConstantValueExp(Value(int64_t{0}).WithUnsigned())})
                ->Evaluate(Row({}), Schema()),
            Value(int64_t{0}));
  EXPECT_EQ(FunctionCallExp(
                "sign", {ConstantValueExp(Value(int64_t{9}).WithUnsigned())})
                ->Evaluate(Row({}), Schema()),
            Value(int64_t{1}));
}

TEST(ExprExtraTest, TwoSchemaLazyConditionalsCoverJoinAndShortCircuitPaths) {
  const Schema left_schema("l", {Column("l_id", ValueType::kInt64),
                                 Column("l_flt", ValueType::kDouble)});
  const Schema right_schema("r", {Column("r_id", ValueType::kInt64)});
  const Row left_row({Value(int64_t{2}), Value()});
  const Row right_row({Value(int64_t{5})});
  const Expression err_expr =
      BinaryExpressionExp(ColumnValueExp("l_id"), BinaryOperation::kModulo,
                          ConstantValueExp(Value(int64_t{0})));

  const Expression if_expr = FunctionCallExp(
      "if",
      {BinaryExpressionExp(ColumnValueExp("l_id"), BinaryOperation::kLessThan,
                           ColumnValueExp("r_id")),
       ColumnValueExp("l_id"), err_expr});
  EXPECT_EQ(
      if_expr->TryEvaluate(&left_row, left_schema, &right_row, right_schema)
          .Value(),
      Value(int64_t{2}));

  const Expression if_double =
      FunctionCallExp("if", {BinaryExpressionExp(ColumnValueExp("l_id"),
                                                 BinaryOperation::kGreaterThan,
                                                 ColumnValueExp("r_id")),
                             ColumnValueExp("l_flt"), ColumnValueExp("r_id")});
  const Value if_dbl_val =
      if_double->TryEvaluate(&left_row, left_schema, &right_row, right_schema)
          .Value();
  EXPECT_EQ(if_dbl_val.type, ValueType::kDouble);
  EXPECT_DOUBLE_EQ(if_dbl_val.value.double_value, 5.0);

  const Expression iferror_expr =
      FunctionCallExp("iferror", {err_expr, ColumnValueExp("r_id")});
  EXPECT_EQ(iferror_expr
                ->TryEvaluate(&left_row, left_schema, &right_row, right_schema)
                .Value(),
            Value(int64_t{5}));

  EXPECT_EQ(FunctionCallExp("iserror", {err_expr})
                ->TryEvaluate(&left_row, left_schema, &right_row, right_schema)
                .Value(),
            Value(int64_t{1}));
  EXPECT_TRUE(
      FunctionCallExp("nulliferror", {err_expr})
          ->TryEvaluate(&left_row, left_schema, &right_row, right_schema)
          .Value()
          .IsNull());
  EXPECT_EQ(FunctionCallExp("nulliferror", {ColumnValueExp("r_id")})
                ->TryEvaluate(&left_row, left_schema, &right_row, right_schema)
                .Value(),
            Value(int64_t{5}));

  EXPECT_EQ(FunctionCallExp("coalesce", {ColumnValueExp("l_flt"),
                                         ColumnValueExp("r_id"), err_expr})
                ->TryEvaluate(&left_row, left_schema, &right_row, right_schema)
                .Value(),
            Value(5.0));
  EXPECT_EQ(FunctionCallExp("ifnull",
                            {ColumnValueExp("l_flt"), ColumnValueExp("r_id")})
                ->TryEvaluate(&left_row, left_schema, &right_row, right_schema)
                .Value(),
            Value(5.0));
  EXPECT_EQ(FunctionCallExp("__between", {ColumnValueExp("l_id"),
                                          ColumnValueExp("r_id"), err_expr})
                ->TryEvaluate(&left_row, left_schema, &right_row, right_schema)
                .Value(),
            Value(int64_t{0}));
  EXPECT_EQ(FunctionCallExp("__between",
                            {ColumnValueExp("r_id"), ColumnValueExp("l_id"),
                             ConstantValueExp(Value(int64_t{10}))})
                ->TryEvaluate(&left_row, left_schema, &right_row, right_schema)
                .Value(),
            Value(int64_t{1}));
  EXPECT_EQ(
      FunctionCallExp("least", {ColumnValueExp("l_id"), ColumnValueExp("r_id")})
          ->TryEvaluate(&left_row, left_schema, &right_row, right_schema)
          .Value(),
      Value(int64_t{2}));
}

TEST(ExprExtraTest, ProtoWireEncodeAndDecodeRoundTripsAllModeledMessages) {
  const auto cast_to_bytes = [](const std::string& text) {
    return CastExpressionExp(ConstantValueExp(Value(std::string(text))),
                             "BYTES", false)
        ->TryEvaluate(Row({}), Schema());
  };

  auto packed_bytes = cast_to_bytes(
      "repeated_bool_packed: true\nrepeated_bool_packed: "
      "false\nrepeated_bool_packed: 1");
  ASSERT_TRUE(packed_bytes.HasValue());
  EXPECT_EQ(CastExpressionExp(ConstantValueExp(packed_bytes.Value()),
                              "googlesql_test.PackedRepeatablePB", false)
                ->TryEvaluate(Row({}), Schema())
                .Value()
                .type,
            ValueType::kVarChar);

  for (const std::string& encode_only : std::vector<std::string>{
           "value: 77",
           "value: 2026-01-15",
           "value: TESTENUM2",
           "# type: googlesql_test.TestExtraPB\nint32_val1: 4\nint32_val2: "
           "5\nstr_value: \"ok\"",
       }) {
    auto encoded = cast_to_bytes(encode_only);
    ASSERT_TRUE(encoded.HasValue()) << encode_only;
    EXPECT_FALSE(encoded.Value().value.varchar_value.empty()) << encode_only;
  }

  for (const auto& [text, target] :
       std::vector<std::pair<std::string, std::string>>{
           {"int64_key_1: 10\nint64_key_2: 20\ndouble_val: 1.5\n"
            "nested_value: { nested_int64: 5 nested_repeated_int64: 9 }\n"
            "optional_group: { int64_val: 3 string_val: \"hi\" }",
            "googlesql_test.KitchenSinkPB"},
           {"required_test_enum: TESTENUM1\n2: 7",
            "googlesql_test.KitchenSinkEnumPB"},
           {"test_enum: ENUM1", "googlesql_test.Proto3KitchenSink"},
       }) {
    auto encoded = cast_to_bytes(text);
    ASSERT_TRUE(encoded.HasValue()) << text;
    auto decoded =
        CastExpressionExp(ConstantValueExp(encoded.Value()), target, false)
            ->TryEvaluate(Row({}), Schema());
    EXPECT_TRUE(decoded.HasValue()) << target;
  }

  EXPECT_FALSE(cast_to_bytes("int64_key_1: bad").HasValue());
  EXPECT_FALSE(
      CastExpressionExp(ConstantValueExp(Value(std::string("\x80\x81"))),
                        "googlesql_test.KitchenSinkPB", false)
          ->TryEvaluate(Row({}), Schema())
          .HasValue());
  EXPECT_TRUE(
      CastExpressionExp(ConstantValueExp(Value(std::string("\x80\x81"))),
                        "googlesql_test.KitchenSinkPB", true)
          ->Evaluate(Row({}), Schema())
          .IsNull());
}

TEST(ExprExtraTest, AdditionalFunctionBranchesCoverMathArrayAndEditDistance) {
  for (std::string fn : {"csc", "sec", "cot", "sech", "csch", "coth"}) {
    EXPECT_TRUE(FunctionCallExp(std::string(fn), {ConstantValueExp(Value())})
                    ->Evaluate(Row({}), Schema())
                    .IsNull());
    EXPECT_TRUE(FunctionCallExp(std::string(fn), {ConstantValueExp(Value(1.0))})
                    ->TryEvaluate(Row({}), Schema())
                    .HasValue());
    EXPECT_FALSE(FunctionCallExp(std::string(fn), {})
                     ->TryEvaluate(Row({}), Schema())
                     .HasValue());
  }
  EXPECT_FALSE(FunctionCallExp("csc", {ConstantValueExp(Value(0.0))})
                   ->TryEvaluate(Row({}), Schema())
                   .HasValue());
  EXPECT_FALSE(FunctionCallExp("cot", {ConstantValueExp(Value(0.0))})
                   ->TryEvaluate(Row({}), Schema())
                   .HasValue());
  EXPECT_FALSE(FunctionCallExp("coth", {ConstantValueExp(Value(0.0))})
                   ->TryEvaluate(Row({}), Schema())
                   .HasValue());

  const Value dv = Value::DateFromDays(20494);
  EXPECT_EQ(FunctionCallExp(
                "array_to_string",
                {ConstantValueExp(Value::Array({Value(int64_t{5})}, "INT64")),
                 ConstantValueExp(Value(","))})
                ->Evaluate(Row({}), Schema()),
            Value("5"));
  EXPECT_EQ(FunctionCallExp("array_to_string",
                            {ConstantValueExp(Value::Array(
                                 {Value(int64_t{9}).WithUnsigned()}, "UINT64")),
                             ConstantValueExp(Value(","))})
                ->Evaluate(Row({}), Schema()),
            Value("9"));
  EXPECT_EQ(
      FunctionCallExp(
          "array_to_string",
          {ConstantValueExp(Value::Array(
               {Value(std::numeric_limits<double>::quiet_NaN()),
                Value(std::numeric_limits<double>::infinity()),
                Value(-std::numeric_limits<double>::infinity()), Value(1.5)},
               "FLOAT64")),
           ConstantValueExp(Value("|"))})
          ->Evaluate(Row({}), Schema()),
      Value("nan|inf|-inf|1.5"));
  EXPECT_EQ(FunctionCallExp("array_to_string",
                            {ConstantValueExp(Value::Array({dv}, "DATE")),
                             ConstantValueExp(Value(","))})
                ->Evaluate(Row({}), Schema()),
            Value("2026-02-10"));
  EXPECT_FALSE(
      FunctionCallExp(
          "array_to_string",
          {ConstantValueExp(Value::Array(
               {Value::Array({Value(int64_t{1})}, "INT64")}, "ARRAY<INT64>")),
           ConstantValueExp(Value(","))})
          ->TryEvaluate(Row({}), Schema())
          .HasValue());

  EXPECT_TRUE(FunctionCallExp("collate", {ConstantValueExp(Value()),
                                          ConstantValueExp(Value("und:ci"))})
                  ->Evaluate(Row({}), Schema())
                  .IsNull());
  EXPECT_FALSE(
      FunctionCallExp("collate", {ConstantValueExp(Value("a")),
                                  ConstantValueExp(Value("invalid_spec"))})
          ->TryEvaluate(Row({}), Schema())
          .HasValue());
  EXPECT_EQ(FunctionCallExp("collate", {ConstantValueExp(Value("Abc")),
                                        ConstantValueExp(Value("und:ci"))})
                ->Evaluate(Row({}), Schema())
                .Collation(),
            2U);

  EXPECT_TRUE(FunctionCallExp("bit_count", {ConstantValueExp(Value())})
                  ->Evaluate(Row({}), Schema())
                  .IsNull());
  EXPECT_FALSE(FunctionCallExp("bit_count", {ConstantValueExp(Value("x"))})
                   ->TryEvaluate(Row({}), Schema())
                   .HasValue());
  EXPECT_EQ(FunctionCallExp("bit_count", {ConstantValueExp(Value(int64_t{7}))})
                ->Evaluate(Row({}), Schema()),
            Value(int64_t{3}));

  EXPECT_TRUE(FunctionCallExp("to_code_points", {ConstantValueExp(Value())})
                  ->Evaluate(Row({}), Schema())
                  .IsNull());
  EXPECT_FALSE(
      FunctionCallExp("to_code_points", {ConstantValueExp(Value(int64_t{1}))})
          ->TryEvaluate(Row({}), Schema())
          .HasValue());
  EXPECT_EQ(FunctionCallExp("to_code_points", {ConstantValueExp(Value("AB"))})
                ->Evaluate(Row({}), Schema())
                .ArrayElements()
                .size(),
            2U);

  EXPECT_TRUE(FunctionCallExp("edit_distance", {ConstantValueExp(Value()),
                                                ConstantValueExp(Value("abc"))})
                  ->Evaluate(Row({}), Schema())
                  .IsNull());
  EXPECT_FALSE(
      FunctionCallExp("edit_distance", {ConstantValueExp(Value(int64_t{1})),
                                        ConstantValueExp(Value("a"))})
          ->TryEvaluate(Row({}), Schema())
          .HasValue());
  EXPECT_FALSE(FunctionCallExp(
                   "edit_distance",
                   {ConstantValueExp(Value("a")), ConstantValueExp(Value("b")),
                    ConstantValueExp(Value("not_int"))})
                   ->TryEvaluate(Row({}), Schema())
                   .HasValue());
  EXPECT_FALSE(FunctionCallExp(
                   "edit_distance",
                   {ConstantValueExp(Value("a")), ConstantValueExp(Value("b")),
                    ConstantValueExp(Value(int64_t{-1}))})
                   ->TryEvaluate(Row({}), Schema())
                   .HasValue());
  EXPECT_EQ(
      FunctionCallExp("edit_distance",
                      {ConstantValueExp(Value("kitten")),
                       ConstantValueExp(Value("sitting")),
                       ConstantValueExp(Value(int64_t{1}).WithUnsigned())})
          ->Evaluate(Row({}), Schema()),
      Value(int64_t{2}));
  EXPECT_EQ(
      FunctionCallExp("edit_distance", {ConstantValueExp(Value("kitten")),
                                        ConstantValueExp(Value("sitting"))})
          ->Evaluate(Row({}), Schema()),
      Value(int64_t{3}));
}

TEST(ExprExtraTest, GetFieldProtoShimAndUnregisteredEnumCastsCoverBranches) {
  const std::string proto_cell =
      "# comment\nnested { x: 1 y: \"hi\\\"!\" }\nfoo: 42\nrep: 10\nrep: 20\n";
  EXPECT_EQ(FunctionCallExp("get_field",
                            {ConstantValueExp(Value(std::string(proto_cell))),
                             ConstantValueExp(Value("has_foo"))})
                ->Evaluate(Row({}), Schema()),
            Value(int64_t{1}));
  EXPECT_EQ(FunctionCallExp("get_field",
                            {ConstantValueExp(Value(std::string(proto_cell))),
                             ConstantValueExp(Value("has_absent"))})
                ->Evaluate(Row({}), Schema()),
            Value(int64_t{0}));
  EXPECT_TRUE(FunctionCallExp("get_field",
                              {ConstantValueExp(Value(std::string(proto_cell))),
                               ConstantValueExp(Value("nested"))})
                  ->TryEvaluate(Row({}), Schema())
                  .HasValue());
  EXPECT_EQ(FunctionCallExp("get_field",
                            {ConstantValueExp(Value(std::string(proto_cell))),
                             ConstantValueExp(Value("foo"))})
                ->Evaluate(Row({}), Schema()),
            Value(int64_t{42}));
  EXPECT_EQ(FunctionCallExp("get_field",
                            {ConstantValueExp(Value(std::string(proto_cell))),
                             ConstantValueExp(Value("rep"))})
                ->Evaluate(Row({}), Schema())
                .ArrayElements()
                .size(),
            2U);

  const Expression arr_get_field = FunctionCallExp(
      "get_field",
      {ConstantValueExp(Value::Array({Value(std::string(R"({"a":1})")), Value(),
                                      Value(std::string(R"({"a":2})"))},
                                     "STRUCT<a INT64>")),
       ConstantValueExp(Value("a"))});
  EXPECT_EQ(arr_get_field->Evaluate(Row({}), Schema()).ArrayElements().size(),
            3U);

  EXPECT_EQ(
      CastExpressionExp(ConstantValueExp(Value("MYENUM1")), "MyEnum", false)
          ->Evaluate(Row({}), Schema()),
      Value("MYENUM1"));
  EXPECT_FALSE(
      CastExpressionExp(ConstantValueExp(Value("MYENUM1000")), "MyEnum", false)
          ->TryEvaluate(Row({}), Schema())
          .HasValue());
  EXPECT_TRUE(
      CastExpressionExp(ConstantValueExp(Value("MYENUM1000")), "MyEnum", true)
          ->Evaluate(Row({}), Schema())
          .IsNull());
  EXPECT_FALSE(
      CastExpressionExp(ConstantValueExp(Value(" -42 ")), "MyEnum", false)
          ->TryEvaluate(Row({}), Schema())
          .HasValue());
  EXPECT_TRUE(
      CastExpressionExp(ConstantValueExp(Value(" -42 ")), "MyEnum", true)
          ->Evaluate(Row({}), Schema())
          .IsNull());
  EXPECT_FALSE(
      CastExpressionExp(ConstantValueExp(Value("myenum1")), "MyEnum", false)
          ->TryEvaluate(Row({}), Schema())
          .HasValue());
  EXPECT_TRUE(
      CastExpressionExp(ConstantValueExp(Value("myenum1")), "MyEnum", true)
          ->Evaluate(Row({}), Schema())
          .IsNull());

  // __get_field_safe exercises ProtoTextExtractFieldShim (brace blocks,
  // comments, escaped strings, repeated fields, has_ prefix) and JSON
  // single-member struct extraction.
  const std::string raw_proto =
      "# header\nnested { x: 1 y: \"hi\\\"!\" }\nfoo: 42\nrep: 10\nrep: 20\n";
  for (const char* key : {"has_foo", "has_absent", "nested", "foo", "rep"}) {
    EXPECT_TRUE(
        FunctionCallExp("__get_field_safe",
                        {ConstantValueExp(Value(std::string(raw_proto))),
                         ConstantValueExp(Value(key))})
            ->TryEvaluate(Row({}), Schema())
            .HasValue())
        << key;
  }

  // Typed ArrayExpression construction with canonical nested element tags.
  EXPECT_EQ(ArrayExpressionExp(
                {ConstantValueExp(Value::Array({Value(int64_t{1})}, "BIGINT"))},
                "ARRAY<INT64>")
                ->Evaluate(Row({}), Schema())
                .ArrayElements()[0]
                .ArrayElements()[0]
                .type,
            ValueType::kInt64);
  EXPECT_EQ(
      ArrayExpressionExp({ConstantValueExp(Value::Array({Value(1.5)}, "REAL"))},
                         "ARRAY<FLOAT64>")
          ->Evaluate(Row({}), Schema())
          .ArrayElements()[0]
          .ArrayElements()[0]
          .type,
      ValueType::kDouble);
  EXPECT_EQ(ArrayExpressionExp(
                {ConstantValueExp(Value::Array({Value("a")}, "VARCHAR"))},
                "ARRAY<STRING>")
                ->Evaluate(Row({}), Schema())
                .ArrayElements()[0]
                .ArrayElements()[0]
                .type,
            ValueType::kVarChar);
  EXPECT_FALSE(ArrayExpressionExp(
                   {ConstantValueExp(Value::Array({Value("x")}, "STRING"))},
                   "ARRAY<INT64>")
                   ->TryEvaluate(Row({}), Schema())
                   .HasValue());

  const std::string struct_with_typed_arrays =
      R"({"u":ARRAY<UINT64>[1, 99999999999999999999999999, "bad_end"],"d":ARRAY<DATE>[2026-01-01, bad],"m":ARRAY<DOUBLE>[1, 18446744073709551615, 1.5, word, null],"e":ARRAY<INT64>[]})";
  for (const char* k : {"u", "d", "m", "e"}) {
    EXPECT_TRUE(
        FunctionCallExp(
            "__get_field_safe",
            {ConstantValueExp(Value(std::string(struct_with_typed_arrays))),
             ConstantValueExp(Value(k))})
            ->TryEvaluate(Row({}), Schema())
            .HasValue())
        << k;
  }

  EXPECT_EQ(FunctionCallExp("__between", {ConstantValueExp(Value(int64_t{1})),
                                          ConstantValueExp(Value(int64_t{5})),
                                          ConstantValueExp(Value(int64_t{9}))})
                ->Evaluate(Row({}), Schema()),
            Value(int64_t{0}));
  EXPECT_TRUE(
      FunctionCallExp("rand", {})->TryEvaluate(Row({}), Schema()).HasValue());
  EXPECT_FALSE(FunctionCallExp("rand", {ConstantValueExp(Value(int64_t{1}))})
                   ->TryEvaluate(Row({}), Schema())
                   .HasValue());
}

TEST(ExprExtraTest, ProtoWireSgroupNonFiniteDoubleAndAbsentEnumDefault) {
  // #38581: real proto2 SGROUP (wire type 3) / EGROUP (wire type 4) encoding.
  const std::string group_bytes("\x08\x01\xdb\x01\x08\x07\xdc\x01", 8);
  const std::optional<std::string> decoded =
      DecodeProtoWireBytes("googlesql_test.KitchenSinkPB", group_bytes);
  if (!(decoded.has_value())) {
    FAIL() << "Expected a value for decoded";
  }
  Value key1;
  ASSERT_TRUE(TryReadProtoTextField(*decoded, "int64_key_1", &key1).Value());
  EXPECT_EQ(key1, Value(int64_t{1}));
  Value opt_group;
  ASSERT_TRUE(
      TryReadProtoTextField(*decoded, "OptionalGroup", &opt_group).Value());
  Value inner_val;
  ASSERT_TRUE(TryReadProtoTextField(opt_group.value.varchar_value, "int64_val",
                                    &inner_val)
                  .Value());
  EXPECT_EQ(inner_val, Value(int64_t{7}));

  // Unmatched EGROUP or truncated SGROUP must be rejected.
  const std::string unmatched_egroup("\xdc\x01", 2);
  EXPECT_FALSE(
      DecodeProtoWireBytes("googlesql_test.KitchenSinkPB", unmatched_egroup)
          .has_value());
  const std::string truncated_sgroup("\x08\x01\xdb\x01\x08\x07", 6);
  EXPECT_FALSE(
      DecodeProtoWireBytes("googlesql_test.KitchenSinkPB", truncated_sgroup)
          .has_value());

  // #39062: non-finite DOUBLE values format unquoted and read back as DOUBLE,
  // while STRING "nan"/"inf" stay quoted and read back as VARCHAR.
  const StatusOr<std::string> constructed = TryConstructProtoText(
      "googlesql_test.KitchenSinkPB",
      {{"int64_key_1", Value(int64_t{5})},
       {"int64_key_2", Value(int64_t{6})},
       {"double_val", Value(std::numeric_limits<double>::quiet_NaN())},
       {"string_val", Value("nan")}});
  ASSERT_TRUE(constructed.HasValue()) << constructed.GetStatus();
  EXPECT_NE(constructed.Value().find("double_val: nan"), std::string::npos);
  EXPECT_EQ(constructed.Value().find("double_val: \"nan\""), std::string::npos);
  EXPECT_NE(constructed.Value().find("string_val: \"nan\""), std::string::npos);

  Value dv;
  ASSERT_TRUE(
      TryReadProtoTextField(constructed.Value(), "double_val", &dv).Value());
  EXPECT_EQ(dv.type, ValueType::kDouble);
  EXPECT_TRUE(std::isnan(dv.value.double_value));

  Value sv;
  ASSERT_TRUE(
      TryReadProtoTextField(constructed.Value(), "string_val", &sv).Value());
  EXPECT_EQ(sv.type, ValueType::kVarChar);
  EXPECT_EQ(sv.value.varchar_value, "nan");

  const StatusOr<std::string> inf_constructed = TryConstructProtoText(
      "googlesql_test.KitchenSinkPB",
      {{"int64_key_1", Value(int64_t{5})},
       {"int64_key_2", Value(int64_t{6})},
       {"double_val", Value(std::numeric_limits<double>::infinity())}});
  ASSERT_TRUE(inf_constructed.HasValue());
  Value inf_v;
  ASSERT_TRUE(
      TryReadProtoTextField(inf_constructed.Value(), "double_val", &inf_v)
          .Value());
  EXPECT_EQ(inf_v.type, ValueType::kDouble);
  EXPECT_TRUE(std::isinf(inf_v.value.double_value));
  EXPECT_GT(inf_v.value.double_value, 0.0);

  // #39063: AbsentEnumDefault resolves from registered EnumSchema and does not
  // guess prefixes from unrelated keys or hardcode test_enum -> ENUM0.
  Value ks_enum;
  ASSERT_TRUE(TryReadProtoTextField("int64_key_1: 5 int64_key_2: 6",
                                    "test_enum", &ks_enum)
                  .Value());
  EXPECT_EQ(ks_enum, Value("TESTENUM0"));

  Value unrelated_enum;
  ASSERT_TRUE(
      TryReadProtoTextField("foo_enum: BAR1", "test_enum", &unrelated_enum)
          .Value());
  EXPECT_EQ(unrelated_enum, Value("TESTENUM0"));

  Value proto3_enum;
  ASSERT_TRUE(TryReadProtoTextField("", "test_enum", &proto3_enum).Value());
  EXPECT_EQ(proto3_enum, Value("ENUM0"));
}

TEST(ExprExtraTest, LocaleIndependentProtoTextCastAndUnsignedRewrite) {
  const ScopedTestLocale turkish("tr_TR.UTF-8");

  Value insert_val;
  Value limit_val;
  Value distinct_val;
  ASSERT_TRUE(TryReadProtoTextField("INSERT: 1 LIMIT: 2 DISTINCT: 3", "insert",
                                    &insert_val)
                  .Value());
  ASSERT_TRUE(TryReadProtoTextField("INSERT: 1 LIMIT: 2 DISTINCT: 3", "limit",
                                    &limit_val)
                  .Value());
  ASSERT_TRUE(TryReadProtoTextField("INSERT: 1 LIMIT: 2 DISTINCT: 3",
                                    "distinct", &distinct_val)
                  .Value());

  EXPECT_EQ(insert_val, Value(int64_t{1}));
  EXPECT_EQ(limit_val, Value(int64_t{2}));
  EXPECT_EQ(distinct_val, Value(int64_t{3}));

  auto bad_int64 = CastExpressionExp(ConstantValueExp(Value("abc")), "INT64");
  const StatusOr<Value> cast_res = bad_int64->TryEvaluate(Row(), Schema());

  ASSERT_FALSE(cast_res.HasValue());
  EXPECT_NE(cast_res.GetStatus().GetMessage().find("Bad int64 value"),
            std::string::npos)
      << cast_res.GetStatus().GetMessage();

  const Schema schema("t", {Column("x", ValueType::kInt64)});
  auto signed_mul_zero = BinaryExpressionExp(
      CastExpressionExp(ColumnValueExp("x"), "int64"),
      BinaryOperation::kMultiply, ConstantValueExp(Value(int64_t{0})));
  auto lower_uint_mul_zero = BinaryExpressionExp(
      CastExpressionExp(ColumnValueExp("x"), "uint64"),
      BinaryOperation::kMultiply, ConstantValueExp(Value(int64_t{0})));
  auto upper_uint_mul_zero = BinaryExpressionExp(
      CastExpressionExp(ColumnValueExp("x"), "UINT64"),
      BinaryOperation::kMultiply, ConstantValueExp(Value(int64_t{0})));
  const Expression signed_rewritten =
      RewriteTypedArithmetic(signed_mul_zero, schema);
  const Expression lower_rewritten =
      RewriteTypedArithmetic(lower_uint_mul_zero, schema);
  const Expression upper_rewritten =
      RewriteTypedArithmetic(upper_uint_mul_zero, schema);

  EXPECT_EQ(signed_rewritten->Type(), TypeTag::kCaseExp);
  EXPECT_EQ(lower_rewritten->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(upper_rewritten->Type(), TypeTag::kBinaryExp);
}

TEST(ExprExtraTest, PlainBraceStringsCompareByBytesAndRejectStructMismatch) {
  const Value a1(R"({"a":1})");
  const Value b1(R"({"b":1})");
  const Value a1_spaced(R"({"a": 1})");
  const Value a2(R"({"a":2})");
  const Value null_brace("{null}");
  const Value hello_brace("{hello}");
  const Value world_brace("{world}");
  const Value json_a1 = Value(R"({"a":1})").WithJson();
  const Value json_b1 = Value(R"({"b":1})").WithJson();
  const Value st = Value::Struct({{"f1", Value(int64_t{7})}, {"f2", Value()}});
  const Value st_one = Value::Struct({{"a", Value(int64_t{1})}});

  const auto eq_ab = TryEvaluateBinary(BinaryOperation::kEquals, a1, b1);
  const auto ne_ab = TryEvaluateBinary(BinaryOperation::kNotEquals, a1, b1);
  const auto eq_ws = TryEvaluateBinary(BinaryOperation::kEquals, a1, a1_spaced);
  const auto ind_ab =
      TryEvaluateBinary(BinaryOperation::kIsNotDistinctFrom, a1, b1);
  const auto id_ab =
      TryEvaluateBinary(BinaryOperation::kIsDistinctFrom, a1, b1);
  const auto eq_null =
      TryEvaluateBinary(BinaryOperation::kEquals, null_brace, null_brace);
  const auto lt_a2_b1 = TryEvaluateBinary(BinaryOperation::kLessThan, a2, b1);
  const auto eq_hw =
      TryEvaluateBinary(BinaryOperation::kEquals, hello_brace, world_brace);
  const auto eq_hh =
      TryEvaluateBinary(BinaryOperation::kEquals, hello_brace, hello_brace);
  const auto eq_json =
      TryEvaluateBinary(BinaryOperation::kEquals, json_a1, json_b1);
  const auto lt_json =
      TryEvaluateBinary(BinaryOperation::kLessThan, json_a1, json_b1);
  const auto st_eq_text = TryEvaluateBinary(BinaryOperation::kEquals, st,
                                            Value(R"({"f1":7,"f2":3})"));
  const auto st_ind_text = TryEvaluateBinary(
      BinaryOperation::kIsNotDistinctFrom, st, Value(R"({"f1":7,"f2":null})"));
  const auto st_lt_text = TryEvaluateBinary(BinaryOperation::kLessThan, st_one,
                                            Value(R"({"f1":2})"));
  const auto st_bad_brace =
      TryEvaluateBinary(BinaryOperation::kEquals, st_one, Value("{1}"));
  const auto st_like =
      TryEvaluateBinary(BinaryOperation::kLike, st_one, Value(R"({"f1":1})"));

  ASSERT_TRUE(eq_ab.HasValue());
  EXPECT_EQ(eq_ab.Value(), Value(false));
  ASSERT_TRUE(ne_ab.HasValue());
  EXPECT_EQ(ne_ab.Value(), Value(true));
  ASSERT_TRUE(eq_ws.HasValue());
  EXPECT_EQ(eq_ws.Value(), Value(false));
  ASSERT_TRUE(ind_ab.HasValue());
  EXPECT_EQ(ind_ab.Value(), Value(false));
  ASSERT_TRUE(id_ab.HasValue());
  EXPECT_EQ(id_ab.Value(), Value(true));
  ASSERT_TRUE(eq_null.HasValue());
  EXPECT_EQ(eq_null.Value(), Value(true));
  ASSERT_TRUE(lt_a2_b1.HasValue());
  EXPECT_EQ(lt_a2_b1.Value(), Value(true));
  ASSERT_TRUE(eq_hw.HasValue());
  EXPECT_EQ(eq_hw.Value(), Value(false));
  ASSERT_TRUE(eq_hh.HasValue());
  EXPECT_EQ(eq_hh.Value(), Value(true));
  ASSERT_TRUE(eq_json.HasValue());
  EXPECT_EQ(eq_json.Value(), Value(false));
  ASSERT_TRUE(lt_json.HasValue());
  EXPECT_EQ(lt_json.Value(), Value(true));
  EXPECT_FALSE(st_eq_text.HasValue());
  EXPECT_FALSE(st_ind_text.HasValue());
  EXPECT_FALSE(st_lt_text.HasValue());
  EXPECT_FALSE(st_bad_brace.HasValue());
  EXPECT_FALSE(st_like.HasValue());
}

TEST(ExprExtraTest, StaticCollationPropagatesOnlyThroughAgreeingBranches) {
  Column ci_col("ci", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  Column bin_col("bin", ValueType::kVarChar);
  bin_col.SetCollation(static_cast<uint8_t>(Collation::kBinary));
  const Schema schema("t", {ci_col, bin_col, Column("s", ValueType::kVarChar)});
  const Expression ci = ColumnValueExp("ci");
  const Expression bin = ColumnValueExp("bin");
  const Expression plain = ColumnValueExp("s");
  const Expression collated = ApplyCollationSpec(plain, "und:ci");
  const Expression lit = ConstantValueExp(Value("X"));
  const Expression null_lit = ConstantValueExp(Value());
  const Expression tagged_lit = ConstantValueExp(Value("X").WithCollation(2));
  const Expression cond = ConstantValueExp(Value(int64_t{1}));
  const auto fn = [](const char* name, std::vector<Expression> args) {
    return FunctionCallExp(name, std::move(args));
  };
  const auto kase = [&](Expression then, Expression other) {
    return CaseExpressionExp({{cond, std::move(then)}}, std::move(other));
  };
  constexpr auto kCi = Collation::kCaseInsensitive;
  constexpr auto kNone = Collation::kNone;

  // Agreement; NULL and a missing ELSE are neutral.
  for (const Expression& e :
       {fn("coalesce", {collated, null_lit}),
        fn("coalesce", {null_lit, ci, tagged_lit}),
        fn("ifnull", {ci, collated}), fn("if", {cond, ci, null_lit}),
        fn("nullif", {ci, lit}), fn("nullif", {ci, bin}),
        kase(collated, collated), kase(ci, nullptr), kase(tagged_lit, null_lit),
        kase(kase(null_lit, ci), collated)}) {
    EXPECT_EQ(CollationOfExpression(e, schema), kCi) << *e;
  }
  EXPECT_EQ(CollationOfExpression(kase(bin, null_lit), schema),
            Collation::kBinary);
  // A conflict resolves to no collation instead of picking a side. That
  // includes an uncollated column, which orders as binary, and an untagged
  // literal, which evaluates to an untagged value.
  for (const Expression& e :
       {kase(ci, bin), kase(collated, plain), kase(plain, collated),
        kase(collated, lit), kase(lit, ci), kase(bin, lit),
        fn("coalesce", {ci, lit}), fn("coalesce", {lit, ci, plain}),
        fn("if", {cond, ci, lit}), fn("if", {collated, lit, plain}),
        fn("nullif", {plain, ci}), kase(lit, null_lit)}) {
    EXPECT_EQ(CollationOfExpression(e, schema), kNone) << *e;
  }
  // Without a schema a column's collation is unknown.
  EXPECT_EQ(CollationOfExpression(kase(collated, null_lit)), kCi);
  EXPECT_EQ(CollationOfExpression(kase(collated, ci)), kNone);
  EXPECT_EQ(CollationOfExpression(ci), kNone);
}

TEST(ExprExtraTest, StaticCollationMatchesTheRuntimeTagOfTextFunctions) {
  Column ci_col("ci", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema schema("t", {ci_col});
  const Row row({Value("aBc").WithCollation(2)});
  const Expression ci = ColumnValueExp("ci");
  const auto str = [](const char* s) { return ConstantValueExp(Value(s)); };
  const auto num = [](int64_t n) { return ConstantValueExp(Value(n)); };
  const Expression null_lit = ConstantValueExp(Value());
  const std::vector<std::pair<const char*, std::vector<Expression>>> calls = {
      {"lower", {ci}},
      {"upper", {ci}},
      {"substr", {ci, num(1)}},
      {"trim", {ci}},
      {"ltrim", {ci}},
      {"rtrim", {ci}},
      {"reverse", {ci}},
      {"replace", {ci, str("q"), str("r")}},
      {"lpad", {ci, num(5)}},
      {"rpad", {ci, num(5)}},
      {"left", {ci, num(3)}},
      {"right", {ci, num(3)}},
      {"repeat", {ci, num(1)}},
      {"concat", {ci, str("")}},
      {"concat", {ci}},
      {"initcap", {ci}},
      {"coalesce", {ci}},
      {"coalesce", {null_lit, ci}},
      {"coalesce", {null_lit, str("x"), ci}},
      {"ifnull", {ci, null_lit}},
      {"ifnull", {null_lit, str("x")}},
      {"nullif", {ci, str("x")}},
      {"if", {num(1), ci, null_lit}},
      {"if", {num(0), ci, str("x")}},
      {"greatest", {ci, ci}},
      {"least", {ci, ci}}};

  for (const auto& [name, args] : calls) {
    const Expression call = FunctionCallExp(name, args);
    const auto value = call->TryEvaluate(row, schema);

    ASSERT_TRUE(value.HasValue()) << name << value.GetStatus();
    EXPECT_EQ(CollationOf(value.Value()), CollationOfExpression(call, schema))
        << name;
  }
}

TEST(ExprExtraTest, NanInsideStructOrArrayIsUnordered) {
  const Value nan(std::numeric_limits<double>::quiet_NaN());
  const Value one(1.0);
  const Value two(2.0);
  const auto fields = [](Value a, Value b) {
    return Value::Struct({{"a", std::move(a)}, {"b", std::move(b)}});
  };
  const auto nested = [&](const Value& v) { return fields(v, one); };
  const auto listed = [](const Value& v) {
    return Value::Array({v}, "STRUCT<a FLOAT64, b FLOAT64>");
  };
  const auto eval = [](const Value& l, BinaryOperation op, const Value& r) {
    return BinaryExpressionExp(ConstantValueExp(l), op, ConstantValueExp(r))
        ->TryEvaluate(Row(), Schema());
  };
  const std::vector<BinaryOperation> orderings = {
      BinaryOperation::kLessThan, BinaryOperation::kLessThanEquals,
      BinaryOperation::kGreaterThan, BinaryOperation::kGreaterThanEquals};
  // A NaN field reached before any difference leaves the pair unordered.
  const std::vector<std::pair<Value, Value>> unordered = {
      {fields(nan, one), fields(one, one)},
      {fields(one, nan), fields(one, one)},
      {fields(nan, one), fields(nan, two)},
      {nested(fields(one, nan)), nested(fields(one, one))},
      {listed(fields(one, nan)), listed(fields(one, one))},
      {nested(listed(fields(nan, one))), nested(listed(fields(nan, one)))}};

  for (const auto& [l, r] : unordered) {
    for (const BinaryOperation op : orderings) {
      const auto forward = eval(l, op, r);
      const auto backward = eval(r, op, l);

      ASSERT_TRUE(forward.HasValue()) << forward.GetStatus();
      ASSERT_TRUE(backward.HasValue()) << backward.GetStatus();
      EXPECT_EQ(forward.Value(), Value(false)) << l << ToString(op) << r;
      EXPECT_EQ(backward.Value(), Value(false)) << r << ToString(op) << l;
    }
    EXPECT_EQ(eval(l, BinaryOperation::kEquals, r).Value(), Value(false));
    EXPECT_EQ(eval(l, BinaryOperation::kNotEquals, r).Value(), Value(true));
  }

  // An earlier difference decides; NULL before it stays unknown.
  EXPECT_EQ(eval(fields(one, nan), BinaryOperation::kLessThan, fields(two, one))
                .Value(),
            Value(true));
  EXPECT_EQ(
      eval(fields(one, one), BinaryOperation::kLessThanEquals, fields(one, one))
          .Value(),
      Value(true));
  EXPECT_TRUE(eval(fields(Value(), nan), BinaryOperation::kLessThanEquals,
                   fields(one, one))
                  .Value()
                  .IsNull());
  EXPECT_TRUE(eval(nested(fields(one, Value())), BinaryOperation::kGreaterThan,
                   nested(fields(one, one)))
                  .Value()
                  .IsNull());
  EXPECT_EQ(eval(fields(nan, Value()), BinaryOperation::kLessThanEquals,
                 fields(one, one))
                .Value(),
            Value(false));
}

TEST(ExprExtraTest, NullStructFieldsInsideArraysCompareToNull) {
  const auto array_of = [](Value field) {
    return ArrayExpressionExp({ConstantValueExp(Value::Struct(
                                  {{"x", std::move(field)}, {"y", Value(1)}}))},
                              "")
        ->Evaluate(Row(), Schema());
  };
  const Value typed = array_of(Value(1.0));
  const Value untyped = array_of(Value());

  for (const BinaryOperation op :
       {BinaryOperation::kLessThan, BinaryOperation::kLessThanEquals,
        BinaryOperation::kGreaterThan, BinaryOperation::kGreaterThanEquals,
        BinaryOperation::kEquals, BinaryOperation::kNotEquals}) {
    for (const auto& [l, r] :
         {std::pair{typed, untyped}, {untyped, typed}, {untyped, untyped}}) {
      const auto got = TryEvaluateBinary(op, l, r);

      ASSERT_TRUE(got.HasValue()) << got.GetStatus();
      EXPECT_TRUE(got.Value().IsNull()) << l << ToString(op) << r;
    }
  }
}

TEST(ExprExtraTest, BoundOuterColumnsKeepAnImplicitCollation) {
  Column bin_col("bin", ValueType::kVarChar);
  bin_col.SetCollation(static_cast<uint8_t>(Collation::kBinary));
  const Schema schema("t", {bin_col});
  const Row row({Value("A").WithCollation(1)});
  const Expression bin = ColumnValueExp("bin");
  const Value tagged = Value("a").WithCollation(2);
  const Expression bound = BoundColumnExp(tagged);
  const Expression literal = ConstantValueExp(tagged);
  const auto coalesce = [](const Expression& e) {
    return FunctionCallExp("coalesce", {e, ConstantValueExp(Value("x"))});
  };
  const auto fold = [](const Expression& e) {
    return FoldedConstantExp(e, e->Evaluate(Row(), Schema()));
  };
  const auto equals = [&](const Expression& l, const Expression& r) {
    return BinaryExpressionExp(l, BinaryOperation::kEquals, r)
        ->TryEvaluate(row, schema);
  };
  const Schema none;

  // The outer column's value conflicts with the column as the column would.
  for (const Expression& outer :
       {bound, coalesce(bound), fold(coalesce(bound)),
        FreezeScalarBindings(bound), FreezeScalarBindings(coalesce(bound))}) {
    EXPECT_FALSE(HasExplicitCollation(outer.get())) << *outer;
    EXPECT_FALSE(equals(outer, bin).HasValue()) << *outer;
    EXPECT_FALSE(equals(bin, outer).HasValue()) << *outer;
    EXPECT_EQ(equals(outer, ApplyCollationSpec(bin, "und:ci")).Value(),
              Value(true))
        << *outer;
    // An explicit binary on the other side overrides it.
    EXPECT_EQ(equals(ApplyCollationSpec(bin, "binary"), outer).Value(),
              Value(false))
        << *outer;
  }
  // COLLATE() overrides the column's binary, folded or not.
  for (const Expression& expl :
       {literal, ApplyCollationSpec(bound, "und:ci"),
        fold(ApplyCollationSpec(bound, "und:ci")),
        fold(coalesce(ApplyCollationSpec(bound, "und:ci"))),
        FreezeScalarBindings(literal)}) {
    EXPECT_TRUE(HasExplicitCollation(expl.get())) << *expl;
    EXPECT_EQ(equals(expl, bin).Value(), Value(true)) << *expl;
  }
  // The two print alike, but neither may stand in for the other.
  EXPECT_FALSE(SamePrintedExpression(bound, literal));
  EXPECT_TRUE(SamePrintedExpression(bound, BoundColumnExp(tagged)));
  EXPECT_NE(ScalarExpressionCacheKey({bound}, none),
            ScalarExpressionCacheKey({literal}, none));
}

TEST(ExprExtraTest, ExpressionMayProduceCollationSeesThroughContainers) {
  const Expression ci = ColumnValueExp("ci");
  const Expression plain = ColumnValueExp("s");
  const Expression zero = ConstantValueExp(Value(int64_t{0}));
  const Expression name = ConstantValueExp(Value("c"));
  const auto fn = [](const char* f, std::vector<Expression> args) {
    return FunctionCallExp(f, std::move(args));
  };
  const auto may = [](const Expression& e) {
    return ExpressionMayProduceCollation(
        e, Collation::kCaseInsensitive,
        [](const ColumnName& col) { return col.name == "ci"; });
  };
  const auto shapes = [&](const Expression& e) {
    auto window = std::make_shared<WindowFunctionCallExpression>();
    window->function = "FIRST_VALUE";
    window->args = {e};
    return std::vector<Expression>{
        e,
        fn("coalesce", {e, name}),
        fn("get_field", {e, name}),
        fn("coalesce", {fn("get_field", {e, name}), name}),
        fn("array_element_offset", {e, zero}),
        fn("array_element_offset", {ArrayExpressionExp({e}, "STRING"), zero}),
        ArrayExpressionExp({name, e}, "STRING"),
        fn("__struct_json__", {name, e, zero}),
        CastExpressionExp(e, "STRING", false),
        AggregateExpressionExp(AggregationType::kMin, e, false),
        window};
  };

  for (const Expression& e : shapes(ci)) {
    EXPECT_TRUE(may(e)) << *e;
  }
  for (const Expression& e : shapes(plain)) {
    EXPECT_FALSE(may(e)) << *e;
  }
  const Value tagged = Value("a").WithCollation(2);
  EXPECT_TRUE(may(ConstantValueExp(Value::Struct({{"c", tagged}}))));
  EXPECT_TRUE(may(ConstantValueExp(Value::Array({tagged}, "STRING"))));
  // Conditions and text builders hand on no tag.
  EXPECT_FALSE(may(fn("if", {fn("starts_with", {ci, name}), plain, name})));
  EXPECT_FALSE(may(fn("lower", {ci})));
  EXPECT_FALSE(may(fn("nullif", {plain, ci})));
}

TEST(ExprExtraTest, ArrayOfStructNullFieldsDistinctAndEqualitySemantics) {
  const auto eval_bin = [](const Value& l, BinaryOperation op, const Value& r) {
    return TryEvaluateBinary(op, l, r);
  };
  const auto typed_pair = [](Value x, Value y) {
    return Value::Array(
        {Value::Struct({{"x", std::move(x)}, {"y", std::move(y)}})},
        "STRUCT<INT64, INT64>");
  };
  const auto bare_pair = [](Value x, Value y) {
    return ArrayExpressionExp({ConstantValueExp(Value::Struct(
                                  {{"a", std::move(x)}, {"b", std::move(y)}}))},
                              "STRUCT")
        ->Evaluate(Row(), Schema());
  };

  const Value col_null = typed_pair(Value(), Value(int64_t{2}));
  const Value lit_null = bare_pair(Value(), Value(int64_t{2}));
  const Value col_one = typed_pair(Value(int64_t{1}), Value(int64_t{2}));
  const Value lit_diff = bare_pair(Value(), Value(int64_t{3}));
  const Value col_two = typed_pair(Value(int64_t{2}), Value());
  const Value lit_one_null = bare_pair(Value(int64_t{1}), Value());
  ASSERT_EQ(lit_null.ArrayElementSqlType(), "STRUCT");

  for (const auto& [l, r] :
       {std::pair{col_null, lit_null}, {lit_null, col_null}}) {
    EXPECT_EQ(eval_bin(l, BinaryOperation::kIsNotDistinctFrom, r).Value(),
              Value(true));
    EXPECT_EQ(eval_bin(l, BinaryOperation::kIsDistinctFrom, r).Value(),
              Value(false));
    EXPECT_TRUE(eval_bin(l, BinaryOperation::kEquals, r).Value().IsNull());
    EXPECT_TRUE(eval_bin(l, BinaryOperation::kNotEquals, r).Value().IsNull());
    EXPECT_TRUE(eval_bin(l, BinaryOperation::kLessThan, r).Value().IsNull());
  }
  EXPECT_EQ(
      eval_bin(col_one, BinaryOperation::kIsNotDistinctFrom, lit_null).Value(),
      Value(false));
  EXPECT_EQ(
      eval_bin(col_one, BinaryOperation::kIsDistinctFrom, lit_null).Value(),
      Value(true));
  EXPECT_TRUE(
      eval_bin(col_one, BinaryOperation::kEquals, lit_null).Value().IsNull());
  EXPECT_EQ(eval_bin(col_null, BinaryOperation::kEquals, lit_diff).Value(),
            Value(false));
  EXPECT_EQ(eval_bin(col_null, BinaryOperation::kNotEquals, lit_diff).Value(),
            Value(true));
  EXPECT_EQ(eval_bin(lit_one_null, BinaryOperation::kLessThan, col_two).Value(),
            Value(true));

  const Value nan(std::numeric_limits<double>::quiet_NaN());
  const Value nan_typed = Value::Array(
      {Value::Struct({{"f", nan}, {"x", Value()}})}, "STRUCT<FLOAT64, INT64>");
  const Value nan_bare =
      Value::Array({Value::Struct({{"f", nan}, {"x", Value()}})}, "STRUCT");
  EXPECT_EQ(eval_bin(nan_typed, BinaryOperation::kIsNotDistinctFrom, nan_bare)
                .Value(),
            Value(true));
  EXPECT_EQ(eval_bin(nan_typed, BinaryOperation::kEquals, nan_bare).Value(),
            Value(false));
  EXPECT_EQ(eval_bin(nan_typed, BinaryOperation::kNotEquals, nan_bare).Value(),
            Value(true));
  EXPECT_EQ(eval_bin(nan_typed, BinaryOperation::kLessThan, nan_bare).Value(),
            Value(false));

  const Value arity1 =
      Value::Array({Value::Struct({{"x", Value()}})}, "STRUCT<INT64>");
  const Value str1 =
      Value::Array({Value::Struct({{"x", Value("z")}})}, "STRUCT<STRING>");
  const Value int1 = Value::Array({Value::Struct({{"x", Value(int64_t{1})}})},
                                  "STRUCT<INT64>");
  for (const BinaryOperation op :
       {BinaryOperation::kEquals, BinaryOperation::kNotEquals,
        BinaryOperation::kIsNotDistinctFrom, BinaryOperation::kIsDistinctFrom,
        BinaryOperation::kLessThan}) {
    EXPECT_EQ(eval_bin(arity1, op, lit_null).GetStatus().GetCode(),
              StatusCode::kInvalidArgument);
    EXPECT_EQ(eval_bin(int1, op, str1).GetStatus().GetCode(),
              StatusCode::kInvalidArgument);
  }

  const Value ci_typed = Value::Array(
      {Value::Struct({{"x", Value()}, {"c", Value("a").WithCollation(2)}})},
      "STRUCT<INT64, STRING>");
  const Value ci_bare = Value::Array(
      {Value::Struct({{"x", Value()}, {"c", Value("A").WithCollation(2)}})},
      "STRUCT");
  const Value bin_bare = Value::Array(
      {Value::Struct({{"x", Value()}, {"c", Value("A").WithCollation(1)}})},
      "STRUCT");
  const Value raw_bare = Value::Array(
      {Value::Struct({{"x", Value()}, {"c", Value("A")}})}, "STRUCT");
  EXPECT_EQ(
      eval_bin(ci_typed, BinaryOperation::kIsNotDistinctFrom, ci_bare).Value(),
      Value(true));
  EXPECT_EQ(
      eval_bin(ci_typed, BinaryOperation::kIsNotDistinctFrom, raw_bare).Value(),
      Value(true));
  EXPECT_EQ(eval_bin(ci_typed, BinaryOperation::kIsNotDistinctFrom, bin_bare)
                .GetStatus()
                .GetCode(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(eval_bin(ci_typed, BinaryOperation::kEquals, bin_bare)
                .GetStatus()
                .GetCode(),
            StatusCode::kInvalidArgument);

  EXPECT_EQ(
      eval_bin(Value::Array({}, "STRUCT<INT64>"),
               BinaryOperation::kIsNotDistinctFrom, Value::Array({}, "INT64"))
          .Value(),
      Value(false));
  const Value nested_typed =
      Value::Array({col_null}, "ARRAY<STRUCT<INT64, INT64>>");
  const Value nested_bare = Value::Array({lit_null}, "ARRAY<STRUCT>");
  EXPECT_EQ(
      eval_bin(nested_typed, BinaryOperation::kIsNotDistinctFrom, nested_bare)
          .Value(),
      Value(true));

  const auto coerced_nested =
      ArrayExpressionExp({ConstantValueExp(lit_null)},
                         "ARRAY<STRUCT<x INT64, y INT64>>")
          ->TryEvaluate(Row(), Schema());
  ASSERT_TRUE(coerced_nested.HasValue()) << coerced_nested.GetStatus();
  EXPECT_EQ(eval_bin(coerced_nested.Value(),
                     BinaryOperation::kIsNotDistinctFrom, nested_bare)
                .Value(),
            Value(true));
  const auto mixed_nested = ArrayExpressionExp({ConstantValueExp(col_one),
                                                ConstantValueExp(lit_null)},
                                               "ARRAY<STRUCT>")
                                ->TryEvaluate(Row(), Schema());
  ASSERT_TRUE(mixed_nested.HasValue()) << mixed_nested.GetStatus();
  EXPECT_FALSE(ArrayExpressionExp({ConstantValueExp(lit_null)}, "ARRAY<INT64>")
                   ->TryEvaluate(Row(), Schema())
                   .HasValue());
}

}  // namespace tinylamb
