/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

// Coverage for executor/detail/expression_eval.cpp: the row-at-a-time LIKE
// matcher, truthiness, binary error mapping, scope lookup, plus SQL sweeps
// over JSON path navigation, civil-time parsing and struct access whose
// leaf work lands in this file.

#include <gtest/gtest.h>

#include <cmath>
#include <memory>
#include <sstream>
#include <string>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/decoder.hpp"
#include "common/encoder.hpp"
#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/detail/window_eval.hpp"
#include "executor/detail/window_eval_internal.hpp"
#include "executor/executor_base.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/query_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/sql_engine.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {

namespace {

std::vector<Row> RunSql(SqlEngine* engine, TransactionContext* ctx,
                        const std::string& sql) {
  StatusOr<Executor> prepared = engine->Prepare(*ctx, sql);
  if (!prepared.HasValue()) {
    if (engine->LastError().empty()) {
      prepared = engine->Prepare(*ctx, sql);
    }
    if (!prepared.HasValue()) {
      throw std::runtime_error(engine->LastError());
    }
  }
  std::vector<Row> rows;
  Row row;
  while (prepared.Value()->Next(&row, nullptr)) {
    rows.push_back(row);
    row = Row();
  }
  const Status st = prepared.Value()->GetStatus();
  if (st != Status::kSuccess) {
    throw std::runtime_error(st.GetMessage());
  }
  return rows;
}

}  // namespace

// ---------------------------------------------------------- direct API ----

TEST(ExpressionEvalDetailTest, LikePatternTable) {
  const std::vector<std::tuple<const char*, const char*, bool>> cases = {
      {"", "%", true},        {"", "", true},         {"", "a", false},
      {"abc", "%", true},     {"abc", "%%", true},    {"abc", "abc", true},
      {"abc", "a%", true},    {"abc", "%c", true},    {"abc", "%b%", true},
      {"abc", "a_", false},   {"abc", "_bc", true},   {"abc", "a%c", true},
      {"abc", "%d%", false},  {"abc", "d%", false},   {"abc", "%d", false},
      {"abc", "____", false}, {"abc", "__", false},   {"abc", "ABC", false},
      {"abc", "abc%", true},  {"%abc", "%abc", true}, {"aaa", "a%a", true},
      {"ab", "a%a", false},   {"aabc", "%ab", false}, {"aab", "%ab", true},
      {"a%a", "a%a", true},   {"€abc", "%c", true},   {"abc", "%€", false},
  };
  for (const auto& [value, pattern, expected] : cases) {
    SCOPED_TRACE(std::string(value) + " LIKE " + pattern);
    EXPECT_EQ(relational_detail::Like(value, pattern), expected);
  }
}

TEST(ExpressionEvalDetailTest, TruthyTable) {
  EXPECT_TRUE(relational_detail::Truthy(Value(true)));
  EXPECT_FALSE(relational_detail::Truthy(Value(false)));
  EXPECT_FALSE(relational_detail::Truthy(Value()));
  EXPECT_FALSE(relational_detail::Truthy(Value(0)));
  EXPECT_TRUE(relational_detail::Truthy(Value(1)));
}

TEST(ExpressionEvalDetailTest, TryBinaryMapsErrorMessages) {
  // Success forwards to the canonical evaluator.
  EXPECT_EQ(
      relational_detail::TryBinary(BinaryOperation::kAdd, Value(1), Value(2))
          .MoveValue(),
      Value(3));
  EXPECT_EQ(relational_detail::TryBinary(BinaryOperation::kLike, Value("abc"),
                                         Value("a%"))
                .MoveValue(),
            Value(true));
  // The LIKE type error is re-worded for the relational layer.
  auto like_error = relational_detail::TryBinary(BinaryOperation::kLike,
                                                 Value(1), Value("a"));
  EXPECT_FALSE(like_error.HasValue());
  EXPECT_NE(
      like_error.GetStatus().GetMessage().find("LIKE requires string operands"),
      std::string::npos);
  // Unsupported operand mixes collapse to the generic message.
  // String-numeric operand mixes fail; the canonical evaluator's own
  // message mapping already reworded the low-level "Cannot do" text, so
  // only the failure contract is pinned here.
  auto bad_multiply = relational_detail::TryBinary(BinaryOperation::kMultiply,
                                                   Value("a"), Value(1));
  EXPECT_FALSE(bad_multiply.HasValue());
}

TEST(ExpressionEvalDetailTest, TryLookupResolvesScopeColumns) {
  const Schema schema("t", {Column("c0", ValueType::kInt64),
                            Column("c1", ValueType::kVarChar)});
  const Row row({Value(7), Value("x")});
  const relational_detail::Scope scope{.row = &row, .schema = &schema};
  EXPECT_EQ(
      relational_detail::TryLookup(ColumnName("t", "c0"), scope).MoveValue(),
      Value(7));
  EXPECT_EQ(
      relational_detail::TryLookup(ColumnName("", "c1"), scope).MoveValue(),
      Value("x"));
  EXPECT_FALSE(relational_detail::TryLookup(ColumnName("t", "missing"), scope)
                   .HasValue());
}

TEST(ExpressionEvalDetailTest, DecodingSchemaInvalidatesCachedColumnOffsets) {
  Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const Row row({Value(7), Value(42)});
  relational_detail::ColumnLookupCache cache;
  const relational_detail::Scope scope{
      .row = &row, .schema = &schema, .lookup_cache = &cache};
  EXPECT_EQ(
      relational_detail::TryLookup(ColumnName("t", "a"), scope).MoveValue(),
      Value(7));
  const Schema reordered(
      "t", {Column("b", ValueType::kInt64), Column("a", ValueType::kInt64)});
  std::stringstream stream;
  Encoder encoder(stream);
  encoder << reordered;
  Decoder decoder(stream);
  decoder >> schema;
  ASSERT_FALSE(decoder.Failed());
  EXPECT_EQ(
      relational_detail::TryLookup(ColumnName("t", "a"), scope).MoveValue(),
      Value(42));
}

TEST(ExpressionEvalDetailTest, BatchAstParityFixes) {
  auto db =
      Database::Create("expression_eval_parity-" + RandomString()).MoveValue();
  TransactionContext ctx = db->BeginContext();
  const Schema empty_schema("t", {});
  const Row empty_row({});
  const relational_detail::Scope scope{.row = &empty_row,
                                       .schema = &empty_schema};
  const relational_detail::CteMap ctes;

  auto expect_parity = [&](const std::string& label, const Expression& expr) {
    SCOPED_TRACE(label);
    StatusOr<Value> ast = expr->TryEvaluate(empty_row, empty_schema);
    StatusOr<Value> batch =
        relational_detail::TryEvaluate(expr, scope, nullptr, ctx, ctes);
    EXPECT_EQ(batch.HasValue(), ast.HasValue());
    if (ast.HasValue() && batch.HasValue()) {
      const Value& a = ast.Value();
      const Value& b = batch.Value();
      EXPECT_EQ(b.type, a.type);
      EXPECT_EQ(b, a);
      if (a.type == ValueType::kDouble && a.value.double_value == 0.0) {
        EXPECT_EQ(std::signbit(b.value.double_value),
                  std::signbit(a.value.double_value));
      }
      if (a.IsArray()) {
        EXPECT_EQ(b.ArrayElementSqlType(), a.ArrayElementSqlType());
        EXPECT_EQ(b.ArrayElements().size(), a.ArrayElements().size());
        const size_t n =
            std::min(b.ArrayElements().size(), a.ArrayElements().size());
        for (size_t i = 0; i < n; ++i) {
          EXPECT_EQ(b.ArrayElements()[i].type, a.ArrayElements()[i].type);
          EXPECT_EQ(b.ArrayElements()[i], a.ArrayElements()[i]);
        }
      }
    }
    return batch;
  };

  // #39576: batch POW NUMERIC operand
  auto pow_base_num = expect_parity(
      "POW(NUMERIC 2, 3)",
      FunctionCallExp(
          "pow", {ConstantValueExp(Value::Numeric(Numeric128::FromInt64(2, 0))),
                  ConstantValueExp(Value(int64_t{3}))}));
  ASSERT_TRUE(pow_base_num.HasValue());
  EXPECT_EQ(pow_base_num.Value(), Value(8.0));

  auto pow_exp_num = expect_parity(
      "POW(2, NUMERIC 3)",
      FunctionCallExp(
          "pow",
          {ConstantValueExp(Value(int64_t{2})),
           ConstantValueExp(Value::Numeric(Numeric128::FromInt64(3, 0)))}));
  ASSERT_TRUE(pow_exp_num.HasValue());
  EXPECT_EQ(pow_exp_num.Value(), Value(8.0));

  // #39577: batch GREATEST/LEAST NUMERIC result type promotion
  auto greatest_num_int = expect_parity(
      "GREATEST(NUMERIC 1, 2)",
      FunctionCallExp(
          "greatest",
          {ConstantValueExp(Value::Numeric(Numeric128::FromInt64(1, 0))),
           ConstantValueExp(Value(int64_t{2}))}));
  ASSERT_TRUE(greatest_num_int.HasValue());
  EXPECT_EQ(greatest_num_int.Value().type, ValueType::kNumeric);

  auto greatest_num_dbl = expect_parity(
      "GREATEST(NUMERIC 3, 2.5)",
      FunctionCallExp(
          "greatest",
          {ConstantValueExp(Value::Numeric(Numeric128::FromInt64(3, 0))),
           ConstantValueExp(Value(2.5))}));
  ASSERT_TRUE(greatest_num_dbl.HasValue());
  EXPECT_EQ(greatest_num_dbl.Value().type, ValueType::kDouble);
  EXPECT_EQ(greatest_num_dbl.Value(), Value(3.0));

  auto least_num_int = expect_parity(
      "LEAST(NUMERIC 5, 2)",
      FunctionCallExp(
          "least",
          {ConstantValueExp(Value::Numeric(Numeric128::FromInt64(5, 0))),
           ConstantValueExp(Value(int64_t{2}))}));
  ASSERT_TRUE(least_num_int.HasValue());
  EXPECT_EQ(least_num_int.Value().type, ValueType::kNumeric);

  // #39578: batch SECH/CSCH/COTH large finite input
  auto sech_large =
      expect_parity("SECH(1000.0)",
                    FunctionCallExp("sech", {ConstantValueExp(Value(1000.0))}));
  ASSERT_TRUE(sech_large.HasValue());
  EXPECT_EQ(sech_large.Value(), Value(0.0));

  auto csch_neg_large = expect_parity(
      "CSCH(-1000.0)",
      FunctionCallExp("csch", {ConstantValueExp(Value(-1000.0))}));
  ASSERT_TRUE(csch_neg_large.HasValue());
  EXPECT_EQ(csch_neg_large.Value(), Value(-0.0));
  EXPECT_TRUE(std::signbit(csch_neg_large.Value().value.double_value));

  auto coth_large =
      expect_parity("COTH(1000.0)",
                    FunctionCallExp("coth", {ConstantValueExp(Value(1000.0))}));
  ASSERT_TRUE(coth_large.HasValue());
  EXPECT_EQ(coth_large.Value(), Value(1.0));

  // #39579: batch ToInt64WithText NUMERIC branch
  auto repeat_num = expect_parity(
      "REPEAT('a', NUMERIC 3)",
      FunctionCallExp(
          "repeat",
          {ConstantValueExp(Value("a")),
           ConstantValueExp(Value::Numeric(Numeric128::FromInt64(3, 0)))}));
  ASSERT_TRUE(repeat_num.HasValue());
  EXPECT_EQ(repeat_num.Value(), Value("aaa"));

  auto left_num = expect_parity(
      "LEFT('abc', NUMERIC 2)",
      FunctionCallExp(
          "left",
          {ConstantValueExp(Value("abc")),
           ConstantValueExp(Value::Numeric(Numeric128::FromInt64(2, 0)))}));
  ASSERT_TRUE(left_num.HasValue());
  EXPECT_EQ(left_num.Value(), Value("ab"));

  auto instr_num = expect_parity(
      "INSTR('aXbXc', 'X', 1, NUMERIC 2)",
      FunctionCallExp(
          "instr",
          {ConstantValueExp(Value("aXbXc")), ConstantValueExp(Value("X")),
           ConstantValueExp(Value(int64_t{1})),
           ConstantValueExp(Value::Numeric(Numeric128::FromInt64(2, 0)))}));
  ASSERT_TRUE(instr_num.HasValue());
  EXPECT_EQ(instr_num.Value(), Value(int64_t{4}));

  // #39580: batch UNICODE UTF-8 decode on truncated/malformed sequences
  auto unicode_trunc3 = expect_parity(
      "UNICODE(\\xE2\\x82)",
      FunctionCallExp("unicode", {ConstantValueExp(Value("\xE2\x82"))}));
  ASSERT_TRUE(unicode_trunc3.HasValue());
  EXPECT_EQ(unicode_trunc3.Value(), Value(int64_t{226}));

  auto unicode_bad2 = expect_parity(
      "UNICODE(\\xC3()",
      FunctionCallExp("unicode", {ConstantValueExp(Value("\xC3("))}));
  ASSERT_TRUE(unicode_bad2.HasValue());
  EXPECT_EQ(unicode_bad2.Value(), Value(int64_t{232}));

  auto unicode_bad5 = expect_parity(
      "UNICODE(\\xF8 + 4 cont)",
      FunctionCallExp("unicode",
                      {ConstantValueExp(Value("\xF8\x80\x80\x80\x80"))}));
  ASSERT_TRUE(unicode_bad5.HasValue());
  EXPECT_EQ(unicode_bad5.Value(), Value(int64_t{248}));

  // #39581: batch ArrayExp declared-type guard & element coercion
  auto bad_declared_arr = expect_parity(
      "ARRAY<INT64>['a']",
      ArrayExpressionExp({ConstantValueExp(Value("a"))}, "INT64"));
  EXPECT_FALSE(bad_declared_arr.HasValue());

  auto coerced_dbl_arr = expect_parity(
      "ARRAY[1, 2.5]", ArrayExpressionExp({ConstantValueExp(Value(int64_t{1})),
                                           ConstantValueExp(Value(2.5))},
                                          ""));
  ASSERT_TRUE(coerced_dbl_arr.HasValue());
  EXPECT_EQ(coerced_dbl_arr.Value().ArrayElementSqlType(), "DOUBLE");
  ASSERT_EQ(coerced_dbl_arr.Value().ArrayElements().size(), 2U);
  EXPECT_EQ(coerced_dbl_arr.Value().ArrayElements()[0].type,
            ValueType::kDouble);
  EXPECT_EQ(coerced_dbl_arr.Value().ArrayElements()[0], Value(1.0));

  auto bytes_arr = expect_parity(
      "ARRAY[b'ab']",
      ArrayExpressionExp({ConstantValueExp(Value::Bytes("ab"))}, ""));
  ASSERT_TRUE(bytes_arr.HasValue());
  EXPECT_EQ(bytes_arr.Value().ArrayElementSqlType(), "BYTES");

  // #39553 mirror: short-circuit AND/OR BOOL domain check
  Expression div_by_zero = BinaryExpressionExp(
      ConstantValueExp(Value(int64_t{1})), BinaryOperation::kDivide,
      ConstantValueExp(Value(int64_t{0})));
  auto str_or_err = expect_parity(
      "'abc' OR (1/0)", BinaryExpressionExp(ConstantValueExp(Value("abc")),
                                            BinaryOperation::kOr, div_by_zero));
  EXPECT_FALSE(str_or_err.HasValue());

  auto int2_or_err = expect_parity(
      "2 OR (1/0)", BinaryExpressionExp(ConstantValueExp(Value(int64_t{2})),
                                        BinaryOperation::kOr, div_by_zero));
  EXPECT_FALSE(int2_or_err.HasValue());

  auto str_and_true = expect_parity(
      "'abc' AND TRUE",
      BinaryExpressionExp(ConstantValueExp(Value("abc")), BinaryOperation::kAnd,
                          ConstantValueExp(Value(true))));
  EXPECT_FALSE(str_and_true.HasValue());

  auto false_and_err =
      expect_parity("FALSE AND (1/0)",
                    BinaryExpressionExp(ConstantValueExp(Value(false)),
                                        BinaryOperation::kAnd, div_by_zero));
  ASSERT_TRUE(false_and_err.HasValue());
  EXPECT_EQ(false_and_err.Value(), Value(false));

  auto true_or_err = expect_parity(
      "TRUE OR (1/0)", BinaryExpressionExp(ConstantValueExp(Value(true)),
                                           BinaryOperation::kOr, div_by_zero));
  ASSERT_TRUE(true_or_err.HasValue());
  EXPECT_EQ(true_or_err.Value(), Value(true));

  db->DeleteAll();
}

// ------------------------------------------------------------- SQL sweeps --

class ExpressionEvalSqlTest : public ::testing::Test {
 protected:
  void SetUp() override {
    if (!GoogleSqlFrontend::Available()) {
      GTEST_SKIP() << "skipped";
    }
    database_ =
        Database::Create("expression_eval_coverage_test-" + RandomString())
            .MoveValue();
    context_ = std::make_unique<TransactionContext>(database_->BeginContext());
    engine_ = std::make_unique<SqlEngine>(*database_);
    RunSql(engine_.get(), context_.get(),
           "CREATE TABLE j(id INT64, doc STRING(MAX))");
    RunSql(engine_.get(), context_.get(),
           "INSERT INTO j (id, doc) VALUES "
           "(1, '{\"a\": 1, \"b\": {\"c\": \"x\"}, \"arr\": [10, 20, 30]}'), "
           "(2, 'null')");
  }
  void TearDown() override {
    engine_.reset();
    context_.reset();
    if (database_ != nullptr) {
      database_->DeleteAll();
    }
    database_.reset();
  }
  Value Scalar(const std::string& sql) {
    const auto rows = RunSql(engine_.get(), context_.get(), sql);
    if (rows.size() != 1U) {
      ADD_FAILURE() << "query did not return one row: " << sql;
      return {};
    }
    return rows[0][0];
  }
  void ExpectScalar(const std::string& sql, const Value& expected) {
    SCOPED_TRACE(sql);
    EXPECT_EQ(Scalar(sql), expected);
  }
  void ExpectError(const std::string& sql) {
    SCOPED_TRACE(sql);
    EXPECT_THROW(
        { RunSql(engine_.get(), context_.get(), sql); }, std::exception);
  }
  std::unique_ptr<Database> database_;
  std::unique_ptr<TransactionContext> context_;
  std::unique_ptr<SqlEngine> engine_;
};

TEST_F(ExpressionEvalSqlTest, EvaluateMatchesAstGroundTruth) {
  const Schema schema;
  const relational_detail::Scope scope{};
  const Expression expr = BinaryExpressionExp(ConstantValueExp(Value(2)),
                                              BinaryOperation::kMultiply,
                                              ConstantValueExp(Value(3)));
  relational_detail::CteMap ctes;
  EXPECT_EQ(
      relational_detail::TryEvaluate(expr, scope, nullptr, *context_, ctes)
          .MoveValue(),
      Value(6));
}

// A date-part token used as DATE_TRUNC's unit argument is turned into a
// string literal by TryEvaluateFunction itself. The old generic fallback in
// TryEvaluate also accepted *any* unresolved column whose bare name happened
// to be a date-part keyword ("d.second", "day"), silently returning "SECOND"
// / "DAY" instead of the AST evaluator's "column not found" error.
TEST_F(ExpressionEvalSqlTest, UnresolvedDatePartKeywordColumnIsAnError) {
  const Schema schema(
      "d", {Column("x", ValueType::kInt64), Column("y", ValueType::kInt64)});
  const Row row({Value(int64_t{1}), Value(int64_t{2})});
  // no_row_alias keeps the whole-row STRUCT fallback out of the way so the
  // assertion isolates the removed date-part keyword fallback.
  const relational_detail::Scope scope{
      .row = &row, .schema = &schema, .no_row_alias = true};
  relational_detail::CteMap ctes;
  for (const ColumnName& name :
       {ColumnName("d", "second"), ColumnName("d", "day")}) {
    SCOPED_TRACE(name.name);
    const auto result = relational_detail::TryEvaluate(
        ColumnValueExp(name), scope, nullptr, *context_, ctes);
    EXPECT_FALSE(result.HasValue());
    if (!result.HasValue()) {
      EXPECT_EQ(result.GetStatus(), Status::kInvalidArgument);
    }
  }
}

TEST_F(ExpressionEvalSqlTest, JsonPathNavigation) {
  ExpectScalar("SELECT JSON_EXTRACT(doc, '$.a') FROM j WHERE id = 1",
               Value("1"));
  ExpectScalar("SELECT JSON_EXTRACT(doc, '$.\"b\".c') FROM j WHERE id = 1",
               Value("\"x\""));
  ExpectScalar("SELECT JSON_EXTRACT(doc, '$.arr[1]') FROM j WHERE id = 1",
               Value("20"));
  ExpectError("SELECT JSON_EXTRACT(doc, '$.arr[*]') FROM j WHERE id = 1");
  ExpectScalar("SELECT JSON_EXTRACT(doc, '$.missing') FROM j WHERE id = 1",
               Value());
  ExpectScalar("SELECT JSON_EXTRACT(doc, '$.b') FROM j WHERE id = 1",
               Value(R"({"c":"x"})"));
  ExpectScalar("SELECT JSON_EXTRACT_SCALAR(doc, '$.b.c') FROM j WHERE id = 1",
               Value("x"));
  ExpectScalar("SELECT JSON_QUERY(doc, '$.arr') FROM j WHERE id = 1",
               Value("[10,20,30]"));
  ExpectScalar(
      "SELECT TO_JSON_STRING([STRUCT(1 AS x, 2 AS y), STRUCT(3 AS x, "
      "4 AS y)])",
      Value(R"([{"x":1,"y":2},{"x":3,"y":4}])"));
  ExpectScalar("SELECT TO_JSON_STRING(CAST(STRUCT(1 AS a) AS STRING))",
               Value(R"("{\"a\":1}")"));
}

TEST_F(ExpressionEvalSqlTest, CivilTimeTextParsing) {
  ExpectScalar("SELECT CAST('2026-01-02T03:04:05' AS DATETIME)",
               Value("2026-01-02 03:04:05"));
  ExpectScalar("SELECT CAST('2026-01-02 03:04:05.123456' AS DATETIME)",
               Value("2026-01-02 03:04:05.123456"));
  ExpectScalar("SELECT CAST('03:04:05' AS TIME)", Value("03:04:05"));
  ExpectScalar("SELECT CAST('03:04:05.25' AS TIME)", Value("03:04:05.250"));
  ExpectScalar(
      "SELECT CAST('2026-01-02T03:04:05.123456789+09:00' AS TIMESTAMP)",
      Value("2026-01-01 18:04:05.123456789+00"));
  ExpectScalar("SELECT CAST('2026-01-02T03:04:05-05:30' AS TIMESTAMP)",
               Value("2026-01-02 08:34:05+00"));
  ExpectScalar("SELECT CAST('2026-01-02T03:04:05Z' AS TIMESTAMP)",
               Value("2026-01-02 03:04:05+00"));
  ExpectError("SELECT CAST('not-a-time' AS DATETIME)");
  ExpectError("SELECT CAST('25:00:00' AS TIME)");
}

TEST_F(ExpressionEvalSqlTest, StructValueAccess) {
  ExpectScalar("SELECT TO_JSON_STRING(STRUCT(1 AS a, 'x' AS b))",
               Value(R"({"a":1,"b":"x"})"));
  // Field access yields the field's own type, not its JSON text.
  ExpectScalar("SELECT (STRUCT(1 AS a, 2 AS b)).a", Value(int64_t{1}));
  ExpectScalar(
      "SELECT TO_JSON_STRING("
      "(SELECT AS STRUCT MAX(k) AS m, MIN(k) AS n FROM "
      "(SELECT 1 AS k, 2 AS k2)))",
      Value(R"({"m":1,"n":1})"));
}

TEST_F(ExpressionEvalSqlTest, DateAddAstParity) {
  ExpectScalar(
      "SELECT CAST(DATE_ADD(DATE '9999-12-31', INTERVAL 1 DAY) AS STRING)",
      Value("10000-01-01"));
  ExpectScalar("SELECT DATE_ADD('9999-12-31', INTERVAL 1 DAY)",
               Value("10000-01-01"));
  ExpectScalar(
      "SELECT CAST(DATE_ADD(DATE '9999-12-31', INTERVAL 1 MONTH) AS STRING)",
      Value("10000-01-31"));
  ExpectError("SELECT DATE_ADD(' 2024-01-01 ', INTERVAL 1 DAY)");
  ExpectError("SELECT DATE_ADD(DATE '2024-01-31', INTERVAL 1 HOUR)");
  ExpectError("SELECT DATE_SUB(DATE '2024-01-31', INTERVAL 1 MINUTE)");
}

TEST_F(ExpressionEvalSqlTest, WindowFrameNavigationWhereFilter) {
  RunSql(engine_.get(), context_.get(), "CREATE TABLE wnav (x INT64, y INT64)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO wnav VALUES (10, 1), (20, 2), (30, 3), (40, 4)");

  const auto rows = RunSql(
      engine_.get(), context_.get(),
      "SELECT y, "
      "FIRST_VALUE(x WHERE y > 1) OVER "
      "(ORDER BY y ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING), "
      "LAST_VALUE(x WHERE y < 4) OVER "
      "(ORDER BY y ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING), "
      "NTH_VALUE(x, 2 WHERE y > 2) OVER "
      "(ORDER BY y ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) "
      "FROM wnav ORDER BY y");

  ASSERT_EQ(rows.size(), 4U);
  EXPECT_EQ(rows[0][1], Value(int64_t{20}));
  EXPECT_EQ(rows[1][1], Value(int64_t{20}));
  EXPECT_EQ(rows[2][1], Value(int64_t{20}));
  EXPECT_EQ(rows[3][1], Value(int64_t{30}));
  EXPECT_EQ(rows[0][2], Value(int64_t{20}));
  EXPECT_EQ(rows[3][2], Value(int64_t{30}));
  EXPECT_EQ(rows[0][3], Value(int64_t{40}));
  EXPECT_EQ(rows[3][3], Value(int64_t{40}));
  ExpectError(
      "SELECT FIRST_VALUE(x WHERE 10 / (y - 2) > 0) OVER "
      "(ORDER BY y ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM wnav");
}

TEST_F(ExpressionEvalSqlTest, DerivedSourceColumnScoping) {
  RunSql(engine_.get(), context_.get(),
         "CREATE TABLE dbase (k INT64, v VARCHAR)");
  RunSql(engine_.get(), context_.get(),
         "INSERT INTO dbase VALUES (1, 'a'), (2, 'b')");

  ExpectScalar("SELECT k FROM (SELECT k FROM dbase) s ORDER BY k LIMIT 1",
               Value(int64_t{1}));
  ExpectError("SELECT v FROM (SELECT k FROM dbase) s");
  ExpectError("SELECT s.v FROM (SELECT k FROM dbase) s");
  ExpectError("SELECT k FROM (SELECT k AS kk FROM dbase) s");
  ExpectError("WITH c AS (SELECT k FROM dbase) SELECT v FROM c");
}

TEST_F(ExpressionEvalSqlTest, DerivedFieldPathAndArrayStruct) {
  ExpectScalar("SELECT x.A FROM (SELECT STRUCT(1 AS a) AS x)",
               Value(int64_t{1}));
  ExpectScalar("SELECT x.a FROM (SELECT STRUCT('a\"b' AS a) AS x)",
               Value("a\"b"));
  ExpectScalar("SELECT v.a FROM (SELECT CAST('{\"a\" : 1}' AS STRING) AS v)",
               Value(int64_t{1}));
  ExpectScalar("SELECT s.a FROM (SELECT [STRUCT(1 AS a), STRUCT(2 AS a)] AS s)",
               Value::Array({Value(int64_t{1}), Value(int64_t{2})}, "INT64"));
}

TEST_F(ExpressionEvalSqlTest, ArrayConcatAndAggElementTypes) {
  ExpectError("SELECT ARRAY_CONCAT([1], ['a'])");
  ExpectError("SELECT ARRAY_CONCAT(ARRAY<STRING>['a'], ARRAY<BYTES>[b'b'])");
  ExpectError(
      "SELECT ARRAY_CONCAT_AGG(x) FROM "
      "(SELECT [1] AS x UNION ALL SELECT ['a'] AS x)");
  ExpectScalar("SELECT ARRAY_CONCAT(['a'], [])",
               Value::Array({Value("a")}, "STRING"));

  ExpectScalar(
      "SELECT ARRAY_AGG(x) = [CAST(NULL AS INT64)] "
      "FROM (SELECT CAST(NULL AS INT64) AS x)",
      Value(true));
  ExpectScalar(
      "SELECT ARRAY_AGG(arr) = [[1], [2]] "
      "FROM (SELECT [1] AS arr UNION ALL SELECT [2] AS arr)",
      Value(true));

  ExpectError(
      "SELECT ELEMENTWISE_SUM(arr) FROM "
      "(SELECT ['hello'] AS arr UNION ALL SELECT ['x'] AS arr)");
}

TEST(ExpressionEvalUnitTest,
     DecodeSketchRejectsInflatedCountWithoutAmplifyingAllocation) {
  const std::string crafted_header =
      "544c485831010000000000000000ffffffffffffffff";
  int typecode = 0;
  int64_t precision = 0;
  std::vector<std::string> entries;

  const bool ok = relational_detail::DecodeSketch(crafted_header, &typecode,
                                                  &precision, &entries);

  EXPECT_FALSE(ok);
  EXPECT_EQ(entries.capacity(), 0U);
}

TEST(ExpressionEvalUnitTest,
     DeeplyNestedStructJsonComparisonRespectsDepthLimit) {
  constexpr size_t kDeep = 256;
  std::string deep;
  deep.reserve(kDeep * 6 + 1);
  for (size_t i = 0; i < kDeep; ++i) {
    deep += "{\"a\":";
  }
  deep += '1';
  deep.append(kDeep, '}');
  const Value deep_val(std::move(deep));
  const Value shallow_val("{\"a\":{\"b\":{\"c\":1}}}");

  const StatusOr<int> deep_res =
      relational_detail::ThreeValuedEquals(deep_val, deep_val);
  const StatusOr<int> shallow_res =
      relational_detail::ThreeValuedEquals(shallow_val, shallow_val);

  ASSERT_FALSE(deep_res.HasValue());
  EXPECT_EQ(deep_res.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  ASSERT_TRUE(shallow_res.HasValue()) << shallow_res.GetStatus();
  EXPECT_EQ(shallow_res.Value(), 1);
}

TEST(ExpressionEvalUnitTest, SharedBaseRelationCacheGuardsSameThreadReentry) {
  relational_detail::SharedBaseRelationCache cache;
  std::shared_ptr<const std::vector<
      relational_detail::SharedBaseRelationCache::DensePkEntry>>
      dense_hit;
  std::shared_ptr<
      const relational_detail::SharedBaseRelationCache::CachedPkDict>
      dict_hit;
  std::shared_ptr<
      const relational_detail::SharedBaseRelationCache::CachedSplitRightDict>
      split_hit;

  ASSERT_TRUE(cache.AcquirePkDenseSlot("k", &dense_hit));
  EXPECT_FALSE(cache.AcquirePkDenseSlot("k", &dense_hit));
  EXPECT_EQ(dense_hit, nullptr);
  ASSERT_TRUE(cache.AcquirePkDictSlot("k", &dict_hit));
  EXPECT_FALSE(cache.AcquirePkDictSlot("k", &dict_hit));
  EXPECT_EQ(dict_hit, nullptr);
  ASSERT_TRUE(cache.AcquireSplitRightDictSlot("k", &split_hit));
  EXPECT_FALSE(cache.AcquireSplitRightDictSlot("k", &split_hit));
  EXPECT_EQ(split_hit, nullptr);

  cache.AbandonPkDense("k");
  cache.AbandonPkDict("k");
  cache.AbandonSplitRightDict("k");

  EXPECT_TRUE(cache.AcquirePkDenseSlot("k", &dense_hit));
  cache.AbandonPkDense("k");
}

TEST(ExpressionEvalUnitTest, BaseRelationArenaBoundsChecksHandleEmptyAndOob) {
  relational_detail::BaseRelationArena arena;

  EXPECT_TRUE(arena.IsNull(0, 0));
  EXPECT_EQ(arena.VarcharOrdinal(5), 0U);
  EXPECT_TRUE(arena.Varchar(0, 0).empty());

  arena.stride = 1;
  arena.slot_types = {ValueType::kInt64};
  relational_detail::BaseRelationArena mismatched;
  mismatched.stride = 2;
  mismatched.rows = 1;
  arena.AppendTyped(mismatched);

  EXPECT_EQ(arena.rows, 0U);
}

TEST(ExpressionEvalUnitTest, WindowOrderValuesOperatorBracketBoundsChecked) {
  relational_detail::WindowOrderValues empty_vals;

  EXPECT_TRUE(empty_vals[0].empty());
  EXPECT_TRUE(std::as_const(empty_vals)[0].empty());

  relational_detail::WindowOrderValues owned(1, 2);
  owned[0][0] = Value(42);

  EXPECT_EQ(owned[0].size(), 2U);
  EXPECT_TRUE(owned[1].empty());
}

TEST(ExpressionEvalUnitTest, RelationResetContentsClearsErrorAndReleaseBytes) {
  relational_detail::Relation rel;
  rel.schema = Schema("t", {Column("a", ValueType::kInt64)});
  rel.AddRow(Row({Value(1)}));
  rel.AddRow(Row({Value(2)}));
  const size_t initial_charge = rel.ChargedBytes();

  ASSERT_GT(initial_charge, 0U);
  rel.ReleaseBytes(initial_charge / 2);

  EXPECT_EQ(rel.ChargedBytes(), initial_charge - (initial_charge / 2));
  rel.ResetContents();

  EXPECT_EQ(rel.ChargedBytes(), 0U);
  EXPECT_EQ(rel.GetStatus(), Status::kSuccess);
  EXPECT_EQ(rel.FinishSpill(), Status::kSuccess);
}

TEST(ExpressionEvalUnitTest, ContainsAggregateFindsAggregateInsideWindow) {
  const Expression agg = std::make_shared<AggregateExpression>(
      AggregationType::kSum, ColumnValueExp("x"));
  const Expression win = WindowFunctionCallExp(
      "ROW_NUMBER", {}, {}, {WindowOrderTerm{.expression = agg}});

  EXPECT_TRUE(relational_detail::ContainsAggregate(win));
}

TEST(ExpressionEvalUnitTest, CountStatementTablesCountsOuterTableInNonRecCte) {
  auto cte_body = std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{}, std::vector<std::string>{"t"}, nullptr);
  SelectStatement root(std::vector<NamedExpression>{},
                       std::vector<std::string>{"t"}, nullptr);
  root.AddWithQuery("t", cte_body);
  std::unordered_map<std::string, size_t> counts;

  relational_detail::CountStatementTables(root, &counts);

  EXPECT_EQ(counts["t"], 1U);
}

TEST(ExpressionEvalUnitTest, WindowLayoutKeyAvoidsDelimiterCollision) {
  WindowFunctionCallExpression w1;
  w1.partition_by = {ColumnValueExp("a|b")};
  WindowFunctionCallExpression w2;
  w2.partition_by = {ColumnValueExp("a"), ColumnValueExp("b")};

  EXPECT_NE(relational_detail::WindowLayoutKey(w1),
            relational_detail::WindowLayoutKey(w2));
}

TEST(ExpressionEvalUnitTest, GroupsFrameAcceptsHighBitUnsignedOffset) {
  const std::string db_name = "groups_uint64_offset_" + RandomString();
  auto db_or = Database::Create(db_name);
  ASSERT_TRUE(db_or.HasValue()) << db_or.GetStatus();
  auto db = db_or.MoveValue();
  TransactionContext ctx = db->BeginContext();
  Schema schema("t", {Column("k", ValueType::kInt64)});
  std::vector<Row> rows = {Row({Value(1)}), Row({Value(2)}), Row({Value(3)})};
  Value big_offset(static_cast<int64_t>(uint64_t{1} << 63));
  big_offset.SetUnsigned();
  WindowFunctionCallExpression win;
  win.function = "COUNT";
  win.args = {ColumnValueExp("k")};
  win.order_by = {WindowOrderTerm{.expression = ColumnValueExp("k")}};
  win.has_frame = true;
  win.frame_unit = WindowFrameUnit::kGroups;
  win.frame_start = {WindowFrameBoundType::kOffsetPreceding,
                     ConstantValueExp(big_offset)};
  win.frame_end = {WindowFrameBoundType::kCurrentRow, nullptr};
  std::vector<Value> out;

  const Status st = relational_detail::ComputeOneWindow(ctx, win, rows, schema,
                                                        nullptr, {}, &out);

  ASSERT_EQ(st, Status::kSuccess) << st;
  ASSERT_EQ(out.size(), 3U);
  EXPECT_EQ(out[0], Value(1));
  EXPECT_EQ(out[1], Value(2));
  EXPECT_EQ(out[2], Value(3));
}

TEST(ExpressionEvalUnitTest, RetainedStatementsDeduplicatesPastEightQueries) {
  const std::string db_name = "retained_dedup_" + RandomString();
  auto db_or = Database::Create(db_name);
  ASSERT_TRUE(db_or.HasValue()) << db_or.GetStatus();
  auto db = db_or.MoveValue();
  TransactionContext ctx = db->BeginContext();
  relational_detail::ExecutionRuntime runtime;
  ctx.set_execution_runtime(&runtime);
  std::vector<Expression> queries;
  queries.reserve(10);
  for (int i = 0; i < 10; ++i) {
    auto stmt = std::make_shared<SelectStatement>(
        std::vector<NamedExpression>{
            NamedExpression("c", ConstantValueExp(Value(i)))},
        std::vector<std::string>{}, nullptr);
    queries.push_back(std::make_shared<QueryExpression>(std::move(stmt),
                                                        nullptr, false, false));
  }
  const Schema empty_schema;
  const Row empty_row;
  const relational_detail::Scope scope{.row = &empty_row,
                                       .schema = &empty_schema};
  const relational_detail::CteMap ctes;

  for (int round = 0; round < 3; ++round) {
    for (const Expression& q : queries) {
      const StatusOr<Value> res =
          relational_detail::TryEvaluate(q, scope, nullptr, ctx, ctes);
      ASSERT_TRUE(res.HasValue()) << res.GetStatus();
    }
  }

  EXPECT_EQ(runtime.retained_statements.size(), 10U);
}

}  // namespace tinylamb
