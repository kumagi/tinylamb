#include <array>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <filesystem>
#ifndef _WIN32
// NOLINTNEXTLINE(modernize-deprecated-headers) POSIX tzset
#include <time.h>
#endif
#include <limits>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/platform/process.hpp"
#include "common/random_string.hpp"
#include "common/test_util.hpp"
#include "common/unwind_guard.hpp"
#include "database/database.hpp"
#include "expression/constant_value.hpp"
#include "expression/exact_sum.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/function_registry.hpp"
#include "expression/partial_sum_avg_header.hpp"
#include "expression/replaced_text.hpp"
#include "expression/rewrite.hpp"
#include "gtest/gtest.h"
#include "query/sql_engine.hpp"
#include "type/date.hpp"
#include "type/interval.hpp"
#include "type/numeric.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

// Exercises built-in scalar functions through the SQL engine (which routes
// them through the bytecode VM and expression evaluation), covering the
// runtime branches in function_call_expression.cpp / expression_eval.cpp that
// the AST-only Evaluate path leaves unimplemented.
class ScalarFunctionSqlTest : public ::testing::Test {
 protected:
  void SetUp() override {
    db_name_ = "fn_" + RandomString();
    db_ = Database::Create(db_name_).MoveValue();
  }

  void TearDown() override {
    db_.reset();
    std::error_code ec;
    std::filesystem::remove(db_name_ + ".db", ec);
    if (ec) {
      ADD_FAILURE() << "Failed to remove " << db_name_
                    << ".db: " << ec.message();
    }
    tinylamb::RemoveLogAndSegments(db_name_ + ".log");
    std::filesystem::remove(db_name_ + ".last_checkpoint", ec);
    if (ec) {
      ADD_FAILURE() << "Failed to remove " << db_name_
                    << ".last_checkpoint: " << ec.message();
    }
    // Compaction/eviction leave <db>.db.lsm.<gen> / <db>.db.blocks.<gen>
    // fragments behind; RemoveLogAndSegments only covers the WAL family.
    // Check the enumeration error before iterating: a failed enumeration
    // would silently leak every fragment into the next test's workspace.
    std::filesystem::directory_iterator it(".", ec);
    if (ec) {
      ADD_FAILURE() << "Failed to enumerate LSM fragments for " << db_name_
                    << ": " << ec.message();
    } else {
      for (const auto& entry : it) {
        const std::string name = entry.path().filename().string();
        if (name.starts_with(db_name_ + ".db.lsm.") ||
            name.starts_with(db_name_ + ".db.blocks.")) {
          ec.clear();
          std::filesystem::remove(entry.path(), ec);
          if (ec) {
            ADD_FAILURE() << "Failed to remove " << entry.path() << ": "
                          << ec.message();
          }
        }
      }
    }
  }

  std::vector<Row> RunSql(std::string_view sql) {
    TransactionContext ctx = db_->BeginContext();
    SqlEngine engine(*db_);
    auto prepared = engine.Prepare(ctx, sql);
    std::vector<Row> rows;
    if (prepared.HasValue()) {
      Row row;
      while (prepared.Value()->Next(&row, nullptr)) {
        rows.push_back(row);
      }
      // Next()==false is also how a drain-time failure is reported; without
      // checking the sticky status a partial result looks like a full one.
      if (const Status drain = prepared.Value()->GetStatus();
          drain != Status::kSuccess) {
        ADD_FAILURE() << sql << " -> drain failed: " << drain;
      }
    } else {
      ADD_FAILURE() << sql << " -> " << engine.LastError();
    }
    EXPECT_SUCCESS(ctx.txn_.Abort());
    return rows;
  }

  Value Scalar(std::string_view sql) {
    auto rows = RunSql(sql);
    if (rows.size() != 1 || rows[0].values_.size() != 1) {
      throw std::runtime_error("expected one scalar result for " +
                               std::string(sql));
    }
    return rows[0].values_[0];
  }

  bool SqlFails(std::string_view sql) {
    TransactionContext ctx = db_->BeginContext();
    SqlEngine engine(*db_);
    auto prepared = engine.Prepare(ctx, sql);
    if (!prepared.HasValue()) {
      EXPECT_SUCCESS(ctx.txn_.Abort());
      return true;
    }
    Row row;
    (void)prepared.Value()->Next(&row, nullptr);
    // An error raised while producing the first row is a failure; a clean
    // zero-row result is not (the caller asserts the query must error).
    const bool failed = prepared.Value()->GetStatus() != Status::kSuccess;
    EXPECT_SUCCESS(ctx.txn_.Abort());
    return failed;
  }

  std::string db_name_;
  std::unique_ptr<Database> db_;
};

TEST_F(ScalarFunctionSqlTest, MathUnaryFunctions) {
  EXPECT_EQ(Scalar("SELECT ABS(-5)"), Value(int64_t{5}));
  EXPECT_EQ(Scalar("SELECT SIGN(-3)"), Value(int64_t{-1}));
  EXPECT_EQ(Scalar("SELECT SIGN(0)"), Value(int64_t{0}));
  EXPECT_EQ(Scalar("SELECT SIGN(3)"), Value(int64_t{1}));
  EXPECT_DOUBLE_EQ(Scalar("SELECT SQRT(16.0)").value.double_value, 4.0);
  EXPECT_DOUBLE_EQ(Scalar("SELECT CBRT(27.0)").value.double_value, 3.0);
  EXPECT_DOUBLE_EQ(Scalar("SELECT FLOOR(2.7)").value.double_value, 2.0);
  EXPECT_DOUBLE_EQ(Scalar("SELECT CEIL(2.1)").value.double_value, 3.0);
  EXPECT_DOUBLE_EQ(Scalar("SELECT CEILING(2.1)").value.double_value, 3.0);
  EXPECT_DOUBLE_EQ(Scalar("SELECT ROUND(2.5)").value.double_value, 3.0);
  EXPECT_DOUBLE_EQ(Scalar("SELECT TRUNC(2.7)").value.double_value, 2.0);
  EXPECT_DOUBLE_EQ(Scalar("SELECT TRUNCATE(2.7)").value.double_value, 2.0);
  EXPECT_DOUBLE_EQ(Scalar("SELECT EXP(0.0)").value.double_value, 1.0);
  EXPECT_DOUBLE_EQ(Scalar("SELECT LN(1.0)").value.double_value, 0.0);
  EXPECT_DOUBLE_EQ(Scalar("SELECT SIN(0.0)").value.double_value, 0.0);
  EXPECT_DOUBLE_EQ(Scalar("SELECT COS(0.0)").value.double_value, 1.0);
  EXPECT_DOUBLE_EQ(Scalar("SELECT TAN(0.0)").value.double_value, 0.0);
  EXPECT_DOUBLE_EQ(Scalar("SELECT ASIN(0.0)").value.double_value, 0.0);
  EXPECT_DOUBLE_EQ(Scalar("SELECT ACOS(1.0)").value.double_value, 0.0);
  EXPECT_DOUBLE_EQ(Scalar("SELECT ATAN(0.0)").value.double_value, 0.0);
  EXPECT_DOUBLE_EQ(Scalar("SELECT DEGREES(0.0)").value.double_value, 0.0);
  EXPECT_DOUBLE_EQ(Scalar("SELECT RADIANS(0.0)").value.double_value, 0.0);
  EXPECT_DOUBLE_EQ(Scalar("SELECT PI()").value.double_value, 3.141592653589793);
}

TEST_F(ScalarFunctionSqlTest, MathBinaryFunctions) {
  EXPECT_DOUBLE_EQ(Scalar("SELECT POW(2.0, 10.0)").value.double_value, 1024.0);
  EXPECT_DOUBLE_EQ(Scalar("SELECT POWER(2.0, 3.0)").value.double_value, 8.0);
  EXPECT_DOUBLE_EQ(Scalar("SELECT LOG(100.0, 10.0)").value.double_value, 2.0);
  EXPECT_EQ(Scalar("SELECT MOD(10, 3)"), Value(int64_t{1}));
  EXPECT_EQ(Scalar("SELECT DIV(10, 3)"), Value(int64_t{3}));
  EXPECT_EQ(Scalar("SELECT IEEE_DIVIDE(1.0, 2.0)"), Value(0.5));
  EXPECT_EQ(Scalar("SELECT SAFE_ADD(1, 2)"), Value(int64_t{3}));
  EXPECT_EQ(Scalar("SELECT SAFE_SUBTRACT(5, 2)"), Value(int64_t{3}));
  EXPECT_EQ(Scalar("SELECT SAFE_MULTIPLY(3, 4)"), Value(int64_t{12}));
  EXPECT_DOUBLE_EQ(Scalar("SELECT SAFE_DIVIDE(8, 2)").value.double_value, 4.0);
  EXPECT_EQ(Scalar("SELECT SAFE_NEGATE(8)"), Value(int64_t{-8}));
}

TEST_F(ScalarFunctionSqlTest, StringFunctions) {
  EXPECT_EQ(Scalar("SELECT CONCAT('a', 'b')"), Value("ab"));
  EXPECT_EQ(Scalar("SELECT LENGTH('hello')"), Value(int64_t{5}));
  EXPECT_EQ(Scalar("SELECT CHAR_LENGTH('hi')"), Value(int64_t{2}));
  EXPECT_EQ(Scalar("SELECT CHARACTER_LENGTH('hi')"), Value(int64_t{2}));
  EXPECT_EQ(Scalar("SELECT LOWER('ABC')"), Value("abc"));
  EXPECT_EQ(Scalar("SELECT UPPER('abc')"), Value("ABC"));
  EXPECT_EQ(Scalar("SELECT SUBSTR('hello', 2)"), Value("ello"));
  EXPECT_EQ(Scalar("SELECT SUBSTR('hello', 2, 3)"), Value("ell"));
  EXPECT_EQ(Scalar("SELECT SUBSTRING('hello', 2, 3)"), Value("ell"));
  // Negative start counts from the end (GoogleSQL semantics; the old
  // implementation clamped every start <= 1 to the first byte). A start
  // before the first byte behaves like start 0/1: from the first byte.
  EXPECT_EQ(Scalar("SELECT SUBSTR('abcde', -2)"), Value("de"));
  EXPECT_EQ(Scalar("SELECT SUBSTR('abcde', -2, 2)"), Value("de"));
  EXPECT_EQ(Scalar("SELECT SUBSTR('abcde', -10)"), Value("abcde"));
  EXPECT_EQ(Scalar("SELECT SUBSTR('abcde', 0)"), Value("abcde"));
  EXPECT_EQ(Scalar("SELECT SUBSTR('abcde', 10)"), Value(""));
  EXPECT_EQ(Scalar("SELECT LEFT('hello', 2)"), Value("he"));
  EXPECT_EQ(Scalar("SELECT RIGHT('hello', 2)"), Value("lo"));
  EXPECT_EQ(Scalar("SELECT TRIM('  x  ')"), Value("x"));
  EXPECT_EQ(Scalar("SELECT LTRIM('  x  ')"), Value("x  "));
  EXPECT_EQ(Scalar("SELECT RTRIM('  x  ')"), Value("  x"));
  EXPECT_EQ(Scalar("SELECT REVERSE('abc')"), Value("cba"));
  EXPECT_EQ(Scalar("SELECT REPEAT('ab', 3)"), Value("ababab"));
  EXPECT_EQ(Scalar("SELECT REPLACE('aaa', 'a', 'b')"), Value("bbb"));
  EXPECT_EQ(Scalar("SELECT TRANSLATE('abc', 'ab', 'xy')"), Value("xyc"));
  EXPECT_EQ(Scalar("SELECT STARTS_WITH('hello', 'he')"), Value(true));
  EXPECT_EQ(Scalar("SELECT ENDS_WITH('hello', 'lo')"), Value(true));
  EXPECT_EQ(Scalar("SELECT INSTR('hello', 'l')"), Value(int64_t{3}));
  EXPECT_EQ(Scalar("SELECT STRPOS('hello', 'l')"), Value(int64_t{3}));
  EXPECT_EQ(Scalar("SELECT ASCII('A')"), Value(int64_t{65}));
  EXPECT_EQ(Scalar("SELECT CHR(65)"), Value("A"));
  EXPECT_EQ(Scalar("SELECT UNICODE('A')"), Value(int64_t{65}));
  EXPECT_EQ(Scalar("SELECT INITCAP('hello world')"), Value("Hello World"));
  EXPECT_EQ(Scalar("SELECT LPAD('ab', 5, '*')"), Value("***ab"));
  EXPECT_EQ(Scalar("SELECT RPAD('ab', 5, '*')"), Value("ab***"));
}

TEST_F(ScalarFunctionSqlTest, ConditionalFunctions) {
  EXPECT_EQ(Scalar("SELECT COALESCE(NULL, 42)"), Value(int64_t{42}));
  EXPECT_EQ(Scalar("SELECT IFNULL(NULL, 7)"), Value(int64_t{7}));
  EXPECT_TRUE(Scalar("SELECT NULLIF(1, 1)").IsNull());
  EXPECT_EQ(Scalar("SELECT NULLIF(1, 2)"), Value(int64_t{1}));
  EXPECT_TRUE(Scalar("SELECT NULLIF(1, 1.0)").IsNull());
  EXPECT_TRUE(Scalar("SELECT NULLIF(1.0, 1)").IsNull());
  Value nan_nullif =
      Scalar("SELECT NULLIF(CAST('nan' AS DOUBLE), CAST('nan' AS DOUBLE))");
  EXPECT_EQ(nan_nullif.type, ValueType::kDouble);
  EXPECT_TRUE(std::isnan(nan_nullif.value.double_value));

  EXPECT_EQ(Scalar("SELECT GREATEST(1, 2, 3)"), Value(int64_t{3}));
  EXPECT_EQ(Scalar("SELECT LEAST(1, 2, 3)"), Value(int64_t{1}));
  EXPECT_EQ(Scalar("SELECT GREATEST(1, 2.0, 3)"), Value(3.0));
  EXPECT_EQ(Scalar("SELECT LEAST(1.0, 2, 3)"), Value(1.0));

  Value g1 = Scalar("SELECT GREATEST(1.0, CAST('nan' AS DOUBLE))");
  Value g2 = Scalar("SELECT GREATEST(CAST('nan' AS DOUBLE), 1.0)");
  EXPECT_EQ(g1.type, ValueType::kDouble);
  EXPECT_EQ(g2.type, ValueType::kDouble);
  EXPECT_TRUE(std::isnan(g1.value.double_value));
  EXPECT_TRUE(std::isnan(g2.value.double_value));

  Value l1 = Scalar("SELECT LEAST(1.0, CAST('nan' AS DOUBLE))");
  Value l2 = Scalar("SELECT LEAST(CAST('nan' AS DOUBLE), 1.0)");
  EXPECT_EQ(l1.type, ValueType::kDouble);
  EXPECT_EQ(l2.type, ValueType::kDouble);
  EXPECT_TRUE(std::isnan(l1.value.double_value));
  EXPECT_TRUE(std::isnan(l2.value.double_value));

  EXPECT_EQ(Scalar("SELECT IF(true, 1, 2)"), Value(int64_t{1}));
  EXPECT_EQ(Scalar("SELECT IF(false, 1, 2)"), Value(int64_t{2}));
}

TEST_F(ScalarFunctionSqlTest, RegexpFunctions) {
  EXPECT_EQ(Scalar("SELECT REGEXP_CONTAINS('hello', 'ell')"), Value(true));
  EXPECT_EQ(Scalar("SELECT REGEXP_CONTAINS('hello', 'xyz')"), Value(false));
  EXPECT_EQ(Scalar("SELECT REGEXP_REPLACE('hello', 'l', 'L')"), Value("heLLo"));
}

TEST_F(ScalarFunctionSqlTest, RegexpReplacementCapturesAndLiteralDollar) {
  EXPECT_EQ(
      Scalar(
          R"(SELECT REGEXP_REPLACE('abc123', '([a-z]+)([0-9]+)', r'\2-\1-$1'))"),
      Value("123-abc-$1"));
  EXPECT_EQ(Scalar(R"(SELECT REGEXP_REPLACE('x', '(x)', r'\19'))"),
            Value("x9"));
  EXPECT_TRUE(SqlFails(R"(SELECT REGEXP_REPLACE('x', '(x)', r'\2'))"));
}

TEST(FunctionCallAstTest, RegexpReplacementViewsPreserveValuesAndNulls) {
  struct Case {
    std::vector<Value> arguments;
    Value expected;
  };
  const std::vector<Case> cases{
      {{Value(std::string("a\0b", 3)), Value("(a)"), Value(R"(\1$)")},
       Value(std::string("a$\0b", 4))},
      {{Value(std::string("\xff"
                          "a\0",
                          3)),
        Value("a"), Value("A")},
       Value(std::string("\xff"
                         "A\0",
                         3))},
      {{Value("b"), Value("(a)?b"), Value(R"(\1X)")}, Value("X")},
      {{Value(""), Value(""), Value("x")}, Value("x")},
      {{Value(), Value("["), Value(R"(\9)")}, Value()},
      {{Value("a"), Value(), Value(R"(\9)")}, Value()},
      {{Value("a"), Value("["), Value()}, Value()}};
  for (int pass = 0; pass < 2; ++pass) {
    for (const auto& item : cases) {
      std::vector<Expression> args;
      args.reserve(item.arguments.size());
      for (const Value& value : item.arguments) {
        args.push_back(ConstantValueExp(value));
      }
      const auto call = FunctionCallExp("regexp_replace", std::move(args));
      ASSIGN_OR_ASSERT_FAIL(Value, actual, call->TryEvaluate(Row{}, Schema{}));
      EXPECT_EQ(actual, item.expected);
    }
  }
}

// The function evaluator's ParseCivilTime used to zero subsecond_nanos while
// folding a leap second into the next minute, unlike CAST and the comparison
// path which keep the fraction. The same literal then denoted two instants.
TEST_F(ScalarFunctionSqlTest, FractionalLeapSecondKeepsSubsecondInStringValue) {
  const Expression call = FunctionCallExp(
      "string", {ConstantValueExp(Value("2000-02-29 23:59:60.5+00")),
                 ConstantValueExp(Value("UTC"))});
  ASSIGN_OR_ASSERT_FAIL(Value, actual, call->TryEvaluate(Row{}, Schema{}));
  EXPECT_EQ(actual, Value("2000-03-01 00:00:00.500+00"));
}

TEST_F(ScalarFunctionSqlTest, RegexpNestedRepetitionRejected) {
  // Bug 70: std::regex's backtracking executor takes exponential time on
  // patterns that apply an unbounded quantifier to an already-repetitious
  // sub-expression (".++", "(a+)+", "a+{2,}*"); a fuzz probe hung >20min on
  // a 75-byte subject. Such patterns are rejected up front.
  EXPECT_TRUE(SqlFails("SELECT REGEXP_REPLACE('aaaaaaaaaa', '.++', 'x')"));
  EXPECT_TRUE(SqlFails("SELECT REGEXP_CONTAINS('aaaaaaaaaa', '(a+)+')"));
  EXPECT_TRUE(SqlFails("SELECT REGEXP_CONTAINS('aaaab', '(a+b?)+')"));
  EXPECT_TRUE(SqlFails("SELECT REGEXP_REPLACE('aaaaaaaaaa', 'a+{2,}*', 'x')"));
  EXPECT_TRUE(SqlFails("SELECT REGEXP_CONTAINS('aaaaaaaaaa', '((a+)b)+')"));

  // AST/constant-folding path rejects them as well.
  Row dummy_row;
  Schema dummy_schema;
  EXPECT_EQ(
      FunctionCallExp("regexp_replace", {ConstantValueExp(Value("aaaaaaaaaa")),
                                         ConstantValueExp(Value(".++")),
                                         ConstantValueExp(Value("x"))})
          ->TryEvaluate(dummy_row, dummy_schema)
          .GetStatus(),
      StatusCode::kInvalidArgument);

  // Bounded, non-nested, and lazily-modified quantifiers still work.
  EXPECT_EQ(Scalar("SELECT REGEXP_REPLACE('hello', 'l+', 'L')"), Value("heLo"));
  EXPECT_EQ(Scalar("SELECT REGEXP_CONTAINS('abab', '(ab)+')"), Value(true));
  EXPECT_EQ(Scalar("SELECT REGEXP_CONTAINS('aab', 'a{2,}b')"), Value(true));
  EXPECT_EQ(Scalar("SELECT REGEXP_CONTAINS('aab', 'a+?b')"), Value(true));
}

TEST(FunctionCallAstTest, StringDateRejectsOutOfRangeWithoutThrowing) {
  const Expression call = FunctionCallExp(
      "string", {ConstantValueExp(Value::DateFromDays(-2147483648LL))});
  const Row row;
  const Schema schema;
  EXPECT_EQ(call->TryEvaluate(row, schema).GetStatus(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(call->TryEvaluate(&row, schema, &row, schema).GetStatus(),
            StatusCode::kInvalidArgument);
}

TEST(FunctionCallAstTest, LengthDateRejectsOutOfRangeWithoutThrowing) {
  const Row row;
  const Schema schema;
  for (const char* name : {"length", "char_length", "character_length",
                           "byte_length", "octet_length"}) {
    const Expression call = FunctionCallExp(
        name, {ConstantValueExp(Value::DateFromDays(-2147483648LL))});
    EXPECT_EQ(call->TryEvaluate(row, schema).GetStatus(),
              StatusCode::kInvalidArgument)
        << name;
  }
}

TEST(FunctionCallAstTest, MathFunctionsAstParity) {
  Row dummy_row;
  Schema dummy_schema;

  auto eval = [&](const std::string& name, const std::vector<Value>& args) {
    std::vector<Expression> exprs;
    exprs.reserve(args.size());
    for (const auto& a : args) {
      exprs.push_back(ConstantValueExp(a));
    }
    const StatusOr<Value> result = FunctionCallExp(name, std::move(exprs))
                                       ->TryEvaluate(dummy_row, dummy_schema);
    // Callers unwrap with Value(), which aborts on an error Status. Check it
    // here so a regressed function is named in the failure instead.
    EXPECT_TRUE(result.HasValue()) << name << " -> " << result.GetStatus();
    return result;
  };

  EXPECT_EQ(eval("abs", {Value(int64_t{-5})}).Value(), Value(int64_t{5}));
  EXPECT_EQ(eval("sign", {Value(int64_t{-3})}).Value(), Value(int64_t{-1}));
  EXPECT_EQ(eval("sign", {Value(int64_t{0})}).Value(), Value(int64_t{0}));
  EXPECT_EQ(eval("sign", {Value(int64_t{3})}).Value(), Value(int64_t{1}));
  EXPECT_DOUBLE_EQ(eval("sqrt", {Value(16.0)}).Value().value.double_value, 4.0);
  EXPECT_DOUBLE_EQ(eval("cbrt", {Value(27.0)}).Value().value.double_value, 3.0);
  EXPECT_DOUBLE_EQ(eval("floor", {Value(2.7)}).Value().value.double_value, 2.0);
  EXPECT_DOUBLE_EQ(eval("ceil", {Value(2.1)}).Value().value.double_value, 3.0);
  EXPECT_DOUBLE_EQ(eval("round", {Value(2.5)}).Value().value.double_value, 3.0);
  EXPECT_DOUBLE_EQ(eval("trunc", {Value(2.7)}).Value().value.double_value, 2.0);
  EXPECT_DOUBLE_EQ(
      eval("pow", {Value(2.0), Value(3.0)}).Value().value.double_value, 8.0);
  EXPECT_DOUBLE_EQ(eval("ln", {Value(1.0)}).Value().value.double_value, 0.0);
  EXPECT_DOUBLE_EQ(eval("exp", {Value(0.0)}).Value().value.double_value, 1.0);
  EXPECT_DOUBLE_EQ(eval("sin", {Value(0.0)}).Value().value.double_value, 0.0);
  EXPECT_DOUBLE_EQ(eval("cos", {Value(0.0)}).Value().value.double_value, 1.0);
  EXPECT_DOUBLE_EQ(eval("tan", {Value(0.0)}).Value().value.double_value, 0.0);
  EXPECT_DOUBLE_EQ(eval("asin", {Value(0.0)}).Value().value.double_value, 0.0);
  EXPECT_DOUBLE_EQ(eval("acos", {Value(1.0)}).Value().value.double_value, 0.0);
  EXPECT_DOUBLE_EQ(eval("atan", {Value(0.0)}).Value().value.double_value, 0.0);
  EXPECT_DOUBLE_EQ(
      eval("atan2", {Value(0.0), Value(1.0)}).Value().value.double_value, 0.0);
  EXPECT_DOUBLE_EQ(eval("cosh", {Value(0.0)}).Value().value.double_value, 1.0);
  EXPECT_DOUBLE_EQ(eval("sinh", {Value(0.0)}).Value().value.double_value, 0.0);
  EXPECT_DOUBLE_EQ(eval("tanh", {Value(0.0)}).Value().value.double_value, 0.0);
  EXPECT_DOUBLE_EQ(eval("radians", {Value(180.0)}).Value().value.double_value,
                   M_PI);
  EXPECT_DOUBLE_EQ(eval("degrees", {Value(M_PI)}).Value().value.double_value,
                   180.0);
  EXPECT_DOUBLE_EQ(eval("pi", {}).Value().value.double_value, M_PI);
  EXPECT_EQ(eval("mod", {Value(int64_t{10}), Value(int64_t{3})}).Value(),
            Value(int64_t{1}));
  EXPECT_EQ(eval("div", {Value(int64_t{10}), Value(int64_t{3})}).Value(),
            Value(int64_t{3}));
  EXPECT_EQ(eval("ieee_divide", {Value(1.0), Value(2.0)}).Value(), Value(0.5));
  EXPECT_DOUBLE_EQ(
      eval("safe_divide", {Value(8.0), Value(2.0)}).Value().value.double_value,
      4.0);
}

TEST(FunctionCallAstTest, TypeSafetyAndDomainErrors) {
  Row dummy_row;
  Schema dummy_schema;

  auto eval = [&](const std::string& name, const std::vector<Value>& args) {
    std::vector<Expression> exprs;
    exprs.reserve(args.size());
    for (const auto& a : args) {
      exprs.push_back(ConstantValueExp(a));
    }
    return FunctionCallExp(name, std::move(exprs))
        ->TryEvaluate(dummy_row, dummy_schema);
  };

  // Rejection of non-numeric arguments (prevent union corruption)
  EXPECT_EQ(eval("sqrt", {Value("not_a_number")}).GetStatus(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(eval("cbrt", {Value("text")}).GetStatus(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(eval("ln", {Value("text")}).GetStatus(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(eval("log", {Value("text")}).GetStatus(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(eval("cos", {Value("text")}).GetStatus(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(eval("sin", {Value("text")}).GetStatus(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(eval("tan", {Value("text")}).GetStatus(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(eval("acos", {Value("text")}).GetStatus(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(eval("asin", {Value("text")}).GetStatus(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(eval("atan", {Value("text")}).GetStatus(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(eval("atan2", {Value("text"), Value(1.0)}).GetStatus(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(eval("atan2", {Value(1.0), Value("text")}).GetStatus(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(eval("pow", {Value("text"), Value(2.0)}).GetStatus(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(eval("pow", {Value(2.0), Value("text")}).GetStatus(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(eval("ceil", {Value("text")}).GetStatus(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(eval("floor", {Value("text")}).GetStatus(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(eval("round", {Value("text")}).GetStatus(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(eval("trunc", {Value("text")}).GetStatus(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(eval("div", {Value("text"), Value(2)}).GetStatus(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(eval("ieee_divide", {Value("text"), Value(2.0)}).GetStatus(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(eval("safe_divide", {Value("text"), Value(2.0)}).GetStatus(),
            StatusCode::kInvalidArgument);

  // Domain error validation
  EXPECT_EQ(eval("sqrt", {Value(-1.0)}).GetStatus(),
            StatusCode::kInvalidArgument);
  // GoogleSQL LN errors on x <= 0 (SAFE_LN returns NULL); see T3885.
  // LOG(x) is a synonym of LN(x), and LOG(x, base) requires x > 0,
  // base > 0 and base != 1 (T3149, T3892).
  EXPECT_EQ(eval("ln", {Value(0.0)}).GetStatus(), StatusCode::kInvalidArgument);
  EXPECT_EQ(eval("ln", {Value(-5.0)}).GetStatus(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(eval("log", {Value(0.0)}).GetStatus(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(eval("log", {Value(-5.0)}).GetStatus(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(eval("log", {Value(10.0), Value(0.0)}).GetStatus(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(eval("log", {Value(10.0), Value(-2.0)}).GetStatus(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(eval("log", {Value(-1.0), Value(2.0)}).GetStatus(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(eval("log10", {Value(0.0)}).GetStatus(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(eval("log10", {Value(-5.0)}).GetStatus(),
            StatusCode::kInvalidArgument);
  // Base 1 divides by log(1) == 0: a GoogleSQL domain error, not +-inf.
  EXPECT_EQ(eval("log", {Value(10.0), Value(1.0)}).GetStatus(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(eval("acos", {Value(2.0)}).GetStatus(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(eval("acos", {Value(-2.0)}).GetStatus(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(eval("asin", {Value(2.0)}).GetStatus(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(eval("asin", {Value(-2.0)}).GetStatus(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(eval("div", {Value(int64_t{10}), Value(int64_t{0})}).GetStatus(),
            StatusCode::kIsInfinity);
  EXPECT_EQ(eval("div", {Value(std::numeric_limits<int64_t>::min()),
                         Value(int64_t{-1})})
                .GetStatus(),
            StatusCode::kIsInfinity);
  EXPECT_EQ(
      eval("div", {Value(std::numeric_limits<double>::quiet_NaN()), Value(2.0)})
          .GetStatus(),
      StatusCode::kIsInfinity);
  EXPECT_EQ(
      eval("div", {Value(1.0), Value(std::numeric_limits<double>::quiet_NaN())})
          .GetStatus(),
      StatusCode::kIsInfinity);
  EXPECT_EQ(
      eval("div", {Value(std::numeric_limits<double>::infinity()), Value(2.0)})
          .GetStatus(),
      StatusCode::kIsInfinity);
  EXPECT_EQ(eval("pow", {Value(-1.0), Value(0.5)}).GetStatus(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(eval("pow", {Value(0.0), Value(-1.0)}).GetStatus(),
            StatusCode::kIsInfinity);
  EXPECT_EQ(eval("pow", {Value(2.0), Value(1024.0)}).GetStatus(),
            StatusCode::kIsInfinity);
  EXPECT_EQ(eval("power", {Value(-1.0), Value(0.5)}).GetStatus(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(eval("exp", {Value(1000.0)}).GetStatus(), StatusCode::kIsInfinity);
  EXPECT_EQ(eval("cosh", {Value(1000.0)}).GetStatus(), StatusCode::kIsInfinity);
  EXPECT_EQ(eval("sinh", {Value(1000.0)}).GetStatus(), StatusCode::kIsInfinity);
}

TEST(FunctionCallAstTest, FoldMathFunctions) {
  Expression pow_expr = FunctionCallExp(
      "pow", {ConstantValueExp(Value(2.0)), ConstantValueExp(Value(3.0))});
  Expression rewritten_pow =
      ExpressionRewriter(ExpressionRuleSet::Default()).Rewrite(pow_expr);
  ASSERT_EQ(rewritten_pow->Type(), TypeTag::kConstantValue);
  EXPECT_DOUBLE_EQ(
      rewritten_pow->AsConstantValue().GetValue().value.double_value, 8.0);

  Expression sqrt_expr =
      FunctionCallExp("sqrt", {ConstantValueExp(Value(16.0))});
  Expression rewritten_sqrt =
      ExpressionRewriter(ExpressionRuleSet::Default()).Rewrite(sqrt_expr);
  ASSERT_EQ(rewritten_sqrt->Type(), TypeTag::kConstantValue);
  EXPECT_DOUBLE_EQ(
      rewritten_sqrt->AsConstantValue().GetValue().value.double_value, 4.0);

  Expression ceil_expr =
      FunctionCallExp("ceil", {ConstantValueExp(Value(2.1))});
  Expression rewritten_ceil =
      ExpressionRewriter(ExpressionRuleSet::Default()).Rewrite(ceil_expr);
  ASSERT_EQ(rewritten_ceil->Type(), TypeTag::kConstantValue);
  EXPECT_DOUBLE_EQ(
      rewritten_ceil->AsConstantValue().GetValue().value.double_value, 3.0);
}

TEST(FunctionCallAstTest, ByteStringProducersKeepTheirBranchType) {
  const Schema schema;
  const auto bytes = ConstantValueExp(Value::Bytes(std::string("x\0", 2)));
  const auto repeat =
      FunctionCallExp("repeat", {bytes, ConstantValueExp(Value(2))});
  const auto concat = FunctionCallExp("concat", {bytes, bytes});

  for (const auto& expr : {repeat, concat}) {
    const auto branch = FunctionCallExp("coalesce", {expr, bytes});
    auto result = branch->TryEvaluate(Row{}, schema);

    ASSERT_TRUE(result.HasValue());
    EXPECT_EQ(result.Value(), Value::Bytes(std::string("x\0x\0", 4)));
    EXPECT_EQ(result.Value().type, ValueType::kBytes);
    EXPECT_EQ(branch->ResultType(schema).GetType(), TypeTag::kBytes);
    EXPECT_EQ(branch->ResultType(schema, schema).GetType(), TypeTag::kBytes);
  }
}

TEST(FunctionCallAstTest, DivInfersExactQuotient) {
  Schema schema;
  const auto n = ConstantValueExp(Value::Numeric(Numeric128::FromInt64(7, 2)));
  const auto i = ConstantValueExp(Value(2));
  const auto d = ConstantValueExp(Value(1.5));

  for (const auto& expr :
       {FunctionCallExp("div", {n, i}), FunctionCallExp("div", {i, n}),
        FunctionCallExp("div", {n, n})}) {
    EXPECT_EQ(expr->ResultType(schema).GetType(), TypeTag::kNumeric);
    EXPECT_EQ(expr->ResultType(schema, schema).GetType(), TypeTag::kNumeric);
    EXPECT_TRUE(expr->Evaluate(Row{}, schema).IsNumeric());
  }
  for (const auto& rhs : {i, d})
    EXPECT_EQ(FunctionCallExp("div", {i, rhs})->ResultType(schema).GetType(),
              TypeTag::kBigInt);
}

TEST(FunctionCallAstTest, ResultTypeMixedNumeric) {
  Schema dummy_schema;
  Expression safe_add_int = FunctionCallExp(
      "safe_add", {ConstantValueExp(Value(1)), ConstantValueExp(Value(2))});
  EXPECT_EQ(safe_add_int->ResultType(dummy_schema).GetType(), TypeTag::kBigInt);
  EXPECT_EQ(safe_add_int->ResultType(dummy_schema, dummy_schema).GetType(),
            TypeTag::kBigInt);

  Expression safe_add_mixed = FunctionCallExp(
      "safe_add", {ConstantValueExp(Value(1)), ConstantValueExp(Value(2.5))});
  EXPECT_EQ(safe_add_mixed->ResultType(dummy_schema).GetType(),
            TypeTag::kDouble);
  EXPECT_EQ(safe_add_mixed->ResultType(dummy_schema, dummy_schema).GetType(),
            TypeTag::kDouble);

  Expression safe_sub_mixed = FunctionCallExp(
      "safe_subtract",
      {ConstantValueExp(Value(1)), ConstantValueExp(Value(2.5))});
  EXPECT_EQ(safe_sub_mixed->ResultType(dummy_schema).GetType(),
            TypeTag::kDouble);
  EXPECT_EQ(safe_sub_mixed->ResultType(dummy_schema, dummy_schema).GetType(),
            TypeTag::kDouble);

  Expression safe_mul_mixed = FunctionCallExp(
      "safe_multiply",
      {ConstantValueExp(Value(1)), ConstantValueExp(Value(2.5))});
  EXPECT_EQ(safe_mul_mixed->ResultType(dummy_schema).GetType(),
            TypeTag::kDouble);
  EXPECT_EQ(safe_mul_mixed->ResultType(dummy_schema, dummy_schema).GetType(),
            TypeTag::kDouble);

  Expression mod_int = FunctionCallExp(
      "mod", {ConstantValueExp(Value(5)), ConstantValueExp(Value(2))});
  EXPECT_EQ(mod_int->ResultType(dummy_schema).GetType(), TypeTag::kBigInt);
  EXPECT_EQ(mod_int->ResultType(dummy_schema, dummy_schema).GetType(),
            TypeTag::kBigInt);

  Expression mod_mixed1 = FunctionCallExp(
      "mod", {ConstantValueExp(Value(5)), ConstantValueExp(Value(2.5))});
  EXPECT_EQ(mod_mixed1->ResultType(dummy_schema).GetType(), TypeTag::kDouble);
  EXPECT_EQ(mod_mixed1->ResultType(dummy_schema, dummy_schema).GetType(),
            TypeTag::kDouble);

  Expression mod_mixed2 = FunctionCallExp(
      "mod", {ConstantValueExp(Value(5.5)), ConstantValueExp(Value(2))});
  EXPECT_EQ(mod_mixed2->ResultType(dummy_schema).GetType(), TypeTag::kDouble);
  EXPECT_EQ(mod_mixed2->ResultType(dummy_schema, dummy_schema).GetType(),
            TypeTag::kDouble);
}

// IF/IFERROR normalize an int64 branch to double when any other branch is
// double (NormalizeIfBranch). Their declared ResultType must report that same
// promoted type, otherwise a typed ColumnVector sees a DOUBLE value appended
// to a column declared INT64.
TEST(FunctionCallAstTest, IfResultTypeMatchesRuntimePromotion) {
  Schema dummy_schema;
  Row dummy_row;
  const Expression bigint = ConstantValueExp(Value(int64_t{1}));
  const Expression dbl = ConstantValueExp(Value(2.5));
  const Expression yes = ConstantValueExp(Value(true));
  const Expression no = ConstantValueExp(Value(false));

  // The untaken double ELSE branch still forces promotion to DOUBLE.
  Expression if_promote = FunctionCallExp("if", {yes, bigint, dbl});
  EXPECT_EQ(if_promote->ResultType(dummy_schema).GetType(), TypeTag::kDouble);
  EXPECT_EQ(if_promote->ResultType(dummy_schema, dummy_schema).GetType(),
            TypeTag::kDouble);
  EXPECT_EQ(if_promote->Evaluate(dummy_row, dummy_schema).type,
            ValueType::kDouble);

  // With a false condition, the double ELSE branch is taken and the untaken
  // int64 THEN branch keeps the unified DOUBLE type.
  Expression if_false = FunctionCallExp("if", {no, bigint, dbl});
  EXPECT_EQ(if_false->ResultType(dummy_schema).GetType(), TypeTag::kDouble);
  EXPECT_EQ(if_false->ResultType(dummy_schema, dummy_schema).GetType(),
            TypeTag::kDouble);
  EXPECT_EQ(if_false->Evaluate(dummy_row, dummy_schema).type,
            ValueType::kDouble);

  Expression if_same = FunctionCallExp("if", {yes, bigint, bigint});
  EXPECT_EQ(if_same->ResultType(dummy_schema).GetType(), TypeTag::kBigInt);
  EXPECT_EQ(if_same->ResultType(dummy_schema, dummy_schema).GetType(),
            TypeTag::kBigInt);
  EXPECT_EQ(if_same->Evaluate(dummy_row, dummy_schema).type, ValueType::kInt64);

  // IFERROR's fallback participates in the promotion even when the primary
  // succeeds, because the promotion is decided from static branch types.
  Expression iferror_promote = FunctionCallExp("iferror", {bigint, dbl});
  EXPECT_EQ(iferror_promote->ResultType(dummy_schema).GetType(),
            TypeTag::kDouble);
  EXPECT_EQ(iferror_promote->ResultType(dummy_schema, dummy_schema).GetType(),
            TypeTag::kDouble);

  // NULLIFERROR never evaluates its second argument, so it keeps arg0's type.
  Expression nulliferror = FunctionCallExp("nulliferror", {bigint, dbl});
  EXPECT_EQ(nulliferror->ResultType(dummy_schema).GetType(), TypeTag::kBigInt);
  EXPECT_EQ(nulliferror->ResultType(dummy_schema, dummy_schema).GetType(),
            TypeTag::kBigInt);
}

TEST(FunctionCallAstTest, StringScalarParity) {
  Row dummy_row;
  Schema dummy_schema;

  // ascii / unicode
  auto ascii_val = FunctionCallExp("ascii", {ConstantValueExp(Value("ABC"))})
                       ->Evaluate(dummy_row, dummy_schema);
  EXPECT_EQ(ascii_val, Value(int64_t{65}));

  auto unicode_val = FunctionCallExp("unicode", {ConstantValueExp(Value("€"))})
                         ->Evaluate(dummy_row, dummy_schema);
  EXPECT_EQ(unicode_val, Value(int64_t{8364}));

  // chr
  auto chr_val = FunctionCallExp("chr", {ConstantValueExp(Value(int64_t{65}))})
                     ->Evaluate(dummy_row, dummy_schema);
  EXPECT_EQ(chr_val, Value("A"));

  // reverse / byte_reverse
  auto rev_val = FunctionCallExp("reverse", {ConstantValueExp(Value("hello"))})
                     ->Evaluate(dummy_row, dummy_schema);
  EXPECT_EQ(rev_val, Value("olleh"));

  // repeat
  auto rep_val =
      FunctionCallExp("repeat", {ConstantValueExp(Value("ab")),
                                 ConstantValueExp(Value(int64_t{3}))})
          ->Evaluate(dummy_row, dummy_schema);
  EXPECT_EQ(rep_val, Value("ababab"));

  // initcap
  auto init_val =
      FunctionCallExp("initcap", {ConstantValueExp(Value("hello world"))})
          ->Evaluate(dummy_row, dummy_schema);
  EXPECT_EQ(init_val, Value("Hello World"));
  EXPECT_EQ(FunctionCallExp("initcap", {ConstantValueExp(Value("o'brien a=b"))})
                ->Evaluate(dummy_row, dummy_schema),
            Value("O'brien A=b"));
  EXPECT_EQ(FunctionCallExp("initcap", {ConstantValueExp(Value("foo`bar-baz"))})
                ->Evaluate(dummy_row, dummy_schema),
            Value("Foo`bar-Baz"));

  // soundex skips leading non-alpha characters
  EXPECT_EQ(FunctionCallExp("soundex", {ConstantValueExp(Value("123Robert"))})
                ->Evaluate(dummy_row, dummy_schema),
            Value("R163"));
  EXPECT_EQ(FunctionCallExp("soundex", {ConstantValueExp(Value("---abc"))})
                ->Evaluate(dummy_row, dummy_schema),
            Value("A120"));
  EXPECT_EQ(FunctionCallExp("soundex", {ConstantValueExp(Value("12345"))})
                ->Evaluate(dummy_row, dummy_schema),
            Value(""));

  // translate
  auto trans_val =
      FunctionCallExp("translate", {ConstantValueExp(Value("12345")),
                                    ConstantValueExp(Value("135")),
                                    ConstantValueExp(Value("abc"))})
          ->Evaluate(dummy_row, dummy_schema);
  EXPECT_EQ(trans_val, Value("a2b4c"));

  // lpad / rpad
  auto lpad_val = FunctionCallExp("lpad", {ConstantValueExp(Value("hi")),
                                           ConstantValueExp(Value(int64_t{5})),
                                           ConstantValueExp(Value("*"))})
                      ->Evaluate(dummy_row, dummy_schema);
  EXPECT_EQ(lpad_val, Value("***hi"));

  auto rpad_val = FunctionCallExp("rpad", {ConstantValueExp(Value("hi")),
                                           ConstantValueExp(Value(int64_t{5})),
                                           ConstantValueExp(Value("*"))})
                      ->Evaluate(dummy_row, dummy_schema);
  EXPECT_EQ(rpad_val, Value("hi***"));

  // left / right
  auto left_val = FunctionCallExp("left", {ConstantValueExp(Value("hello")),
                                           ConstantValueExp(Value(int64_t{2}))})
                      ->Evaluate(dummy_row, dummy_schema);
  EXPECT_EQ(left_val, Value("he"));

  auto right_val =
      FunctionCallExp("right", {ConstantValueExp(Value("hello")),
                                ConstantValueExp(Value(int64_t{2}))})
          ->Evaluate(dummy_row, dummy_schema);
  EXPECT_EQ(right_val, Value("lo"));

  // regexp_contains / regexp_replace
  auto re_val = FunctionCallExp("regexp_contains",
                                {ConstantValueExp(Value("hello world")),
                                 ConstantValueExp(Value("world"))})
                    ->Evaluate(dummy_row, dummy_schema);
  EXPECT_EQ(re_val, Value(true));

  auto rep_re_val =
      FunctionCallExp("regexp_replace", {ConstantValueExp(Value("hello 123")),
                                         ConstantValueExp(Value("[0-9]+")),
                                         ConstantValueExp(Value("world"))})
          ->Evaluate(dummy_row, dummy_schema);
  EXPECT_EQ(rep_re_val, Value("hello world"));
}

TEST(FunctionCallTest, UnsignedInt64_MathematicalFunctions) {
  Row dummy_row;
  Schema dummy_schema;
  const Value umax =
      Value(static_cast<int64_t>(std::numeric_limits<uint64_t>::max()))
          .WithUnsigned();
  const Value u0 = Value(int64_t{0}).WithUnsigned();
  const Value u10 = Value(int64_t{10}).WithUnsigned();

  // ABS
  auto abs_res = FunctionCallExp("abs", {ConstantValueExp(umax)})
                     ->Evaluate(dummy_row, dummy_schema);
  EXPECT_TRUE(abs_res.IsUnsigned());
  EXPECT_EQ(abs_res, umax);

  // SIGN
  auto sign_umax = FunctionCallExp("sign", {ConstantValueExp(umax)})
                       ->Evaluate(dummy_row, dummy_schema);
  EXPECT_EQ(sign_umax, Value(int64_t{1}));

  auto sign_u0 = FunctionCallExp("sign", {ConstantValueExp(u0)})
                     ->Evaluate(dummy_row, dummy_schema);
  EXPECT_EQ(sign_u0, Value(int64_t{0}));

  // MOD
  auto mod_res =
      FunctionCallExp("mod", {ConstantValueExp(umax), ConstantValueExp(u10)})
          ->Evaluate(dummy_row, dummy_schema);
  EXPECT_TRUE(mod_res.IsUnsigned());
  EXPECT_EQ(static_cast<uint64_t>(mod_res.value.int_value), 5ULL);

  // DIV
  auto div_res =
      FunctionCallExp("div",
                      {ConstantValueExp(umax),
                       ConstantValueExp(Value(int64_t{2}).WithUnsigned())})
          ->Evaluate(dummy_row, dummy_schema);
  EXPECT_TRUE(div_res.IsUnsigned());
  EXPECT_EQ(static_cast<uint64_t>(div_res.value.int_value),
            9223372036854775807ULL);

  // GREATEST / LEAST
  auto greatest_res =
      FunctionCallExp("greatest", {ConstantValueExp(Value(int64_t{100})),
                                   ConstantValueExp(umax)})
          ->Evaluate(dummy_row, dummy_schema);
  EXPECT_TRUE(greatest_res.IsUnsigned());
  EXPECT_EQ(greatest_res, umax);

  auto least_res =
      FunctionCallExp("least", {ConstantValueExp(Value(int64_t{100})),
                                ConstantValueExp(umax)})
          ->Evaluate(dummy_row, dummy_schema);
  EXPECT_EQ(least_res, Value(int64_t{100}));

  // SQRT on large unsigned value (converted to positive double, not negative)
  auto sqrt_res = FunctionCallExp("sqrt", {ConstantValueExp(umax)})
                      ->Evaluate(dummy_row, dummy_schema);
  EXPECT_EQ(sqrt_res.type, ValueType::kDouble);
  EXPECT_GT(sqrt_res.value.double_value, 4000000000.0);

  // SAFE_ADD / SAFE_SUBTRACT / SAFE_MULTIPLY / SAFE_NEGATE
  auto safe_add_overflow =
      FunctionCallExp("safe_add",
                      {ConstantValueExp(umax),
                       ConstantValueExp(Value(int64_t{1}).WithUnsigned())})
          ->Evaluate(dummy_row, dummy_schema);
  EXPECT_TRUE(safe_add_overflow.IsNull());

  auto safe_add_ok = FunctionCallExp("safe_add", {ConstantValueExp(umax - u10),
                                                  ConstantValueExp(u10)})
                         ->Evaluate(dummy_row, dummy_schema);
  EXPECT_TRUE(safe_add_ok.IsUnsigned());
  EXPECT_EQ(safe_add_ok, umax);

  auto safe_sub_overflow =
      FunctionCallExp("safe_subtract",
                      {ConstantValueExp(u0),
                       ConstantValueExp(Value(int64_t{1}).WithUnsigned())})
          ->Evaluate(dummy_row, dummy_schema);
  EXPECT_TRUE(safe_sub_overflow.IsNull());

  auto safe_mul_overflow =
      FunctionCallExp("safe_multiply",
                      {ConstantValueExp(umax),
                       ConstantValueExp(Value(int64_t{2}).WithUnsigned())})
          ->Evaluate(dummy_row, dummy_schema);
  EXPECT_TRUE(safe_mul_overflow.IsNull());

  auto safe_neg_umax = FunctionCallExp("safe_negate", {ConstantValueExp(umax)})
                           ->Evaluate(dummy_row, dummy_schema);
  EXPECT_TRUE(safe_neg_umax.IsNull());

  auto safe_neg_u0 = FunctionCallExp("safe_negate", {ConstantValueExp(u0)})
                         ->Evaluate(dummy_row, dummy_schema);
  EXPECT_TRUE(safe_neg_u0.IsUnsigned());
  EXPECT_EQ(safe_neg_u0, u0);

  // FORMAT
  auto fmt_res = FunctionCallExp("format", {ConstantValueExp(Value("%u")),
                                            ConstantValueExp(umax)})
                     ->Evaluate(dummy_row, dummy_schema);
  EXPECT_EQ(fmt_res, Value("18446744073709551615"));

  auto fmt_t_res = FunctionCallExp("format", {ConstantValueExp(Value("%T")),
                                              ConstantValueExp(umax)})
                       ->Evaluate(dummy_row, dummy_schema);
  EXPECT_EQ(fmt_t_res, Value("18446744073709551615"));

  // ROUND / TRUNC
  auto round_res =
      FunctionCallExp("round", {ConstantValueExp(umax),
                                ConstantValueExp(Value(int64_t{0}))})
          ->Evaluate(dummy_row, dummy_schema);
  EXPECT_TRUE(round_res.IsUnsigned());
  EXPECT_EQ(round_res, umax);

  auto trunc_res =
      FunctionCallExp("trunc", {ConstantValueExp(umax),
                                ConstantValueExp(Value(int64_t{0}))})
          ->Evaluate(dummy_row, dummy_schema);
  EXPECT_TRUE(trunc_res.IsUnsigned());
  EXPECT_EQ(trunc_res, umax);
}

TEST(FunctionCallTest, RoundAcceptsMinimumSignedPrecision) {
  const Value precision(std::numeric_limits<int64_t>::min());
  for (const auto& input :
       {Value(int64_t{123}), Value(int64_t{-1}).WithUnsigned()}) {
    const auto rounded = FunctionCallExp("round", {ConstantValueExp(input),
                                                   ConstantValueExp(precision)})
                             ->TryEvaluate(Row(), Schema());
    ASSERT_TRUE(rounded.HasValue());
    EXPECT_EQ(rounded.Value().AsInt64(), 0);
    EXPECT_EQ(rounded.Value().IsUnsigned(), input.IsUnsigned());
  }
}

TEST_F(ScalarFunctionSqlTest, RoundMinimumPrecisionMatchesScalarEvaluator) {
  EXPECT_EQ(Scalar("SELECT ROUND(123, -9223372036854775807-1)"), Value(0));
  EXPECT_EQ(Scalar("SELECT ROUND(CAST(123 AS UINT64), -9223372036854775807-1)"),
            Value(0).WithUnsigned());
}

TEST(FunctionCallTest, CurrentUserIsStableWhenEnvironmentChanges) {
  const auto initial_user = ExecuteFunction("current_user", {});
  ASSERT_TRUE(initial_user.HasValue());
  std::vector<std::pair<const char*, std::optional<std::string>>> saved;
  const UnwindGuard restore([&] {
    for (const auto& [key, value] : saved) {
      if (value) {
        EXPECT_EQ(platform::SetEnv(key, value->c_str(), 1), 0);
      } else {
        EXPECT_EQ(platform::UnsetEnv(key), 0);
      }
    }
  });
  for (const char* key : {"USER", "LOGNAME"}) {
    const char* old = ::tinylamb::platform::GetEnv(key);
    saved.emplace_back(
        key, (old != nullptr) ? std::optional<std::string>(old) : std::nullopt);
    ASSERT_EQ(platform::SetEnv(key, "", 1), 0);
  }
  const auto user = ExecuteFunction("current_user", {});
  ASSERT_TRUE(user.HasValue());
  EXPECT_EQ(user.Value(), initial_user.Value());
}

TEST(FunctionCallTest, GenerateArrayKeepsExactIntegerBounds) {
  for (const int64_t start :
       {INT64_MIN, int64_t{9007199254740993}, INT64_MAX - 2}) {
    SCOPED_TRACE(start);
    const auto result =
        ExecuteFunction("generate_array", {Value(start), Value(start + 2)});
    ASSERT_TRUE(result.HasValue()) << result.GetStatus();
    EXPECT_EQ(result.Value().ArrayElementSqlType(), "INT64");
    EXPECT_EQ(
        result.Value().ArrayElements(),
        (std::vector<Value>{Value(start), Value(start + 1), Value(start + 2)}));
  }
  const Value high = Value(-1).WithUnsigned();
  const auto unsigned_result =
      ExecuteFunction("generate_array", {Value(-3).WithUnsigned(), high});
  ASSERT_TRUE(unsigned_result.HasValue());
  EXPECT_EQ(unsigned_result.Value().ArrayElementSqlType(), "UINT64");
  EXPECT_EQ(unsigned_result.Value().ArrayElements(),
            (std::vector<Value>{Value(-3).WithUnsigned(),
                                Value(-2).WithUnsigned(), high}));
  const auto descending = ExecuteFunction(
      "generate_array", {high, Value(-3).WithUnsigned(), Value(-1)});
  ASSERT_TRUE(descending.HasValue());
  EXPECT_EQ(descending.Value().ArrayElements(),
            (std::vector<Value>{high, Value(-2).WithUnsigned(),
                                Value(-3).WithUnsigned()}));
}

TEST(FunctionCallTest, RoundAndTruncTreatLargeUnsignedDigitsAsPositive) {
  const Value digits = Value(int64_t{-1}).WithUnsigned();
  for (const char* name : {"round", "trunc", "truncate"}) {
    const auto floating = ExecuteFunction(name, {Value(1.5), digits});
    ASSERT_TRUE(floating.HasValue()) << name;
    EXPECT_EQ(floating.Value(), Value(1.5)) << name;
    const auto integer = ExecuteFunction(name, {Value(123), digits});
    ASSERT_TRUE(integer.HasValue()) << name;
    EXPECT_EQ(integer.Value(), Value(123)) << name;
  }
}

TEST(FunctionCallTest, Float64RoundAndTruncAtHighPrecisionDigits) {
  for (const char* name : {"round", "trunc", "truncate"}) {
    const auto r309 =
        ExecuteFunction(name, {Value(3.001e-308), Value(int64_t{309})});
    ASSERT_TRUE(r309.HasValue()) << name;
    EXPECT_EQ(r309.Value().value.double_value, 3.0e-308) << name;

    const auto neg309 =
        ExecuteFunction(name, {Value(-3.001e-308), Value(int64_t{309})});
    ASSERT_TRUE(neg309.HasValue()) << name;
    EXPECT_EQ(neg309.Value().value.double_value, -3.0e-308) << name;

    const auto r311 =
        ExecuteFunction(name, {Value(3.001e-308), Value(int64_t{311})});
    ASSERT_TRUE(r311.HasValue()) << name;
    EXPECT_EQ(r311.Value().value.double_value, 3.001e-308) << name;

    const auto sub323 =
        ExecuteFunction(name, {Value(5e-324), Value(int64_t{323})});
    ASSERT_TRUE(sub323.HasValue()) << name;
    EXPECT_EQ(sub323.Value().value.double_value, 0.0) << name;
  }

  const auto sub324_round =
      ExecuteFunction("round", {Value(5e-324), Value(int64_t{324})});
  ASSERT_TRUE(sub324_round.HasValue());
  EXPECT_EQ(sub324_round.Value().value.double_value, 5e-324);

  // Finite digits where val * 10^digits would double-round in double
  // arithmetic: 10^-18 < 0.5 ULP of 1.3599999999999999, so both ROUND and
  // TRUNC must preserve the input bit-for-bit.
  for (const char* name : {"round", "trunc", "truncate"}) {
    const auto r18 =
        ExecuteFunction(name, {Value(1.3599999999999999), Value(int64_t{18})});
    ASSERT_TRUE(r18.HasValue()) << name;
    EXPECT_EQ(r18.Value().value.double_value, 1.3599999999999999) << name;
  }

  const auto r15_round =
      ExecuteFunction("round", {Value(1.3599999999999999), Value(int64_t{15})});
  ASSERT_TRUE(r15_round.HasValue());
  EXPECT_EQ(r15_round.Value().value.double_value, 1.36);

  const auto r15_trunc =
      ExecuteFunction("trunc", {Value(1.3599999999999999), Value(int64_t{15})});
  ASSERT_TRUE(r15_trunc.HasValue());
  EXPECT_EQ(r15_trunc.Value().value.double_value, 1.359999999999999);

  // Near-1 boundary: 1 - 2^-53 has ULP 2^-53; at digits=16, ROUND keeps the
  // value while TRUNC steps down by one ULP.
  const double one_minus_eps = std::nextafter(1.0, 0.0);
  const auto eps_round =
      ExecuteFunction("round", {Value(one_minus_eps), Value(int64_t{16})});
  ASSERT_TRUE(eps_round.HasValue());
  EXPECT_EQ(eps_round.Value().value.double_value, one_minus_eps);

  const auto eps_trunc =
      ExecuteFunction("trunc", {Value(one_minus_eps), Value(int64_t{16})});
  ASSERT_TRUE(eps_trunc.HasValue());
  EXPECT_EQ(eps_trunc.Value().value.double_value,
            std::nextafter(one_minus_eps, 0.0));
}

TEST(FunctionCallTest, Float64RoundOverflowReturnsError) {
  const auto pos_ovf =
      ExecuteFunction("round", {Value(1.7e308), Value(int64_t{-308})});
  ASSERT_FALSE(pos_ovf.HasValue());
  EXPECT_EQ(pos_ovf.GetStatus().GetCode(), StatusCode::kIsInfinity);

  const auto neg_ovf =
      ExecuteFunction("round", {Value(-1.7e308), Value(int64_t{-308})});
  ASSERT_FALSE(neg_ovf.HasValue());
  EXPECT_EQ(neg_ovf.GetStatus().GetCode(), StatusCode::kIsInfinity);

  const auto max_ovf = ExecuteFunction(
      "round", {Value(1.7976931348623157e308), Value(int64_t{-307})});
  ASSERT_FALSE(max_ovf.HasValue());
  EXPECT_EQ(max_ovf.GetStatus().GetCode(), StatusCode::kIsInfinity);

  const auto trunc_ok =
      ExecuteFunction("trunc", {Value(1.7e308), Value(int64_t{-308})});
  ASSERT_TRUE(trunc_ok.HasValue());
  EXPECT_EQ(trunc_ok.Value().value.double_value, 1.0e308);

  const auto round_to_zero =
      ExecuteFunction("round", {Value(1.7e308), Value(int64_t{-309})});
  ASSERT_TRUE(round_to_zero.HasValue());
  EXPECT_EQ(round_to_zero.Value().value.double_value, 0.0);

  const auto inf_passthrough = ExecuteFunction(
      "round",
      {Value(std::numeric_limits<double>::infinity()), Value(int64_t{-308})});
  ASSERT_TRUE(inf_passthrough.HasValue());
  EXPECT_TRUE(std::isinf(inf_passthrough.Value().value.double_value));
}

TEST(FunctionCallTest, TimestampArrayHandlesHugeDaySteps) {
  const Value start("2020-01-01 00:00:00+00");
  const Value end("2021-01-01 00:00:00+00");
  const Value start_ts = Value::Timestamp(
      {.seconds = ParseDateDays("2020-01-01") * kSecondsPerDay});
  const Value end_ts = Value::Timestamp(
      {.seconds = ParseDateDays("2021-01-01") * kSecondsPerDay});
  const auto forward = ExecuteFunction(
      "generate_timestamp_array", {start, end, Value(int64_t{100000000000LL})});
  ASSERT_TRUE(forward.HasValue());
  ASSERT_EQ(forward.Value().ArrayElements().size(), 1U);
  EXPECT_EQ(forward.Value().ArrayElements()[0], start_ts);
  const auto backward =
      ExecuteFunction("generate_timestamp_array",
                      {end, start, Value(int64_t{-100000000000LL})});
  ASSERT_TRUE(backward.HasValue());
  ASSERT_EQ(backward.Value().ArrayElements().size(), 1U);
  EXPECT_EQ(backward.Value().ArrayElements()[0], end_ts);
}

TEST(FunctionCallTest, TimestampArrayRejectsExtremeDateEndpoints) {
  const Value epoch = Value::DateFromDays(0);
  for (int64_t days : {-106751991LL, -106751992LL, 106751992LL}) {
    // DateFromDays clamps. Exercise the function's checks on the payload
    // itself, including dates that fit in int64 but not in microseconds.
    Value endpoint = epoch;
    endpoint.value.int_value = days;
    const auto result =
        ExecuteFunction("generate_timestamp_array", {endpoint, epoch});
    ASSERT_FALSE(result.HasValue()) << days;
    EXPECT_EQ(result.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  }
}

TEST(FunctionCallTest, GenerateArrayDefaultStepAndNaNValidation) {
  for (const auto& args : {std::vector<Value>{Value(5), Value(1)},
                           std::vector<Value>{Value(5.0), Value(1.0)}}) {
    const auto result = ExecuteFunction("generate_array", args);
    ASSERT_TRUE(result.HasValue());
    EXPECT_TRUE(result.Value().ArrayElements().empty());
  }
  for (size_t position = 0; position < 3; ++position) {
    std::vector<Value> args{Value(1.0), Value(3.0), Value(1.0)};
    args[position] = Value(std::numeric_limits<double>::quiet_NaN());
    EXPECT_FALSE(ExecuteFunction("generate_array", args).HasValue());
  }
}

TEST(FunctionCallTest, GenerateArrayStopsBeforeSteppingOutsideIntegerRange) {
  const std::vector<std::vector<Value>> cases = {
      {Value(INT64_MAX - 1), Value(INT64_MAX), Value(2)},
      {Value(INT64_MIN + 1), Value(INT64_MIN), Value(-2)},
      {Value(-2).WithUnsigned(), Value(-1).WithUnsigned(), Value(2)},
      {Value(1).WithUnsigned(), Value(0).WithUnsigned(), Value(-2)},
      {Value(0), Value(INT64_MIN), Value(INT64_MIN)}};
  for (const auto& arguments : cases) {
    const auto result = ExecuteFunction("generate_array", arguments);
    ASSERT_TRUE(result.HasValue()) << result.GetStatus();
    std::vector<Value> expected{arguments[0]};
    if (arguments[2] == Value(INT64_MIN)) {
      expected.emplace_back(INT64_MIN);
    }
    EXPECT_EQ(result.Value().ArrayElements(), expected);
  }
}

TEST(FunctionCallTest, GenerateArray_AstEvaluation) {
  Row dummy_row;
  Schema dummy_schema;

  auto res1 =
      FunctionCallExp("generate_array", {ConstantValueExp(Value(int64_t{1})),
                                         ConstantValueExp(Value(int64_t{5}))})
          ->TryEvaluate(dummy_row, dummy_schema);
  ASSERT_TRUE(res1.HasValue());
  EXPECT_TRUE(res1.Value().IsArray());
  EXPECT_EQ(res1.Value().ArrayElementSqlType(), "INT64");
  EXPECT_EQ(res1.Value().ArrayElements().size(), 5U);
  EXPECT_EQ(res1.Value().ArrayElements()[0], Value(int64_t{1}));
  EXPECT_EQ(res1.Value().ArrayElements()[4], Value(int64_t{5}));

  auto res2 = FunctionCallExp("generate_array", {ConstantValueExp(Value(1.5)),
                                                 ConstantValueExp(Value(3.5)),
                                                 ConstantValueExp(Value(1.0))})
                  ->TryEvaluate(dummy_row, dummy_schema);
  ASSERT_TRUE(res2.HasValue());
  EXPECT_TRUE(res2.Value().IsArray());
  EXPECT_EQ(res2.Value().ArrayElementSqlType(), "DOUBLE");
  EXPECT_EQ(res2.Value().ArrayElements().size(), 3U);
  EXPECT_DOUBLE_EQ(res2.Value().ArrayElements()[0].value.double_value, 1.5);
  EXPECT_DOUBLE_EQ(res2.Value().ArrayElements()[2].value.double_value, 3.5);

  auto res3 =
      FunctionCallExp("generate_array", {ConstantValueExp(Value(int64_t{5})),
                                         ConstantValueExp(Value(int64_t{1})),
                                         ConstantValueExp(Value(int64_t{-1}))})
          ->TryEvaluate(dummy_row, dummy_schema);
  ASSERT_TRUE(res3.HasValue());
  EXPECT_EQ(res3.Value().ArrayElements().size(), 5U);
  EXPECT_EQ(res3.Value().ArrayElements()[0], Value(int64_t{5}));
  EXPECT_EQ(res3.Value().ArrayElements()[4], Value(int64_t{1}));

  auto res4 =
      FunctionCallExp("generate_array", {ConstantValueExp(Value(int64_t{5})),
                                         ConstantValueExp(Value(int64_t{1})),
                                         ConstantValueExp(Value(int64_t{1}))})
          ->TryEvaluate(dummy_row, dummy_schema);
  ASSERT_TRUE(res4.HasValue());
  EXPECT_TRUE(res4.Value().IsArray());
  EXPECT_EQ(res4.Value().ArrayElements().size(), 0U);
  EXPECT_EQ(res4.Value().ArrayElementSqlType(), "INT64");

  auto res_zero =
      FunctionCallExp("generate_array", {ConstantValueExp(Value(int64_t{1})),
                                         ConstantValueExp(Value(int64_t{5})),
                                         ConstantValueExp(Value(int64_t{0}))})
          ->TryEvaluate(dummy_row, dummy_schema);
  EXPECT_FALSE(res_zero.HasValue());
  EXPECT_EQ(res_zero.GetStatus(), Status::kInvalidArgument);

  auto res_non_num =
      FunctionCallExp("generate_array", {ConstantValueExp(Value("a")),
                                         ConstantValueExp(Value("b"))})
          ->TryEvaluate(dummy_row, dummy_schema);
  EXPECT_FALSE(res_non_num.HasValue());
  EXPECT_EQ(res_non_num.GetStatus(), Status::kInvalidArgument);

  auto res_null =
      FunctionCallExp("generate_array", {ConstantValueExp(Value()),
                                         ConstantValueExp(Value(int64_t{5}))})
          ->TryEvaluate(dummy_row, dummy_schema);
  ASSERT_TRUE(res_null.HasValue());
  EXPECT_TRUE(res_null.Value().IsNull());

  auto res_uint =
      FunctionCallExp("generate_array",
                      {ConstantValueExp(Value(int64_t{1}).WithUnsigned()),
                       ConstantValueExp(Value(int64_t{3}).WithUnsigned())})
          ->TryEvaluate(dummy_row, dummy_schema);
  ASSERT_TRUE(res_uint.HasValue());
  EXPECT_TRUE(res_uint.Value().IsArray());
  EXPECT_EQ(res_uint.Value().ArrayElementSqlType(), "UINT64");
  EXPECT_EQ(res_uint.Value().ArrayElements().size(), 3U);
  EXPECT_TRUE(res_uint.Value().ArrayElements()[0].IsUnsigned());
}

TEST(FunctionCallTest, GenerateDateArray_SafetyAndLimits) {
  Row dummy_row;
  Schema dummy_schema;

  auto res1 = FunctionCallExp("generate_date_array",
                              {ConstantValueExp(Value("2024-01-01")),
                               ConstantValueExp(Value("2024-01-03"))})
                  ->TryEvaluate(dummy_row, dummy_schema);
  ASSERT_TRUE(res1.HasValue());
  EXPECT_TRUE(res1.Value().IsArray());
  EXPECT_EQ(res1.Value().ArrayElementSqlType(), "DATE");
  EXPECT_EQ(res1.Value().ArrayElements().size(), 3U);

  auto res_inv = FunctionCallExp("generate_date_array",
                                 {ConstantValueExp(Value("not-a-date")),
                                  ConstantValueExp(Value("2024-01-03"))})
                     ->TryEvaluate(dummy_row, dummy_schema);
  EXPECT_FALSE(res_inv.HasValue());
  EXPECT_EQ(res_inv.GetStatus(), Status::kInvalidArgument);

  auto res_zero = FunctionCallExp("generate_date_array",
                                  {ConstantValueExp(Value("2024-01-01")),
                                   ConstantValueExp(Value("2024-01-03")),
                                   ConstantValueExp(Value(int64_t{0}))})
                      ->TryEvaluate(dummy_row, dummy_schema);
  EXPECT_FALSE(res_zero.HasValue());
  EXPECT_EQ(res_zero.GetStatus(), Status::kInvalidArgument);

  auto res_empty = FunctionCallExp("generate_date_array",
                                   {ConstantValueExp(Value("2024-01-03")),
                                    ConstantValueExp(Value("2024-01-01")),
                                    ConstantValueExp(Value(int64_t{1}))})
                       ->TryEvaluate(dummy_row, dummy_schema);
  ASSERT_TRUE(res_empty.HasValue());
  EXPECT_TRUE(res_empty.Value().IsArray());
  EXPECT_EQ(res_empty.Value().ArrayElements().size(), 0U);
}

TEST_F(ScalarFunctionSqlTest, GenerateArrayAndDateArraySql) {
  Value arr = Scalar("SELECT GENERATE_ARRAY(1, 3)");
  EXPECT_TRUE(arr.IsArray());
  EXPECT_EQ(arr.ArrayElementSqlType(), "INT64");
  EXPECT_EQ(arr.ArrayElements().size(), 3U);
  EXPECT_EQ(arr.ArrayElements()[0], Value(int64_t{1}));
  EXPECT_EQ(arr.ArrayElements()[2], Value(int64_t{3}));

  Value darr = Scalar("SELECT GENERATE_DATE_ARRAY('2024-01-01', '2024-01-03')");
  EXPECT_TRUE(darr.IsArray());
  EXPECT_EQ(darr.ArrayElementSqlType(), "DATE");
  EXPECT_EQ(darr.ArrayElements().size(), 3U);
}

TEST(FunctionCallTest, UnsignedMathAndScalarFunctions) {
  Row dummy_row;
  Schema dummy_schema;

  const uint64_t u_max = std::numeric_limits<uint64_t>::max();
  const Value u_max_val = Value(static_cast<int64_t>(u_max)).WithUnsigned();

  // ABS
  auto abs_res = FunctionCallExp("abs", {ConstantValueExp(u_max_val)})
                     ->TryEvaluate(dummy_row, dummy_schema);
  ASSERT_TRUE(abs_res.HasValue());
  EXPECT_TRUE(abs_res.Value().IsUnsigned());
  EXPECT_EQ(static_cast<uint64_t>(abs_res.Value().value.int_value), u_max);

  // SIGN
  auto sign_res = FunctionCallExp("sign", {ConstantValueExp(u_max_val)})
                      ->TryEvaluate(dummy_row, dummy_schema);
  ASSERT_TRUE(sign_res.HasValue());
  EXPECT_EQ(sign_res.Value(), Value(int64_t{1}));

  // MOD
  auto mod_res = FunctionCallExp("mod", {ConstantValueExp(u_max_val),
                                         ConstantValueExp(Value(int64_t{10}))})
                     ->TryEvaluate(dummy_row, dummy_schema);
  ASSERT_TRUE(mod_res.HasValue());
  EXPECT_TRUE(mod_res.Value().IsUnsigned());
  EXPECT_EQ(static_cast<uint64_t>(mod_res.Value().value.int_value), u_max % 10);

  // GREATEST / LEAST
  auto gr_res =
      FunctionCallExp("greatest", {ConstantValueExp(u_max_val),
                                   ConstantValueExp(Value(int64_t{0}))})
          ->TryEvaluate(dummy_row, dummy_schema);
  ASSERT_TRUE(gr_res.HasValue());
  EXPECT_TRUE(gr_res.Value().IsUnsigned());
  EXPECT_EQ(static_cast<uint64_t>(gr_res.Value().value.int_value), u_max);

  auto lt_res = FunctionCallExp("least", {ConstantValueExp(u_max_val),
                                          ConstantValueExp(Value(int64_t{10}))})
                    ->TryEvaluate(dummy_row, dummy_schema);
  ASSERT_TRUE(lt_res.HasValue());
  EXPECT_EQ(lt_res.Value(), Value(int64_t{10}));

  // Precision preservation for 64-bit integers > 2^53
  const int64_t large_a = 9007199254740993LL;
  const int64_t large_b = 9007199254740992LL;
  auto gr_large =
      FunctionCallExp("greatest", {ConstantValueExp(Value(large_a)),
                                   ConstantValueExp(Value(large_b))})
          ->TryEvaluate(dummy_row, dummy_schema);
  ASSERT_TRUE(gr_large.HasValue());
  EXPECT_EQ(gr_large.Value().value.int_value, large_a);

  // SAFE_*
  auto safe_add_overflow =
      FunctionCallExp("safe_add", {ConstantValueExp(u_max_val),
                                   ConstantValueExp(Value(int64_t{1}))})
          ->TryEvaluate(dummy_row, dummy_schema);
  ASSERT_TRUE(safe_add_overflow.HasValue());
  EXPECT_TRUE(safe_add_overflow.Value().IsNull());

  auto safe_neg = FunctionCallExp("safe_negate", {ConstantValueExp(u_max_val)})
                      ->TryEvaluate(dummy_row, dummy_schema);
  ASSERT_TRUE(safe_neg.HasValue());
  EXPECT_TRUE(safe_neg.Value().IsNull());

  auto safe_neg_zero =
      FunctionCallExp("safe_negate",
                      {ConstantValueExp(Value(int64_t{0}).WithUnsigned())})
          ->TryEvaluate(dummy_row, dummy_schema);
  ASSERT_TRUE(safe_neg_zero.HasValue());
  EXPECT_TRUE(safe_neg_zero.Value().IsUnsigned());
  EXPECT_EQ(safe_neg_zero.Value().value.int_value, 0);

  // SQRT / LN
  auto sqrt_res = FunctionCallExp("sqrt", {ConstantValueExp(u_max_val)})
                      ->TryEvaluate(dummy_row, dummy_schema);
  ASSERT_TRUE(sqrt_res.HasValue());
  EXPECT_GT(sqrt_res.Value().value.double_value, 0.0);
}

// Bug 10804: SAFE_* suppresses finite-input overflow, not IEEE propagation of
// an already non-finite input. SAFE_ADD(NaN, 1) is NaN, not NULL.
TEST(FunctionCallTest, SafeArithmeticPropagatesNonFiniteInputs) {
  const Row row;
  const Schema schema;
  const double nan = std::numeric_limits<double>::quiet_NaN();
  const double inf = std::numeric_limits<double>::infinity();

  auto eval = [&](const char* fn, double left, double right) {
    return FunctionCallExp(fn, {ConstantValueExp(Value(left)),
                                ConstantValueExp(Value(right))})
        ->Evaluate(row, schema);
  };

  const Value add_nan = eval("safe_add", nan, 1.0);
  ASSERT_EQ(add_nan.type, ValueType::kDouble);
  EXPECT_TRUE(std::isnan(add_nan.value.double_value));

  const Value sub_nan = eval("safe_subtract", 1.0, nan);
  ASSERT_EQ(sub_nan.type, ValueType::kDouble);
  EXPECT_TRUE(std::isnan(sub_nan.value.double_value));

  const Value mul_nan = eval("safe_multiply", nan, 1.0);
  ASSERT_EQ(mul_nan.type, ValueType::kDouble);
  EXPECT_TRUE(std::isnan(mul_nan.value.double_value));

  const Value add_inf = eval("safe_add", inf, 1.0);
  ASSERT_EQ(add_inf.type, ValueType::kDouble);
  EXPECT_TRUE(std::isinf(add_inf.value.double_value));

  // Finite inputs overflowing to inf are still suppressed to NULL.
  const double huge = 1.0e308;
  EXPECT_TRUE(eval("safe_add", huge, huge).IsNull());
  EXPECT_TRUE(eval("safe_multiply", huge, huge).IsNull());
}

TEST_F(ScalarFunctionSqlTest, UnsignedMathAndScalarFunctionsSql) {
  Value abs_v = Scalar("SELECT ABS(CAST(9223372036854775808 AS UINT64))");
  EXPECT_TRUE(abs_v.IsUnsigned());
  EXPECT_EQ(static_cast<uint64_t>(abs_v.value.int_value),
            9223372036854775808ULL);

  Value sign_v = Scalar("SELECT SIGN(CAST(18446744073709551615 AS UINT64))");
  EXPECT_EQ(sign_v, Value(int64_t{1}));

  Value mod_v = Scalar("SELECT MOD(CAST(18446744073709551615 AS UINT64), 10)");
  EXPECT_TRUE(mod_v.IsUnsigned());
  EXPECT_EQ(static_cast<uint64_t>(mod_v.value.int_value), 5ULL);

  Value gr_v =
      Scalar("SELECT GREATEST(CAST(18446744073709551615 AS UINT64), 0)");
  EXPECT_TRUE(gr_v.IsUnsigned());
  EXPECT_EQ(static_cast<uint64_t>(gr_v.value.int_value),
            18446744073709551615ULL);

  Value lt_v = Scalar("SELECT LEAST(CAST(18446744073709551615 AS UINT64), 10)");
  EXPECT_EQ(lt_v, Value(int64_t{10}));

  Value gr_prec = Scalar("SELECT GREATEST(9007199254740993, 9007199254740992)");
  EXPECT_EQ(gr_prec.value.int_value, 9007199254740993LL);

  Value safe_add_null =
      Scalar("SELECT SAFE_ADD(CAST(18446744073709551615 AS UINT64), 1)");
  EXPECT_TRUE(safe_add_null.IsNull());

  Value safe_add_ok =
      Scalar("SELECT SAFE_ADD(CAST(18446744073709551614 AS UINT64), 1)");
  EXPECT_TRUE(safe_add_ok.IsUnsigned());
  EXPECT_EQ(static_cast<uint64_t>(safe_add_ok.value.int_value),
            18446744073709551615ULL);

  Value safe_sub_null = Scalar("SELECT SAFE_SUBTRACT(CAST(0 AS UINT64), 1)");
  EXPECT_TRUE(safe_sub_null.IsNull());

  Value safe_neg_null = Scalar("SELECT SAFE_NEGATE(CAST(5 AS UINT64))");
  EXPECT_TRUE(safe_neg_null.IsNull());

  Value safe_neg_zero = Scalar("SELECT SAFE_NEGATE(CAST(0 AS UINT64))");
  EXPECT_TRUE(safe_neg_zero.IsUnsigned());
  EXPECT_EQ(safe_neg_zero.value.int_value, 0);

  Value sqrt_v = Scalar("SELECT SQRT(CAST(18446744073709551615 AS UINT64))");
  EXPECT_GT(sqrt_v.value.double_value, 4000000000.0);
}

TEST_F(ScalarFunctionSqlTest, GenerateSeriesSemanticsMatchesRuntime) {
  // The Executor's detail evaluator delegates generate_series to the
  // expression layer (ExecuteFunction), so the SQL front end, the plan-layer
  // constant fold (constant_unnest_to_values) and the runtime unnest all
  // share one implementation.  Pin the observable contract on the folded
  // path (constant args) and on the runtime path (correlated args).
  EXPECT_EQ(
      RunSql("SELECT value FROM UNNEST(GENERATE_SERIES(1, 5, 2)) value;"),
      (std::vector<Row>{Row({Value(1)}), Row({Value(3)}), Row({Value(5)})}));
  EXPECT_EQ(
      RunSql("SELECT value FROM UNNEST(GENERATE_SERIES(3, 1, -1)) value;"),
      (std::vector<Row>{Row({Value(3)}), Row({Value(2)}), Row({Value(1)})}));
  // Two-arg calls keep PostgreSQL's step convention: a descending range
  // with the implicit +1 step is an empty series (the original detail
  // evaluator's behavior, preserved by the delegation).
  EXPECT_EQ(RunSql("SELECT x FROM UNNEST(GENERATE_SERIES(5, 1)) x;"),
            (std::vector<Row>{}));
  // Ascending range with the default step produces every value.
  EXPECT_EQ(RunSql("SELECT x FROM UNNEST(GENERATE_SERIES(1, 5)) x;"),
            (std::vector<Row>{Row({Value(1)}), Row({Value(2)}), Row({Value(3)}),
                              Row({Value(4)}), Row({Value(5)})}));
  EXPECT_EQ(RunSql("SELECT x FROM UNNEST(GENERATE_SERIES(1, 5, -2)) x;"),
            (std::vector<Row>{}));
  EXPECT_EQ(RunSql("SELECT x FROM UNNEST(GENERATE_SERIES(1, 0)) x;"),
            (std::vector<Row>{}));
  // Double series accumulate by repeated addition (pinned float semantics).
  EXPECT_EQ(RunSql("SELECT x FROM UNNEST(GENERATE_SERIES(0, 1, 0.25)) x;"),
            (std::vector<Row>{Row({Value(0.0)}), Row({Value(0.25)}),
                              Row({Value(0.5)}), Row({Value(0.75)}),
                              Row({Value(1.0)})}));
  // Integer stepping stays exact past the double-precision boundary.
  EXPECT_EQ(RunSql("SELECT x FROM UNNEST(GENERATE_SERIES(9007199254740992, "
                   "9007199254740994, 1)) x;"),
            (std::vector<Row>{Row({Value(int64_t{9007199254740992})}),
                              Row({Value(int64_t{9007199254740993})}),
                              Row({Value(int64_t{9007199254740994})})}));
  // NULL bounds produce a NULL array: UNNEST yields nothing.
  EXPECT_EQ(Scalar("SELECT COUNT(*) FROM (SELECT 1), UNNEST(GENERATE_SERIES(1, "
                   "NULL));"),
            Value(int64_t{0}));
  // Errors and arity violations surface as statement errors.
  EXPECT_TRUE(SqlFails("SELECT value FROM UNNEST(GENERATE_SERIES(1)) x;"));
  EXPECT_TRUE(
      SqlFails("SELECT value FROM UNNEST(GENERATE_SERIES(1, 5, 0)) x;"));
  EXPECT_TRUE(
      SqlFails("SELECT value FROM UNNEST(GENERATE_SERIES(1, 5, 2, 1)) x;"));
  EXPECT_TRUE(
      SqlFails("SELECT value FROM UNNEST(GENERATE_SERIES('a', 'b', 'c')) x;"));
}

TEST_F(ScalarFunctionSqlTest, BitwiseAndShiftOperatorsConformance) {
  EXPECT_EQ(Scalar("SELECT ABS(-5)"), Value(int64_t{5}));
  EXPECT_EQ(Scalar("SELECT ~0").value.int_value, -1);
  EXPECT_EQ(Scalar("SELECT ~1").value.int_value, -2);
  EXPECT_EQ(Scalar("SELECT ~(-1)").value.int_value, 0);
  EXPECT_TRUE(Scalar("SELECT ~CAST(NULL AS INT64)").IsNull());

  Value u_not = Scalar("SELECT ~CAST(0 AS UINT64)");
  EXPECT_TRUE(u_not.IsUnsigned());
  EXPECT_EQ(static_cast<uint64_t>(u_not.value.int_value),
            std::numeric_limits<uint64_t>::max());

  EXPECT_EQ(Scalar("SELECT 1 << 64").value.int_value, 0);
  EXPECT_EQ(Scalar("SELECT 1 >> 64").value.int_value, 0);
  EXPECT_EQ(Scalar("SELECT 100 << 100").value.int_value, 0);
  EXPECT_EQ(Scalar("SELECT 100 >> 100").value.int_value, 0);

  Value u_shl = Scalar("SELECT CAST(1 AS UINT64) << 64");
  EXPECT_TRUE(u_shl.IsUnsigned());
  EXPECT_EQ(u_shl.value.int_value, 0);

  Value u_shr = Scalar("SELECT CAST(1 AS UINT64) >> 64");
  EXPECT_TRUE(u_shr.IsUnsigned());
  EXPECT_EQ(u_shr.value.int_value, 0);

  // The "-1" here is a SQL literal, not a C++ shift count: EvaluateBinary
  // rejects a signed negative shift amount with kInvalidArgument before any
  // shift is performed, so these queries must fail at SQL level.
  EXPECT_TRUE(SqlFails("SELECT 1 << -1"));
  EXPECT_TRUE(SqlFails("SELECT 1 >> -1"));

  Value u_and = Scalar("SELECT CAST(1 AS UINT64) & 3");
  EXPECT_TRUE(u_and.IsUnsigned());
  EXPECT_EQ(u_and.value.int_value, 1);

  Value u_or = Scalar("SELECT CAST(1 AS UINT64) | 2");
  EXPECT_TRUE(u_or.IsUnsigned());
  EXPECT_EQ(u_or.value.int_value, 3);

  Value u_xor = Scalar("SELECT CAST(1 AS UINT64) ^ 3");
  EXPECT_TRUE(u_xor.IsUnsigned());
  EXPECT_EQ(u_xor.value.int_value, 2);
}

TEST_F(ScalarFunctionSqlTest, ArrayToString_JoinsWithDelimiterAndNullHandling) {
  EXPECT_EQ(Scalar("SELECT ARRAY_TO_STRING([1, 2, 3], '-')"),
            Value(std::string("1-2-3")));
  EXPECT_EQ(Scalar("SELECT ARRAY_TO_STRING(['a', 'b'], ', ')"),
            Value(std::string("a, b")));
  // NULL elements are skipped without a null_text and substituted with one.
  EXPECT_EQ(Scalar("SELECT ARRAY_TO_STRING(['a', NULL, 'b'], ',')"),
            Value(std::string("a,b")));
  EXPECT_EQ(Scalar("SELECT ARRAY_TO_STRING(['a', NULL, 'b'], ',', '*')"),
            Value(std::string("a,*,b")));
  EXPECT_EQ(Scalar("SELECT ARRAY_TO_STRING([], ',')"), Value(std::string()));
  EXPECT_EQ(Scalar("SELECT ARRAY_TO_STRING([1.5, 2.25], '|')"),
            Value(std::string("1.5|2.25")));
  EXPECT_EQ(Scalar("SELECT ARRAY_TO_STRING([DATE '2020-01-02'], ',')"),
            Value(std::string("2020-01-02")));
  EXPECT_TRUE(Scalar("SELECT ARRAY_TO_STRING(NULL, ',')").IsNull());
  // Nested arrays have no text form; arity violations are errors.
  EXPECT_TRUE(SqlFails("SELECT ARRAY_TO_STRING([[1], [2]], ',')"));
  EXPECT_TRUE(SqlFails("SELECT ARRAY_TO_STRING([1, 2])"));
  EXPECT_TRUE(SqlFails("SELECT ARRAY_TO_STRING([1, 2], ',', '*', 4)"));
}

// Regression for the fuzz-found AddOrSubInterval union-member read:
// DATE_ADD/DATE_SUB with a non-DATE non-VARCHAR operand must return a
// Status, not dereference `value.varchar_value` of an INT64/DOUBLE union
// member (a garbage string_view -> SEGV inside TryParseDateDays).
TEST(FunctionCallTest, DateAddRejectsNonDateOperand) {
  Row dummy_row;
  Schema dummy_schema;
  const Expression interval = IntervalExpressionExp(1, "day");

  for (const Value& bad :
       {Value(int64_t{5}), Value(1.5), Value::Array({}, "INT64")}) {
    const Expression call =
        FunctionCallExp("date_add", {ConstantValueExp(bad), interval});
    const StatusOr<Value> res = call->TryEvaluate(dummy_row, dummy_schema);
    ASSERT_FALSE(res.HasValue())
        << "date_add accepted a non-DATE/VARCHAR operand";
  }

  // VARCHAR operands still parse; DATE operands still shift.
  const Expression ok_varchar = FunctionCallExp(
      "date_add", {ConstantValueExp(Value(std::string("2024-01-15"))),
                   IntervalExpressionExp(2, "day")});
  const StatusOr<Value> res_v =
      ok_varchar->TryEvaluate(dummy_row, dummy_schema);
  ASSERT_TRUE(res_v.HasValue());
  EXPECT_EQ(res_v.Value().AsString(), "\"2024-01-17\"");

  const Expression ok_date = FunctionCallExp(
      "date_sub",
      {ConstantValueExp(Value::DateFromDays(19737 /* 2024-01-15 */)),
       IntervalExpressionExp(1, "month")});
  const StatusOr<Value> res_d = ok_date->TryEvaluate(dummy_row, dummy_schema);
  ASSERT_TRUE(res_d.HasValue());
  EXPECT_EQ(res_d.Value().AsString(), "2023-12-15");
}

TEST(FunctionCallTest, TypedIntervalExtractUsesSignedComponents) {
  const Schema schema("t", {Column("v", ValueType::kInterval)});
  const std::vector<std::pair<std::string, int64_t>> parts{
      {"year", 1},
      {"month", 2},
      {"day", 3},
      {"hour", 4},
      {"minute", 5},
      {"second", 6},
      {"millisecond", 123},
      {"microsecond", 123456},
      {"nanosecond", 123456789}};
  for (const int64_t sign : {int64_t{1}, int64_t{-1}}) {
    const Value interval = Value::Interval(IntervalValue::Parse(
        sign == 1 ? "1-2 3 4:5:6.123456789" : "-1-2 -3 -4:5:6.123456789"));
    for (const auto& [part, expected] : parts) {
      const auto expression =
          FunctionCallExp("extract_" + part, {ColumnValueExp("v")});
      ASSIGN_OR_ASSERT_FAIL(Value, actual,
                            expression->TryEvaluate(Row({interval}), schema));
      EXPECT_EQ(actual, Value(sign * expected)) << part;
    }
  }
  const Value interval = Value::Interval(IntervalValue::Parse("1-2 3 4:5:6"));
  EXPECT_FALSE(ExecuteFunction("extract_week", {interval}).HasValue());
  EXPECT_FALSE(
      ExecuteFunction("extract_year", {interval, Value("UTC")}).HasValue());
}

// Regression for the fuzz-found ParseJsonSimple non-progress loop:
// a '[' array whose first token is unrecognized consumed no input, so the
// element loop pushed JVals forever -> OOM. Malformed JSON must terminate.
TEST(FunctionCallTest, JsonExtractMalformedArrayTerminates) {
  Row dummy_row;
  Schema dummy_schema;
  for (const char* bad : {"[x", "[ $$", "[[[[x", "[,", "[", "[ "}) {
    const Expression call = FunctionCallExp(
        "json_extract", {ConstantValueExp(Value(std::string(bad))),
                         ConstantValueExp(Value(std::string("$")))});
    const StatusOr<Value> res = call->TryEvaluate(dummy_row, dummy_schema);
    // Any result is acceptable (NULL or error) — the contract is that this
    // returns at all instead of hanging in the element loop.
    (void)res;
  }
  // Sanity: well-formed input still extracts.
  const Expression ok = FunctionCallExp(
      "json_extract", {ConstantValueExp(Value(std::string("[10,20,30]"))),
                       ConstantValueExp(Value(std::string("$[1]")))});
  const StatusOr<Value> res = ok->TryEvaluate(dummy_row, dummy_schema);
  ASSERT_TRUE(res.HasValue());
  EXPECT_EQ(res.Value().AsString(), "\"20\"");
}

// Bug 67: GREATEST/LEAST on arrays reached Value::TryLess/TryGreater, whose
// kArray branch delegated to std::vector<Value>::operator< -- that calls the
// throwing Value::operator< (ExcShimUnwrap), so an incomparable element (a
// NULL member, or a cross-type member) escaped TryEvaluate as a raw C++
// exception instead of a Status error.
TEST(FunctionCallTest, GreatestLeastOnArraysWithIncomparableElements) {
  Row dummy_row;
  Schema dummy_schema;
  const Value with_null =
      Value::Array({Value("x"), Value(int64_t{81})}, "INT64");
  const Value plain =
      Value::Array({Value(int64_t{190}), Value(int64_t{190})}, "INT64");
  for (const char* name : {"least", "greatest"}) {
    const Expression call =
        FunctionCallExp(name, {ConstantValueExp(plain), ConstantValueExp(plain),
                               ConstantValueExp(with_null)});
    StatusOr<Value> res = Value();
    EXPECT_NO_THROW(res = call->TryEvaluate(dummy_row, dummy_schema));
    EXPECT_FALSE(res.HasValue());
  }
  // Comparable arrays still order correctly.
  const Value small = Value::Array({Value(int64_t{1})}, "INT64");
  const Value large = Value::Array({Value(int64_t{2})}, "INT64");
  const Expression least_call = FunctionCallExp(
      "least", {ConstantValueExp(large), ConstantValueExp(small)});
  const StatusOr<Value> least_res =
      least_call->TryEvaluate(dummy_row, dummy_schema);
  ASSERT_TRUE(least_res.HasValue());
  EXPECT_EQ(least_res.Value(), small);
}

TEST(FunctionCallTest, FormatRejectsExcessiveWidthAndPrecisionWithoutOom) {
  Row dummy_row;
  Schema dummy_schema;
  // Dynamic width / precision above 1M and huge literal digit runs must
  // return kInvalidArgument instead of allocating hundreds of MB or
  // overflowing signed int.
  EXPECT_FALSE(ExecuteFunction("format", {Value(std::string("$A%#*s")),
                                          Value(int64_t{223990482}),
                                          Value(std::string("x"))})
                   .HasValue());
  EXPECT_FALSE(
      ExecuteFunction("format", {Value(std::string("%.*f")),
                                 Value(int64_t{200000000}), Value(1.5)})
          .HasValue());
  EXPECT_FALSE(ExecuteFunction("format", {Value(std::string("%999999999999s")),
                                          Value(std::string("x"))})
                   .HasValue());
  EXPECT_FALSE(ExecuteFunction("format", {Value(std::string("%.999999999999d")),
                                          Value(int64_t{42})})
                   .HasValue());
  // Reasonable width/precision continues to work identically across AST and
  // ExecuteFunction.
  const auto ok = ExecuteFunction(
      "format", {Value(std::string("%*.*s")), Value(int64_t{5}),
                 Value(int64_t{3}), Value(std::string("hello"))});
  ASSERT_TRUE(ok.HasValue());
  EXPECT_EQ(ok.Value(), Value(std::string("  hel")));
}

TEST(FunctionCallTest, DateAddSubSupportsQuarterAndWeekInAst) {
  Row dummy_row;
  Schema dummy_schema;
  const Value jan15 = Value::Date("2024-01-15");

  const auto add_q =
      FunctionCallExp("date_add", {ConstantValueExp(jan15),
                                   IntervalExpressionExp(1, "quarter")})
          ->TryEvaluate(dummy_row, dummy_schema);
  const auto sub_q =
      FunctionCallExp("date_sub", {ConstantValueExp(jan15),
                                   IntervalExpressionExp(1, "quarters")})
          ->TryEvaluate(dummy_row, dummy_schema);
  const auto add_w =
      FunctionCallExp("date_add", {ConstantValueExp(jan15),
                                   IntervalExpressionExp(1, "week")})
          ->TryEvaluate(dummy_row, dummy_schema);
  const auto sub_w =
      FunctionCallExp("date_sub", {ConstantValueExp(jan15),
                                   IntervalExpressionExp(2, "weeks")})
          ->TryEvaluate(dummy_row, dummy_schema);

  ASSERT_TRUE(add_q.HasValue()) << add_q.GetStatus();
  EXPECT_EQ(add_q.Value(), Value::Date("2024-04-15"));
  ASSERT_TRUE(sub_q.HasValue()) << sub_q.GetStatus();
  EXPECT_EQ(sub_q.Value(), Value::Date("2023-10-15"));
  ASSERT_TRUE(add_w.HasValue()) << add_w.GetStatus();
  EXPECT_EQ(add_w.Value(), Value::Date("2024-01-22"));
  ASSERT_TRUE(sub_w.HasValue()) << sub_w.GetStatus();
  EXPECT_EQ(sub_w.Value(), Value::Date("2024-01-01"));
}

TEST(FunctionCallTest, ExtractSupportsQuarterWeekAndTimePartsInAst) {
  Row dummy_row;
  Schema dummy_schema;
  const Value may15 = Value::Date("2024-05-15");
  const Value dt("2024-05-15 14:35:42.123456");

  auto eval = [&](const std::string& fn, const Value& arg) {
    return FunctionCallExp(fn, {ConstantValueExp(arg)})
        ->TryEvaluate(dummy_row, dummy_schema);
  };

  const auto quarter = eval("extract_quarter", may15);
  const auto week = eval("extract_week", may15);
  const auto week_mon = eval("extract_week(monday)", may15);
  const auto dow = eval("extract_dayofweek", may15);
  const auto weekday = eval("extract_weekday", may15);
  const auto doy = eval("extract_dayofyear", may15);
  const auto isoyear = eval("extract_isoyear", may15);
  const auto isoweek = eval("extract_isoweek", may15);
  const auto hour = eval("extract_hour", dt);
  const auto minute = eval("extract_minute", dt);
  const auto second = eval("extract_second", dt);
  const auto milli = eval("extract_millisecond", dt);
  const auto micro = eval("extract_microsecond", dt);
  const auto date_part_expr =
      FunctionCallExp("extract_date", {ConstantValueExp(dt)});
  const auto time_part_expr =
      FunctionCallExp("extract_time", {ConstantValueExp(dt)});
  const auto datetime_part_expr =
      FunctionCallExp("extract_datetime", {ConstantValueExp(dt)});
  const auto quarter_expr =
      FunctionCallExp("extract_quarter", {ConstantValueExp(may15)});
  const auto date_part = date_part_expr->TryEvaluate(dummy_row, dummy_schema);
  const auto time_part = time_part_expr->TryEvaluate(dummy_row, dummy_schema);
  const auto datetime_part =
      datetime_part_expr->TryEvaluate(dummy_row, dummy_schema);
  const auto bogus = eval("extract_bogus", may15);

  ASSERT_TRUE(quarter.HasValue()) << quarter.GetStatus();
  EXPECT_EQ(quarter.Value(), Value(int64_t{2}));
  ASSERT_TRUE(week.HasValue()) << week.GetStatus();
  EXPECT_EQ(week.Value(), Value(int64_t{19}));
  ASSERT_TRUE(week_mon.HasValue()) << week_mon.GetStatus();
  EXPECT_EQ(week_mon.Value(), Value(int64_t{20}));
  ASSERT_TRUE(dow.HasValue()) << dow.GetStatus();
  EXPECT_EQ(dow.Value(), Value(int64_t{4}));
  ASSERT_TRUE(weekday.HasValue()) << weekday.GetStatus();
  EXPECT_EQ(weekday.Value(), Value(int64_t{3}));
  ASSERT_TRUE(doy.HasValue()) << doy.GetStatus();
  EXPECT_EQ(doy.Value(), Value(int64_t{136}));
  ASSERT_TRUE(isoyear.HasValue()) << isoyear.GetStatus();
  EXPECT_EQ(isoyear.Value(), Value(int64_t{2024}));
  ASSERT_TRUE(isoweek.HasValue()) << isoweek.GetStatus();
  EXPECT_EQ(isoweek.Value(), Value(int64_t{20}));
  ASSERT_TRUE(hour.HasValue()) << hour.GetStatus();
  EXPECT_EQ(hour.Value(), Value(int64_t{14}));
  ASSERT_TRUE(minute.HasValue()) << minute.GetStatus();
  EXPECT_EQ(minute.Value(), Value(int64_t{35}));
  ASSERT_TRUE(second.HasValue()) << second.GetStatus();
  EXPECT_EQ(second.Value(), Value(int64_t{42}));
  ASSERT_TRUE(milli.HasValue()) << milli.GetStatus();
  EXPECT_EQ(milli.Value(), Value(int64_t{123}));
  ASSERT_TRUE(micro.HasValue()) << micro.GetStatus();
  EXPECT_EQ(micro.Value(), Value(int64_t{123456}));
  ASSERT_TRUE(date_part.HasValue()) << date_part.GetStatus();
  EXPECT_EQ(date_part.Value(), may15);
  EXPECT_EQ(date_part_expr->ResultType(dummy_schema).GetType(), TypeTag::kDate);
  EXPECT_EQ(date_part_expr->ResultType(dummy_schema, dummy_schema).GetType(),
            TypeTag::kDate);
  ASSERT_TRUE(time_part.HasValue()) << time_part.GetStatus();
  EXPECT_EQ(time_part.Value(),
            Value::TimeFromNanos((((14 * 3600LL) + (35 * 60LL) + 42) *
                                  int64_t{kNanosPerSecond}) +
                                 123'456'000LL));
  EXPECT_EQ(time_part_expr->ResultType(dummy_schema).GetType(), TypeTag::kTime);
  EXPECT_EQ(time_part_expr->ResultType(dummy_schema, dummy_schema).GetType(),
            TypeTag::kTime);
  ASSERT_TRUE(datetime_part.HasValue()) << datetime_part.GetStatus();
  EXPECT_EQ(datetime_part.Value(),
            Value::Datetime(
                {.seconds = (ParseDateDays("2024-05-15") * kSecondsPerDay) +
                            (14 * 3600LL) + (35 * 60LL) + 42,
                 .nanos = 123'456'000}));
  EXPECT_EQ(datetime_part_expr->ResultType(dummy_schema).GetType(),
            TypeTag::kDatetime);
  EXPECT_EQ(
      datetime_part_expr->ResultType(dummy_schema, dummy_schema).GetType(),
      TypeTag::kDatetime);
  EXPECT_EQ(quarter_expr->ResultType(dummy_schema).GetType(), TypeTag::kBigInt);
  EXPECT_EQ(quarter_expr->ResultType(dummy_schema, dummy_schema).GetType(),
            TypeTag::kBigInt);
  EXPECT_FALSE(bogus.HasValue());
}

TEST(FunctionCallTest, SafeConvertBytesReplacesEachInvalidByte) {
  const std::string invalid("a\0\xf0\x9f", 4);
  const auto result =
      ExecuteFunction("safe_convert_bytes_to_string", {Value::Bytes(invalid)});

  ASSERT_TRUE(result.HasValue());
  EXPECT_EQ(result.Value(),
            Value(std::string("a\0", 2) + "\xef\xbf\xbd\xef\xbf\xbd"));
}

TEST(FunctionCallTest, ErrorAndSafeConvertBytesToStringInAst) {
  Row dummy_row;
  Schema dummy_schema;
  const auto err_expr =
      FunctionCallExp("error", {ConstantValueExp(Value("boom"))});
  const auto err_null_expr =
      FunctionCallExp("error", {ConstantValueExp(Value())});
  const auto safe_conv_expr = FunctionCallExp(
      "safe_convert_bytes_to_string", {ConstantValueExp(Value::Bytes("a\xff"
                                                                     "b"))});
  const auto safe_conv_null_expr = FunctionCallExp(
      "safe_convert_bytes_to_string", {ConstantValueExp(Value())});

  const auto err_res = err_expr->TryEvaluate(dummy_row, dummy_schema);
  const auto err_null_res = err_null_expr->TryEvaluate(dummy_row, dummy_schema);
  const auto conv_res = safe_conv_expr->TryEvaluate(dummy_row, dummy_schema);
  const auto conv_null_res =
      safe_conv_null_expr->TryEvaluate(dummy_row, dummy_schema);

  ASSERT_FALSE(err_res.HasValue());
  EXPECT_EQ(err_res.GetStatus().GetMessage(), "generic::out_of_range: boom");
  ASSERT_FALSE(err_null_res.HasValue());
  EXPECT_EQ(err_null_res.GetStatus().GetMessage(), "ERROR: user-raised");
  ASSERT_TRUE(conv_res.HasValue()) << conv_res.GetStatus();
  EXPECT_EQ(conv_res.Value(), Value(std::string("a\xEF\xBF\xBD"
                                                "b")));
  ASSERT_TRUE(conv_null_res.HasValue()) << conv_null_res.GetStatus();
  EXPECT_TRUE(conv_null_res.Value().IsNull());
}

TEST(FunctionCallTest, FormatTimestampSupportsLongOutputsInAst) {
  Row dummy_row;
  Schema dummy_schema;
  std::string long_fmt;
  std::string expected;
  for (int i = 0; i < 48; ++i) {
    long_fmt += "%Y";
    expected += "2020";
  }
  const auto expr = FunctionCallExp(
      "format_timestamp", {ConstantValueExp(Value(std::move(long_fmt))),
                           ConstantValueExp(Value("2020-01-01 00:00:00+00"))});

  const auto result = expr->TryEvaluate(dummy_row, dummy_schema);

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  EXPECT_EQ(result.Value(), Value(std::move(expected)));
}

TEST(FunctionCallTest, ParseTimestampAndDatetimeRejectImpossibleDatesInAst) {
  Row dummy_row;
  Schema dummy_schema;
  const auto bad_ts = FunctionCallExp(
      "parse_timestamp", {ConstantValueExp(Value("%Y-%m-%d %H:%M:%S")),
                          ConstantValueExp(Value("2024-02-30 12:00:00")),
                          ConstantValueExp(Value("UTC"))});
  const auto bad_dt = FunctionCallExp(
      "parse_datetime", {ConstantValueExp(Value("%Y-%m-%d %H:%M:%S")),
                         ConstantValueExp(Value("2023-02-29 12:00:00"))});
  const auto good_dt = FunctionCallExp(
      "parse_datetime", {ConstantValueExp(Value("%Y-%m-%d %H:%M:%S")),
                         ConstantValueExp(Value("2024-02-29 12:00:00"))});

  const auto bad_ts_res = bad_ts->TryEvaluate(dummy_row, dummy_schema);
  const auto bad_dt_res = bad_dt->TryEvaluate(dummy_row, dummy_schema);
  const auto good_dt_res = good_dt->TryEvaluate(dummy_row, dummy_schema);

  EXPECT_FALSE(bad_ts_res.HasValue());
  EXPECT_FALSE(bad_dt_res.HasValue());
  ASSERT_TRUE(good_dt_res.HasValue()) << good_dt_res.GetStatus();
  EXPECT_EQ(good_dt_res.Value(),
            Value::Datetime(
                {.seconds = (ParseDateDays("2024-02-29") * kSecondsPerDay) +
                            (12 * 3600LL)}));
}

TEST(FunctionCallTest, LikeRejectsTrailingUnescapedBackslash) {
  Row dummy_row;
  Schema dummy_schema;
  const auto bad_like = BinaryExpressionExp(ConstantValueExp(Value("a\\")),
                                            BinaryOperation::kLike,
                                            ConstantValueExp(Value("a\\")));
  const auto good_like = BinaryExpressionExp(ConstantValueExp(Value("a\\")),
                                             BinaryOperation::kLike,
                                             ConstantValueExp(Value("a\\\\")));

  const auto bad_res = bad_like->TryEvaluate(dummy_row, dummy_schema);
  const auto good_res = good_like->TryEvaluate(dummy_row, dummy_schema);

  ASSERT_FALSE(bad_res.HasValue());
  EXPECT_NE(
      ToString(bad_res.GetStatus()).find("LIKE pattern ends with a backslash"),
      std::string::npos);
  ASSERT_TRUE(good_res.HasValue()) << good_res.GetStatus();
  EXPECT_EQ(good_res.Value(), Value(true));
}

TEST(FunctionCallTest, RegexpStringFunctionsMatchDotAsUtf8CodePoint) {
  Row dummy_row;
  Schema dummy_schema;
  const Value text(
      std::string("a\xC3\xA9"
                  "b"));
  const Value pat("a.b");

  const auto contains =
      FunctionCallExp("regexp_contains",
                      {ConstantValueExp(text), ConstantValueExp(pat)})
          ->TryEvaluate(dummy_row, dummy_schema);
  const auto match = FunctionCallExp("regexp_match", {ConstantValueExp(text),
                                                      ConstantValueExp(pat)})
                         ->TryEvaluate(dummy_row, dummy_schema);
  const auto extract =
      FunctionCallExp("regexp_extract",
                      {ConstantValueExp(text), ConstantValueExp(pat)})
          ->TryEvaluate(dummy_row, dummy_schema);
  const auto extract_all =
      FunctionCallExp("regexp_extract_all",
                      {ConstantValueExp(text), ConstantValueExp(pat)})
          ->TryEvaluate(dummy_row, dummy_schema);
  const auto byte_extract_all =
      FunctionCallExp("byte_regexp_extract_all",
                      {ConstantValueExp(Value::Bytes(text.value.varchar_value)),
                       ConstantValueExp(Value::Bytes(pat.value.varchar_value))})
          ->TryEvaluate(dummy_row, dummy_schema);
  const auto replace =
      FunctionCallExp("regexp_replace",
                      {ConstantValueExp(text), ConstantValueExp(pat),
                       ConstantValueExp(Value("X"))})
          ->TryEvaluate(dummy_row, dummy_schema);

  ASSERT_TRUE(contains.HasValue()) << contains.GetStatus();
  EXPECT_EQ(contains.Value(), Value(true));
  ASSERT_TRUE(match.HasValue()) << match.GetStatus();
  EXPECT_EQ(match.Value(), Value(true));
  ASSERT_TRUE(extract.HasValue()) << extract.GetStatus();
  EXPECT_EQ(extract.Value(), text);
  ASSERT_TRUE(extract_all.HasValue()) << extract_all.GetStatus();
  EXPECT_EQ(extract_all.Value(), Value::Array({text}, "STRING"));
  ASSERT_TRUE(byte_extract_all.HasValue()) << byte_extract_all.GetStatus();
  EXPECT_EQ(byte_extract_all.Value(), Value::Array({}, "BYTES"));
  ASSERT_TRUE(replace.HasValue()) << replace.GetStatus();
  EXPECT_EQ(replace.Value(), Value("X"));
}

struct ScopedHostTz {
  explicit ScopedHostTz(const char* tz) : env_(std::in_place, "TZ", tz) {
    RefreshTz();
  }
  ScopedHostTz(const ScopedHostTz&) = delete;
  ScopedHostTz& operator=(const ScopedHostTz&) = delete;
  ScopedHostTz(ScopedHostTz&&) = delete;
  ScopedHostTz& operator=(ScopedHostTz&&) = delete;
  ~ScopedHostTz() {
    env_.reset();
    RefreshTz();
  }
  static void RefreshTz() {
#ifdef _WIN32
    _tzset();
#else
    tzset();
#endif
  }
  std::optional<ScopedEnvVar> env_;
};

TEST(FunctionCallTest, FormatAndParseEpochSecondsIgnoreHostTz) {
  ScopedHostTz tokyo("Asia/Tokyo");
  Row dummy_row;
  Schema dummy_schema;

  const auto fmt_epoch_one =
      FunctionCallExp("format_timestamp",
                      {ConstantValueExp(Value("%s")),
                       ConstantValueExp(Value("1970-01-01 00:00:01+00"))})
          ->TryEvaluate(dummy_row, dummy_schema);
  const auto fmt_epoch_tokyo_arg =
      FunctionCallExp("format_timestamp",
                      {ConstantValueExp(Value("%s")),
                       ConstantValueExp(Value("1970-01-01 00:00:01+00")),
                       ConstantValueExp(Value("Asia/Tokyo"))})
          ->TryEvaluate(dummy_row, dummy_schema);
  const auto fmt_epoch_es =
      FunctionCallExp("format_timestamp",
                      {ConstantValueExp(Value("%%s=%Es")),
                       ConstantValueExp(Value("2024-01-02 03:04:05+00"))})
          ->TryEvaluate(dummy_row, dummy_schema);
  const auto fmt_datetime_epoch =
      FunctionCallExp("format_datetime",
                      {ConstantValueExp(Value("%s")),
                       ConstantValueExp(Value("2024-01-02 03:04:05"))})
          ->TryEvaluate(dummy_row, dummy_schema);
  const auto parse_epoch_one =
      FunctionCallExp("parse_timestamp", {ConstantValueExp(Value("%s")),
                                          ConstantValueExp(Value("1"))})
          ->TryEvaluate(dummy_row, dummy_schema);
  const auto parse_epoch_tokyo_arg =
      FunctionCallExp("parse_timestamp",
                      {ConstantValueExp(Value("%Es")),
                       ConstantValueExp(Value("1704164645")),
                       ConstantValueExp(Value("Asia/Tokyo"))})
          ->TryEvaluate(dummy_row, dummy_schema);
  const auto parse_epoch_neg =
      FunctionCallExp("parse_timestamp", {ConstantValueExp(Value("ts=%s")),
                                          ConstantValueExp(Value("ts=-1"))})
          ->TryEvaluate(dummy_row, dummy_schema);
  const auto parse_dt_epoch =
      FunctionCallExp("parse_datetime", {ConstantValueExp(Value("%s")),
                                         ConstantValueExp(Value("1"))})
          ->TryEvaluate(dummy_row, dummy_schema);

  ASSERT_TRUE(fmt_epoch_one.HasValue()) << fmt_epoch_one.GetStatus();
  EXPECT_EQ(fmt_epoch_one.Value(), Value("1"));
  ASSERT_TRUE(fmt_epoch_tokyo_arg.HasValue())
      << fmt_epoch_tokyo_arg.GetStatus();
  EXPECT_EQ(fmt_epoch_tokyo_arg.Value(), Value("1"));
  ASSERT_TRUE(fmt_epoch_es.HasValue()) << fmt_epoch_es.GetStatus();
  EXPECT_EQ(fmt_epoch_es.Value(), Value("%s=1704164645"));
  ASSERT_TRUE(fmt_datetime_epoch.HasValue()) << fmt_datetime_epoch.GetStatus();
  EXPECT_EQ(fmt_datetime_epoch.Value(), Value("1704164645"));
  ASSERT_TRUE(parse_epoch_one.HasValue()) << parse_epoch_one.GetStatus();
  EXPECT_EQ(parse_epoch_one.Value(), Value::Timestamp({.seconds = 1}));
  ASSERT_TRUE(parse_epoch_tokyo_arg.HasValue())
      << parse_epoch_tokyo_arg.GetStatus();
  EXPECT_EQ(parse_epoch_tokyo_arg.Value(),
            Value::Timestamp({.seconds = 1704164645}));
  ASSERT_TRUE(parse_epoch_neg.HasValue()) << parse_epoch_neg.GetStatus();
  EXPECT_EQ(parse_epoch_neg.Value(), Value::Timestamp({.seconds = -1}));
  ASSERT_TRUE(parse_dt_epoch.HasValue()) << parse_dt_epoch.GetStatus();
  EXPECT_EQ(parse_dt_epoch.Value(), Value::Datetime({.seconds = 1}));
}

TEST_F(ScalarFunctionSqlTest, FormatAndParseEpochSecondsIgnoreHostTz) {
  ScopedHostTz tokyo("Asia/Tokyo");

  const Value fmt_ts_one = Scalar(
      "SELECT FORMAT_TIMESTAMP('%s', TIMESTAMP '1970-01-01 00:00:01+00')");
  const Value fmt_ts_2024 = Scalar(
      "SELECT FORMAT_TIMESTAMP('%s', TIMESTAMP '2024-01-02 03:04:05+00')");
  const Value fmt_dt_2024 =
      Scalar("SELECT FORMAT_DATETIME('%s', DATETIME '2024-01-02 03:04:05')");
  const Value parse_ts_one =
      Scalar("SELECT STRING(PARSE_TIMESTAMP('%s', '1'))");
  const Value parse_ts_2024 =
      Scalar("SELECT STRING(PARSE_TIMESTAMP('%s', '1704164645'))");

  EXPECT_EQ(fmt_ts_one, Value("1"));
  EXPECT_EQ(fmt_ts_2024, Value("1704164645"));
  EXPECT_EQ(fmt_dt_2024, Value("1704164645"));
  EXPECT_EQ(parse_ts_one, Value("1970-01-01 00:00:01+00"));
  EXPECT_EQ(parse_ts_2024, Value("2024-01-02 03:04:05+00"));
}

TEST(FunctionCallTest, FormatDoubleWithIntegerSpecifiers) {
  auto hex_lower = ExecuteFunction("format", {Value("%x"), Value(255.0)});
  auto hex_prefixed = ExecuteFunction("format", {Value("%#x"), Value(255.0)});
  auto hex_upper = ExecuteFunction("format", {Value("%X"), Value(255.0)});
  auto oct = ExecuteFunction("format", {Value("%o"), Value(8.0)});
  auto unsigned_pos = ExecuteFunction("format", {Value("%u"), Value(42.0)});
  auto unsigned_neg = ExecuteFunction("format", {Value("%u"), Value(-1.0)});

  ASSERT_TRUE(hex_lower.HasValue());
  EXPECT_EQ(hex_lower.Value(), Value("ff"));
  ASSERT_TRUE(hex_prefixed.HasValue());
  EXPECT_EQ(hex_prefixed.Value(), Value("0xff"));
  ASSERT_TRUE(hex_upper.HasValue());
  EXPECT_EQ(hex_upper.Value(), Value("FF"));
  ASSERT_TRUE(oct.HasValue());
  EXPECT_EQ(oct.Value(), Value("10"));
  ASSERT_TRUE(unsigned_pos.HasValue());
  EXPECT_EQ(unsigned_pos.Value(), Value("42"));
  EXPECT_FALSE(unsigned_neg.HasValue());
}

TEST(FunctionCallTest, RegexpExtractRejectsMultipleCapturingGroups) {
  auto extract_multi = ExecuteFunction(
      "regexp_extract", {Value("abc123"), Value("([a-z]+)([0-9]+)")});
  auto extract_all_multi = ExecuteFunction(
      "regexp_extract_all", {Value("abc123"), Value("([a-z]+)([0-9]+)")});
  auto byte_extract_multi = ExecuteFunction(
      "byte_regexp_extract", {Value("abc123"), Value("([a-z]+)([0-9]+)")});
  auto byte_extract_all_multi = ExecuteFunction(
      "byte_regexp_extract_all", {Value("abc123"), Value("([a-z]+)([0-9]+)")});
  auto single_group = ExecuteFunction(
      "regexp_extract", {Value("abc123"), Value("(?:[a-z]+)([0-9]+)")});

  EXPECT_FALSE(extract_multi.HasValue());
  EXPECT_FALSE(extract_all_multi.HasValue());
  EXPECT_FALSE(byte_extract_multi.HasValue());
  EXPECT_FALSE(byte_extract_all_multi.HasValue());
  ASSERT_TRUE(single_group.HasValue());
  EXPECT_EQ(single_group.Value(), Value("123"));
}

TEST(FunctionCallTest, GetFieldSafeRejectsRepeatedHasOnMalformedProtoText) {
  auto malformed_repeated = ExecuteFunction(
      "__get_field_safe",
      {Value("} repeated_int64_val: 1"), Value("has_repeated_int64_val")});
  auto malformed_schema_repeated =
      ExecuteFunction("__get_field_safe",
                      {Value("} str_value: \"x\""), Value("has_str_value")});

  EXPECT_FALSE(malformed_repeated.HasValue());
  EXPECT_FALSE(malformed_schema_repeated.HasValue());
}

TEST(FunctionCallTest, LaxRejectsInvalidJsonAndOverflowSymmetrically) {
  for (const char* bad :
       {"1+1", "01", "+1", "1.2.3", "-", R"("\ud800")", "\"abc"}) {
    auto r_i = ExecuteFunction("lax_int64", {Value(std::string(bad))});
    auto r_s = ExecuteFunction("lax_string", {Value(std::string(bad))});
    ASSERT_TRUE(r_i.HasValue()) << bad;
    EXPECT_TRUE(r_i.Value().IsNull()) << bad;
    ASSERT_TRUE(r_s.HasValue()) << bad;
    EXPECT_TRUE(r_s.Value().IsNull()) << bad;
  }

  for (const char* ovf : {"1e999", "\"1e999\"", "-1e999", "\"-1e999\"",
                          "9223372036854775808", "\"9223372036854775808\"",
                          "-9223372036854775809", "\"-9223372036854775809\""}) {
    auto r_i = ExecuteFunction("lax_int64", {Value(std::string(ovf))});
    ASSERT_TRUE(r_i.HasValue()) << ovf;
    EXPECT_TRUE(r_i.Value().IsNull()) << ovf;
  }
  for (const char* nonfinite : {"1e999", "\"1e999\"", "-1e999", "\"-1e999\""}) {
    auto r_f = ExecuteFunction("lax_float64", {Value(std::string(nonfinite))});
    auto r_b = ExecuteFunction("lax_bool", {Value(std::string(nonfinite))});
    ASSERT_TRUE(r_f.HasValue()) << nonfinite;
    EXPECT_TRUE(r_f.Value().IsNull()) << nonfinite;
    ASSERT_TRUE(r_b.HasValue()) << nonfinite;
    EXPECT_TRUE(r_b.Value().IsNull()) << nonfinite;
  }
}

TEST(FunctionCallTest, JsonDuplicateKeysLastWinsAndPathEmptyKeyEscapes) {
  auto dup_val =
      ExecuteFunction("json_value", {Value(R"({"a":1,"a":2})"), Value("$.a")});
  auto dup_keys = ExecuteFunction("json_keys", {Value(R"({"a":1,"a":2})")});
  auto dup_set = ExecuteFunction(
      "json_set", {Value(R"({"a":1,"a":2})"), Value("$.a"), Value(int64_t{9})});
  auto dup_rem = ExecuteFunction(
      "json_remove", {Value(R"({"a":1,"a":2,"b":3})"), Value("$.a")});

  ASSERT_TRUE(dup_val.HasValue());
  EXPECT_EQ(dup_val.Value(), Value("1"));
  ASSERT_TRUE(dup_keys.HasValue());
  ASSERT_TRUE(dup_keys.Value().IsArray());
  ASSERT_EQ(dup_keys.Value().ArrayElements().size(), 1U);
  EXPECT_EQ(dup_keys.Value().ArrayElements()[0], Value("a"));
  ASSERT_TRUE(dup_set.HasValue());
  EXPECT_EQ(dup_set.Value(), Value(R"({"a":9})"));
  ASSERT_TRUE(dup_rem.HasValue());
  EXPECT_EQ(dup_rem.Value(), Value(R"({"b":3})"));

  auto empty_bracket =
      ExecuteFunction("json_value", {Value(R"({"":5})"), Value(R"($[""])")});
  auto empty_dot =
      ExecuteFunction("json_value", {Value(R"({"":5})"), Value(R"($."")")});
  auto bad_esc = ExecuteFunction("json_value",
                                 {Value(R"({"aq":1})"), Value(R"($["a\q"])")});
  auto lone_surr = ExecuteFunction(
      "json_value", {Value(R"({"a":1})"), Value(R"($["\ud800"])")});

  ASSERT_TRUE(empty_bracket.HasValue());
  EXPECT_EQ(empty_bracket.Value(), Value("5"));
  ASSERT_TRUE(empty_dot.HasValue());
  EXPECT_EQ(empty_dot.Value(), Value("5"));
  EXPECT_EQ(bad_esc.GetStatus(), Status::kInvalidArgument);
  EXPECT_EQ(lone_surr.GetStatus(), Status::kInvalidArgument);
}

TEST(FunctionCallTest, ReplaceScansOnlyNonoverlappingOriginalMatches) {
  for (const auto& [input, from, to, expected] :
       std::vector<std::array<std::string, 4>>{
           {"", "abc", "XYZ", ""},
           {"abc", "", "z", "abc"},
           {"aaaaa", "aa", "X", "XXa"},
           {"aaa", "a", "aa", "aaaaaa"},
           {"abcabc", "abc", "", ""},
           {"猫猫猫", "猫猫", "犬", "犬猫"}}) {
    ASSIGN_OR_ASSERT_FAIL(Value, actual,
                          ExecuteFunction("replace", {Value(std::string(input)),
                                                      Value(std::string(from)),
                                                      Value(std::string(to))}));

    EXPECT_EQ(actual, Value(std::string(expected)));
  }
  for (size_t i = 0; i < 3; ++i) {
    std::vector<Value> args{Value("abc"), Value("a"), Value("x")};
    args[i] = Value();

    ASSIGN_OR_ASSERT_FAIL(Value, result, ExecuteFunction("replace", args));

    EXPECT_TRUE(result.IsNull());
  }
}

TEST(FunctionCallTest, ReplaceUsesFirstArgumentTypeForMixedTextAndBytes) {
  const Schema schema;
  const auto zero = ConstantValueExp(Value(std::string(1, '\0')));
  const auto replacement = ConstantValueExp(Value::Bytes("XY"));
  for (bool bytes : {false, true}) {
    const std::string src("a\0b\0", 4);
    const auto input =
        ConstantValueExp(bytes ? Value::Bytes(src) : Value(std::string(src)));
    const auto call = FunctionCallExp("replace", {input, zero, replacement});

    ASSIGN_OR_ASSERT_FAIL(Value, result, call->TryEvaluate(Row{}, schema));

    const auto type = bytes ? TypeTag::kBytes : TypeTag::kVarChar;
    EXPECT_EQ(call->ResultType(schema).GetType(), type);
    EXPECT_EQ(call->ResultType(schema, schema).GetType(), type);
    EXPECT_EQ(result, bytes ? Value::Bytes("aXYbXY") : Value("aXYbXY"));
  }
}

TEST(FunctionCallTest, RegexReplacementRetainsBytesType) {
  const Schema schema;
  auto bytes = [](std::string_view text) {
    return ConstantValueExp(Value::Bytes(text));
  };

  for (auto name : {"regexp_replace", "byte_regexp_replace"}) {
    const auto expr =
        FunctionCallExp(name, {bytes("abab"), bytes("a"), bytes("z")});
    ASSIGN_OR_ASSERT_FAIL(Value, out, expr->TryEvaluate(Row{}, schema));

    EXPECT_EQ(out, Value::Bytes("zbzb"));
    EXPECT_EQ(expr->ResultType(schema).GetType(), TypeTag::kBytes);
    EXPECT_EQ(expr->ResultType(schema, schema).GetType(), TypeTag::kBytes);
  }
}

TEST(FunctionCallTest, RegexExtractionPreservesInputDomainAndEmptyMatches) {
  const Schema schema;
  for (bool bytes : {false, true}) {
    auto text = [bytes](std::string_view s) {
      return ConstantValueExp(bytes ? Value::Bytes(s) : Value(std::string(s)));
    };
    for (auto name :
         {"regexp_extract", "regexp_substr", "byte_regexp_extract"}) {
      if (!bytes && std::string_view(name) == "byte_regexp_extract") continue;
      const auto call = FunctionCallExp(name, {text("abc"), text("a()bc")});
      const auto absent = FunctionCallExp(name, {text("abc"), text("a(z)?bc")});

      ASSIGN_OR_ASSERT_FAIL(Value, result, call->TryEvaluate(Row{}, schema));
      ASSIGN_OR_ASSERT_FAIL(Value, missing, absent->TryEvaluate(Row{}, schema));

      const auto type = bytes ? TypeTag::kBytes : TypeTag::kVarChar;
      EXPECT_EQ(call->ResultType(schema).GetType(), type);
      EXPECT_EQ(call->ResultType(schema, schema).GetType(), type);
      EXPECT_EQ(result, bytes ? Value::Bytes("") : Value(""));
      EXPECT_TRUE(missing.IsNull());
    }
  }
}

TEST(FunctionCallTest, ReplaceRejectsOversizedExpansionBeforeAllocation) {
  const std::string block(65536, 'a');

  const auto oversized = ReplacedText::Prepare(block, "a", block);

  EXPECT_EQ(oversized.GetStatus(), Status::kTooBigData);
}

TEST(FunctionCallTest, ReplaceRejectsNonStringOrBytesArguments) {
  const auto int_src = ExecuteFunction(
      "replace", {Value(int64_t{12345}), Value(int64_t{3}), Value("x")});
  const auto mixed_int = ExecuteFunction(
      "replace", {Value::Bytes("abc"), Value(int64_t{1}), Value("x")});
  const auto ok_str =
      ExecuteFunction("replace", {Value("abc"), Value("b"), Value("z")});
  const auto ok_bytes = ExecuteFunction(
      "replace", {Value::Bytes("abc"), Value::Bytes("b"), Value::Bytes("z")});

  EXPECT_FALSE(int_src.HasValue());
  EXPECT_FALSE(mixed_int.HasValue());
  ASSERT_TRUE(ok_str.HasValue());
  EXPECT_EQ(ok_str.Value(), Value("azc"));
  ASSERT_TRUE(ok_bytes.HasValue());
  EXPECT_EQ(ok_bytes.Value(), Value::Bytes("azc"));
}

TEST(FunctionCallTest, JsonNullExtractionAndPathValidation) {
  auto ext_null =
      ExecuteFunction("json_extract", {Value(R"({"a":null})"), Value("$.a")});
  auto qry_null = ExecuteFunction("json_query", {Value("null"), Value("$")});
  auto val_arr =
      ExecuteFunction("json_value_array", {Value("[null,2]"), Value("$")});
  auto json_typed_null = ExecuteFunction(
      "json_extract", {Value(R"({"a":null})").WithJson(), Value("$.a")});
  auto trailing_dot =
      ExecuteFunction("json_extract", {Value(R"({"a":1})"), Value("$.a.")});
  auto neg_idx =
      ExecuteFunction("json_extract", {Value("[1,2]"), Value("$[-1]")});
  auto bad_unclosed =
      ExecuteFunction("json_extract", {Value(R"({"a":1})"), Value("$.a[")});
  auto bad_empty =
      ExecuteFunction("json_extract", {Value(R"({"a":1})"), Value("")});
  auto bad_wild =
      ExecuteFunction("json_extract", {Value(R"({"a":1})"), Value("$[*]")});
  auto bad_lax =
      ExecuteFunction("json_extract", {Value(R"({"a":1})"), Value("lax $.a")});

  ASSERT_TRUE(ext_null.HasValue());
  EXPECT_TRUE(ext_null.Value().IsNull());
  ASSERT_TRUE(qry_null.HasValue());
  EXPECT_TRUE(qry_null.Value().IsNull());
  ASSERT_TRUE(val_arr.HasValue());
  ASSERT_TRUE(val_arr.Value().IsArray());
  ASSERT_EQ(val_arr.Value().ArrayElements().size(), 2U);
  EXPECT_TRUE(val_arr.Value().ArrayElements()[0].IsNull());
  EXPECT_EQ(val_arr.Value().ArrayElements()[1], Value("2"));
  ASSERT_TRUE(json_typed_null.HasValue());
  EXPECT_EQ(json_typed_null.Value(), Value("null").WithJson());
  ASSERT_TRUE(trailing_dot.HasValue());
  EXPECT_EQ(trailing_dot.Value(), Value("1"));
  ASSERT_TRUE(neg_idx.HasValue());
  EXPECT_TRUE(neg_idx.Value().IsNull());
  EXPECT_EQ(bad_unclosed.GetStatus(), Status::kInvalidArgument);
  EXPECT_EQ(bad_empty.GetStatus(), Status::kInvalidArgument);
  EXPECT_EQ(bad_wild.GetStatus(), Status::kInvalidArgument);
  EXPECT_EQ(bad_lax.GetStatus(), Status::kInvalidArgument);
}

TEST(FunctionCallTest, StrictJsonConvertersAndChrCompliance) {
  auto str_ok = ExecuteFunction("string", {Value(R"("a")").WithJson()});
  auto str_num = ExecuteFunction("string", {Value("123").WithJson()});
  auto str_null = ExecuteFunction("string", {Value("null").WithJson()});
  auto str_bool = ExecuteFunction("string", {Value("true").WithJson()});
  auto i64_ok = ExecuteFunction("int64", {Value("1").WithJson()});
  auto i64_whole = ExecuteFunction("int64", {Value("1.0").WithJson()});
  auto i64_frac = ExecuteFunction("int64", {Value("1.9").WithJson()});
  auto f64_ok = ExecuteFunction("float64", {Value("1.5").WithJson()});
  auto bool_ok = ExecuteFunction("bool", {Value("true").WithJson()});
  auto bool_num = ExecuteFunction("bool", {Value("1").WithJson()});
  auto chr_zero = ExecuteFunction("chr", {Value(int64_t{0})});
  auto chr_surr = ExecuteFunction("chr", {Value(int64_t{0xD800})});
  auto chr_neg = ExecuteFunction("chr", {Value(int64_t{-1})});

  ASSERT_TRUE(str_ok.HasValue());
  EXPECT_EQ(str_ok.Value(), Value("a"));
  EXPECT_EQ(str_num.GetStatus(), Status::kInvalidArgument);
  EXPECT_EQ(str_null.GetStatus(), Status::kInvalidArgument);
  EXPECT_EQ(str_bool.GetStatus(), Status::kInvalidArgument);
  ASSERT_TRUE(i64_ok.HasValue());
  EXPECT_EQ(i64_ok.Value(), Value(int64_t{1}));
  ASSERT_TRUE(i64_whole.HasValue());
  EXPECT_EQ(i64_whole.Value(), Value(int64_t{1}));
  EXPECT_EQ(i64_frac.GetStatus(), Status::kInvalidArgument);
  ASSERT_TRUE(f64_ok.HasValue());
  EXPECT_DOUBLE_EQ(f64_ok.Value().value.double_value, 1.5);
  ASSERT_TRUE(bool_ok.HasValue());
  EXPECT_EQ(bool_ok.Value(), Value(int64_t{1}));
  EXPECT_EQ(bool_num.GetStatus(), Status::kInvalidArgument);
  ASSERT_TRUE(chr_zero.HasValue());
  EXPECT_EQ(chr_zero.Value(), Value(std::string(1, '\0')));
  EXPECT_EQ(chr_surr.GetStatus(), Status::kInvalidArgument);
  EXPECT_NE(ToString(chr_surr.GetStatus()).find("55296"), std::string::npos);
  EXPECT_EQ(chr_neg.GetStatus(), Status::kInvalidArgument);
  EXPECT_NE(ToString(chr_neg.GetStatus()).find("-1"), std::string::npos);
}

TEST(FunctionCallTest, JsonAccessorDepthLimitErrorsAndMalformedReturnsNull) {
  const std::string deep_unclosed(300, '[');
  const std::string deep_balanced =
      std::string(300, '[') + "1" + std::string(300, ']');
  const std::string string_with_brackets =
      R"({"a":")" + std::string(300, '[') + R"("})";

  auto ext_malformed =
      ExecuteFunction("json_extract", {Value(R"({"a":)"), Value("$.a")});
  auto val_malformed =
      ExecuteFunction("json_value", {Value(R"({"a":)"), Value("$.a")});
  auto qry_malformed =
      ExecuteFunction("json_query", {Value(R"({"a":)"), Value("$.a")});
  auto parse_malformed = ExecuteFunction("parse_json", {Value(R"({"a":)")});
  auto ext_deep_unclosed = ExecuteFunction(
      "json_extract", {Value(std::string(deep_unclosed)), Value("$")});
  auto qry_deep_balanced = ExecuteFunction(
      "json_query", {Value(std::string(deep_balanced)), Value("$")});
  auto val_deep_balanced = ExecuteFunction(
      "json_value", {Value(std::string(deep_balanced)), Value("$")});
  auto val_string_brackets = ExecuteFunction(
      "json_value", {Value(std::string(string_with_brackets)), Value("$.a")});

  ASSERT_TRUE(ext_malformed.HasValue());
  EXPECT_TRUE(ext_malformed.Value().IsNull());
  ASSERT_TRUE(val_malformed.HasValue());
  EXPECT_TRUE(val_malformed.Value().IsNull());
  ASSERT_TRUE(qry_malformed.HasValue());
  EXPECT_TRUE(qry_malformed.Value().IsNull());
  EXPECT_EQ(parse_malformed.GetStatus(), Status::kInvalidArgument);
  EXPECT_EQ(ext_deep_unclosed.GetStatus(), Status::kInvalidArgument);
  EXPECT_EQ(qry_deep_balanced.GetStatus(), Status::kInvalidArgument);
  EXPECT_EQ(val_deep_balanced.GetStatus(), Status::kInvalidArgument);
  ASSERT_TRUE(val_string_brackets.HasValue());
  EXPECT_EQ(val_string_brackets.Value(), Value(std::string(300, '[')));
}

TEST(FunctionCallTest, ArrayToStringFormatsNumericElements) {
  const auto n = Numeric128::Parse("-5.5");
  ASSERT_TRUE(n.HasValue());
  const auto array =
      Value::Array({Value::Numeric(n.Value()), Value()}, "NUMERIC");
  const auto call = FunctionCallExp(
      "array_to_string", {ConstantValueExp(array), ConstantValueExp(Value(",")),
                          ConstantValueExp(Value("missing"))});

  const auto result = call->TryEvaluate(Row(), Schema());

  ASSERT_TRUE(result.HasValue()) << result.GetStatus();
  EXPECT_EQ(result.Value(), Value("-5.5,missing"));
}

TEST(FunctionCallTest, TimeArithmeticRejectsOutOfRangeUnsignedHours) {
  const auto interval = FunctionCallExp(
      "make_interval", {ConstantValueExp(Value(-1).WithUnsigned()),
                        ConstantValueExp(Value("hour"))});
  const auto base = ConstantValueExp(Value("00:00:00"));

  for (const auto* fn : {"time_add", "time_sub"}) {
    const auto result =
        FunctionCallExp(fn, {base, interval})->TryEvaluate(Row(), Schema());

    EXPECT_EQ(result.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  }
}

TEST(FunctionCallTest, ModNumericAndFloat64Semantics) {
  const auto n55 = Numeric128::Parse("5.5");
  const auto n2 = Numeric128::Parse("2");
  const auto n15 = Numeric128::Parse("1.5");
  ASSERT_TRUE(n55.HasValue());
  ASSERT_TRUE(n2.HasValue());
  ASSERT_TRUE(n15.HasValue());

  auto mod_num_num = ExecuteFunction(
      "mod", {Value::Numeric(n55.Value()), Value::Numeric(n2.Value())});
  auto mod_num_int =
      ExecuteFunction("mod", {Value::Numeric(n55.Value()), Value(int64_t{2})});
  auto mod_int_num =
      ExecuteFunction("mod", {Value(int64_t{5}), Value::Numeric(n2.Value())});
  auto mod_dbl_dbl = ExecuteFunction("mod", {Value(5.5), Value(2.0)});

  ASSERT_TRUE(mod_num_num.HasValue());
  EXPECT_EQ(mod_num_num.Value(), Value::Numeric(n15.Value()));
  ASSERT_TRUE(mod_num_int.HasValue());
  EXPECT_EQ(mod_num_int.Value(), Value::Numeric(n15.Value()));
  ASSERT_TRUE(mod_int_num.HasValue());
  EXPECT_EQ(mod_int_num.Value(), Value::Numeric(Numeric128::FromInt64(1, 0)));
  EXPECT_EQ(mod_dbl_dbl.GetStatus(), Status::kInvalidArgument);
}

TEST(FunctionCallTest, ConcatAndTrimRejectMixedStringBytesFlavors) {
  auto concat_str_bytes =
      ExecuteFunction("concat", {Value("a"), Value::Bytes("b")});
  auto concat_bytes_int =
      ExecuteFunction("concat", {Value::Bytes("a"), Value(int64_t{1})});
  auto concat_bytes_null_str =
      ExecuteFunction("concat", {Value::Bytes("a"), Value(), Value("b")});
  auto concat_bytes_bytes =
      ExecuteFunction("concat", {Value::Bytes("a"), Value::Bytes("b")});
  auto concat_bytes_null =
      ExecuteFunction("concat", {Value::Bytes("a"), Value()});
  auto trim_bytes_str =
      ExecuteFunction("trim", {Value::Bytes("xxaxx"), Value("x")});
  auto trim_str_bytes =
      ExecuteFunction("trim", {Value("xxaxx"), Value::Bytes("x")});
  auto ltrim_bytes_str =
      ExecuteFunction("ltrim", {Value::Bytes("xxa"), Value("x")});
  auto rtrim_str_bytes =
      ExecuteFunction("rtrim", {Value("axx"), Value::Bytes("x")});
  auto trim_bytes_bytes =
      ExecuteFunction("trim", {Value::Bytes("xxaxx"), Value::Bytes("x")});

  EXPECT_EQ(concat_str_bytes.GetStatus(), Status::kInvalidArgument);
  EXPECT_EQ(concat_bytes_int.GetStatus(), Status::kInvalidArgument);
  EXPECT_EQ(concat_bytes_null_str.GetStatus(), Status::kInvalidArgument);
  ASSERT_TRUE(concat_bytes_bytes.HasValue());
  EXPECT_EQ(concat_bytes_bytes.Value(), Value::Bytes("ab"));
  ASSERT_TRUE(concat_bytes_null.HasValue());
  EXPECT_TRUE(concat_bytes_null.Value().IsNull());
  EXPECT_EQ(trim_bytes_str.GetStatus(), Status::kInvalidArgument);
  EXPECT_EQ(trim_str_bytes.GetStatus(), Status::kInvalidArgument);
  EXPECT_EQ(ltrim_bytes_str.GetStatus(), Status::kInvalidArgument);
  EXPECT_EQ(rtrim_str_bytes.GetStatus(), Status::kInvalidArgument);
  ASSERT_TRUE(trim_bytes_bytes.HasValue());
  EXPECT_EQ(trim_bytes_bytes.Value(), Value::Bytes("a"));
}

TEST(FunctionCallTest, FormatExtendedTokensAndExtractErrorAndAsciiAndErrors) {
  auto fmt_e4y = ExecuteFunction(
      "format_timestamp", {Value("%E4Y"), Value("2026-05-06 07:08:09+00")});
  auto fmt_es_star = ExecuteFunction(
      "format_timestamp",
      {Value("%E4Y-%m-%d %H:%M:%E*S"), Value("2026-05-06 07:08:09.123000+00")});
  auto fmt_es_6 = ExecuteFunction(
      "format_timestamp", {Value("%E6S"), Value("2026-05-06 07:08:09.12+00")});
  auto fmt_bad_em = ExecuteFunction(
      "format_timestamp", {Value("%E*m"), Value("2026-05-06 07:08:09+00")});
  auto fmt_bad_ed = ExecuteFunction(
      "format_timestamp", {Value("%E*d"), Value("2026-05-06 07:08:09+00")});
  auto extract_epoch =
      ExecuteFunction("extract_epoch", {Value("2026-05-06 07:08:09+00")});
  auto fmt_neg_zero = ExecuteFunction("format", {Value("%t"), Value(-0.0)});
  auto ascii_ok = ExecuteFunction("ascii", {Value("A")});
  auto ascii_empty = ExecuteFunction("ascii", {Value("")});
  auto ascii_non_ascii = ExecuteFunction("ascii", {Value("\xC3\xA9x")});
  auto ascii_bytes = ExecuteFunction("ascii", {Value::Bytes("\xC3\xA9")});
  auto unicode_non_ascii = ExecuteFunction("unicode", {Value("\xC4\x80")});
  auto left_neg = ExecuteFunction("left", {Value("abc"), Value(int64_t{-1})});
  auto right_neg = ExecuteFunction("right", {Value("abc"), Value(int64_t{-1})});
  auto cast_neg_zero =
      CastExpressionExp(ConstantValueExp(Value(-0.0)), "STRING")
          ->TryEvaluate(Row{}, Schema{});

  ASSERT_TRUE(fmt_e4y.HasValue());
  EXPECT_EQ(fmt_e4y.Value(), Value("2026"));
  ASSERT_TRUE(fmt_es_star.HasValue());
  EXPECT_EQ(fmt_es_star.Value(), Value("2026-05-06 07:08:09.123"));
  ASSERT_TRUE(fmt_es_6.HasValue());
  EXPECT_EQ(fmt_es_6.Value(), Value("09.120000"));
  EXPECT_EQ(fmt_bad_em.GetStatus(), Status::kInvalidArgument);
  EXPECT_EQ(fmt_bad_ed.GetStatus(), Status::kInvalidArgument);
  EXPECT_EQ(extract_epoch.GetStatus(), Status::kInvalidArgument);
  EXPECT_EQ(extract_epoch.GetStatus().GetMessage().find("extract_epoch"),
            std::string::npos);
  EXPECT_NE(extract_epoch.GetStatus().GetMessage().find("EPOCH"),
            std::string::npos);
  ASSERT_TRUE(fmt_neg_zero.HasValue());
  EXPECT_EQ(fmt_neg_zero.Value(), Value("0"));
  ASSERT_TRUE(cast_neg_zero.HasValue());
  EXPECT_EQ(cast_neg_zero.Value(), Value("0"));
  ASSERT_TRUE(ascii_ok.HasValue());
  EXPECT_EQ(ascii_ok.Value(), Value(int64_t{65}));
  ASSERT_TRUE(ascii_empty.HasValue());
  EXPECT_EQ(ascii_empty.Value(), Value(int64_t{0}));
  EXPECT_EQ(ascii_non_ascii.GetStatus(), Status::kInvalidArgument);
  ASSERT_TRUE(ascii_bytes.HasValue());
  EXPECT_EQ(ascii_bytes.Value(), Value(int64_t{0xC3}));
  ASSERT_TRUE(unicode_non_ascii.HasValue());
  EXPECT_EQ(unicode_non_ascii.Value(), Value(int64_t{256}));
  EXPECT_EQ(left_neg.GetStatus(), Status::kIsInfinity);
  EXPECT_EQ(left_neg.GetStatus().GetMessage(),
            "Second argument in LEFT() cannot be negative");
  EXPECT_EQ(right_neg.GetStatus(), Status::kIsInfinity);
  EXPECT_EQ(right_neg.GetStatus().GetMessage(),
            "Second argument in RIGHT() cannot be negative");
}

TEST_F(ScalarFunctionSqlTest, ComplianceBatchRegressions) {
  EXPECT_TRUE(SqlFails("SELECT CONCAT('a', CAST('b' AS BYTES))"));
  EXPECT_TRUE(SqlFails("SELECT CONCAT(CAST('a' AS BYTES), 1)"));
  EXPECT_TRUE(SqlFails("SELECT TRIM(CAST('xxaxx' AS BYTES), 'x')"));
  EXPECT_TRUE(SqlFails("SELECT TRIM('xxaxx', CAST('x' AS BYTES))"));
  EXPECT_TRUE(SqlFails("SELECT LTRIM(CAST('xxa' AS BYTES), 'x')"));
  EXPECT_TRUE(SqlFails("SELECT RTRIM('axx', CAST('x' AS BYTES))"));

  EXPECT_EQ(Scalar("SELECT DATE_TRUNC(DATE '2026-01-07', ISOWEEK)"),
            Value::TryDate("2026-01-05").MoveValue());
  EXPECT_EQ(Scalar("SELECT DATE_TRUNC(DATE '2026-01-07', WEEK(MONDAY))"),
            Value::TryDate("2026-01-05").MoveValue());
  EXPECT_EQ(Scalar("SELECT DATE_TRUNC(DATE '2026-01-07', WEEK(WEDNESDAY))"),
            Value::TryDate("2026-01-07").MoveValue());
  EXPECT_EQ(Scalar("SELECT DATE_TRUNC(DATE '2026-01-07', WEEK(THURSDAY))"),
            Value::TryDate("2026-01-01").MoveValue());
  EXPECT_EQ(Scalar("SELECT DATETIME_TRUNC(DATETIME '2026-01-07 10:20:30', "
                   "WEEK(MONDAY))"),
            Value::Datetime(
                {.seconds = ParseDateDays("2026-01-05") * kSecondsPerDay}));
  EXPECT_EQ(Scalar("SELECT TIMESTAMP_TRUNC(TIMESTAMP '2026-01-07 10:20:30+00', "
                   "ISOWEEK)"),
            Value::Timestamp(
                {.seconds = ParseDateDays("2026-01-05") * kSecondsPerDay}));
  EXPECT_EQ(Scalar("SELECT LAST_DAY(DATE '2026-01-07', ISOWEEK)"),
            Value::TryDate("2026-01-11").MoveValue());

  EXPECT_EQ(Scalar("SELECT FORMAT_TIMESTAMP('%E4Y-%m-%d %H:%M:%E*S', TIMESTAMP "
                   "'2026-05-06 07:08:09.250000+00')"),
            Value("2026-05-06 07:08:09.25"));
  EXPECT_EQ(Scalar("SELECT FORMAT_DATE('%E4Y', DATE '2026-05-06')"),
            Value("2026"));
  EXPECT_TRUE(SqlFails(
      "SELECT FORMAT_TIMESTAMP('%E*m', TIMESTAMP '2026-05-06 07:08:09+00')"));
  EXPECT_TRUE(SqlFails(
      "SELECT FORMAT_TIMESTAMP('%E*d', TIMESTAMP '2026-05-06 07:08:09+00')"));

  EXPECT_EQ(Scalar("SELECT CAST(-0.0 AS STRING)"), Value("0"));
  EXPECT_EQ(Scalar("SELECT FORMAT('%t', -0.0)"), Value("0"));

  EXPECT_TRUE(SqlFails("SELECT ASCII(CHR(256))"));
  EXPECT_TRUE(SqlFails("SELECT ASCII(CONCAT(CHR(233), 'x'))"));
  EXPECT_EQ(Scalar("SELECT UNICODE(CHR(256))"), Value(int64_t{256}));

  {
    TransactionContext ctx = db_->BeginContext();
    SqlEngine engine(*db_);
    auto prepared = engine.Prepare(ctx, "SELECT FROM_HEX('0a1z')");
    std::string err;
    if (!prepared.HasValue()) {
      err = engine.LastError();
    } else {
      Row row;
      EXPECT_FALSE(prepared.Value()->Next(&row, nullptr));
      err = prepared.Value()->GetStatus().GetMessage();
    }
    EXPECT_NE(err.find("offset 3"), std::string::npos);
    EXPECT_NE(err.find("0a1z"), std::string::npos);
    EXPECT_SUCCESS(ctx.txn_.Abort());
  }
}

TEST(FunctionCallTest, StrictJsonConvertersReportAccurateResultTypes) {
  Schema schema;
  auto int64_expr =
      FunctionCallExp("int64", {ConstantValueExp(Value("1").WithJson())});
  auto float64_expr =
      FunctionCallExp("float64", {ConstantValueExp(Value("1.5").WithJson())});
  auto bool_expr =
      FunctionCallExp("bool", {ConstantValueExp(Value("true").WithJson())});

  EXPECT_EQ(int64_expr->ResultType(schema).GetType(), TypeTag::kBigInt);
  EXPECT_EQ(int64_expr->ResultType(schema, schema).GetType(), TypeTag::kBigInt);
  EXPECT_EQ(float64_expr->ResultType(schema).GetType(), TypeTag::kDouble);
  EXPECT_EQ(float64_expr->ResultType(schema, schema).GetType(),
            TypeTag::kDouble);
  EXPECT_EQ(bool_expr->ResultType(schema).GetType(), TypeTag::kBigInt);
  EXPECT_EQ(bool_expr->ResultType(schema, schema).GetType(), TypeTag::kBigInt);
}

TEST(FunctionCallTest, ParseDatetimeNormalizesLeapSecond60) {
  auto leap_sec = ExecuteFunction(
      "parse_datetime",
      {Value("%Y-%m-%d %H:%M:%S"), Value("2020-01-01 00:00:60")});
  auto day_rollover = ExecuteFunction(
      "parse_datetime",
      {Value("%Y-%m-%d %H:%M:%S"), Value("2020-01-01 23:59:60")});
  auto year_overflow = ExecuteFunction(
      "parse_datetime",
      {Value("%Y-%m-%d %H:%M:%S"), Value("9999-12-31 23:59:60")});

  ASSERT_TRUE(leap_sec.HasValue());
  EXPECT_EQ(
      leap_sec.Value(),
      Value::Datetime(
          {.seconds = (ParseDateDays("2020-01-01") * kSecondsPerDay) + 60}));
  ASSERT_TRUE(day_rollover.HasValue());
  EXPECT_EQ(day_rollover.Value(),
            Value::Datetime(
                {.seconds = ParseDateDays("2020-01-02") * kSecondsPerDay}));
  EXPECT_EQ(year_overflow.GetStatus(), Status::kInvalidArgument);
}

TEST_F(ScalarFunctionSqlTest, JsonBoolDateStructCastRegressions) {
  EXPECT_EQ(Scalar("SELECT CAST('a' AS JSON)"), Value("\"a\"").WithJson());
  EXPECT_EQ(Scalar("SELECT JSON_TYPE(CAST('a' AS JSON))"), Value("string"));
  EXPECT_EQ(Scalar("SELECT CAST('123' AS JSON)"), Value("\"123\"").WithJson());
  EXPECT_EQ(Scalar("SELECT CAST(TRUE AS JSON)"), Value("true").WithJson());
  EXPECT_EQ(Scalar("SELECT CAST(DATE '1970-01-02' AS JSON)"),
            Value("\"1970-01-02\"").WithJson());
  EXPECT_TRUE(SqlFails("SELECT CAST(CAST('nan' AS DOUBLE) AS JSON)"));
  EXPECT_TRUE(
      Scalar("SELECT SAFE_CAST(CAST('inf' AS DOUBLE) AS JSON)").IsNull());

  EXPECT_EQ(Scalar("SELECT TO_JSON(TRUE)"), Value("true").WithJson());
  EXPECT_EQ(Scalar("SELECT TO_JSON(FALSE)"), Value("false").WithJson());
  EXPECT_EQ(Scalar("SELECT TO_JSON(1 = 1)"), Value("true").WithJson());
  EXPECT_EQ(Scalar("SELECT TO_JSON_STRING(ARRAY<BOOL>[TRUE, FALSE])"),
            Value("[true,false]"));
  EXPECT_EQ(Scalar("SELECT TO_JSON_STRING([TRUE, FALSE])"),
            Value("[true,false]"));

  EXPECT_TRUE(SqlFails("SELECT CAST('32767-01-01' AS DATE)"));
  EXPECT_TRUE(Scalar("SELECT SAFE_CAST('32767-01-01' AS DATE)").IsNull());

  EXPECT_EQ(
      Scalar("SELECT PARSE_DATETIME('%Y-%m-%d %H:%M:%S', "
             "'2020-01-01 00:00:60')"),
      Value::Datetime(
          {.seconds = (ParseDateDays("2020-01-01") * kSecondsPerDay) + 60}));

  Value struct_date = Scalar(
      R"(SELECT get_field(CAST('{"d":"2020-01-01"}' AS STRUCT<d DATE>), 'd'))");
  EXPECT_EQ(struct_date.type, ValueType::kDate);
  EXPECT_EQ(struct_date, Value::TryDate("2020-01-01").MoveValue());
}

TEST(FunctionCallTest, FormatIntegerPrecisionAndAlternateFormMatchGoogleSql) {
  auto zero_flag_with_precision =
      ExecuteFunction("format", {Value("%05.3d"), Value(int64_t{5})});
  auto prec_zero_val_zero_d =
      ExecuteFunction("format", {Value("%.0d"), Value(int64_t{0})});
  auto prec_zero_val_zero_width =
      ExecuteFunction("format", {Value("%5.0d"), Value(int64_t{0})});
  auto prec_zero_val_zero_plus =
      ExecuteFunction("format", {Value("%+5.0d"), Value(int64_t{0})});
  auto prec_zero_val_zero_x =
      ExecuteFunction("format", {Value("%5.0x"), Value(int64_t{0})});
  auto prec_zero_val_zero_u = ExecuteFunction(
      "format", {Value("%-05.0u"), Value(int64_t{0}).WithUnsigned()});
  auto alt_float_f = ExecuteFunction("format", {Value("%#.0f"), Value(1.5)});
  auto alt_float_g = ExecuteFunction("format", {Value("%#g"), Value(1.5)});
  auto alt_float_e = ExecuteFunction("format", {Value("%#.0e"), Value(1.5)});
  auto alt_hex_zero =
      ExecuteFunction("format", {Value("%#x"), Value(int64_t{0})});
  auto alt_upper_hex_zero =
      ExecuteFunction("format", {Value("%#X"), Value(int64_t{0})});
  auto alt_oct_zero =
      ExecuteFunction("format", {Value("%#o"), Value(int64_t{0})});

  ASSERT_TRUE(zero_flag_with_precision.HasValue());
  EXPECT_EQ(zero_flag_with_precision.Value(), Value("  005"));
  ASSERT_TRUE(prec_zero_val_zero_d.HasValue());
  EXPECT_EQ(prec_zero_val_zero_d.Value(), Value(""));
  ASSERT_TRUE(prec_zero_val_zero_width.HasValue());
  EXPECT_EQ(prec_zero_val_zero_width.Value(), Value("     "));
  ASSERT_TRUE(prec_zero_val_zero_plus.HasValue());
  EXPECT_EQ(prec_zero_val_zero_plus.Value(), Value("    +"));
  ASSERT_TRUE(prec_zero_val_zero_x.HasValue());
  EXPECT_EQ(prec_zero_val_zero_x.Value(), Value("     "));
  ASSERT_TRUE(prec_zero_val_zero_u.HasValue());
  EXPECT_EQ(prec_zero_val_zero_u.Value(), Value("     "));
  ASSERT_TRUE(alt_float_f.HasValue());
  EXPECT_EQ(alt_float_f.Value(), Value("2."));
  ASSERT_TRUE(alt_float_g.HasValue());
  EXPECT_EQ(alt_float_g.Value(), Value("1.50000"));
  ASSERT_TRUE(alt_float_e.HasValue());
  EXPECT_EQ(alt_float_e.Value(), Value("2.e+00"));
  ASSERT_TRUE(alt_hex_zero.HasValue());
  EXPECT_EQ(alt_hex_zero.Value(), Value("0x0"));
  ASSERT_TRUE(alt_upper_hex_zero.HasValue());
  EXPECT_EQ(alt_upper_hex_zero.Value(), Value("0X0"));
  ASSERT_TRUE(alt_oct_zero.HasValue());
  EXPECT_EQ(alt_oct_zero.Value(), Value("00"));
}

TEST(FunctionCallTest, SafeCastVectorErrorsNameSafeCastVector) {
  auto bad_arity = ExecuteFunction("__safe_cast_vector", {Value(int64_t{1})});
  auto bad_dim =
      ExecuteFunction("__safe_cast_vector", {Value("[1]"), Value("not_int")});

  ASSERT_FALSE(bad_arity.HasValue());
  EXPECT_NE(bad_arity.GetStatus().GetMessage().find("__safe_cast_vector"),
            std::string::npos);
  ASSERT_FALSE(bad_dim.HasValue());
  EXPECT_NE(bad_dim.GetStatus().GetMessage().find("__safe_cast_vector"),
            std::string::npos);
}

TEST_F(ScalarFunctionSqlTest, IcuUnicodeCaseNormalizeAndContainsSubstr) {
  const auto rows = RunSql(
      "WITH t AS ("
      "  SELECT 1 AS id, '\xC3\x9F' AS s UNION ALL "
      "  SELECT 2, '\xEF\xAC\x81' UNION ALL "
      "  SELECT 3, '\xC4\xB0' UNION ALL "
      "  SELECT 4, '\xE2\x85\xA8' UNION ALL "
      "  SELECT 5, 'e\xCC\x81'"
      ") "
      "SELECT id, UPPER(s), LOWER(s), NORMALIZE(s, 'NFKC'), "
      "NORMALIZE(s, 'NFC'), NORMALIZE_AND_CASEFOLD(s, 'NFKC'), "
      "CONTAINS_SUBSTR(s, 'ix'), CONTAINS_SUBSTR(s, 'ss') "
      "FROM t ORDER BY id");

  ASSERT_EQ(rows.size(), 5U);
  EXPECT_EQ(rows[0][1], Value("SS"));
  EXPECT_EQ(rows[0][7], Value(int64_t{1}));
  EXPECT_EQ(rows[1][1], Value("FI"));
  EXPECT_EQ(rows[1][3], Value("fi"));
  EXPECT_EQ(rows[2][2], Value(std::string("i\xCC\x87")));
  EXPECT_EQ(rows[3][3], Value("IX"));
  EXPECT_EQ(rows[3][5], Value("ix"));
  EXPECT_EQ(rows[3][6], Value(int64_t{1}));
  EXPECT_EQ(rows[4][4], Value(std::string("\xC3\xA9")));
}

TEST_F(ScalarFunctionSqlTest, ProtoNonFiniteDoubleAbsentEnumAndSgroupSql) {
  const Value nan_plus = Scalar(
      "SELECT NEW googlesql_test.KitchenSinkPB("
      "5 AS int64_key_1, 6 AS int64_key_2, "
      "CAST('nan' AS DOUBLE) AS double_val).double_val + 1.0");
  EXPECT_EQ(nan_plus.type, ValueType::kDouble);
  EXPECT_TRUE(std::isnan(nan_plus.value.double_value));

  const Value nan_same = Scalar(
      "SELECT NEW googlesql_test.KitchenSinkPB("
      "5 AS int64_key_1, 6 AS int64_key_2, "
      "CAST('nan' AS DOUBLE) AS double_val).double_val "
      "IS NOT DISTINCT FROM CAST('nan' AS DOUBLE)");
  EXPECT_EQ(nan_same, Value(int64_t{1}));

  const Value inf_val = Scalar(
      "SELECT NEW googlesql_test.KitchenSinkPB("
      "5 AS int64_key_1, 6 AS int64_key_2, "
      "CAST('inf' AS DOUBLE) AS double_val).double_val");
  EXPECT_EQ(inf_val.type, ValueType::kDouble);
  EXPECT_TRUE(std::isinf(inf_val.value.double_value));
  EXPECT_GT(inf_val.value.double_value, 0.0);

  const Value absent_enum = Scalar(
      "SELECT CAST('int64_key_1:5 int64_key_2:6' AS "
      "googlesql_test.KitchenSinkPB).test_enum");
  EXPECT_EQ(absent_enum, Value("TESTENUM0"));
}

TEST(FunctionCallTest, TimeJsonExistsAndUtf8LeftRightAstAndResultTypes) {
  Schema schema;

  auto time_add = FunctionCallExp(
      "time_add",
      {ConstantValueExp(Value("23:30:00")), IntervalExpressionExp(2, "hour")});
  auto time_sub =
      FunctionCallExp("time_sub", {ConstantValueExp(Value("00:15:00")),
                                   IntervalExpressionExp(30, "minute")});
  auto time_diff =
      FunctionCallExp("time_diff", {ConstantValueExp(Value("15:30:00")),
                                    ConstantValueExp(Value("14:35:00")),
                                    ConstantValueExp(Value("HOUR"))});
  auto time_trunc =
      FunctionCallExp("time_trunc", {ConstantValueExp(Value("15:30:45.123456")),
                                     ConstantValueExp(Value("MINUTE"))});
  auto format_time =
      FunctionCallExp("format_time", {ConstantValueExp(Value("%I:%M %p")),
                                      ConstantValueExp(Value("15:30:00"))});
  auto parse_time =
      FunctionCallExp("parse_time", {ConstantValueExp(Value("%I:%M:%S %p")),
                                     ConstantValueExp(Value("02:23:38 PM"))});
  auto json_exists = FunctionCallExp(
      "json_exists", {ConstantValueExp(Value(R"({"a": null, "b": 1})")),
                      ConstantValueExp(Value("$.a"))});
  auto utf8_left =
      FunctionCallExp("utf8_left", {ConstantValueExp(Value("あいうえお")),
                                    ConstantValueExp(Value(int64_t{3}))});
  auto utf8_right =
      FunctionCallExp("utf8_right", {ConstantValueExp(Value("あいうえお")),
                                     ConstantValueExp(Value(int64_t{2}))});

  EXPECT_EQ(time_add->ResultType(schema).GetType(), TypeTag::kTime);
  EXPECT_EQ(time_add->ResultType(schema, schema).GetType(), TypeTag::kTime);
  EXPECT_EQ(time_sub->ResultType(schema).GetType(), TypeTag::kTime);
  EXPECT_EQ(time_diff->ResultType(schema).GetType(), TypeTag::kBigInt);
  EXPECT_EQ(time_diff->ResultType(schema, schema).GetType(), TypeTag::kBigInt);
  EXPECT_EQ(time_trunc->ResultType(schema).GetType(), TypeTag::kTime);
  EXPECT_EQ(format_time->ResultType(schema).GetType(), TypeTag::kVarChar);
  EXPECT_EQ(parse_time->ResultType(schema).GetType(), TypeTag::kTime);
  EXPECT_EQ(json_exists->ResultType(schema).GetType(), TypeTag::kBigInt);
  EXPECT_EQ(json_exists->ResultType(schema, schema).GetType(),
            TypeTag::kBigInt);
  EXPECT_EQ(utf8_left->ResultType(schema).GetType(), TypeTag::kVarChar);
  EXPECT_EQ(utf8_right->ResultType(schema).GetType(), TypeTag::kVarChar);

  const auto hms = [](int64_t h, int64_t m, int64_t s, int64_t ns = 0) {
    return Value::TimeFromNanos(
        (((h * 3600LL) + (m * 60LL) + s) * int64_t{kNanosPerSecond}) + ns);
  };
  EXPECT_EQ(time_add->Evaluate(Row(), schema), hms(1, 30, 0));
  EXPECT_EQ(time_sub->Evaluate(Row(), schema), hms(23, 45, 0));
  EXPECT_EQ(time_diff->Evaluate(Row(), schema), Value(int64_t{1}));
  EXPECT_EQ(time_trunc->Evaluate(Row(), schema), hms(15, 30, 0));
  EXPECT_EQ(format_time->Evaluate(Row(), schema), Value("03:30 PM"));
  EXPECT_EQ(parse_time->Evaluate(Row(), schema), hms(14, 23, 38));
  EXPECT_EQ(json_exists->Evaluate(Row(), schema), Value(true));
  EXPECT_EQ(utf8_left->Evaluate(Row(), schema), Value("あいう"));
  EXPECT_EQ(utf8_right->Evaluate(Row(), schema), Value("えお"));

  auto missing_path = ExecuteFunction(
      "json_exists", {Value(R"({"a": null})"), Value("$.missing")});
  auto null_arg = ExecuteFunction("json_exists", {Value(), Value("$.a")});
  auto bad_path =
      ExecuteFunction("json_exists", {Value(R"({"a": 1})"), Value("invalid")});
  auto parse_subsec = ExecuteFunction(
      "parse_time", {Value("%H:%M:%E6S"), Value("15:30:45.123456")});

  ASSERT_TRUE(missing_path.HasValue());
  EXPECT_EQ(missing_path.Value(), Value(false));
  ASSERT_TRUE(null_arg.HasValue());
  EXPECT_TRUE(null_arg.Value().IsNull());
  EXPECT_EQ(bad_path.GetStatus(), Status::kInvalidArgument);
  ASSERT_TRUE(parse_subsec.HasValue());
  EXPECT_EQ(parse_subsec.Value(), hms(15, 30, 45, 123'456'000LL));
}

TEST_F(ScalarFunctionSqlTest, ToJsonStringNullAndFormatCivilTimeZoneParity) {
  // GoogleSQL compliance: TO_JSON_STRING(NULL) returns JSON "null" (non-NULL
  // STRING), while a NULL second (pretty_print) argument returns SQL NULL.
  const Value null_json = Scalar("SELECT TO_JSON_STRING(NULL)");
  const Value typed_null_json =
      Scalar("SELECT TO_JSON_STRING(CAST(NULL AS INT64))");
  const Value null_pretty = Scalar("SELECT TO_JSON_STRING(1, NULL)");

  EXPECT_FALSE(null_json.IsNull());
  EXPECT_EQ(null_json, Value("null"));
  EXPECT_FALSE(typed_null_json.IsNull());
  EXPECT_EQ(typed_null_json, Value("null"));
  EXPECT_TRUE(null_pretty.IsNull());

  // Civil DATE/DATETIME with explicit timezone argument must not shift wall
  // clock fields, while TIMESTAMP values still shift into the target zone.
  const auto fmt_date_ast =
      ExecuteFunction("format_date", {Value("%Y-%m-%d %H:%M"),
                                      Value::TryDate("2020-01-01").MoveValue(),
                                      Value("America/New_York")});
  const auto fmt_date_tz_ast =
      ExecuteFunction("format_date", {Value("%Y-%m-%d %z"),
                                      Value::TryDate("2020-01-01").MoveValue(),
                                      Value("America/New_York")});
  const auto fmt_dt_ast = ExecuteFunction(
      "format_datetime", {Value("%Y-%m-%d %H:%M"), Value("2020-01-01 00:00:00"),
                          Value("America/New_York")});
  const auto fmt_ts_in_dt_ast =
      ExecuteFunction("format_datetime", {Value("%Y-%m-%d %H:%M"),
                                          Value("2001-02-03 12:05:06.789+00"),
                                          Value("America/New_York")});

  ASSERT_TRUE(fmt_date_ast.HasValue());
  EXPECT_EQ(fmt_date_ast.Value(), Value("2020-01-01 00:00"));
  ASSERT_TRUE(fmt_date_tz_ast.HasValue());
  EXPECT_EQ(fmt_date_tz_ast.Value(), Value("2020-01-01 -0500"));
  ASSERT_TRUE(fmt_dt_ast.HasValue());
  EXPECT_EQ(fmt_dt_ast.Value(), Value("2020-01-01 00:00"));
  ASSERT_TRUE(fmt_ts_in_dt_ast.HasValue());
  EXPECT_EQ(fmt_ts_in_dt_ast.Value(), Value("2001-02-03 07:05"));

  // Exercise the batch evaluator path over a table scan as well.
  EXPECT_EQ(Scalar("SELECT FORMAT_DATETIME('%Y-%m-%d %H:%M', "
                   "TIMESTAMP '2001-02-03 12:05:06.789+00', "
                   "'America/New_York')"),
            Value("2001-02-03 07:05"));
}

TEST(FunctionCallTest, CollateNullSpecPropagatesNull) {
  const auto res = ExecuteFunction("collate", {Value("abc"), Value()});

  ASSERT_TRUE(res.HasValue()) << res.GetStatus();
  EXPECT_TRUE(res.Value().IsNull());
}

TEST(FunctionCallTest, ExtractWithNullTimezoneReturnsNullBeforeParsingInput) {
  const auto res =
      ExecuteFunction("extract_year", {Value("not-a-date"), Value()});

  ASSERT_TRUE(res.HasValue()) << res.GetStatus();
  EXPECT_TRUE(res.Value().IsNull());
}

TEST(FunctionCallTest, BytePrefixedFunctionsRejectNonBytesArguments) {
  const auto byte_rev_str = ExecuteFunction("byte_reverse", {Value("abc")});
  const auto byte_left_str =
      ExecuteFunction("byte_left", {Value("abc"), Value(int64_t{2})});
  const auto byte_right_str =
      ExecuteFunction("byte_right", {Value("abc"), Value(int64_t{2})});
  const auto byte_substr_str = ExecuteFunction(
      "byte_substr", {Value("abc"), Value(int64_t{1}), Value(int64_t{2})});
  const auto byte_strpos_str =
      ExecuteFunction("byte_strpos", {Value("€a"), Value("a")});
  const auto byte_regexp_str =
      ExecuteFunction("byte_regexp_match", {Value("abc"), Value("a.*")});

  const auto left_int =
      ExecuteFunction("left", {Value(int64_t{123}), Value(int64_t{2})});
  const auto left_bytes =
      ExecuteFunction("left", {Value::Bytes("abc"), Value(int64_t{2})});
  const auto byte_rev_bytes =
      ExecuteFunction("byte_reverse", {Value::Bytes("abc")});

  EXPECT_FALSE(byte_rev_str.HasValue());
  EXPECT_FALSE(byte_left_str.HasValue());
  EXPECT_FALSE(byte_right_str.HasValue());
  EXPECT_FALSE(byte_substr_str.HasValue());
  EXPECT_FALSE(byte_strpos_str.HasValue());
  EXPECT_FALSE(byte_regexp_str.HasValue());
  EXPECT_FALSE(left_int.HasValue());
  ASSERT_TRUE(left_bytes.HasValue()) << left_bytes.GetStatus();
  EXPECT_EQ(left_bytes.Value(), Value::Bytes("ab"));
  ASSERT_TRUE(byte_rev_bytes.HasValue()) << byte_rev_bytes.GetStatus();
  EXPECT_EQ(byte_rev_bytes.Value(), Value::Bytes("cba"));
}

TEST(FunctionCallTest, HashAndSafeConvertBytesToStringEnforceTypeGates) {
  const auto md5_int = ExecuteFunction("md5", {Value(int64_t{123})});
  const auto sha256_dbl = ExecuteFunction("sha256", {Value(1.5)});
  const auto fp_dbl = ExecuteFunction("farm_fingerprint", {Value(1.5)});
  const auto safe_conv_int =
      ExecuteFunction("safe_convert_bytes_to_string", {Value(int64_t{123})});
  const auto safe_conv_str =
      ExecuteFunction("safe_convert_bytes_to_string", {Value("abc")});
  const auto md5_str = ExecuteFunction("md5", {Value("abc")});
  const auto safe_conv_bytes =
      ExecuteFunction("safe_convert_bytes_to_string", {Value::Bytes("abc")});

  EXPECT_FALSE(md5_int.HasValue());
  EXPECT_FALSE(sha256_dbl.HasValue());
  EXPECT_FALSE(fp_dbl.HasValue());
  EXPECT_FALSE(safe_conv_int.HasValue());
  EXPECT_FALSE(safe_conv_str.HasValue());
  ASSERT_TRUE(md5_str.HasValue()) << md5_str.GetStatus();
  ASSERT_TRUE(safe_conv_bytes.HasValue()) << safe_conv_bytes.GetStatus();
  EXPECT_EQ(safe_conv_bytes.Value(), Value("abc"));
}

TEST(FunctionCallTest, EncodingResultsPreserveBinaryPayloadAndStaticType) {
  const Schema schema;
  const auto bytes = Value::Bytes(std::string("\xff\0a", 3));
  for (const auto& [format, expected] : {std::pair{"hex", "ff0061"},
                                         {"base32", "74AGC==="},
                                         {"base64", "/wBh"}}) {
    const auto encode =
        FunctionCallExp(std::string("to_") + format, {ConstantValueExp(bytes)});
    const auto decode =
        FunctionCallExp(std::string("from_") + format, {encode});

    ASSIGN_OR_ASSERT_FAIL(Value, text, encode->TryEvaluate(Row{}, schema));
    ASSIGN_OR_ASSERT_FAIL(Value, raw, decode->TryEvaluate(Row{}, schema));

    EXPECT_EQ(text, Value(expected));
    EXPECT_EQ(raw, bytes);
    EXPECT_EQ(encode->ResultType(schema).GetType(), TypeTag::kVarChar);
    EXPECT_EQ(decode->ResultType(schema).GetType(), TypeTag::kBytes);
    EXPECT_EQ(decode->ResultType(schema, schema).GetType(), TypeTag::kBytes);
  }
}

TEST(FunctionCallTest, DecodersKeepPaddingAndOddHexSemantics) {
  const auto odd = ExecuteFunction("from_hex", {Value("a00")});
  const auto lower = ExecuteFunction("from_base32", {Value("m y=ignore!")});
  const auto spaced = ExecuteFunction("from_base64", {Value(" Z\ng= = ")});
  const auto unpadded = ExecuteFunction("from_base64", {Value("Zg")});

  ASSERT_TRUE(odd.HasValue());
  EXPECT_EQ(odd.Value(), Value::Bytes(std::string("\x0a\0", 2)));
  for (const auto* result : {&lower, &spaced, &unpadded}) {
    ASSERT_TRUE(result->HasValue());
    EXPECT_EQ(result->Value(), Value::Bytes("f"));
  }
  EXPECT_EQ(
      ExecuteFunction("from_hex", {Value("01x")}).GetStatus().GetMessage(),
      "FROM_HEX: invalid hex character at offset 2 in '01x'");
  EXPECT_EQ(
      ExecuteFunction("from_base64", {Value("Z=g")}).GetStatus().GetMessage(),
      "FROM_BASE64: invalid character after padding");
}

TEST(FunctionCallTest, UpperAndLowerPreserveBytesAndStringTypes) {
  const Schema schema;
  const auto bytes = ConstantValueExp(Value::Bytes(std::string("a\0B\xff", 4)));
  const auto text = ConstantValueExp(Value("aB"));
  for (const auto* name : {"upper", "lower"}) {
    SCOPED_TRACE(name);
    const bool upper = std::string_view(name) == "upper";
    const auto binary = FunctionCallExp(name, {bytes});
    const auto unicode = FunctionCallExp(name, {text});

    ASSIGN_OR_ASSERT_FAIL(Value, b, binary->TryEvaluate(Row{}, schema));
    ASSIGN_OR_ASSERT_FAIL(Value, s, unicode->TryEvaluate(Row{}, schema));

    EXPECT_EQ(binary->ResultType(schema).GetType(), TypeTag::kBytes);
    EXPECT_EQ(binary->ResultType(schema, schema).GetType(), TypeTag::kBytes);
    EXPECT_EQ(b.type, ValueType::kBytes);
    EXPECT_EQ(b, Value::Bytes(std::string(upper ? "A\0B\xff" : "a\0b\xff", 4)));
    EXPECT_EQ(unicode->ResultType(schema).GetType(), TypeTag::kVarChar);
    EXPECT_EQ(unicode->ResultType(schema, schema).GetType(), TypeTag::kVarChar);
    EXPECT_EQ(s, Value(upper ? "AB" : "ab"));
  }
}

TEST(FunctionCallTest, ReverseAndTrimKeepByteResults) {
  const Schema schema;
  const auto bytes = ConstantValueExp(Value::Bytes(std::string("a\0b", 3)));
  for (std::string_view name :
       {"reverse", "byte_reverse", "trim", "ltrim", "rtrim"}) {
    const auto call = FunctionCallExp(std::string(name), {bytes});

    ASSIGN_OR_ASSERT_FAIL(Value, value, call->TryEvaluate(Row{}, schema));

    EXPECT_EQ(call->ResultType(schema).GetType(), TypeTag::kBytes);
    EXPECT_EQ(call->ResultType(schema, schema).GetType(), TypeTag::kBytes);
    EXPECT_EQ(value, Value::Bytes(std::string(
                         name.ends_with("reverse") ? "b\0a" : "a\0b", 3)));
  }
}

TEST(FunctionCallTest, LeftAndRightKeepByteResultsAndRejectNegativeLengths) {
  const Schema schema;
  const auto bytes = ConstantValueExp(Value::Bytes(std::string("a\0b", 3)));
  const auto two = ConstantValueExp(Value(2));
  const auto bad = ConstantValueExp(Value(INT64_MIN));
  for (std::string_view name : {"left", "right", "byte_left", "byte_right"}) {
    const auto call = FunctionCallExp(std::string(name), {bytes, two});
    const auto invalid = FunctionCallExp(std::string(name), {bytes, bad});

    ASSIGN_OR_ASSERT_FAIL(Value, value, call->TryEvaluate(Row{}, schema));

    EXPECT_EQ(call->ResultType(schema).GetType(), TypeTag::kBytes);
    EXPECT_EQ(call->ResultType(schema, schema).GetType(), TypeTag::kBytes);
    EXPECT_EQ(value,
              Value::Bytes(name.ends_with("left") ? std::string("a\0", 2)
                                                  : std::string("\0b", 2)));
    EXPECT_FALSE(invalid->TryEvaluate(Row{}, schema).HasValue());
  }
}

TEST(FunctionCallTest, SubstringViewsKeepUtf8BoundariesAndBytesType) {
  const std::string malformed(
      "\x80"
      "A\x81"
      "B",
      4);
  const auto bytes = ConstantValueExp(Value::Bytes(malformed));
  const auto one = ConstantValueExp(Value(1));
  const Schema schema;

  const auto first =
      SubstringView(malformed, false, ScalarFunctionId::kSubstr, INT64_MIN, 1);
  const auto last =
      SubstringView(malformed, false, ScalarFunctionId::kSubstr, -1, INT64_MAX);
  const auto invalid = SubstringView(
      malformed, true, ScalarFunctionId::kByteSubstr, INT64_MAX, -1);

  ASSERT_TRUE(first.HasValue());
  EXPECT_EQ(first.Value(), std::string_view(malformed).substr(1, 2));
  EXPECT_EQ(first.Value().data(), malformed.data() + 1);
  ASSERT_TRUE(last.HasValue());
  EXPECT_EQ(last.Value(), "B");
  EXPECT_FALSE(invalid.HasValue());
  for (const auto* name : {"substr", "substring", "byte_substr"}) {
    const auto call = FunctionCallExp(name, {bytes, one, one});
    ASSIGN_OR_ASSERT_FAIL(Value, value, call->TryEvaluate(Row{}, schema));

    EXPECT_EQ(call->ResultType(schema).GetType(), TypeTag::kBytes);
    EXPECT_EQ(call->ResultType(schema, schema).GetType(), TypeTag::kBytes);
    EXPECT_EQ(value, Value::Bytes("\x80"));
  }
}

TEST(FunctionCallTest, RegexCacheEvictionUtf8SubstrOverflowAndLargeSplit) {
  // Exercise >64 distinct regex patterns (hits + LRU eviction) and byte vs
  // UTF-8 cache key separation on the same pattern text.
  for (int i = 0; i < 80; ++i) {
    const std::string pat = "^item_" + std::to_string(i) + "_[0-9]+$";
    const std::string text = "item_" + std::to_string(i) + "_42";
    auto m1 = ExecuteFunction(
        "regexp_match", {Value(std::string{text}), Value(std::string{pat})});
    auto m2 = ExecuteFunction(
        "regexp_match", {Value(std::string{text}), Value(std::string{pat})});
    ASSERT_TRUE(m1.HasValue()) << m1.GetStatus();
    ASSERT_TRUE(m2.HasValue()) << m2.GetStatus();
    EXPECT_EQ(m1.Value(), Value(int64_t{1}));
    EXPECT_EQ(m2.Value(), Value(int64_t{1}));
  }
  auto utf8_ex = ExecuteFunction(
      "regexp_extract", {Value("a\xC3\xA9z"), Value("."), Value(int64_t{2})});
  auto byte_ex = ExecuteFunction(
      "byte_regexp_extract",
      {Value::Bytes("a\xC3\xA9z"), Value::Bytes("."), Value(int64_t{2})});
  ASSERT_TRUE(utf8_ex.HasValue()) << utf8_ex.GetStatus();
  ASSERT_TRUE(byte_ex.HasValue()) << byte_ex.GetStatus();
  EXPECT_EQ(utf8_ex.Value(), Value("\xC3\xA9"));
  EXPECT_EQ(byte_ex.Value(), Value::Bytes(std::string(1, '\xC3')));

  // O(1)-space UTF-8 LENGTH and SUBSTR with huge length (no overflow).
  const std::string utf8_text = "a\xC3\xA9\xE2\x9C\x93z";  // 4 code points
  auto len_res = ExecuteFunction("length", {Value(std::string{utf8_text})});
  auto sub_res = ExecuteFunction(
      "substr", {Value(std::string{utf8_text}), Value(int64_t{2}),
                 Value(std::numeric_limits<int64_t>::max())});
  ASSERT_TRUE(len_res.HasValue()) << len_res.GetStatus();
  ASSERT_TRUE(sub_res.HasValue()) << sub_res.GetStatus();
  EXPECT_EQ(len_res.Value(), Value(int64_t{4}));
  EXPECT_EQ(sub_res.Value(), Value("\xC3\xA9\xE2\x9C\x93z"));

  // Large SPLIT & SPLIT_SUBSTR without O(s.size()) Value/string over-reserve.
  std::string big_csv(131072, 'a');
  big_csv.push_back(',');
  big_csv.append(131072, 'b');
  auto split_res =
      ExecuteFunction("split", {Value(std::string{big_csv}), Value(",")});
  auto split_sub_res = ExecuteFunction(
      "split_substr",
      {Value(std::string{big_csv}), Value(","), Value(int64_t{2})});
  auto split_empty_delim =
      ExecuteFunction("split", {Value(std::string{utf8_text}), Value("")});
  ASSERT_TRUE(split_res.HasValue()) << split_res.GetStatus();
  ASSERT_TRUE(split_sub_res.HasValue()) << split_sub_res.GetStatus();
  ASSERT_TRUE(split_empty_delim.HasValue()) << split_empty_delim.GetStatus();
  ASSERT_EQ(split_res.Value().ArrayElements().size(), 2U);
  EXPECT_EQ(split_res.Value().ArrayElements()[0].AsStringView().size(),
            131072U);
  EXPECT_EQ(split_sub_res.Value().AsStringView().size(), 131072U);
  ASSERT_EQ(split_empty_delim.Value().ArrayElements().size(), 4U);
  EXPECT_EQ(split_empty_delim.Value().ArrayElements()[1], Value("\xC3\xA9"));
}

TEST(FunctionCallTest, FunctionRegistryO1LookupAndAliasDispatch) {
  static_assert(LookupScalarFunctionId("round") == ScalarFunctionId::kRound);
  static_assert(LookupScalarFunctionId("ROUND") == ScalarFunctionId::kRound);
  static_assert(LookupScalarFunctionId("extract_year") ==
                ScalarFunctionId::kExtractYear);
  static_assert(LookupScalarFunctionId("extract_week(monday)") ==
                ScalarFunctionId::kExtractWeekWithParam);
  static_assert(LookupScalarFunctionId("extract_custom_part") ==
                ScalarFunctionId::kExtractOther);
  static_assert(LookupScalarFunctionId("definitely_not_a_builtin") ==
                ScalarFunctionId::kUnknown);
  static_assert(ScalarFunctionName(ScalarFunctionId::kRound) == "round");

  EXPECT_EQ(LookupScalarFunctionId("pow"), ScalarFunctionId::kPow);
  EXPECT_EQ(LookupScalarFunctionId("power"), ScalarFunctionId::kPower);
  EXPECT_EQ(LookupScalarFunctionId("safe_divide"),
            ScalarFunctionId::kSafeDivide);

  const auto p =
      ExecuteFunction("POWER", {Value(int64_t{2}), Value(int64_t{5})});
  ASSERT_TRUE(p.HasValue());
  EXPECT_EQ(p.Value(), Value(32.0));

  const auto ew =
      ExecuteFunction("extract_week(monday)", {Value::DateFromDays(19723)});
  ASSERT_TRUE(ew.HasValue());
  EXPECT_EQ(ew.Value(), Value(int64_t{1}));

  const auto unk = ExecuteFunction("definitely_not_a_builtin", {});
  EXPECT_FALSE(unk.HasValue());
}

TEST(FunctionCallTest, AddMonthsPreservesDateOrTextWithTime) {
  const Schema schema;
  const auto add = [](Value input) {
    return FunctionCallExp("add_months", {ConstantValueExp(std::move(input)),
                                          ConstantValueExp(Value(1))});
  };

  const auto date = add(Value::DateFromDays(30));
  const auto text = add(Value("1970-01-31 09:12:30"));

  EXPECT_EQ(date->ResultType(schema).GetType(), TypeTag::kDate);
  EXPECT_EQ(text->ResultType(schema).GetType(), TypeTag::kVarChar);
  EXPECT_EQ(text->Evaluate(Row(), schema), Value("1970-02-28 09:12:30"));
  for (const char* invalid : {"1970-01-31 09:61:30", "1970-01-31 bad"})
    EXPECT_FALSE(add(Value(invalid))->TryEvaluate(Row(), schema).HasValue());
}

TEST(FunctionCallTest, CalendarResultTypesSurviveNesting) {
  const Schema schema;
  const auto offset = ConstantValueExp(Value(-1));
  const auto date = FunctionCallExp("date_from_unix_date", {offset});
  const auto end = FunctionCallExp("last_day", {date});
  const auto months = FunctionCallExp("months_between", {end, date});
  const auto days = FunctionCallExp("unix_date", {end});

  for (const auto& [expr, type] :
       std::vector<std::pair<Expression, TypeTag>>{{date, TypeTag::kDate},
                                                   {end, TypeTag::kDate},
                                                   {months, TypeTag::kDouble},
                                                   {days, TypeTag::kBigInt}}) {
    EXPECT_EQ(expr->ResultType(schema).GetType(), type);
    EXPECT_EQ(expr->ResultType(schema, schema).GetType(), type);
  }
}

TEST(FunctionCallTest, FixedCalendarArgumentsMatchAstAndRangeErrors) {
  using enum ScalarFunctionId;
  const auto epoch = Value::DateFromDays(0);
  const auto jan = Value::DateFromDays(30);
  const auto feb = Value::DateFromDays(58);
  const auto check = [](ScalarFunctionId id, const auto& args,
                        const Value& expected) {
    SCOPED_TRACE(std::string(ScalarFunctionName(id)));
    const auto ast =
        ExecuteFunction(std::string(ScalarFunctionName(id)),
                        std::vector<Value>(args.begin(), args.end()));

    const auto typed = ExecuteFixedBuiltin(id, args);

    ASSERT_TRUE(ast.HasValue());
    ASSERT_TRUE(typed.HasValue());
    EXPECT_EQ(typed.Value().type, expected.type);
    EXPECT_EQ(typed.Value(), expected);
    EXPECT_EQ(typed.Value(), ast.Value());
  };

  check(kUnixDate, std::array{epoch}, Value(0));
  check(kDateFromUnixDate, std::array{Value(-1)}, Value::DateFromDays(-1));
  check(kLastDay, std::array{epoch}, jan);
  check(kAddMonths, std::array{jan, Value(1)}, feb);
  check(kMonthsBetween, std::array{feb, jan}, Value(1.0));
  check(kAddMonths, std::array{jan, Value()}, Value());
  check(kUnixDate, std::array{Value()}, Value());
  check(kDateFromUnixDate, std::array{Value()}, Value());
  check(kAddMonths, std::array{epoch, Value(-23628)},
        Value::DateFromDays(-719162));
  check(kAddMonths, std::array{jan, Value(96359)},
        Value::DateFromDays(2932896));

  for (int64_t n :
       std::array<int64_t, 4>{INT64_MIN, -23629, 96360, INT64_MAX}) {
    const auto ast = ExecuteFunction("add_months", {epoch, Value(n)});

    const auto typed =
        ExecuteFixedBuiltin(kAddMonths, std::array{epoch, Value(n)});

    ASSERT_FALSE(ast.HasValue());
    ASSERT_FALSE(typed.HasValue());
    EXPECT_EQ(ast.GetStatus().GetCode(), StatusCode::kIsInfinity);
    EXPECT_EQ(typed.GetStatus().GetMessage(), ast.GetStatus().GetMessage());
  }
  EXPECT_FALSE(ExecuteFixedBuiltin(kAddMonths, std::array{epoch}).HasValue());
  EXPECT_FALSE(
      ExecuteFixedBuiltin(kDateFromUnixDate, std::array{Value(INT64_MAX)})
          .HasValue());
  EXPECT_FALSE(ExecuteFixedBuiltin(kLastDay, std::array{Value(1)}).HasValue());
}

TEST(FunctionCallTest, FixedMathArgumentsMatchAstNullsDomainsAndSignedZero) {
  using enum ScalarFunctionId;
  const double inf = std::numeric_limits<double>::infinity();
  const double nan = std::numeric_limits<double>::quiet_NaN();
  const double max = std::numeric_limits<double>::max();
  const auto check = [](ScalarFunctionId id, const auto& args) {
    SCOPED_TRACE(std::string(ScalarFunctionName(id)));
    std::vector<Expression> children;
    for (const auto& arg : args) children.push_back(ConstantValueExp(arg));
    const auto ast = FunctionCallExp(std::string(ScalarFunctionName(id)),
                                     std::move(children))
                         ->TryEvaluate(Row(), Schema());

    const auto typed = ExecuteMathBuiltin(id, args);

    ASSERT_EQ(typed.HasValue(), ast.HasValue());
    if (!ast.HasValue()) {
      EXPECT_EQ(typed.GetStatus(), ast.GetStatus());
      EXPECT_EQ(typed.GetStatus().GetMessage(), ast.GetStatus().GetMessage());
      return;
    }
    ASSERT_EQ(typed.Value().type, ast.Value().type);
    if (ast.Value().IsNull()) return;
    ASSERT_EQ(typed.Value().type, ValueType::kDouble);
    const auto actual = typed.Value().AsDouble();
    const auto expected = ast.Value().AsDouble();
    if (std::isnan(expected)) {
      EXPECT_TRUE(std::isnan(actual));
    } else {
      EXPECT_EQ(actual, expected);
      if (expected == 0)
        EXPECT_EQ(std::signbit(actual), std::signbit(expected));
    }
  };

  for (auto id : {kSqrt, kLog, kLog10}) {
    for (auto value : {Value(), Value(100), Value(-1), Value(-0.0), Value(nan)})
      check(id, std::array{value});
  }
  for (auto id : {kPow, kPower, kLog, kAtan2, kIeeeDivide, kSafeDivide}) {
    for (const auto& args :
         {std::array{Value(8), Value(2)}, std::array{Value(-1), Value(0.5)},
          std::array{Value(0), Value(-1)}, std::array{Value(-2.0), Value(1)},
          std::array{Value(1), Value(-0.0)}, std::array{Value(-0.0), Value(2)},
          std::array{Value(0), Value(0)}, std::array{Value(max), Value(0.5)},
          std::array{Value(max), Value(2)}, std::array{Value(inf), Value(1)},
          std::array{Value(1), Value(inf)}, std::array{Value(nan), Value(2)},
          std::array{Value(), Value(0)}, std::array{Value(-1), Value()}})
      check(id, args);
  }
}

TEST(FunctionCallTest, FixedMathRejectsUnsupportedBindingsBeforeEvaluation) {
  using enum ScalarFunctionId;
  const std::array two{Value(2), Value(3)};

  EXPECT_FALSE(ExecuteMathBuiltin(kLog, {}).HasValue());
  EXPECT_FALSE(ExecuteMathBuiltin(kLog10, two).HasValue());
  EXPECT_FALSE(ExecuteMathBuiltin(kAtan2, std::array{Value()}).HasValue());
  EXPECT_FALSE(ExecuteMathBuiltin(kUnknown, two).HasValue());
  for (auto invalid : {Value(1).WithUnsigned(), Value::DateFromDays(0),
                       Value(std::string("1"))}) {
    EXPECT_FALSE(ExecuteMathBuiltin(kExp, std::array{invalid}).HasValue());
    EXPECT_FALSE(ExecuteMathBuiltin(kSafeDivide, std::array{Value(), invalid})
                     .HasValue());
  }
}

TEST(FunctionCallTest, FunctionCallExpressionCachesScalarFunctionId) {
  const FunctionCallExpression power_expr(
      "POWER", {ConstantValueExp(Value(int64_t{2})),
                ConstantValueExp(Value(int64_t{5}))});
  const FunctionCallExpression extract_week_expr(
      "EXTRACT_WEEK(MONDAY)", {ConstantValueExp(Value::DateFromDays(19723))});
  const FunctionCallExpression extract_other_expr("EXTRACT_CUSTOM_PART", {});
  const FunctionCallExpression unknown_expr("definitely_not_a_builtin", {});
  const Schema empty_schema("empty", {});
  const Row empty_row;

  const auto power_val = power_expr.TryEvaluate(empty_row, empty_schema);
  const auto extract_val =
      extract_week_expr.TryEvaluate(empty_row, empty_schema);
  const auto unknown_val = unknown_expr.TryEvaluate(empty_row, empty_schema);

  EXPECT_EQ(power_expr.FuncId(), ScalarFunctionId::kPower);
  EXPECT_EQ(extract_week_expr.FuncId(),
            ScalarFunctionId::kExtractWeekWithParam);
  EXPECT_EQ(extract_other_expr.FuncId(), ScalarFunctionId::kExtractOther);
  EXPECT_EQ(unknown_expr.FuncId(), ScalarFunctionId::kUnknown);
  ASSERT_TRUE(power_val.HasValue());
  EXPECT_EQ(power_val.Value(), Value(32.0));
  ASSERT_TRUE(extract_val.HasValue());
  EXPECT_EQ(extract_val.Value(), Value(int64_t{1}));
  EXPECT_FALSE(unknown_val.HasValue());
}

TEST(FunctionCallTest, UnicodeExtractsLeadMaskOnInvalidContinuation) {
  const Value malformed(std::string("\xC3("));

  const StatusOr<Value> unicode_val = ExecuteFunction("unicode", {malformed});

  ASSERT_TRUE(unicode_val.HasValue()) << unicode_val.GetStatus();
  EXPECT_EQ(unicode_val.Value(), Value(int64_t{232}));
}

TEST(FunctionCallTest, NativeTemporalBuiltinsAndResultTypes) {
  const Schema schema(
      "t", {Column("d", ValueType::kDate), Column("dt", ValueType::kDatetime),
            Column("ts", ValueType::kTimestamp)});
  const Row empty_row;
  const int64_t d_sec = ParseDateDays("2024-01-15") * kSecondsPerDay;
  const Value ts =
      Value::Timestamp({.seconds = d_sec + (10 * 3600LL) + (20 * 60LL) + 30,
                        .nanos = 500'000'000});
  const Value dt =
      Value::Datetime({.seconds = d_sec + (10 * 3600LL) + (20 * 60LL) + 30});
  const Value tm = Value::TimeFromNanos(((10 * 3600LL) + (20 * 60LL) + 30) *
                                        int64_t{kNanosPerSecond});
  const Value iv = Value::Interval(IntervalValue{
      .months = 1, .days = 35, .nanos = 25 * 3600LL * kNanosPerSecond});

  const auto eval = [&](const char* fn, std::vector<Value> args) {
    return ExecuteFunction(fn, args);
  };
  const auto expect_ok = [](const StatusOr<Value>& res, const Value& want,
                            const char* label) {
    ASSERT_TRUE(res.HasValue()) << label << ": " << res.GetStatus();
    EXPECT_EQ(res.Value().type, want.type) << label;
    EXPECT_EQ(res.Value(), want) << label;
  };

  expect_ok(eval("datetime", {Value::Date("2024-01-15"), tm}), dt,
            "datetime(date, time)");
  expect_ok(eval("timestamp", {dt, Value("UTC")}),
            Value::Timestamp({.seconds = dt.AsDatetime().seconds}),
            "timestamp(dt, tz)");
  expect_ok(eval("time", {ts, Value("+02:00")}),
            Value::TimeFromNanos(((12 * 3600LL) + (20 * 60LL) + 30) *
                                     int64_t{kNanosPerSecond} +
                                 500'000'000LL),
            "time(ts, tz)");
  EXPECT_TRUE(
      eval("datetime", {Value::Date("2024-01-15"), Value()}).Value().IsNull());
  EXPECT_TRUE(eval("time", {ts, Value()}).Value().IsNull());
  EXPECT_FALSE(eval("time", {Value("not-a-time")}).HasValue());

  expect_ok(eval("make_interval", {Value(int64_t{3}), Value("DAY")}),
            Value::Interval(IntervalValue{.days = 3}), "make_interval");
  expect_ok(eval("justify_hours", {iv}),
            Value::Interval(IntervalValue{
                .months = 1, .days = 36, .nanos = 3600LL * kNanosPerSecond}),
            "justify_hours");
  expect_ok(
      eval("justify_days", {iv}),
      Value::Interval(IntervalValue{
          .months = 2, .days = 5, .nanos = 25 * 3600LL * kNanosPerSecond}),
      "justify_days");
  expect_ok(eval("justify_interval", {iv}),
            Value::Interval(IntervalValue{
                .months = 2, .days = 6, .nanos = 3600LL * kNanosPerSecond}),
            "justify_interval");

  expect_ok(eval("extract_day", {iv}), Value(int64_t{35}), "extract_day(iv)");
  expect_ok(eval("extract_hour", {iv}), Value(int64_t{25}), "extract_hour(iv)");
  expect_ok(eval("extract_hour", {ts, Value("+09:00")}), Value(int64_t{19}),
            "extract_hour(ts, tz)");
  EXPECT_FALSE(eval("extract_year", {tm}).HasValue());

  expect_ok(eval("unix_seconds", {ts}),
            Value(d_sec + (10 * 3600LL) + (20 * 60LL) + 30), "unix_seconds");
  expect_ok(eval("unix_millis", {ts}),
            Value(((d_sec + (10 * 3600LL) + (20 * 60LL) + 30) * 1000LL) + 500),
            "unix_millis");
  expect_ok(eval("date", {ts, Value("+14:00")}), Value::Date("2024-01-16"),
            "date(ts, tz)");
  expect_ok(eval("date", {dt}), Value::Date("2024-01-15"), "date(dt)");
  expect_ok(eval("timestamp_diff",
                 {Value::Timestamp({.seconds = ts.AsTimestamp().seconds + 3600,
                                    .nanos = ts.AsTimestamp().nanos}),
                  ts, Value("HOUR")}),
            Value(int64_t{1}), "timestamp_diff");
  expect_ok(eval("datetime_diff",
                 {Value::Datetime({.seconds = dt.AsDatetime().seconds + 120}),
                  dt, Value("MINUTE")}),
            Value(int64_t{2}), "datetime_diff");
  expect_ok(
      eval("format_timestamp", {Value("%Y-%m-%d %H:%M"), ts, Value("UTC")}),
      Value("2024-01-15 10:20"), "format_timestamp");
  expect_ok(eval("string", {ts, Value("UTC")}),
            Value("2024-01-15 10:20:30.500+00"), "string(ts)");

  expect_ok(eval("add_months", {dt, Value(int64_t{1})}),
            Value::Datetime(
                {.seconds = (ParseDateDays("2024-02-15") * kSecondsPerDay) +
                            (10 * 3600LL) + (20 * 60LL) + 30}),
            "add_months(dt)");
  expect_ok(eval("last_day", {dt}), Value::Date("2024-01-31"), "last_day(dt)");
  expect_ok(eval("months_between",
                 {Value::Datetime({.seconds = ParseDateDays("2024-03-15") *
                                              kSecondsPerDay}),
                  Value::Datetime({.seconds = d_sec})}),
            Value(2.0), "months_between(dt)");

  const auto ts_add =
      FunctionCallExp("timestamp_add",
                      {ConstantValueExp(ts), IntervalExpressionExp(2, "hour")});
  const auto dt_sub = FunctionCallExp(
      "datetime_sub", {ConstantValueExp(dt), IntervalExpressionExp(1, "day")});
  const auto ts_bucket =
      FunctionCallExp("timestamp_bucket",
                      {ConstantValueExp(ts), IntervalExpressionExp(1, "hour")});
  const auto dt_bucket =
      FunctionCallExp("datetime_bucket",
                      {ConstantValueExp(dt), IntervalExpressionExp(1, "hour")});
  const auto ts_oob = FunctionCallExp(
      "timestamp_add",
      {ConstantValueExp(Value::Timestamp(
           {.seconds = ParseDateDays("9999-12-31") * kSecondsPerDay})),
       IntervalExpressionExp(1, "day")});
  expect_ok(ts_add->TryEvaluate(empty_row, schema),
            Value::Timestamp({.seconds = ts.AsTimestamp().seconds + 7200,
                              .nanos = ts.AsTimestamp().nanos}),
            "timestamp_add");
  expect_ok(dt_sub->TryEvaluate(empty_row, schema),
            Value::Datetime({.seconds = dt.AsDatetime().seconds - 86400}),
            "datetime_sub");
  expect_ok(ts_bucket->TryEvaluate(empty_row, schema),
            Value::Timestamp({.seconds = d_sec + (10 * 3600LL)}),
            "timestamp_bucket");
  expect_ok(dt_bucket->TryEvaluate(empty_row, schema),
            Value::Datetime({.seconds = d_sec + (10 * 3600LL)}),
            "datetime_bucket");
  EXPECT_FALSE(ts_oob->TryEvaluate(empty_row, schema).HasValue());

  const auto cur_ts = eval("current_timestamp", {});
  const auto cur_dt = eval("current_datetime", {});
  const auto cur_tm = eval("current_time", {});
  ASSERT_TRUE(cur_ts.HasValue());
  ASSERT_TRUE(cur_dt.HasValue());
  ASSERT_TRUE(cur_tm.HasValue());
  EXPECT_EQ(cur_ts.Value().type, ValueType::kTimestamp);
  EXPECT_EQ(cur_dt.Value().type, ValueType::kDatetime);
  EXPECT_EQ(cur_tm.Value().type, ValueType::kTime);

  const Value tm_arr = Value::Array({tm, Value::TimeFromNanos(0)}, "TIME");
  expect_ok(eval("array_to_string", {tm_arr, Value(",")}),
            Value("10:20:30,00:00:00"), "array_to_string(TIME)");
  const auto enc_ts = TryEncodeStructMemberJson(ts);
  const auto enc_iv =
      TryEncodeStructMemberJson(Value::Interval(IntervalValue{.days = 2}));
  ASSERT_TRUE(enc_ts.HasValue());
  ASSERT_TRUE(enc_iv.HasValue());
  EXPECT_EQ(enc_ts.Value(), "\"2024-01-15 10:20:30.500+00\"");
  EXPECT_EQ(enc_iv.Value(), "\"0-0 2 0:0:0\"");

  EXPECT_EQ(ts_add->ResultType(schema).GetType(), TypeTag::kTimestamp);
  EXPECT_EQ(dt_sub->ResultType(schema).GetType(), TypeTag::kDatetime);
  EXPECT_EQ(FunctionCallExp("make_interval", {ConstantValueExp(Value(1))})
                ->ResultType(schema)
                .GetType(),
            TypeTag::kInterval);
  EXPECT_EQ(FunctionCallExp("add_months",
                            {ColumnValueExp("dt"), ConstantValueExp(Value(1))})
                ->ResultType(schema)
                .GetType(),
            TypeTag::kDatetime);
  EXPECT_EQ(FunctionCallExp("date_trunc", {ColumnValueExp("ts"),
                                           ConstantValueExp(Value("DAY"))})
                ->ResultType(schema)
                .GetType(),
            TypeTag::kTimestamp);
  EXPECT_EQ(FunctionCallExp("date_bucket", {ColumnValueExp("dt"),
                                            IntervalExpressionExp(1, "day")})
                ->ResultType(schema)
                .GetType(),
            TypeTag::kDatetime);
  EXPECT_EQ(FunctionCallExp("date_bucket", {ColumnValueExp("d"),
                                            IntervalExpressionExp(1, "day")})
                ->ResultType(schema)
                .GetType(),
            TypeTag::kDate);
}

TEST(FunctionCallTest, LikeEscapeAndTemporalPrecision) {
  Schema schema;
  Row row;
  auto eval = [&](const std::string& fn, std::vector<Value> args) {
    std::vector<Expression> exprs;
    exprs.reserve(args.size());
    for (auto& v : args) {
      exprs.push_back(ConstantValueExp(std::move(v)));
    }
    return FunctionCallExp(fn, std::move(exprs))->TryEvaluate(row, schema);
  };

  const auto match_pct =
      eval("__like_escape", {Value("a%b"), Value("a!%b"), Value("!")});
  const auto no_match_pct =
      eval("__like_escape", {Value("axxb"), Value("a!%b"), Value("!")});
  const auto match_bs =
      eval("__like_escape", {Value("a\\b"), Value("a\\b"), Value("!")});
  const auto match_self =
      eval("__like_escape", {Value("a!b"), Value("a!!b"), Value("!")});
  const auto esc_letter =
      eval("__like_escape", {Value("foo"), Value("foo"), Value("f")});
  const auto null_arg =
      eval("__like_escape", {Value("a"), Value("a"), Value()});
  const auto trailing_esc =
      eval("__like_escape", {Value("a"), Value("a!"), Value("!")});
  const auto multi_char_esc =
      eval("__like_escape", {Value("a"), Value("a"), Value("!!")});
  const auto empty_esc =
      eval("__like_escape", {Value("a"), Value("a"), Value("")});
  const auto ts_prec = eval("current_timestamp", {Value(int64_t{0})});
  const auto ts_bad_prec = eval("current_timestamp", {Value(int64_t{10})});
  const auto tm_prec = eval("current_time", {Value(int64_t{0})});
  const auto tm_bad_prec = eval("current_time", {Value(int64_t{-1})});

  ASSERT_TRUE(match_pct.HasValue());
  EXPECT_EQ(match_pct.Value(), Value(int64_t{1}));
  ASSERT_TRUE(no_match_pct.HasValue());
  EXPECT_EQ(no_match_pct.Value(), Value(int64_t{0}));
  ASSERT_TRUE(match_bs.HasValue());
  EXPECT_EQ(match_bs.Value(), Value(int64_t{1}));
  ASSERT_TRUE(match_self.HasValue());
  EXPECT_EQ(match_self.Value(), Value(int64_t{1}));
  ASSERT_TRUE(esc_letter.HasValue());
  EXPECT_EQ(esc_letter.Value(), Value(int64_t{0}));
  ASSERT_TRUE(null_arg.HasValue());
  EXPECT_TRUE(null_arg.Value().IsNull());
  EXPECT_FALSE(trailing_esc.HasValue());
  EXPECT_FALSE(multi_char_esc.HasValue());
  EXPECT_FALSE(empty_esc.HasValue());
  ASSERT_TRUE(ts_prec.HasValue());
  EXPECT_EQ(ts_prec.Value().type, ValueType::kTimestamp);
  EXPECT_FALSE(ts_bad_prec.HasValue());
  ASSERT_TRUE(tm_prec.HasValue());
  EXPECT_EQ(tm_prec.Value().type, ValueType::kTime);
  EXPECT_FALSE(tm_bad_prec.HasValue());
}

TEST(FunctionCallTest, ScalePartialSumAvgCoversAllKindsAndErrors) {
  auto make_int_blob = [](int64_t count, platform::Int128 total,
                          uint8_t flags) {
    std::string buf(PartialSumAvgHeader::kByteSize, '\0');
    EncodePartialSumAvgHeader(buf.data(), count, total, flags);
    return Value::Bytes(std::move(buf));
  };
  auto make_dbl_blob = [](int64_t count, const ExactF64Sum& sum, bool saw_inf) {
    std::string buf(PartialSumAvgHeader::kByteSize, '\0');
    const uint8_t flags =
        PartialSumAvgHeader::kFlagDouble | PartialSumAvgHeader::kFlagHasExact |
        (saw_inf ? PartialSumAvgHeader::kFlagInfiniteInput : 0U);
    EncodePartialSumAvgHeader(buf.data(), count, 0, flags);
    sum.Append(&buf);
    return Value::Bytes(std::move(buf));
  };
  auto make_num_blob = [](int64_t count, const Numeric128& num) {
    std::string buf(
        PartialSumAvgHeader::kByteSize + sizeof(int64_t) + sizeof(uint64_t) + 1,
        '\0');
    EncodePartialSumAvgHeader(buf.data(), count, 0,
                              PartialSumAvgHeader::kFlagNumeric);
    const int64_t hi = num.RawHi();
    const uint64_t lo = num.RawLo();
    std::memcpy(buf.data() + PartialSumAvgHeader::kByteSize, &hi, sizeof(hi));
    std::memcpy(buf.data() + PartialSumAvgHeader::kByteSize + sizeof(hi), &lo,
                sizeof(lo));
    buf.back() = static_cast<char>(num.Scale());
    return Value::Bytes(std::move(buf));
  };

  const Value i_pos = make_int_blob(1, INT64_MAX, 0);
  const Value i_neg = make_int_blob(1, INT64_MIN, 0);
  const Value u_max =
      make_int_blob(1, UINT64_MAX, PartialSumAvgHeader::kFlagUint64);

  auto sp = ExecuteFunction("__scale_partial_sum", {i_pos, Value(int64_t{3})});
  ASSERT_TRUE(sp.HasValue());
  PartialSumAvgHeader hdr;
  ASSERT_TRUE(
      TryDecodePartialSumAvgHeader(sp.Value().value.varchar_value, &hdr));
  EXPECT_EQ(hdr.count, 3);
  EXPECT_EQ(hdr.int_total, platform::Int128{INT64_MAX} * 3);
  EXPECT_EQ(hdr.flags, 0U);

  auto sn = ExecuteFunction("__scale_partial_sum", {i_neg, Value(int64_t{5})});
  ASSERT_TRUE(sn.HasValue());
  ASSERT_TRUE(
      TryDecodePartialSumAvgHeader(sn.Value().value.varchar_value, &hdr));
  EXPECT_EQ(hdr.count, 5);
  EXPECT_EQ(hdr.int_total, platform::Int128{INT64_MIN} * 5);

  auto su = ExecuteFunction("__scale_partial_sum", {u_max, Value(int64_t{4})});
  ASSERT_TRUE(su.HasValue());
  ASSERT_TRUE(
      TryDecodePartialSumAvgHeader(su.Value().value.varchar_value, &hdr));
  EXPECT_EQ(hdr.count, 4);
  EXPECT_EQ(hdr.int_total, platform::Int128{UINT64_MAX} * 4);
  EXPECT_EQ(hdr.flags, PartialSumAvgHeader::kFlagUint64);

  // NULL, weight == 0, count == 0 -> NULL; weight == 1 -> identity.
  EXPECT_TRUE(ExecuteFunction("__scale_partial_sum", {Value(), Value(2)})
                  .Value()
                  .IsNull());
  EXPECT_TRUE(ExecuteFunction("__scale_partial_sum", {i_pos, Value()})
                  .Value()
                  .IsNull());
  EXPECT_TRUE(ExecuteFunction("__scale_partial_sum", {i_pos, Value(0)})
                  .Value()
                  .IsNull());
  EXPECT_TRUE(
      ExecuteFunction("__scale_partial_sum", {make_int_blob(0, 0, 0), Value(7)})
          .Value()
          .IsNull());
  auto s1 = ExecuteFunction("__scale_partial_sum", {i_pos, Value(1)});
  ASSERT_TRUE(s1.HasValue());
  EXPECT_EQ(s1.Value().value.varchar_value, i_pos.value.varchar_value);

  // DOUBLE: exact cancellation, -0.0, NaN, +Inf.
  ExactF64Sum nz;
  nz.Add(-0.0);
  auto snz = ExecuteFunction("__scale_partial_sum",
                             {make_dbl_blob(1, nz, false), Value(5)});
  ASSERT_TRUE(snz.HasValue());
  ASSERT_TRUE(
      TryDecodePartialSumAvgHeader(snz.Value().value.varchar_value, &hdr));
  ExactF64Sum decoded;
  std::string_view tail = hdr.tail;
  ASSERT_TRUE(decoded.Read(&tail));
  EXPECT_TRUE(tail.empty());
  EXPECT_EQ(decoded.Round(), 0.0);
  EXPECT_TRUE(std::signbit(decoded.Round()));

  ExactF64Sum pair;
  pair.Add(1e308);
  pair.Add(1.0);
  auto sd = ExecuteFunction("__scale_partial_sum",
                            {make_dbl_blob(2, pair, false), Value(3)});
  ASSERT_TRUE(sd.HasValue());
  ASSERT_TRUE(
      TryDecodePartialSumAvgHeader(sd.Value().value.varchar_value, &hdr));
  EXPECT_EQ(hdr.count, 6);
  EXPECT_EQ(hdr.flags & PartialSumAvgHeader::kFlagInfiniteInput, 0U);
  tail = hdr.tail;
  ASSERT_TRUE(decoded.Read(&tail));
  EXPECT_TRUE(std::isinf(decoded.Round()));
  ExactF64Sum cancel;
  cancel.Add(-1e308);
  ASSERT_TRUE(decoded.TryAddScaled(cancel, 3));
  EXPECT_EQ(decoded.Round(), 3.0);

  ExactF64Sum inf_s;
  inf_s.Add(std::numeric_limits<double>::infinity());
  auto si = ExecuteFunction("__scale_partial_sum",
                            {make_dbl_blob(1, inf_s, true), Value(2)});
  ASSERT_TRUE(si.HasValue());
  ASSERT_TRUE(
      TryDecodePartialSumAvgHeader(si.Value().value.varchar_value, &hdr));
  EXPECT_NE(hdr.flags & PartialSumAvgHeader::kFlagInfiniteInput, 0U);

  // NUMERIC compact -> compact and compact -> wide (>10^38).
  const auto n_small = Numeric128::FromInt64(123, 2);
  auto snc = ExecuteFunction("__scale_partial_sum",
                             {make_num_blob(1, n_small), Value(4)});
  ASSERT_TRUE(snc.HasValue());
  ASSERT_TRUE(
      TryDecodePartialSumAvgHeader(snc.Value().value.varchar_value, &hdr));
  EXPECT_EQ(hdr.flags, PartialSumAvgHeader::kFlagNumeric);

  const auto n_big = Numeric128::Parse("90000000000000000000000000000");
  ASSERT_TRUE(n_big.HasValue()) << n_big.GetStatus().GetMessage();
  auto snw = ExecuteFunction(
      "__scale_partial_sum",
      {make_num_blob(1, n_big.Value()), Value(int64_t{1'000'000'000'000LL})});
  ASSERT_TRUE(snw.HasValue()) << snw.GetStatus().GetMessage();
  ASSERT_TRUE(
      TryDecodePartialSumAvgHeader(snw.Value().value.varchar_value, &hdr));
  EXPECT_EQ(hdr.flags, PartialSumAvgHeader::kFlagNumeric |
                           PartialSumAvgHeader::kFlagWideNumeric);
  auto snw2 = ExecuteFunction("__scale_partial_sum", {snw.Value(), Value(3)});
  ASSERT_TRUE(snw2.HasValue());
  ASSERT_TRUE(
      TryDecodePartialSumAvgHeader(snw2.Value().value.varchar_value, &hdr));
  EXPECT_EQ(hdr.count, 3'000'000'000'000LL);
  EXPECT_EQ(hdr.flags, PartialSumAvgHeader::kFlagNumeric |
                           PartialSumAvgHeader::kFlagWideNumeric);

  // Overflow, negative/bad weight, and malformed blobs fail closed.
  const auto ov = ExecuteFunction(
      "__scale_partial_sum",
      {make_int_blob(INT64_MAX / 2 + 1, 0, 0), Value(int64_t{2})});
  EXPECT_EQ(ov.GetStatus().GetCode(), StatusCode::kIsInfinity);
  EXPECT_EQ(ExecuteFunction("__scale_partial_sum", {i_pos, Value(-1)})
                .GetStatus()
                .GetCode(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(
      ExecuteFunction("__scale_partial_sum", {i_pos, Value(1).WithUnsigned()})
          .GetStatus()
          .GetCode(),
      StatusCode::kInvalidArgument);
  EXPECT_EQ(
      ExecuteFunction("__scale_partial_sum", {Value("notbytes"), Value(2)})
          .GetStatus()
          .GetCode(),
      StatusCode::kInvalidArgument);
  EXPECT_EQ(
      ExecuteFunction("__scale_partial_sum", {Value::Bytes("short"), Value(2)})
          .GetStatus()
          .GetCode(),
      StatusCode::kCorrupt);
  EXPECT_EQ(
      ExecuteFunction(
          "__scale_partial_sum",
          {make_int_blob(1, platform::Int128{INT64_MAX} + 1, 0), Value(0)})
          .GetStatus()
          .GetCode(),
      StatusCode::kCorrupt);
  EXPECT_EQ(ExecuteFunction("__scale_partial_sum",
                            {make_dbl_blob(1, nz, /*saw_inf=*/true), Value(2)})
                .GetStatus()
                .GetCode(),
            StatusCode::kCorrupt);
}

TEST(FunctionCallTest, FormatRejectsDigitsAfterStarAndWidthOverflow) {
  const auto overflow_neg = ExecuteFunction(
      "format", {Value("%*2036854775808d"), Value(int64_t{-922337}), Value(1)});
  const auto bypass_zeros = ExecuteFunction(
      "format", {Value("%*00000000d"), Value(int64_t{-1}), Value(1)});
  const auto prec_digits =
      ExecuteFunction("format", {Value("%.*2d"), Value(1), Value(1)});
  const auto min_i64 = ExecuteFunction(
      "format",
      {Value("%*d"), Value(std::numeric_limits<int64_t>::min()), Value(1)});
  const auto huge_pos = ExecuteFunction(
      "format", {Value("%*d"), Value(int64_t{1'000'001}), Value(1)});
  const auto huge_neg = ExecuteFunction(
      "format", {Value("%*d"), Value(int64_t{-1'000'001}), Value(1)});
  const auto huge_uint = ExecuteFunction(
      "format",
      {Value("%*d"), Value(int64_t{1'000'001}).WithUnsigned(), Value(1)});
  const auto valid_neg =
      ExecuteFunction("format", {Value("%*d"), Value(int64_t{-5}), Value(42)});
  const auto valid_null =
      ExecuteFunction("format", {Value("%*d"), Value(), Value(42)});

  EXPECT_EQ(overflow_neg.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  EXPECT_EQ(bypass_zeros.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  EXPECT_EQ(prec_digits.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  EXPECT_EQ(min_i64.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  EXPECT_EQ(huge_pos.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  EXPECT_EQ(huge_neg.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  EXPECT_EQ(huge_uint.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  ASSERT_TRUE(valid_neg.HasValue());
  EXPECT_EQ(valid_neg.Value(), Value("42   "));
  ASSERT_TRUE(valid_null.HasValue());
  EXPECT_TRUE(valid_null.Value().IsNull());
}

TEST(FunctionCallTest, KllQuantilesExtractRejectsInvalidAndHugeBounds) {
  auto to_hex = [](std::string_view raw) {
    static constexpr char kHex[] = "0123456789abcdef";
    std::string out;
    out.reserve(raw.size() * 2);
    for (unsigned char c : raw) {
      out.push_back(kHex[c >> 4]);
      out.push_back(kHex[c & 0x0F]);
    }
    return out;
  };
  auto append_le64 = [](std::string* dst, uint64_t v) {
    for (int i = 0; i < 8; ++i) {
      dst->push_back(static_cast<char>((v >> (i * 8)) & 0xFFU));
    }
  };
  auto append_le32 = [](std::string* dst, uint32_t v) {
    for (int i = 0; i < 4; ++i) {
      dst->push_back(static_cast<char>((v >> (i * 8)) & 0xFFU));
    }
  };
  std::string raw("TLHX1");
  raw.push_back('\x01');
  append_le64(&raw, 100);
  append_le64(&raw, 2);
  for (const int64_t v : {int64_t{30}, int64_t{10}}) {
    append_le32(&raw, sizeof(v));
    raw.append(reinterpret_cast<const char*>(&v), sizeof(v));
  }
  const Value sketch(to_hex(raw));

  std::string corrupt("TLHX1");
  corrupt.push_back('\x01');
  append_le64(&corrupt, 100);
  append_le64(&corrupt, 1'000'000'000ULL);
  const Value corrupt_sketch(to_hex(corrupt));

  for (const Value& bad :
       {Value(), Value(2.5), Value(int64_t{0}), Value(int64_t{-1}),
        Value(int64_t{0}).WithUnsigned(),
        Value(int64_t{100'001}).WithUnsigned(),
        Value(std::numeric_limits<int64_t>::max()),
        Value(int64_t{1'000'000'000'000LL}),
        Value(static_cast<int64_t>(std::numeric_limits<uint64_t>::max()))
            .WithUnsigned()}) {
    EXPECT_EQ(ExecuteFunction("kll_quantiles.extract_int64", {sketch, bad})
                  .GetStatus()
                  .GetCode(),
              StatusCode::kInvalidArgument);
  }
  EXPECT_EQ(ExecuteFunction("kll_quantiles.extract_int64",
                            {corrupt_sketch, Value(int64_t{2})})
                .GetStatus()
                .GetCode(),
            StatusCode::kInvalidArgument);

  const auto null_sk =
      ExecuteFunction("kll_quantiles.extract_int64", {Value(), Value(2)});
  ASSERT_TRUE(null_sk.HasValue());
  EXPECT_TRUE(null_sk.Value().IsNull());

  const auto ok =
      ExecuteFunction("kll_quantiles.extract_int64", {sketch, Value(2)});
  ASSERT_TRUE(ok.HasValue()) << ok.GetStatus();
  ASSERT_TRUE(ok.Value().IsArray());
  EXPECT_EQ(ok.Value().ArrayElements(),
            (std::vector<Value>{Value(int64_t{10}), Value(int64_t{30}),
                                Value(int64_t{30})}));
}

}  // namespace
}  // namespace tinylamb
