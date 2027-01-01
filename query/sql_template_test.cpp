/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "query/sql_template.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string_view>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/random_string.hpp"
#include "common/test_util.hpp"
#include "common/value_type.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "expression/array_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/collation.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/interval_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/query_expression.hpp"
#include "expression/scalar_utils.hpp"
#include "expression/statement.hpp"
#include "query/googlesql_ast.hpp"
#include "query/googlesql_ast_visitor.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/plan_cache.hpp"
#include "query/sql_engine.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/vector.hpp"

namespace tinylamb {
namespace {

std::unique_ptr<Statement> ParseSql(std::string_view sql) {
  GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(sql);
  EXPECT_TRUE(parsed.ok) << parsed.error;
  if (!parsed.ok) {
    return nullptr;
  }
  auto ast = GoogleSqlAstParser::Parse(parsed.ast);
  EXPECT_EQ(ast.GetStatus(), Status::kSuccess);
  if (!ast.HasValue()) {
    return nullptr;
  }
  auto visited = GoogleSqlAstVisitor::Visit(*ast.Value(), sql);
  return visited.HasValue() ? visited.MoveValue() : nullptr;
}

TEST(SqlTemplateTest, FingerprintsIgnoreLiterals) {
  const SqlTemplate left = ExtractSqlTemplate(
      "SELECT c_id FROM customer WHERE c_w_id = 1 AND c_id = 4;");
  const SqlTemplate right = ExtractSqlTemplate(
      "SELECT c_id FROM customer WHERE c_w_id = 9 AND c_id = 12;");
  EXPECT_TRUE(left.templatable);
  EXPECT_EQ(left.fingerprint, right.fingerprint);
  ASSERT_EQ(left.parameters.size(), 2);
  EXPECT_EQ(left.parameters[0], Value(1));
  EXPECT_EQ(left.parameters[1], Value(4));
  EXPECT_EQ(right.parameters[0], Value(9));
  EXPECT_EQ(right.parameters[1], Value(12));
}

TEST(SqlTemplateTest, StatementRuntimeIdChangesOnCopyButNotSelfAssignment) {
  SelectStatement source;
  SelectStatement copy(source);
  EXPECT_NE(copy.RuntimeId(), source.RuntimeId());
  const uint64_t first_copy_id = copy.RuntimeId();
  copy = source;
  EXPECT_NE(copy.RuntimeId(), first_copy_id);
  EXPECT_NE(copy.RuntimeId(), source.RuntimeId());

  const uint64_t assigned_id = copy.RuntimeId();
  const SelectStatement* alias = &copy;
  copy = *alias;
  EXPECT_EQ(copy.RuntimeId(), assigned_id);
}

TEST(SqlTemplateTest, LeavesLimitAndStringsTyped) {
  const SqlTemplate extracted = ExtractSqlTemplate(
      "SELECT c_id FROM customer WHERE c_last = 'Last#4' ORDER BY c_first "
      "LIMIT 1;");
  EXPECT_NE(extracted.fingerprint.find("LIMIT ?"), std::string::npos);
  ASSERT_EQ(extracted.parameters.size(), 2U);
  EXPECT_EQ(extracted.parameters[0], Value(std::string("Last#4")));
  EXPECT_EQ(extracted.parameters[1], Value(int64_t{1}));
}

TEST(SqlTemplateTest, KeywordDetectionRemainsCaseInsensitive) {
  const SqlTemplate upper =
      ExtractSqlTemplate("SELECT a FROM t LIMIT 1 OFFSET 2 INTERVAL 3 DAY;");
  const SqlTemplate lower =
      ExtractSqlTemplate("select a from t limit 1 offset 2 interval 3 day;");
  ASSERT_EQ(upper.parameters.size(), 2U);
  EXPECT_EQ(upper.parameters[0], Value(int64_t{1}));
  EXPECT_EQ(upper.parameters[1], Value(int64_t{2}));
  EXPECT_EQ(lower.parameters, upper.parameters);
  EXPECT_EQ(upper.fingerprint,
            "SELECT a FROM t LIMIT ? OFFSET ? INTERVAL 3 DAY;");
  EXPECT_EQ(lower.fingerprint,
            "SELECT a FROM t LIMIT ? OFFSET ? INTERVAL 3 day;");

  const SqlTemplate identifier = ExtractSqlTemplate("SELECT limited FROM t;");
  EXPECT_NE(identifier.fingerprint.find("limited"), std::string::npos);
  EXPECT_FALSE(ExtractSqlTemplate("drop table t;").templatable);
}

TEST(SqlTemplateTest, BindsCachedSelectTree) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  auto original = ParseSql(
      "SELECT c_discount FROM customer WHERE c_w_id = 1 AND c_id = 4;");
  ASSERT_TRUE(original);
  const SqlTemplate templated = ExtractSqlTemplate(
      "SELECT c_discount FROM customer WHERE c_w_id = 8 AND c_id = 9;");
  auto bound_or = BindStatementLiterals(*original, templated.parameters);
  ASSERT_TRUE(bound_or.HasValue());
  auto bound = bound_or.MoveValue();
  ASSERT_EQ(bound->Type(), StatementType::kSelect);
  const auto& select = dynamic_cast<const SelectStatement&>(*bound);
  ASSERT_TRUE(select.WhereClause());
  EXPECT_NE(select.WhereClause()->ToString().find('8'), std::string::npos);
  EXPECT_NE(select.WhereClause()->ToString().find('9'), std::string::npos);
  EXPECT_EQ(select.WhereClause()->ToString().find("c_w_id = 1"),
            std::string::npos);
}

TEST(SqlTemplateTest, BindSelectPreservesLimitAndAttributes) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  // C1: BindSelect must re-apply has_limit_ (the constructor sets limit_ but
  // not has_limit_) and the QUALIFY/DISTINCT ON/WITH TIES/AS STRUCT clauses,
  // otherwise a template-cache hit silently drops them.
  {
    auto original = ParseSql("SELECT DISTINCT a FROM t WHERE a > 1 LIMIT 3;");
    ASSERT_TRUE(original);
    const SqlTemplate templated =
        ExtractSqlTemplate("SELECT DISTINCT a FROM t WHERE a > 5 LIMIT 3;");

    auto bound_or = BindStatementLiterals(*original, templated.parameters);

    ASSERT_TRUE(bound_or.HasValue());
    auto bound = bound_or.MoveValue();
    const auto& select = dynamic_cast<const SelectStatement&>(*bound);
    EXPECT_TRUE(select.HasLimit());
    EXPECT_EQ(select.Limit(), 3U);
    EXPECT_TRUE(select.Distinct());
  }

  {
    auto original = ParseSql(
        "SELECT a FROM t WHERE a > 1 QUALIFY ROW_NUMBER() OVER (ORDER BY a) "
        "<= 2;");
    ASSERT_TRUE(original);
    const SqlTemplate templated = ExtractSqlTemplate(
        "SELECT a FROM t WHERE a > 5 QUALIFY ROW_NUMBER() OVER (ORDER BY a) "
        "<= 4;");

    auto bound_or = BindStatementLiterals(*original, templated.parameters);

    ASSERT_TRUE(bound_or.HasValue());
    auto bound = bound_or.MoveValue();
    const auto& select = dynamic_cast<const SelectStatement&>(*bound);
    ASSERT_TRUE(select.Qualify());
    EXPECT_NE(select.Qualify()->ToString().find('4'), std::string::npos);
  }

  {
    auto original =
        ParseSql("SELECT DISTINCT ON (a) a, b FROM t WHERE b > 1 ORDER BY a;");
    ASSERT_TRUE(original);
    const SqlTemplate templated = ExtractSqlTemplate(
        "SELECT DISTINCT ON (a) a, b FROM t WHERE b > 5 ORDER BY a;");

    auto bound_or = BindStatementLiterals(*original, templated.parameters);

    ASSERT_TRUE(bound_or.HasValue());
    auto bound = bound_or.MoveValue();
    const auto& select = dynamic_cast<const SelectStatement&>(*bound);
    EXPECT_FALSE(select.DistinctOn().empty());
  }

  {
    auto original = ParseSql(
        "SELECT a FROM t WHERE a > 1 ORDER BY a FETCH FIRST 2 ROWS WITH TIES;");
    ASSERT_TRUE(original);
    ASSERT_TRUE(dynamic_cast<const SelectStatement&>(*original).WithTies());

    auto bound_or = BindStatementLiterals(
        *original, {Value(int64_t{5}), Value(int64_t{2})});

    ASSERT_TRUE(bound_or.HasValue());
    auto bound = bound_or.MoveValue();
    const auto& select = dynamic_cast<const SelectStatement&>(*bound);
    EXPECT_TRUE(select.WithTies());
    EXPECT_TRUE(select.HasLimit());
    EXPECT_EQ(select.Limit(), 2U);
  }

  {
    auto original = ParseSql("SELECT AS STRUCT a, b FROM t WHERE a > 1;");
    ASSERT_TRUE(original);
    const SqlTemplate templated =
        ExtractSqlTemplate("SELECT AS STRUCT a, b FROM t WHERE a > 5;");

    auto bound_or = BindStatementLiterals(*original, templated.parameters);

    ASSERT_TRUE(bound_or.HasValue());
    auto bound = bound_or.MoveValue();
    const auto& select = dynamic_cast<const SelectStatement&>(*bound);
    EXPECT_TRUE(select.AsStruct());
  }
}

TEST(SqlTemplateTest, BindSelectPreservesOrderByOrdinalResolved) {
  std::vector<NamedExpression> items;
  items.emplace_back("c", ConstantValueExp(Value(int64_t{1})));
  std::vector<SelectStatement::OrderByTerm> order_by;
  order_by.push_back({ConstantValueExp(Value(int64_t{1})), /*ascending=*/true,
                      std::nullopt, /*ordinal_resolved=*/true});
  const SelectStatement original(std::move(items), {"t"}, Expression(),
                                 std::move(order_by));

  auto bound_or =
      BindStatementLiterals(original, {Value(int64_t{7}), Value(int64_t{7})});

  ASSERT_TRUE(bound_or.HasValue());
  auto bound = bound_or.MoveValue();
  const auto& select = dynamic_cast<const SelectStatement&>(*bound);
  ASSERT_EQ(select.OrderBy().size(), 1U);
  EXPECT_TRUE(select.OrderBy()[0].ordinal_resolved);
}

TEST(SqlTemplateTest, BindSelectPreservesForUpdate) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  // FOR UPDATE is part of the statement's meaning, not a literal: a re-bind
  // that dropped the flag would replay a locking read as an unlocked one on
  // every template-cache hit.
  auto original = ParseSql("SELECT a FROM t WHERE a = 1 FOR UPDATE;");
  ASSERT_TRUE(original);
  EXPECT_TRUE(dynamic_cast<const SelectStatement&>(*original).ForUpdate());
  const SqlTemplate templated =
      ExtractSqlTemplate("SELECT a FROM t WHERE a = 9 FOR UPDATE;");
  auto bound_or = BindStatementLiterals(*original, templated.parameters);
  ASSERT_TRUE(bound_or.HasValue());
  auto bound = bound_or.MoveValue();
  const auto& select = dynamic_cast<const SelectStatement&>(*bound);
  EXPECT_TRUE(select.ForUpdate());
  ASSERT_TRUE(select.WhereClause());
  EXPECT_NE(select.WhereClause()->ToString().find('9'), std::string::npos);
}

TEST(SqlTemplateTest, BindSelectPreservesGroupAll) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  // `GROUP BY ()` is a placeholder constant key plus the IsGroupAll marker;
  // a re-bind that dropped the marker would replay group-all aggregates as
  // zero rows on empty input through the template-cache path.
  auto original = ParseSql("SELECT COUNT(*) FROM t GROUP BY ();");
  ASSERT_TRUE(original);
  EXPECT_TRUE(dynamic_cast<const SelectStatement&>(*original).IsGroupAll());
  const SqlTemplate templated =
      ExtractSqlTemplate("SELECT COUNT(*) FROM t GROUP BY ();");
  auto bound_or = BindStatementLiterals(*original, templated.parameters);
  ASSERT_TRUE(bound_or.HasValue()) << bound_or;
  const auto& select =
      dynamic_cast<const SelectStatement&>(*bound_or.MoveValue());
  EXPECT_TRUE(select.IsGroupAll())
      << "BindSelect must transcribe the GROUP BY () marker (like FOR UPDATE)";
}

// P363/432: the extractor parameterizes window frame offsets and LAG/LEAD
// arguments, but BindExpression had no kWindowFunctionExp arm: the default
// shared the subtree consuming zero parameters, so ANY windowed statement
// with a literal failed the global count check and permanently missed the
// template cache (every replay paid the external process parse).
TEST(SqlTemplateTest, BindsWindowLiteralsInTextOrder) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  auto original = ParseSql(
      "SELECT SUM(x) OVER (ORDER BY y ROWS BETWEEN 1 PRECEDING AND CURRENT "
      "ROW) FROM t WHERE a = 3;");
  ASSERT_TRUE(original);
  const SqlTemplate templated = ExtractSqlTemplate(
      "SELECT SUM(x) OVER (ORDER BY y ROWS BETWEEN 7 PRECEDING AND CURRENT "
      "ROW) FROM t WHERE a = 9;");
  ASSERT_EQ(templated.parameters.size(), 2U);
  auto bound_or = BindStatementLiterals(*original, templated.parameters);
  ASSERT_TRUE(bound_or.HasValue()) << bound_or;
  const auto& select =
      dynamic_cast<const SelectStatement&>(*bound_or.MoveValue());
  ASSERT_FALSE(select.SelectList().empty());
  const std::string rendered = select.SelectList()[0].expression->ToString();
  EXPECT_NE(rendered.find("7 PRECEDING"), std::string::npos) << rendered;
  ASSERT_TRUE(select.WhereClause() != nullptr);
  EXPECT_NE(select.WhereClause()->ToString().find('9'), std::string::npos);
}

// P363/432: the binder's kIntervalExp arm rebuilds the interval from folded
// AST metadata and cannot distinguish INTERVAL '5' DAY (text extractor
// parameterized the quoted amount) from INTERVAL 5 DAY (verbatim).  The
// extractor now keeps any quoted amount verbatim -- same treatment as the
// bare number -- so extraction and binding agree on consuming nothing.
TEST(SqlTemplateTest, QuotedIntervalAmountStaysInTemplate) {
  const SqlTemplate single_string =
      ExtractSqlTemplate("SELECT d + INTERVAL '5 hours' FROM t WHERE x = 1;");
  EXPECT_TRUE(single_string.templatable);
  ASSERT_EQ(single_string.parameters.size(), 1U)
      << "the interval amount must not be parameterized";
  EXPECT_NE(single_string.fingerprint.find("INTERVAL '5 hours'"),
            std::string::npos);
  const SqlTemplate typed =
      ExtractSqlTemplate("SELECT d + INTERVAL '5' HOUR FROM t WHERE x = 1;");
  ASSERT_EQ(typed.parameters.size(), 1U);
  EXPECT_NE(typed.fingerprint.find("INTERVAL '5' HOUR"), std::string::npos);
  // Doubled quotes inside the amount keep the string scan aligned (it stays
  // verbatim, so the fingerprint must close at the real end).
  const SqlTemplate escaped =
      ExtractSqlTemplate("SELECT d + INTERVAL '5''x' hours FROM t;");
  EXPECT_NE(escaped.fingerprint.find("INTERVAL '5''x' hours"),
            std::string::npos);
}

// P363/432: INSERT..SELECT literals were parameterized by the extractor but
// SetQuery passed the SELECT through unbound, so every INSERT..SELECT with a
// literal missed the template cache forever.
TEST(SqlTemplateTest, BindsInsertSelectQueryLiterals) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  auto original = ParseSql("INSERT INTO u SELECT a FROM t WHERE a = 5;");
  ASSERT_TRUE(original);
  const SqlTemplate templated =
      ExtractSqlTemplate("INSERT INTO u SELECT a FROM t WHERE a = 9;");
  ASSERT_EQ(templated.parameters.size(), 1U);
  auto bound_or = BindStatementLiterals(*original, templated.parameters);
  ASSERT_TRUE(bound_or.HasValue()) << bound_or;
  const auto& insert =
      dynamic_cast<const InsertStatement&>(*bound_or.MoveValue());
  ASSERT_TRUE(insert.Query() != nullptr);
  ASSERT_TRUE(insert.Query()->WhereClause() != nullptr);
  EXPECT_NE(insert.Query()->WhereClause()->ToString().find('9'),
            std::string::npos);
}

TEST(SqlTemplateTest, BindsCompositeStockLookup) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  auto original = ParseSql(
      "SELECT s_quantity, s_data FROM stock WHERE s_w_id = 1 AND s_i_id = 2;");
  ASSERT_TRUE(original);
  const SqlTemplate templated = ExtractSqlTemplate(
      "SELECT s_quantity, s_data FROM stock WHERE s_w_id = 1 AND s_i_id = 7;");
  auto bound_or = BindStatementLiterals(*original, templated.parameters);
  ASSERT_TRUE(bound_or.HasValue());
  auto bound = bound_or.MoveValue();
  const auto& select = dynamic_cast<const SelectStatement&>(*bound);
  EXPECT_EQ(select.WhereClause()->ToString(),
            "((s_w_id = 1) AND (s_i_id = 7))");
}

TEST(SqlTemplateTest, BindsDateLiteralsPreservingTheDateType) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  auto original = ParseSql("SELECT d FROM t WHERE d <= date '1998-09-18';");
  ASSERT_TRUE(original);
  const SqlTemplate templated =
      ExtractSqlTemplate("SELECT d FROM t WHERE d <= date '1994-01-01';");
  ASSERT_TRUE(templated.templatable);
  auto bound_or = BindStatementLiterals(*original, templated.parameters);
  ASSERT_TRUE(bound_or.HasValue());
  auto bound = bound_or.MoveValue();
  const auto& select = dynamic_cast<const SelectStatement&>(*bound);
  ASSERT_TRUE(select.WhereClause());
  const auto& binary = select.WhereClause()->AsBinaryExpression();
  const Value date = binary.Right()->AsConstantValue().GetValue();
  EXPECT_EQ(date.type, ValueType::kDate);
  EXPECT_EQ(date.AsString(), "1994-01-01");
}

TEST(SqlTemplateTest, ExtractsNegativeLiteralsWithoutTheSign) {
  const SqlTemplate negative = ExtractSqlTemplate("SELECT -5, -5.5;");
  ASSERT_EQ(negative.parameters.size(), 2);
  EXPECT_EQ(negative.parameters[0], Value(5));
  EXPECT_EQ(negative.parameters[1], Value(5.5));
  const SqlTemplate same_shape = ExtractSqlTemplate("SELECT -7, -1.25;");
  EXPECT_EQ(negative.fingerprint, same_shape.fingerprint);
}

TEST(SqlTemplateTest, BindsNegativeLiteralWithoutDoubleNegation) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  auto original = ParseSql("SELECT -5;");
  ASSERT_TRUE(original);
  const SqlTemplate templated = ExtractSqlTemplate("SELECT -7;");
  auto bound_or = BindStatementLiterals(*original, templated.parameters);
  ASSERT_TRUE(bound_or.HasValue());
  auto bound = bound_or.MoveValue();
  const auto& select = dynamic_cast<const SelectStatement&>(*bound);
  ASSERT_EQ(select.SelectList().size(), 1);
  EXPECT_EQ(select.SelectList()[0].expression->ToString(), "(-7)");
}

}  // namespace
}  // namespace tinylamb

namespace tinylamb {
namespace {

TEST(SqlTemplateTest, ExtractsEscapedQuotesInsideStringLiterals) {
  // A doubled '' inside a quoted literal is one quote character, not the end
  // of the literal (sql_template.cpp escaped-quote handling).
  const SqlTemplate extracted = ExtractSqlTemplate("SELECT 'it''s';");
  ASSERT_TRUE(extracted.templatable);
  ASSERT_EQ(extracted.parameters.size(), 1U);
  EXPECT_EQ(extracted.parameters[0], Value("it's"));
  EXPECT_EQ(extracted.fingerprint, "SELECT '?';");
}

TEST(SqlTemplateTest, PreservesLineCommentsInFingerprint) {
  // "--" comments are stripped to a single separator space in the fingerprint
  // so trace comments do not fragment the template cache.
  const SqlTemplate extracted =
      ExtractSqlTemplate("SELECT 1 -- trailing note\n;");
  EXPECT_EQ(extracted.fingerprint, "SELECT 0 ;");
  ASSERT_EQ(extracted.parameters.size(), 1U);
  EXPECT_EQ(extracted.parameters[0], Value(1));
}

TEST(SqlTemplateTest, PreservesBlockCommentsInFingerprint) {
  const SqlTemplate extracted =
      ExtractSqlTemplate("SELECT 1 /* block note */;");
  EXPECT_EQ(extracted.fingerprint, "SELECT 0 ;");
  ASSERT_EQ(extracted.parameters.size(), 1U);
  EXPECT_EQ(extracted.parameters[0], Value(1));
}

TEST(SqlTemplateTest, ExtractsFloatExponentLiterals) {
  const SqlTemplate extracted = ExtractSqlTemplate("SELECT 1e3, 2.5e-2, 3E+4;");
  ASSERT_TRUE(extracted.templatable);
  ASSERT_EQ(extracted.parameters.size(), 3U);
  EXPECT_EQ(extracted.parameters[0], Value(1000.0));
  EXPECT_EQ(extracted.parameters[1], Value(0.025));
  EXPECT_EQ(extracted.parameters[2], Value(30000.0));
  EXPECT_EQ(extracted.fingerprint, "SELECT 0.0, 0.0, 0.0;");
}

TEST(SqlTemplateTest, BindStatementLiteralsParameterUnderflowThrows) {
  // Two constants in the cached tree but only one parameter supplied.
  auto statement = std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{NamedExpression("k", ColumnValueExp("k"))},
      std::vector<std::string>{"t"},
      BinaryExpressionExp(
          BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kEquals,
                              ConstantValueExp(Value(1))),
          BinaryOperation::kAnd,
          BinaryExpressionExp(ColumnValueExp("b"), BinaryOperation::kEquals,
                              ConstantValueExp(Value(2)))));
  EXPECT_FALSE(BindStatementLiterals(*statement, {Value(9)}).HasValue());
}

TEST(SqlTemplateTest, BindStatementLiteralsPreservesAliases) {
  // BindSelect copies the alias table into the bound statement.
  auto statement = std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{NamedExpression("k", ColumnValueExp("k"))},
      std::vector<std::string>{"t"},
      BinaryExpressionExp(ColumnValueExp("k"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(1))));
  statement->AddAlias("alias_t", "t");
  auto bound_or = BindStatementLiterals(*statement, {Value(7)});
  ASSERT_TRUE(bound_or.HasValue());
  auto bound = bound_or.MoveValue();
  ASSERT_EQ(bound->Type(), StatementType::kSelect);
  const auto& select = dynamic_cast<const SelectStatement&>(*bound);
  EXPECT_EQ(select.WhereClause()->ToString(), "(k = 7)");
  const auto& aliases = select.Aliases();
  const auto found = aliases.find("alias_t");
  ASSERT_NE(found, aliases.end());
  EXPECT_EQ(found->second, "t");
}

TEST(SqlTemplateTest, BindStatementLiteralsRejectsDdl) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  auto create = ParseSql("CREATE TABLE t (a INT64);");
  ASSERT_TRUE(create);
  EXPECT_FALSE(BindStatementLiterals(*create, {}).HasValue());
}

TEST(SqlTemplateTest, BindStatementLiteralsParameterCountMismatchThrows) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  auto statement = ParseSql("SELECT 1;");
  ASSERT_TRUE(statement);
  EXPECT_FALSE(
      BindStatementLiterals(*statement, {Value(5), Value(6)}).HasValue());
}

// Cached tree shaped like the parsed miss statement
// "SELECT a FROM t WHERE a = 1 ORDER BY b + 2".
std::shared_ptr<SelectStatement> WhereOrderByTree() {
  return std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{NamedExpression("a", ColumnValueExp("a"))},
      std::vector<std::string>{"t"},
      BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(1))),
      std::vector<SelectStatement::OrderByTerm>{
          {BinaryExpressionExp(ColumnValueExp("b"), BinaryOperation::kAdd,
                               ConstantValueExp(Value(2))),
           true, std::nullopt}});
}

TEST(SqlTemplateTest, BindsWhereBeforeOrderByInTextOrder) {
  // Regression: BindSelect used to bind ORDER BY
  // before WHERE, so re-binding the cached "...WHERE a=1 ORDER BY b+2" tree
  // with parameters [7, 9] extracted from "...WHERE a=7 ORDER BY b+9"
  // executed "WHERE a=9 ORDER BY b+7".  Parameters are extracted in text
  // order, so binding must consume WHERE's parameter first.
  const SqlTemplate hit =
      ExtractSqlTemplate("SELECT a FROM t WHERE a = 7 ORDER BY b + 9;");
  ASSERT_EQ(hit.parameters.size(), 2U);
  EXPECT_EQ(hit.parameters[0], Value(7));
  EXPECT_EQ(hit.parameters[1], Value(9));
  auto bound_or = BindStatementLiterals(*WhereOrderByTree(), hit.parameters);
  ASSERT_TRUE(bound_or.HasValue());
  auto bound = bound_or.MoveValue();
  ASSERT_EQ(bound->Type(), StatementType::kSelect);
  const auto& select = dynamic_cast<const SelectStatement&>(*bound);
  ASSERT_TRUE(select.WhereClause());
  EXPECT_EQ(select.WhereClause()->ToString(), "(a = 7)");
  ASSERT_EQ(select.OrderBy().size(), 1U);
  EXPECT_TRUE(select.OrderBy()[0].ascending);
  EXPECT_EQ(select.OrderBy()[0].expression->ToString(), "(b + 9)");
}

TEST(SqlTemplateTest, RepeatedBindsOfSameParametersStayStable) {
  // Same-fingerprint re-execution with identical literals must produce the
  // identical tree every time (no double swap).
  const SqlTemplate hit =
      ExtractSqlTemplate("SELECT a FROM t WHERE a = 7 ORDER BY b + 9;");
  auto first_or = BindStatementLiterals(*WhereOrderByTree(), hit.parameters);
  ASSERT_TRUE(first_or.HasValue());
  auto first = first_or.MoveValue();
  auto second_or = BindStatementLiterals(*WhereOrderByTree(), hit.parameters);
  ASSERT_TRUE(second_or.HasValue());
  auto second = second_or.MoveValue();
  const auto& one = dynamic_cast<const SelectStatement&>(*first);
  const auto& two = dynamic_cast<const SelectStatement&>(*second);
  ASSERT_TRUE(one.WhereClause());
  ASSERT_TRUE(two.WhereClause());
  EXPECT_EQ(one.WhereClause()->ToString(), "(a = 7)");
  EXPECT_EQ(one.WhereClause()->ToString(), two.WhereClause()->ToString());
  ASSERT_EQ(one.OrderBy().size(), 1U);
  ASSERT_EQ(two.OrderBy().size(), 1U);
  EXPECT_EQ(one.OrderBy()[0].expression->ToString(), "(b + 9)");
  EXPECT_EQ(one.OrderBy()[0].expression->ToString(),
            two.OrderBy()[0].expression->ToString());
}

TEST(SqlTemplateTest, BindsJoinConditionBeforeWhereClause) {
  // Regression (§7.1): JOIN ON conditions appear before WHERE in the text;
  // binding WHERE first swapped their parameters, executing
  // "ON ja=1 ... WHERE wb=2" as "ON ja=2 ... WHERE wb=1".
  auto cached = std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{NamedExpression("v", ColumnValueExp("v"))},
      std::vector<std::string>{"t"},
      BinaryExpressionExp(ColumnValueExp("wb"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(2))));
  std::vector<SelectSource> sources;
  sources.emplace_back("t", "t", nullptr, JoinType::kCross, nullptr);
  sources.emplace_back(
      "u", "u", nullptr, JoinType::kInner,
      BinaryExpressionExp(ColumnValueExp("ja"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(1))));
  cached->SetSources(std::move(sources));

  const SqlTemplate hit =
      ExtractSqlTemplate("SELECT v FROM t JOIN u ON ja = 11 WHERE wb = 22;");
  ASSERT_EQ(hit.parameters.size(), 2U);
  EXPECT_EQ(hit.parameters[0], Value(11));
  EXPECT_EQ(hit.parameters[1], Value(22));
  auto bound_or = BindStatementLiterals(*cached, hit.parameters);
  ASSERT_TRUE(bound_or.HasValue());
  auto bound = bound_or.MoveValue();
  const auto& select = dynamic_cast<const SelectStatement&>(*bound);
  ASSERT_EQ(select.Sources().size(), 2U);
  ASSERT_TRUE(select.Sources()[1].join_condition);
  EXPECT_EQ(select.Sources()[1].join_condition->ToString(), "(ja = 11)");
  ASSERT_TRUE(select.WhereClause());
  EXPECT_EQ(select.WhereClause()->ToString(), "(wb = 22)");
}

TEST(SqlTemplateTest, BindsGroupingClausesBeforeOrderBy) {
  // Text order is GROUP BY -> HAVING -> ORDER BY; the old bind order
  // (ORDER BY before GROUP BY/HAVING) consumed ORDER BY's parameter first
  // and threw an underflow on "...HAVING k > 30 ORDER BY k + 40".
  auto cached = std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{NamedExpression("k", ColumnValueExp("k"))},
      std::vector<std::string>{"t"}, Expression{},
      std::vector<SelectStatement::OrderByTerm>{
          {BinaryExpressionExp(ColumnValueExp("k"), BinaryOperation::kAdd,
                               ConstantValueExp(Value(4))),
           true, std::nullopt}});
  cached->SetGroupBy(std::vector<Expression>{ColumnValueExp("k")});
  cached->SetHaving(BinaryExpressionExp(ColumnValueExp("k"),
                                        BinaryOperation::kGreaterThan,
                                        ConstantValueExp(Value(3))));

  const SqlTemplate hit = ExtractSqlTemplate(
      "SELECT k FROM t GROUP BY k HAVING k > 30 ORDER BY k + 40;");
  ASSERT_EQ(hit.parameters.size(), 2U);
  EXPECT_EQ(hit.parameters[0], Value(30));
  EXPECT_EQ(hit.parameters[1], Value(40));
  auto bound_or = BindStatementLiterals(*cached, hit.parameters);
  ASSERT_TRUE(bound_or.HasValue());
  auto bound = bound_or.MoveValue();
  const auto& select = dynamic_cast<const SelectStatement&>(*bound);
  ASSERT_EQ(select.GroupBy().size(), 1U);
  EXPECT_EQ(select.GroupBy()[0]->ToString(), "k");
  ASSERT_TRUE(select.Having());
  EXPECT_EQ(select.Having()->ToString(), "(k > 30)");
  ASSERT_EQ(select.OrderBy().size(), 1U);
  EXPECT_EQ(select.OrderBy()[0].expression->ToString(), "(k + 40)");
}

TEST(SqlTemplateTest, RebindsParsedTreeWithoutSwappingClauses) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  auto miss = ParseSql("SELECT a FROM t WHERE a = 1 ORDER BY b + 2;");
  ASSERT_TRUE(miss);
  const SqlTemplate hit =
      ExtractSqlTemplate("SELECT a FROM t WHERE a = 7 ORDER BY b + 9;");
  auto bound_or = BindStatementLiterals(*miss, hit.parameters);
  ASSERT_TRUE(bound_or.HasValue());
  auto bound = bound_or.MoveValue();
  const auto& select = dynamic_cast<const SelectStatement&>(*bound);
  ASSERT_TRUE(select.WhereClause());
  EXPECT_EQ(select.WhereClause()->ToString(), "(a = 7)");
  ASSERT_EQ(select.OrderBy().size(), 1U);
  EXPECT_EQ(select.OrderBy()[0].expression->ToString(), "(b + 9)");
}

TEST(SqlTemplateTest, BindsWithQueriesBeforeMainSelect) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  auto miss = ParseSql("WITH w AS (SELECT 1 AS x) SELECT x + 2 FROM w;");
  ASSERT_TRUE(miss);
  const SqlTemplate hit =
      ExtractSqlTemplate("WITH w AS (SELECT 9 AS x) SELECT x + 8 FROM w;");
  ASSERT_EQ(hit.parameters.size(), 2U);
  EXPECT_EQ(hit.parameters[0], Value(9));
  EXPECT_EQ(hit.parameters[1], Value(8));
  auto bound_or = BindStatementLiterals(*miss, hit.parameters);
  ASSERT_TRUE(bound_or.HasValue());
  auto bound = bound_or.MoveValue();
  const auto& select = dynamic_cast<const SelectStatement&>(*bound);
  ASSERT_EQ(select.WithQueries().count("w"), 1U);
  const auto& w = *select.WithQueries().at("w");
  ASSERT_EQ(w.SelectList().size(), 1U);
  EXPECT_EQ(w.SelectList()[0].expression->ToString(), "9");
  ASSERT_EQ(select.SelectList().size(), 1U);
  EXPECT_EQ(select.SelectList()[0].expression->ToString(), "(x + 8)");
}

TEST(SqlTemplateTest, FingerprintIgnoresQuoteInsideQuotedIdentifier) {
  // Regression: the apostrophe inside the quoted
  // identifier used to start a bogus string literal, polluting both the
  // fingerprint and the parameter list.
  const SqlTemplate extracted =
      ExtractSqlTemplate("SELECT \"it's\" FROM t WHERE a = 1;");
  ASSERT_TRUE(extracted.templatable);
  ASSERT_EQ(extracted.parameters.size(), 1U);
  EXPECT_EQ(extracted.parameters[0], Value(1));
  EXPECT_EQ(extracted.fingerprint, "SELECT \"it's\" FROM t WHERE a = 0;");
  const SqlTemplate other =
      ExtractSqlTemplate("SELECT \"it's\" FROM t WHERE a = 2;");
  EXPECT_EQ(extracted.fingerprint, other.fingerprint);
  const SqlTemplate doubled = ExtractSqlTemplate(R"(SELECT "a""b";)");
  EXPECT_EQ(doubled.fingerprint, "SELECT \"a\"\"b\";");
  EXPECT_TRUE(doubled.parameters.empty());
}

TEST(SqlTemplateTest, FingerprintIgnoresQuoteInsideBacktickIdentifier) {
  const SqlTemplate extracted =
      ExtractSqlTemplate("SELECT `it's` FROM t WHERE b = 5;");
  ASSERT_TRUE(extracted.templatable);
  ASSERT_EQ(extracted.parameters.size(), 1U);
  EXPECT_EQ(extracted.parameters[0], Value(5));
  EXPECT_EQ(extracted.fingerprint, "SELECT `it's` FROM t WHERE b = 0;");
}

TEST(SqlTemplateTest, FingerprintHandlesDollarQuotedStrings) {
  const SqlTemplate plain = ExtractSqlTemplate("SELECT $$it's$$;");
  ASSERT_EQ(plain.parameters.size(), 1U);
  EXPECT_EQ(plain.parameters[0], Value("it's"));
  EXPECT_EQ(plain.fingerprint, "SELECT '?';");
  const SqlTemplate tagged = ExtractSqlTemplate("SELECT $n$it's$n$;");
  ASSERT_EQ(tagged.parameters.size(), 1U);
  EXPECT_EQ(tagged.parameters[0], Value("it's"));
  EXPECT_EQ(tagged.fingerprint, "SELECT '?';");
  const SqlTemplate other = ExtractSqlTemplate("SELECT $n$other$n$;");
  EXPECT_EQ(other.fingerprint, plain.fingerprint);
  EXPECT_NE(other.parameters[0], plain.parameters[0]);
}

TEST(SqlTemplateTest, FingerprintIgnoresQuotesInsideComments) {
  // Quote characters inside -- or /* */ comments must not open string
  // literals; closed comments are stripped to separator spaces.
  const SqlTemplate extracted =
      ExtractSqlTemplate("SELECT 1 /* don't */ FROM t WHERE a = 2 -- won't\n;");
  ASSERT_EQ(extracted.parameters.size(), 2U);
  EXPECT_EQ(extracted.parameters[0], Value(1));
  EXPECT_EQ(extracted.parameters[1], Value(2));
  EXPECT_EQ(extracted.fingerprint, "SELECT 0 FROM t WHERE a = 0 ;");
}

TEST(SqlTemplateTest, FingerprintSeparatesIdentifierFromLiteralShapes) {
  // Same parameter count but different identifiers must not collide.
  const SqlTemplate quoted =
      ExtractSqlTemplate("SELECT \"it's\" FROM t WHERE a = 1;");
  const SqlTemplate bare = ExtractSqlTemplate("SELECT its FROM t WHERE a = 1;");
  ASSERT_EQ(quoted.parameters.size(), bare.parameters.size());
  EXPECT_NE(quoted.fingerprint, bare.fingerprint);
}

TEST(SqlTemplateTest, HexIntegerLiteralsStayOutOfTemplates) {
  // PRODUCTION BUG (fixed): the template scanner only understood decimal
  // digits, so SELECT 0x2A parameterized a poisoned Int64(0) while the AST
  // visitor decodes the literal as 42 -- the first execution answered 42 and
  // every template-cache hit afterwards answered 0.  Hex literals are raw
  // bit patterns (0xFFFFFFFFFFFFFFFF == -1); they must never be bound from
  // a decimal parameter.
  const SqlTemplate extracted = ExtractSqlTemplate("SELECT 0x2A;");
  EXPECT_FALSE(extracted.templatable);
  EXPECT_TRUE(extracted.parameters.empty());
  EXPECT_EQ(extracted.fingerprint, "SELECT 0x2A;");

  const SqlTemplate uppercase = ExtractSqlTemplate("SELECT 0XFF;");
  EXPECT_FALSE(uppercase.templatable);
  EXPECT_TRUE(uppercase.parameters.empty());
  EXPECT_EQ(uppercase.fingerprint, "SELECT 0XFF;");

  // In a predicate: the literal keeps the statement verbatim, but the
  // ordinary decimal on the other side still parameterizes (statement is
  // non-templatable as a whole).
  const SqlTemplate mixed =
      ExtractSqlTemplate("SELECT a FROM t WHERE a = 0x10 AND b = 7;");
  EXPECT_FALSE(mixed.templatable);
  ASSERT_EQ(mixed.parameters.size(), 1U);
  EXPECT_EQ(mixed.parameters[0], Value(7));
  EXPECT_EQ(mixed.fingerprint, "SELECT a FROM t WHERE a = 0x10 AND b = 0;");

  // A bare "0x" (no hex digits) is not a hex literal: the decimal scanner
  // keeps its ordinary path (the query would not parse anyway).
  const SqlTemplate bare = ExtractSqlTemplate("SELECT 0x;");
  ASSERT_EQ(bare.parameters.size(), 1U);
  EXPECT_EQ(bare.parameters[0], Value(0));
}

TEST(SqlTemplateTest, TimestampLiteralParametersAreUtcNormalized) {
  // PRODUCTION BUG (fixed): the first parse normalized a TIMESTAMP '...'
  // literal to UTC, but the template/plan caches replayed the RAW string
  // parameter on later runs, so the identical SQL returned a different value
  // the second time.
  const SqlTemplate one =
      ExtractSqlTemplate("SELECT TIMESTAMP '2024-01-01 00:00:00+09:00';");
  ASSERT_EQ(one.parameters.size(), 1U);
  EXPECT_EQ(one.parameters[0].type, ValueType::kTimestamp);
  EXPECT_EQ(one.parameters[0].AsString(), "2023-12-31 15:00:00+00");

  // Plain strings and non-TIMESTAMP keywords must stay untouched.
  const SqlTemplate plain =
      ExtractSqlTemplate("SELECT '2024-01-01 00:00:00+09:00';");
  ASSERT_EQ(plain.parameters.size(), 1U);
  EXPECT_EQ(plain.parameters[0].value.varchar_value,
            "2024-01-01 00:00:00+09:00");

  const SqlTemplate comment =
      ExtractSqlTemplate("SELECT 'TIMESTAMP is great';");
  ASSERT_EQ(comment.parameters.size(), 1U);
  EXPECT_EQ(comment.parameters[0].value.varchar_value, "TIMESTAMP is great");

  // DATE literals keep their own typed handling (unaffected).
  const SqlTemplate date = ExtractSqlTemplate("SELECT DATE '2024-01-01';");
  ASSERT_EQ(date.parameters.size(), 1U);
  EXPECT_EQ(date.parameters[0].value.varchar_value, "2024-01-01");
}

TEST(SqlTemplateTest, BindsInSubqueryTestBeforeSubqueryBody) {
  // Regression (§7.1): inside "11 IN (SELECT ... u.k = 22)" the tested
  // literal appears in the text before the subquery body; binding the
  // subquery first executed "22 IN (... u.k = 11)".
  auto inner = std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{NamedExpression("j", ColumnValueExp("j"))},
      std::vector<std::string>{"u"},
      BinaryExpressionExp(ColumnValueExp("k"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(2))));
  auto cached = std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{NamedExpression("x", ColumnValueExp("x"))},
      std::vector<std::string>{"t"},
      QueryExpressionExp(inner, ConstantValueExp(Value(1)), false, false));

  const SqlTemplate hit = ExtractSqlTemplate(
      "SELECT x FROM t WHERE 11 IN (SELECT j FROM u WHERE u.k = 22);");
  ASSERT_EQ(hit.parameters.size(), 2U);
  EXPECT_EQ(hit.parameters[0], Value(11));
  EXPECT_EQ(hit.parameters[1], Value(22));
  auto bound_or = BindStatementLiterals(*cached, hit.parameters);
  ASSERT_TRUE(bound_or.HasValue());
  auto bound = bound_or.MoveValue();
  const auto& select = dynamic_cast<const SelectStatement&>(*bound);
  ASSERT_TRUE(select.WhereClause());
  ASSERT_EQ(select.WhereClause()->Type(), TypeTag::kQueryExp);
  const auto& query_expression = select.WhereClause()->AsQueryExpression();
  ASSERT_TRUE(query_expression.Test());
  EXPECT_EQ(query_expression.Test()->ToString(), "11");
  const auto& subquery = *query_expression.Query();
  ASSERT_TRUE(subquery.WhereClause());
  EXPECT_EQ(subquery.WhereClause()->ToString(), "(k = 22)");
}

std::shared_ptr<SelectStatement> LiteralCteBody(const char* column,
                                                int64_t literal) {
  return std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{
          NamedExpression(column, ColumnValueExp(column))},
      std::vector<std::string>{"t"},
      BinaryExpressionExp(ColumnValueExp(column), BinaryOperation::kEquals,
                          ConstantValueExp(Value(literal))));
}

TEST(SqlTemplateTest, MultiWithWithLiteralsBindsInDeclarationOrder) {
  // T2540: WithQueries() is an unordered_map, but the parser-recorded
  // WithQueryOrder() recovers declaration order, so bodies must bind
  // positionally in DECLARATION order (ExtractSqlTemplate emits parameters
  // strictly left-to-right in the text) instead of being refused.
  auto cached = std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{NamedExpression("k", ColumnValueExp("k"))},
      std::vector<std::string>{"t"},
      BinaryExpressionExp(ColumnValueExp("k"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(3))));
  cached->AddWithQuery("zeta", LiteralCteBody("x", 1));
  cached->AddWithQuery("alpha", LiteralCteBody("y", 2));
  auto bound_or =
      BindStatementLiterals(*cached, {Value(7), Value(8), Value(9)});
  ASSERT_TRUE(bound_or.HasValue());
  auto bound = bound_or.MoveValue();
  const auto& select = dynamic_cast<const SelectStatement&>(*bound);
  // Declaration order survives the rebind -- NOT the old alphabetical one.
  ASSERT_EQ(select.WithQueryOrder().size(), 2U);
  EXPECT_EQ(select.WithQueryOrder()[0], "zeta");
  EXPECT_EQ(select.WithQueryOrder()[1], "alpha");
  // Positional parameters follow the text: zeta <- 7, alpha <- 8, main <- 9.
  const auto& zeta = *select.WithQueries().at("zeta");
  ASSERT_TRUE(zeta.WhereClause());
  EXPECT_EQ(zeta.WhereClause()->ToString(), "(x = 7)");
  const auto& alpha = *select.WithQueries().at("alpha");
  ASSERT_TRUE(alpha.WhereClause());
  EXPECT_EQ(alpha.WhereClause()->ToString(), "(y = 8)");
  ASSERT_TRUE(select.WhereClause());
  EXPECT_EQ(select.WhereClause()->ToString(), "(k = 9)");
}

TEST(SqlTemplateTest, BindsMultipleLiteralFreeWithQueries) {
  // Without literals the WITH bind order cannot mis-assign anything, so the
  // statement stays template-bindable.
  auto plain_body = [](const char* column) {
    return std::make_shared<SelectStatement>(
        std::vector<NamedExpression>{
            NamedExpression(column, ColumnValueExp(column))},
        std::vector<std::string>{"t"}, Expression{});
  };
  auto cached = std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{NamedExpression("k", ColumnValueExp("k"))},
      std::vector<std::string>{"t"},
      BinaryExpressionExp(ColumnValueExp("k"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(1))));
  cached->AddWithQuery("zeta", plain_body("x"));
  cached->AddWithQuery("alpha", plain_body("y"));
  auto bound_or = BindStatementLiterals(*cached, {Value(42)});
  ASSERT_TRUE(bound_or.HasValue());
  auto bound = bound_or.MoveValue();
  const auto& select = dynamic_cast<const SelectStatement&>(*bound);
  EXPECT_EQ(select.WithQueries().size(), 2U);
  ASSERT_TRUE(select.WhereClause());
  EXPECT_EQ(select.WhereClause()->ToString(), "(k = 42)");
}

TEST(SqlTemplateTest, BindSelectPreservesRecursiveWithMetadata) {
  // A template-cache replay of WITH RECURSIVE must keep the recursion
  // markers and the depth spec: losing them turns the self-reference into a
  // plain CTE, and the executor never builds the work table.
  auto body = std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{NamedExpression("n", ColumnValueExp("n"))},
      std::vector<std::string>{"t"}, Expression{});
  auto cached = std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{NamedExpression("n", ColumnValueExp("n"))},
      std::vector<std::string>{"t"},
      BinaryExpressionExp(ColumnValueExp("n"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(3))));
  cached->AddRecursiveWithQuery("t", body);
  cached->SetRecursiveDepth(
      "t", RecursiveDepthSpec{.column = "depth", .lower = 1, .upper = 10});
  auto bound_or = BindStatementLiterals(*cached, {Value(3)});
  ASSERT_TRUE(bound_or.HasValue());
  auto bound = bound_or.MoveValue();
  ASSERT_EQ(bound->Type(), StatementType::kSelect);
  const auto& rebound = dynamic_cast<const SelectStatement&>(*bound);
  EXPECT_TRUE(rebound.IsRecursiveWith("t"));
  const RecursiveDepthSpec* depth = rebound.RecursiveDepthOf("t");
  ASSERT_NE(depth, nullptr);
  EXPECT_EQ(depth->column, "depth");
  EXPECT_EQ(depth->upper, 10);
}

TEST(SqlTemplateTest, BindsRecursiveWithSetOperationOnce) {
  // A set operation keeps two views of the same operands: the flat
  // `UnionAll()` vectors and the explicit `SetOperationTree`, and both hold
  // the SAME branch nodes (plus a pre-branch copy of the head as `first`).
  // Binding both views consumed every literal twice, so the bind ended in a
  // parameter underflow and no recursive WITH body (whose body is a set
  // operation) could ever enter the template cache.
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  auto original = ParseSql(
      "WITH RECURSIVE t AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM t "
      "WHERE n < 3) SELECT n FROM t ORDER BY n;");
  ASSERT_NE(original, nullptr);
  const SqlTemplate templated = ExtractSqlTemplate(
      "WITH RECURSIVE t AS (SELECT 10 AS n UNION ALL SELECT n + 1 FROM t "
      "WHERE n < 12) SELECT n FROM t ORDER BY n;");
  ASSERT_TRUE(templated.templatable);
  ASSERT_EQ(templated.parameters.size(), 3U);
  auto bound_or = BindStatementLiterals(*original, templated.parameters);
  ASSERT_TRUE(bound_or.HasValue()) << bound_or.GetStatus().GetMessage();
  const auto& select = dynamic_cast<const SelectStatement&>(*bound_or.Value());
  EXPECT_TRUE(select.IsRecursiveWith("t"));
  const auto& body =
      dynamic_cast<const SelectStatement&>(*select.WithQueries().at("t"));
  ASSERT_EQ(body.SelectList().size(), 1U);
  EXPECT_EQ(body.SelectList()[0].expression->ToString(), "10");
  ASSERT_EQ(body.UnionAll().size(), 1U);
  EXPECT_EQ(body.UnionAll()[0]->SelectList()[0].expression->ToString(),
            "(n + 1)");
  // The tree's branches are the same nodes that were just bound, and its head
  // copy was bound from the parameters the head consumed -- not from the ones
  // that follow.
  const auto& tree = body.GetSetOperationTree();
  ASSERT_NE(tree, nullptr);
  ASSERT_EQ(tree->branches.size(), 1U);
  EXPECT_EQ(tree->branches[0].get(), body.UnionAll()[0].get());
  ASSERT_NE(tree->first, nullptr);
  EXPECT_EQ(tree->first->SelectList()[0].expression->ToString(), "10");
}

TEST(SqlTemplateTest, BindsRecursiveWithDepthBounds) {
  // `WITH DEPTH ... BETWEEN <lower> AND <upper>` keeps the bounds in the CTE's
  // metadata, not in an expression tree, but each bound written as an integer
  // literal is still a text literal and gets extracted as a parameter.  A
  // replay must take the new bounds; an UNBOUNDED side contributes none.
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  auto original = ParseSql(
      "WITH RECURSIVE t AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM t "
      "WHERE n < 3) WITH DEPTH BETWEEN 0 AND 2 SELECT n, depth FROM t;");
  ASSERT_NE(original, nullptr);
  const SqlTemplate templated = ExtractSqlTemplate(
      "WITH RECURSIVE t AS (SELECT 10 AS n UNION ALL SELECT n + 1 FROM t "
      "WHERE n < 12) WITH DEPTH BETWEEN 5 AND 7 SELECT n, depth FROM t;");
  ASSERT_TRUE(templated.templatable);
  ASSERT_EQ(templated.parameters.size(), 5U);
  auto bound_or = BindStatementLiterals(*original, templated.parameters);
  ASSERT_TRUE(bound_or.HasValue()) << bound_or.GetStatus().GetMessage();
  const auto& select = dynamic_cast<const SelectStatement&>(*bound_or.Value());
  const RecursiveDepthSpec* depth = select.RecursiveDepthOf("t");
  ASSERT_NE(depth, nullptr);
  EXPECT_EQ(depth->lower, 5);
  EXPECT_EQ(depth->upper, 7);
  EXPECT_TRUE(depth->lower_is_literal);
  EXPECT_TRUE(depth->upper_is_literal);
  const auto& body =
      dynamic_cast<const SelectStatement&>(*select.WithQueries().at("t"));
  EXPECT_EQ(body.SelectList()[0].expression->ToString(), "10");

  auto unbounded_original = ParseSql(
      "WITH RECURSIVE t AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM t "
      "WHERE n < 3) WITH DEPTH BETWEEN 0 AND UNBOUNDED SELECT n, depth FROM "
      "t;");
  ASSERT_NE(unbounded_original, nullptr);
  const SqlTemplate unbounded = ExtractSqlTemplate(
      "WITH RECURSIVE t AS (SELECT 10 AS n UNION ALL SELECT n + 1 FROM t "
      "WHERE n < 12) WITH DEPTH BETWEEN 5 AND UNBOUNDED SELECT n, depth FROM "
      "t;");
  ASSERT_TRUE(unbounded.templatable);
  ASSERT_EQ(unbounded.parameters.size(), 4U);
  auto unbounded_bound =
      BindStatementLiterals(*unbounded_original, unbounded.parameters);
  ASSERT_TRUE(unbounded_bound.HasValue())
      << unbounded_bound.GetStatus().GetMessage();
  const auto& unbounded_select =
      dynamic_cast<const SelectStatement&>(*unbounded_bound.Value());
  const RecursiveDepthSpec* unbounded_depth =
      unbounded_select.RecursiveDepthOf("t");
  ASSERT_NE(unbounded_depth, nullptr);
  EXPECT_EQ(unbounded_depth->lower, 5);
  EXPECT_TRUE(unbounded_depth->lower_is_literal);
  EXPECT_FALSE(unbounded_depth->upper_is_literal);
}

TEST(SqlTemplateTest, BindPreservesUpdateAndDeleteAliases) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "execute_query unavailable";
  }
  // "UPDATE tbl AS alias" / "DELETE FROM tbl AS alias" make bare alias
  // references denote the whole row; a rebind must not drop the alias.
  auto update = ParseSql("UPDATE t1 AS v SET c1 = 5 WHERE v.c2 = 3;");
  ASSERT_NE(update, nullptr);
  const SqlTemplate update_template =
      ExtractSqlTemplate("UPDATE t1 AS v SET c1 = 5 WHERE v.c2 = 3;");
  ASSERT_TRUE(update_template.templatable);
  auto bound_update_or =
      BindStatementLiterals(*update, update_template.parameters);
  ASSERT_TRUE(bound_update_or.HasValue());
  auto bound_update = bound_update_or.MoveValue();
  ASSERT_EQ(bound_update->Type(), StatementType::kUpdate);
  EXPECT_EQ(dynamic_cast<const UpdateStatement&>(*bound_update).Alias(), "v");

  auto remove = ParseSql("DELETE FROM t1 AS v WHERE v.c2 = 3;");
  ASSERT_NE(remove, nullptr);
  const SqlTemplate delete_template =
      ExtractSqlTemplate("DELETE FROM t1 AS v WHERE v.c2 = 3;");
  ASSERT_TRUE(delete_template.templatable);
  auto bound_delete_or =
      BindStatementLiterals(*remove, delete_template.parameters);
  ASSERT_TRUE(bound_delete_or.HasValue());
  auto bound_delete = bound_delete_or.MoveValue();
  ASSERT_EQ(bound_delete->Type(), StatementType::kDelete);
  EXPECT_EQ(dynamic_cast<const DeleteStatement&>(*bound_delete).Alias(), "v");
}

TEST(SqlTemplateTest, TripleQuotedStringsExtractedCorrectly) {
  const SqlTemplate single = ExtractSqlTemplate("SELECT '''abc\\ndef''';");
  ASSERT_TRUE(single.templatable);
  ASSERT_EQ(single.parameters.size(), 1U);
  EXPECT_EQ(single.parameters[0], Value(std::string("abc\ndef")));
  EXPECT_EQ(single.fingerprint, "SELECT '?';");

  const SqlTemplate multiline = ExtractSqlTemplate("SELECT '''abc\ndef''';");
  ASSERT_TRUE(multiline.templatable);
  ASSERT_EQ(multiline.parameters.size(), 1U);
  EXPECT_EQ(multiline.parameters[0], Value(std::string("abc\ndef")));

  const SqlTemplate triple_double =
      ExtractSqlTemplate("SELECT \"\"\"hello\nworld\"\"\";");
  ASSERT_TRUE(triple_double.templatable);
  ASSERT_EQ(triple_double.parameters.size(), 1U);
  EXPECT_EQ(triple_double.parameters[0], Value(std::string("hello\nworld")));
  EXPECT_EQ(triple_double.fingerprint, "SELECT '?';");

  const SqlTemplate unescaped = ExtractSqlTemplate("SELECT '''a'b\"''';");
  ASSERT_TRUE(unescaped.templatable);
  ASSERT_EQ(unescaped.parameters.size(), 1U);
  EXPECT_EQ(unescaped.parameters[0], Value(std::string("a'b\"")));

  const SqlTemplate doubled = ExtractSqlTemplate("SELECT '''a''b''';");
  ASSERT_TRUE(doubled.templatable);
  ASSERT_EQ(doubled.parameters.size(), 1U);
  EXPECT_EQ(doubled.parameters[0], Value(std::string("a'b")));

  const SqlTemplate raw = ExtractSqlTemplate("SELECT r'''abc\\ndef''';");
  ASSERT_TRUE(raw.templatable);
  ASSERT_EQ(raw.parameters.size(), 1U);
  EXPECT_EQ(raw.parameters[0], Value(std::string("abc\\ndef")));
  EXPECT_EQ(raw.fingerprint, "SELECT r'?';");
}

// A cached MERGE statement re-binds every literal-bearing slot: the ON
// condition, each clause's condition, SET values, and INSERT values. Dropping
// any of them turned a plan-cache hit into a stale-conditioned merge.
TEST(SqlTemplateTest, BindsCachedMergeTree) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  auto original = ParseSql(
      "MERGE INTO tgt AS t USING src AS s ON t.k = s.k AND t.v = 7 "
      "WHEN MATCHED AND s.nv = 'hit' THEN UPDATE SET v = 8 "
      "WHEN NOT MATCHED THEN INSERT (k, v) VALUES (9, 'ins');");
  ASSERT_TRUE(original);
  ASSERT_EQ(original->Type(), StatementType::kMerge);
  const SqlTemplate templated = ExtractSqlTemplate(
      "MERGE INTO tgt AS t USING src AS s ON t.k = s.k AND t.v = 7 "
      "WHEN MATCHED AND s.nv = 'hit' THEN UPDATE SET v = 8 "
      "WHEN NOT MATCHED THEN INSERT (k, v) VALUES (9, 'ins');");
  ASSERT_EQ(templated.parameters.size(), 5U);
  std::vector<Value> rebound;
  rebound.reserve(templated.parameters.size());
  for (const Value& v : templated.parameters) {
    if (v.IsNull()) {
      rebound.emplace_back(int64_t{0});
    } else if (v.type == ValueType::kInt64) {
      rebound.emplace_back(int64_t{v.value.int_value + 100});
    } else {
      // AsString() renders a quoted form; the raw varchar is the payload.
      rebound.emplace_back("x" + std::string(v.value.varchar_value));
    }
  }
  auto bound_or = BindStatementLiterals(*original, rebound);
  ASSERT_TRUE(bound_or.HasValue()) << bound_or.GetStatus();
  auto bound = bound_or.MoveValue();
  ASSERT_EQ(bound->Type(), StatementType::kMerge);
  const auto& merge = dynamic_cast<const MergeStatement&>(*bound);
  EXPECT_EQ(merge.TargetTable(), "tgt");
  EXPECT_EQ(merge.TargetAlias(), "t");
  EXPECT_EQ(merge.SourceAlias(), "s");
  // ON conjunct: the int literal moved 7 -> 107.
  EXPECT_NE(merge.OnCondition()->ToString().find("107"), std::string::npos)
      << merge.OnCondition()->ToString();
  ASSERT_EQ(merge.Clauses().size(), 2U);
  // WHEN MATCHED condition string literal 'hit' -> 'xhit'.
  EXPECT_NE(merge.Clauses()[0].condition->ToString().find("xhit"),
            std::string::npos);
  // UPDATE SET value 8 -> 108.
  ASSERT_EQ(merge.Clauses()[0].action.set_clause.size(), 1U);
  EXPECT_NE(
      merge.Clauses()[0].action.set_clause[0].second->ToString().find("108"),
      std::string::npos);
  // INSERT VALUES (9, 'ins') -> (109, 'xins').
  ASSERT_EQ(merge.Clauses()[1].action.insert_values.size(), 2U);
  EXPECT_NE(merge.Clauses()[1].action.insert_values[0]->ToString().find("109"),
            std::string::npos);
  EXPECT_NE(merge.Clauses()[1].action.insert_values[1]->ToString().find("xins"),
            std::string::npos);
}

// T2547: inside a raw (r'...'/br'...') literal a backslash is a plain
// character; the scanner used to consume `\'` pairs, so a trailing
// backslash ate the closing quote and the statement was forever excluded
// from template caching.
TEST(SqlTemplateRawLiteralTest, TrailingBackslashClosesRawLiteral) {
  const SqlTemplate plain = ExtractSqlTemplate(R"(SELECT 'ab\' AS x)");
  // Non-raw keeps the escape behaviour: \' does not close the literal.
  EXPECT_FALSE(plain.templatable);
  const SqlTemplate raw = ExtractSqlTemplate(R"(SELECT r'ab\' AS x)");
  EXPECT_FALSE(raw.parameters.empty());
  ASSERT_EQ(raw.parameters.size(),
            1u);  // NOLINT(readability-uppercase-literal-suffix)
  EXPECT_EQ(raw.parameters[0].value.varchar_value, "ab\\");
  const SqlTemplate raw_b = ExtractSqlTemplate(R"(SELECT br'ab\' AS x)");
  ASSERT_EQ(raw_b.parameters.size(),
            1u);  // NOLINT(readability-uppercase-literal-suffix)
  EXPECT_EQ(raw_b.parameters[0].value.varchar_value, "ab\\");
}

// T2541: an undecodable escape must decline templating WITHOUT truncating
// the fingerprint — the compiled-plan lookup may still key on it when no
// parameters were seen before the failure.
TEST(SqlTemplateDecodeFailureTest, FingerprintCoversFullSql) {
  const SqlTemplate t =
      ExtractSqlTemplate("SELECT 'a\\uzzzz' AS x FROM tbl WHERE y = 1");
  EXPECT_FALSE(t.templatable);
  EXPECT_NE(t.fingerprint.find("FROM"), std::string::npos) << t.fingerprint;
  EXPECT_NE(t.fingerprint.find("tbl"), std::string::npos) << t.fingerprint;
}

TEST(SqlTemplateTest, RebindPreservesCompositeIntervalRawAmount) {
  // T2539 regression guard (hand-built statement: parsed SQL would
  // parameterize the interval amount, which sql_template's binder does not
  // consume, so that pairing refuses to bind as before).  BindExpression's
  // kIntervalExp arm must carry RawAmount() into the rebuilt node: the
  // 2-arg factory re-parses from the folded Amount() and turns
  // INTERVAL '1-2' YEAR TO MONTH into a bare 1-year interval — the exact
  // bug parameter_slot.hpp documents for its sister rebuild path.
  auto where =
      BinaryExpressionExp(ColumnValueExp("k"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(4)));
  auto stmt = std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{NamedExpression(
          "x", BinaryExpressionExp(
                   ColumnValueExp("d"), BinaryOperation::kAdd,
                   IntervalExpressionExp(1, "year to month", "1-2")))},
      std::vector<std::string>{"t"}, where);
  auto bound_or = BindStatementLiterals(*stmt, {Value(7)});
  ASSERT_TRUE(bound_or.HasValue());
  auto bound = bound_or.MoveValue();
  const auto& select = dynamic_cast<const SelectStatement&>(*bound);
  ASSERT_EQ(select.SelectList().size(), 1U);
  const std::string text = select.SelectList()[0].expression->ToString();
  EXPECT_NE(text.find("1-2"), std::string::npos) << text;
}

TEST(SqlTemplateTest, BooleanFetchAndBytesTemplateConsistency) {
  const SqlTemplate bool_fetch =
      ExtractSqlTemplate("SELECT TRUE AS b FROM t FETCH FIRST 5 ROWS ONLY;");
  EXPECT_TRUE(bool_fetch.templatable);
  EXPECT_EQ(bool_fetch.fingerprint,
            "SELECT TRUE AS b FROM t FETCH FIRST ? ROWS ONLY;");
  ASSERT_EQ(bool_fetch.parameters.size(), 1U);
  EXPECT_EQ(bool_fetch.parameters[0], Value(int64_t{5}));

  const SqlTemplate fetch_only = ExtractSqlTemplate(
      "SELECT a FROM t WHERE a > 1 FETCH FIRST 5 ROWS ONLY;");
  ASSERT_EQ(fetch_only.parameters.size(), 2U);
  EXPECT_EQ(fetch_only.parameters[0], Value(int64_t{1}));
  EXPECT_EQ(fetch_only.parameters[1], Value(int64_t{5}));

  const SqlTemplate bytes_tpl = ExtractSqlTemplate("SELECT b'x' FROM t;");
  ASSERT_TRUE(bytes_tpl.templatable);
  ASSERT_EQ(bytes_tpl.parameters.size(), 1U);
  EXPECT_TRUE(bytes_tpl.parameters[0].IsBytes());
  EXPECT_EQ(bytes_tpl.parameters[0].value.varchar_value, "x");

  if (GoogleSqlFrontend::Available()) {
    auto original = ParseSql("SELECT b'x' FROM t;");
    ASSERT_TRUE(original);
    auto rebound = BindStatementLiterals(*original, {Value::Bytes("y")});
    ASSERT_TRUE(rebound.HasValue()) << rebound.GetStatus();
    const auto& sel = dynamic_cast<const SelectStatement&>(*rebound.Value());
    ASSERT_EQ(sel.SelectList().size(), 1U);
    const Value& val =
        sel.SelectList()[0].expression->AsConstantValue().GetValue();
    EXPECT_TRUE(val.IsBytes());
    EXPECT_EQ(val.value.varchar_value, "y");
  }
}

TEST(SqlTemplateTest, DateTimeAndTimeLiteralsDeclineTemplating) {
  const SqlTemplate dt =
      ExtractSqlTemplate("SELECT DATETIME '2026-01-01 23:59:60';");
  ASSERT_TRUE(dt.templatable);
  EXPECT_EQ(dt.fingerprint, "SELECT DATETIME '?';");
  ASSERT_EQ(dt.parameters.size(), 1U);
  EXPECT_EQ(dt.parameters[0].type, ValueType::kDatetime);

  const SqlTemplate tm = ExtractSqlTemplate("SELECT TIME '01:02:03';");
  ASSERT_TRUE(tm.templatable);
  EXPECT_EQ(tm.fingerprint, "SELECT TIME '?';");
  ASSERT_EQ(tm.parameters.size(), 1U);
  EXPECT_EQ(tm.parameters[0].type, ValueType::kTime);

  const SqlTemplate dt_comment =
      ExtractSqlTemplate("SELECT DATETIME /*c*/ '2026-01-01 23:59:60';");
  ASSERT_TRUE(dt_comment.templatable);
  EXPECT_EQ(dt_comment.fingerprint, dt.fingerprint);
  EXPECT_EQ(dt_comment.parameters, dt.parameters);
}

TEST(SqlTemplateTest, TimestampCommentAndTypedArrayNormalizeOnBind) {
  const SqlTemplate commented =
      ExtractSqlTemplate("SELECT TIMESTAMP /*c*/ '2026-01-01 05:00:00+02:00';");
  ASSERT_TRUE(commented.templatable);
  ASSERT_EQ(commented.parameters.size(), 1U);
  EXPECT_EQ(commented.parameters[0].type, ValueType::kTimestamp);
  EXPECT_EQ(commented.parameters[0].AsString(), "2026-01-01 03:00:00+00");

  if (GoogleSqlFrontend::Available()) {
    auto original = ParseSql(
        "SELECT [TIMESTAMP '2026-01-01 05:00:00+02:00', "
        "'2026-01-01 05:00:00+02:00'];");
    ASSERT_TRUE(original);
    auto rebound =
        BindStatementLiterals(*original, {Value("2026-02-01 07:00:00+02:00"),
                                          Value("2026-02-01 09:00:00+03:00")});
    ASSERT_TRUE(rebound.HasValue()) << rebound.GetStatus();
    const auto& sel = dynamic_cast<const SelectStatement&>(*rebound.Value());
    ASSERT_EQ(sel.SelectList().size(), 1U);
    const auto& arr = sel.SelectList()[0].expression->AsArrayExpression();
    ASSERT_EQ(arr.Elements().size(), 2U);
    EXPECT_EQ(arr.Elements()[0]->AsConstantValue().GetValue().type,
              ValueType::kTimestamp);
    EXPECT_EQ(arr.Elements()[0]->AsConstantValue().GetValue().AsString(),
              "2026-02-01 05:00:00+00");
    EXPECT_EQ(arr.Elements()[1]->AsConstantValue().GetValue().type,
              ValueType::kTimestamp);
    EXPECT_EQ(arr.Elements()[1]->AsConstantValue().GetValue().AsString(),
              "2026-02-01 06:00:00+00");

    auto invalid = BindStatementLiterals(
        *original, {Value("2026-02-01 07:00:00+02:00"), Value("not-a-ts")});
    EXPECT_FALSE(invalid.HasValue());
  }
}

TEST(SqlTemplateTest, ExpandDollarParametersBindsAndRespectsQuotes) {
  const auto ok = ExpandDollarParameters(
      "SELECT '$1', k FROM t WHERE id = $2 AND tag = $1 AND x = -$2",
      {Value("a'b\\c"), Value(int64_t{-5})});
  ASSERT_TRUE(ok.HasValue()) << ok.GetStatus();
  EXPECT_TRUE(ok.Value().templatable);
  EXPECT_EQ(ok.Value().required_parameter_count, 2U);
  EXPECT_EQ(ok.Value().expanded_sql,
            "SELECT '$1', k FROM t WHERE id = -5 AND tag = 'a\\'b\\\\c' AND "
            "x = - -5");
  EXPECT_EQ(ok.Value().parse_sql,
            "SELECT '$1', k FROM t WHERE id = 0 AND tag = 'a\\'b\\\\c' AND "
            "x = -0");

  const auto rebound =
      BindParameterizedSlots(ok.Value(), {Value("next"), Value(int64_t{42})});
  ASSERT_TRUE(rebound.HasValue()) << rebound.GetStatus();
  ASSERT_EQ(rebound.Value().size(), 4U);
  EXPECT_EQ(rebound.Value()[0].AsStringView(), "$1");
  EXPECT_EQ(rebound.Value()[1].value.int_value, 42);
  EXPECT_EQ(rebound.Value()[2].AsStringView(), "next");
  EXPECT_EQ(rebound.Value()[3].value.int_value, 42);

  const auto null_probe = ExpandDollarParameters(
      "SELECT a FROM t WHERE k = $1 LIMIT $2", {Value(), Value(int64_t{3})});
  ASSERT_TRUE(null_probe.HasValue()) << null_probe.GetStatus();
  EXPECT_FALSE(null_probe.Value().templatable);
  EXPECT_EQ(null_probe.Value().expanded_sql,
            "SELECT a FROM t WHERE k = NULL LIMIT 3");

  EXPECT_FALSE(
      ExpandDollarParameters("SELECT $0", {Value(int64_t{1})}).HasValue());
  EXPECT_FALSE(
      ExpandDollarParameters("SELECT $2", {Value(int64_t{1})}).HasValue());

  std::string vec_payload;
  ASSERT_EQ(ParseVectorText("[1.0, 2.5]", std::nullopt, &vec_payload),
            Status::kSuccess);
  const auto vec_ok = ExpandDollarParameters(
      "SELECT $1", {Value::VectorFromPayload(vec_payload)});
  ASSERT_TRUE(vec_ok.HasValue()) << vec_ok.GetStatus();
  EXPECT_EQ(vec_ok.Value().expanded_sql, "SELECT CAST('[1,2.5]' AS VECTOR(2))");
}

TEST(SqlTemplateTest, SetOperationOuterAndFirstBranchOrderByBindInTextOrder) {
  {
    auto original = ParseSql(
        "SELECT a FROM t WHERE a = 1 UNION ALL "
        "SELECT a FROM t WHERE a = 2 ORDER BY a + 3;");
    ASSERT_NE(original, nullptr);

    auto rebound = BindStatementLiterals(
        *original,
        {Value(int64_t{10}), Value(int64_t{20}), Value(int64_t{30})});

    ASSERT_TRUE(rebound.HasValue()) << rebound.GetStatus();
    const auto& sel = dynamic_cast<const SelectStatement&>(*rebound.Value());
    ASSERT_EQ(sel.UnionAll().size(), 1U);
    ASSERT_EQ(sel.OrderBy().size(), 1U);
    EXPECT_EQ(sel.WhereClause()->ToString(), "(a = 10)");
    EXPECT_EQ(sel.UnionAll()[0]->WhereClause()->ToString(), "(a = 20)");
    EXPECT_EQ(sel.OrderBy()[0].expression->ToString(), "(a + 30)");
    if (const auto& tree = sel.GetSetOperationTree(); tree != nullptr) {
      ASSERT_NE(tree->first, nullptr);
      EXPECT_EQ(tree->first->WhereClause()->ToString(), "(a = 10)");
      ASSERT_EQ(tree->branches.size(), 1U);
      EXPECT_EQ(tree->branches[0]->WhereClause()->ToString(), "(a = 20)");
    }
  }
  {
    auto original = ParseSql(
        "(SELECT a FROM t WHERE a = 1 ORDER BY a + 2 LIMIT 5) UNION ALL "
        "(SELECT a FROM t WHERE a = 3) ORDER BY a + 4;");
    ASSERT_NE(original, nullptr);

    auto rebound = BindStatementLiterals(
        *original, {Value(int64_t{11}), Value(int64_t{22}), Value(int64_t{5}),
                    Value(int64_t{33}), Value(int64_t{44})});

    ASSERT_TRUE(rebound.HasValue()) << rebound.GetStatus();
    const auto& sel = dynamic_cast<const SelectStatement&>(*rebound.Value());
    ASSERT_EQ(sel.UnionAll().size(), 1U);
    ASSERT_EQ(sel.OrderBy().size(), 1U);
    EXPECT_EQ(sel.UnionAll()[0]->WhereClause()->ToString(), "(a = 33)");
    EXPECT_EQ(sel.OrderBy()[0].expression->ToString(), "(a + 44)");
    if (const auto& tree = sel.GetSetOperationTree();
        tree != nullptr && tree->first != nullptr) {
      ASSERT_EQ(tree->first->OrderBy().size(), 1U);
      EXPECT_EQ(tree->first->WhereClause()->ToString(), "(a = 11)");
      EXPECT_EQ(tree->first->OrderBy()[0].expression->ToString(), "(a + 22)");
    }
  }
}

TEST(SqlTemplateTest, NativeTemporalLiteralFormattingAndBinding) {
  const Value ts = Value::TryTimestamp(1, 123'456'789).Value();
  const Value dt = Value::TryDatetime(86400, 500'000'000).Value();
  const Value tm = Value::TryTimeFromNanos(3'661'000'000'000LL).Value();
  const IntervalValue iv_raw{
      .months = -14,
      .days = -3,
      .nanos = -(4 * 3600LL + 5 * 60 + 6) * 1'000'000'000LL - 123'456'789LL};
  const Value iv = Value::Interval(iv_raw);

  auto expanded =
      ExpandDollarParameters("SELECT $1, $2, $3, $4;", {ts, dt, tm, iv});
  ASSERT_TRUE(expanded.HasValue()) << expanded.GetStatus();
  EXPECT_EQ(expanded.Value().expanded_sql,
            "SELECT TIMESTAMP '1970-01-01 00:00:01.123456789+00', "
            "DATETIME '1970-01-02 00:00:00.500', "
            "TIME '01:01:01', "
            "INTERVAL '-1-2 -3 -4:5:6.123456789' YEAR TO SECOND;");
  const auto ts_exp = ExpandDollarParameters("SELECT $1;", {ts});
  ASSERT_TRUE(ts_exp.HasValue()) << ts_exp.GetStatus();
  EXPECT_TRUE(ts_exp.Value().templatable);
  EXPECT_EQ(ts_exp.Value().fingerprint, "SELECT TIMESTAMP '?';");
  const auto dt_exp = ExpandDollarParameters("SELECT $1;", {dt});
  ASSERT_TRUE(dt_exp.HasValue()) << dt_exp.GetStatus();
  EXPECT_TRUE(dt_exp.Value().templatable);
  EXPECT_EQ(dt_exp.Value().fingerprint, "SELECT DATETIME '?';");
  const auto tm_exp = ExpandDollarParameters("SELECT $1;", {tm});
  ASSERT_TRUE(tm_exp.HasValue()) << tm_exp.GetStatus();
  EXPECT_TRUE(tm_exp.Value().templatable);
  EXPECT_EQ(tm_exp.Value().fingerprint, "SELECT TIME '?';");
  const auto iv_exp = ExpandDollarParameters("SELECT $1;", {iv});
  ASSERT_TRUE(iv_exp.HasValue()) << iv_exp.GetStatus();
  EXPECT_FALSE(iv_exp.Value().templatable);
  if (GoogleSqlFrontend::Available()) {
    auto parsed = ParseSql(expanded.Value().expanded_sql);
    ASSERT_NE(parsed, nullptr);
    const auto& sel = dynamic_cast<const SelectStatement&>(*parsed);
    ASSERT_EQ(sel.SelectList().size(), 4U);
    ASSERT_EQ(sel.SelectList()[3].expression->Type(), TypeTag::kIntervalExp);
    EXPECT_EQ(sel.SelectList()[3]
                  .expression->AsIntervalExpression()
                  .GetIntervalValue(),
              iv_raw);
  }

  // BindStatementLiterals on native kTimestamp accepts kTimestamp or valid
  // kVarChar (normalizing to UTC); native kDatetime/kTime accept only matching
  // native temporal values; string slots reject temporal values.
  SelectStatement ts_stmt({NamedExpression("t", ConstantValueExp(ts))}, {},
                          Expression{});
  const Value ts2 = Value::TryTimestamp(3600, 0).Value();
  auto b_ts = BindStatementLiterals(ts_stmt, {ts2});
  ASSERT_TRUE(b_ts.HasValue()) << b_ts.GetStatus();
  EXPECT_EQ(dynamic_cast<const SelectStatement&>(*b_ts.Value())
                .SelectList()[0]
                .expression->AsConstantValue()
                .GetValue(),
            ts2);
  auto b_str =
      BindStatementLiterals(ts_stmt, {Value("2026-02-01 07:00:00+02:00")});
  ASSERT_TRUE(b_str.HasValue()) << b_str.GetStatus();
  const Value& bound_v = dynamic_cast<const SelectStatement&>(*b_str.Value())
                             .SelectList()[0]
                             .expression->AsConstantValue()
                             .GetValue();
  EXPECT_EQ(bound_v.type, ValueType::kTimestamp);
  EXPECT_EQ(bound_v.AsString(), "2026-02-01 05:00:00+00");
  EXPECT_FALSE(BindStatementLiterals(ts_stmt, {Value("not-a-ts")}).HasValue());
  EXPECT_FALSE(BindStatementLiterals(ts_stmt, {dt}).HasValue());

  SelectStatement dt_stmt({NamedExpression("d", ConstantValueExp(dt))}, {},
                          Expression{});
  SelectStatement tm_stmt({NamedExpression("m", ConstantValueExp(tm))}, {},
                          Expression{});
  EXPECT_TRUE(BindStatementLiterals(dt_stmt, {dt}).HasValue());
  EXPECT_TRUE(BindStatementLiterals(tm_stmt, {tm}).HasValue());
  EXPECT_FALSE(BindStatementLiterals(dt_stmt, {ts}).HasValue());
  EXPECT_FALSE(BindStatementLiterals(tm_stmt, {dt}).HasValue());
  EXPECT_FALSE(
      BindStatementLiterals(dt_stmt, {Value("2026-01-01")}).HasValue());
  EXPECT_FALSE(BindStatementLiterals(tm_stmt, {Value("01:02:03")}).HasValue());

  SelectStatement str_stmt(
      {NamedExpression("s", ConstantValueExp(Value("hi")))}, {}, Expression{});
  for (const Value& bad : {ts, dt, tm, iv}) {
    EXPECT_FALSE(BindStatementLiterals(str_stmt, {bad}).HasValue());
  }
}

TEST(SqlTemplateTest, DecimalAndNumericCastTypeParamsStayStructural) {
  const SqlTemplate dec_15_4 = ExtractSqlTemplate(
      "SELECT CAST(x AS DECIMAL(15, 4)) FROM t WHERE a = 1;");
  const SqlTemplate dec_15_4_b = ExtractSqlTemplate(
      "SELECT CAST(x AS DECIMAL(15, 4)) FROM t WHERE a = 2;");
  const SqlTemplate dec_15_2 = ExtractSqlTemplate(
      "SELECT CAST(x AS DECIMAL(15, 2)) FROM t WHERE a = 1;");
  const SqlTemplate dec_15 =
      ExtractSqlTemplate("SELECT CAST(x AS DECIMAL(15)) FROM t WHERE a = 1;");
  const SqlTemplate dec_bare =
      ExtractSqlTemplate("SELECT CAST(x AS DECIMAL) FROM t WHERE a = 1;");
  const SqlTemplate num_15_4 = ExtractSqlTemplate(
      "SELECT CAST(x AS NUMERIC(15, 4)) FROM t WHERE a = 1;");
  const SqlTemplate safe_dec = ExtractSqlTemplate(
      "SELECT SAFE_CAST(x AS DECIMAL(15, 4)) FROM t WHERE a = 1;");
  const SqlTemplate expr_dec = ExtractSqlTemplate(
      "SELECT CAST(x + 1 AS DECIMAL(15, 4)) FROM t WHERE a = 2;");

  for (const SqlTemplate* tpl : {&dec_15_4, &dec_15_4_b, &dec_15_2, &dec_15,
                                 &dec_bare, &num_15_4, &safe_dec}) {
    EXPECT_TRUE(tpl->templatable) << tpl->fingerprint;
    ASSERT_EQ(tpl->parameters.size(), 1U) << tpl->fingerprint;
  }
  EXPECT_EQ(dec_15_4.fingerprint,
            "SELECT CAST(x AS DECIMAL(15, 4)) FROM t WHERE a = 0;");
  EXPECT_EQ(dec_15_4.fingerprint, dec_15_4_b.fingerprint);
  EXPECT_NE(dec_15_4.fingerprint, dec_15_2.fingerprint);
  EXPECT_NE(dec_15_4.fingerprint, dec_15.fingerprint);
  EXPECT_NE(dec_15_4.fingerprint, dec_bare.fingerprint);
  EXPECT_NE(dec_15_4.fingerprint, num_15_4.fingerprint);
  EXPECT_EQ(dec_15_2.fingerprint,
            "SELECT CAST(x AS DECIMAL(15, 2)) FROM t WHERE a = 0;");
  EXPECT_EQ(num_15_4.fingerprint,
            "SELECT CAST(x AS NUMERIC(15, 4)) FROM t WHERE a = 0;");
  EXPECT_TRUE(expr_dec.templatable);
  EXPECT_EQ(expr_dec.parameters, (std::vector<Value>{Value(1), Value(2)}));

  // BIGNUMERIC/BIGDECIMAL, malformed type params, and direct numeric-literal
  // casts (which the AST visitor keeps as StrConst to retain exact decimal text
  // and unary sign) must remain non-templatable.
  for (std::string_view sql : {
           "SELECT BIGNUMERIC '1.23';",
           "SELECT BIGDECIMAL '1.23';",
           "SELECT CAST(x AS BIGNUMERIC(15, 4)) FROM t WHERE a = 1;",
           "SELECT CAST(x AS BIGDECIMAL) FROM t WHERE a = 1;",
           "SELECT CAST(1.23 AS DECIMAL(15, 4));",
           "SELECT CAST(-1.23 AS DECIMAL(15, 4));",
           "SELECT CAST((-(5)) AS NUMERIC(10, 2));",
           "SELECT CAST(123 AS DECIMAL(15, 4));",
           "SELECT SAFE_CAST(1.5 AS DECIMAL(10, 2));",
           "SELECT CAST(1.23 /* c */ AS DECIMAL(15, 4));",
           "SELECT CAST(x AS DECIMAL(-5, 2)) FROM t WHERE a = 1;",
           "SELECT CAST(x AS DECIMAL(15, 4, 2)) FROM t WHERE a = 1;",
           "SELECT CAST(x AS ARRAY<DECIMAL(15, 4)>) FROM t WHERE a = 1;",
           "CREATE TABLE dt (x DECIMAL(15, 4));",
       }) {
    EXPECT_FALSE(ExtractSqlTemplate(sql).templatable) << sql;
  }

  auto exp_ok = ExpandDollarParameters(
      "SELECT CAST(x AS DECIMAL(15, 4)) FROM t WHERE a = $1;", {Value(7)});
  ASSERT_TRUE(exp_ok.HasValue()) << exp_ok.GetStatus();
  EXPECT_TRUE(exp_ok.Value().templatable);
  EXPECT_EQ(exp_ok.Value().fingerprint,
            "SELECT CAST(x AS DECIMAL(15, 4)) FROM t WHERE a = 0;");
  EXPECT_EQ(exp_ok.Value().expanded_sql,
            "SELECT CAST(x AS DECIMAL(15, 4)) FROM t WHERE a = 7;");

  auto exp_lit = ExpandDollarParameters("SELECT CAST($1 AS DECIMAL(15, 4));",
                                        {Value(1.25)});
  ASSERT_TRUE(exp_lit.HasValue()) << exp_lit.GetStatus();
  EXPECT_FALSE(exp_lit.Value().templatable);

  auto exp_param_scale = ExpandDollarParameters(
      "SELECT CAST(x AS DECIMAL(15, $1)) FROM t WHERE a = 1;", {Value(4)});
  ASSERT_TRUE(exp_param_scale.HasValue()) << exp_param_scale.GetStatus();
  EXPECT_FALSE(exp_param_scale.Value().templatable);
  EXPECT_EQ(exp_param_scale.Value().expanded_sql,
            "SELECT CAST(x AS DECIMAL(15, 4)) FROM t WHERE a = 1;");

  if (!GoogleSqlFrontend::Available()) {
    return;
  }

  auto parsed =
      ParseSql("SELECT CAST(x AS DECIMAL(15, 4)) FROM t WHERE a = 1;");
  ASSERT_NE(parsed, nullptr);
  auto rebound_or = BindStatementLiterals(*parsed, {Value(9)});
  ASSERT_TRUE(rebound_or.HasValue()) << rebound_or.GetStatus();
  const auto& rebound =
      dynamic_cast<const SelectStatement&>(*rebound_or.Value());
  ASSERT_EQ(rebound.SelectList().size(), 1U);
  ASSERT_EQ(rebound.SelectList()[0].expression->Type(), TypeTag::kCastExp);
  EXPECT_EQ(
      rebound.SelectList()[0].expression->AsCastExpression().TargetTypeName(),
      "DECIMAL(15, 4)");
  EXPECT_EQ(rebound.WhereClause()->ToString(), "(a = 9)");

  auto db_or = Database::Create("sql_template_decimal-" + RandomString());
  ASSERT_TRUE(db_or.HasValue()) << db_or.GetStatus();
  auto db = db_or.MoveValue();
  const auto cleanup = [&] { db->DeleteAll(); };
  TransactionContext ctx = db->BeginContext();
  SqlEngine engine(*db);
  auto exec_ok = [&](std::string_view sql) {
    auto res = engine.Execute(ctx, sql);
    ASSERT_TRUE(res.HasValue()) << sql << ": " << engine.LastError();
    auto q = res.MoveValue();
    (void)q.Collect();
    ASSERT_EQ(q.GetStatus(), Status::kSuccess) << sql << ": " << q.GetStatus();
  };
  exec_ok("CREATE TABLE t (a INT64, x FLOAT64);");
  exec_ok("INSERT INTO t VALUES (1, 1.23456), (2, 2.34567);");
  ASSERT_SUCCESS(ctx.PreCommit());
  ctx = db->BeginContext();
  PreparedPlanSessionCache session;
  ScopedPreparedPlanSession scope(&session);

  const auto run_one = [&](std::string_view sql) -> Value {
    auto res = engine.Execute(ctx, sql);
    EXPECT_TRUE(res.HasValue()) << sql << ": " << engine.LastError();
    if (!res.HasValue()) {
      return {};
    }
    auto rows = res.MoveValue().Collect();
    EXPECT_EQ(rows.size(), 1U);
    return rows.empty() ? Value{} : rows[0][0];
  };
  const uint64_t fills_before = PlanCacheStats().template_fills.load();
  const Value v1 =
      run_one("SELECT CAST(x AS DECIMAL(15, 4)) FROM t WHERE a = 1;");
  EXPECT_EQ(v1.AsString(), "1.2346");
  EXPECT_GT(PlanCacheStats().template_fills.load(), fills_before);

  // Exact repeat replays from PlanCache; a different literal safely hits the
  // template cache (SlotizeLiterals keeps CAST plans exact-parameter only) and
  // its subsequent repeat replays from PlanCache.
  const uint64_t replays_before = PlanCacheStats().replays.load();
  const uint64_t thits_before = PlanCacheStats().template_hits.load();
  const uint64_t mm_before = PlanCacheStats().parameter_mismatches.load();
  EXPECT_EQ(run_one("SELECT CAST(x AS DECIMAL(15, 4)) FROM t WHERE a = 1;")
                .AsString(),
            "1.2346");
  const uint64_t replays_after_a1 = PlanCacheStats().replays.load();
  EXPECT_GT(replays_after_a1, replays_before);

  EXPECT_EQ(run_one("SELECT CAST(x AS DECIMAL(15, 4)) FROM t WHERE a = 2;")
                .AsString(),
            "2.3457");
  EXPECT_GT(PlanCacheStats().template_hits.load(), thits_before);
  EXPECT_GT(PlanCacheStats().parameter_mismatches.load(), mm_before);
  EXPECT_EQ(PlanCacheStats().replays.load(), replays_after_a1);

  EXPECT_EQ(run_one("SELECT CAST(x AS DECIMAL(15, 4)) FROM t WHERE a = 2;")
                .AsString(),
            "2.3457");
  EXPECT_GT(PlanCacheStats().replays.load(), replays_after_a1);

  const uint64_t replays_before_s2 = PlanCacheStats().replays.load();
  EXPECT_EQ(run_one("SELECT CAST(x AS DECIMAL(15, 2)) FROM t WHERE a = 1;")
                .AsString(),
            "1.23");
  EXPECT_EQ(PlanCacheStats().replays.load(), replays_before_s2);

  // Direct numeric-literal negative cast keeps its sign (not templatable).
  EXPECT_EQ(run_one("SELECT CAST(-1.23 AS DECIMAL(15, 4));").AsString(),
            "-1.23");
  cleanup();
}

TEST(SqlTemplateTest, RejectsUnsafeLikePatternsAndDollarSlots) {
  for (std::string_view safe_sql : {
           "SELECT * FROM t WHERE s LIKE '%tomato%';",
           "SELECT * FROM t WHERE s NOT LIKE '%unusual%packages%';",
           "SELECT * FROM t WHERE s LIKE 'a\\\\\\\\';",
           "SELECT * FROM t WHERE s LIKE 'a\\\\_b';",
           "SELECT * FROM t WHERE s LIKE ('%ok%');",
           "SELECT * FROM t WHERE s LIKE ANY ('a%', 'b%');",
           "SELECT * FROM t WHERE s LIKE 'a%' AND other = 'b\\\\';",
           "SELECT * FROM t WHERE s LIKE r'a\\\\';",
           "SELECT * FROM t WHERE s LIKE 'a%' 'b%';",
           "SELECT * FROM t WHERE s LIKE 'a%' AND other = # c\n 'bad\\\\';",
       }) {
    EXPECT_TRUE(ExtractSqlTemplate(safe_sql).templatable) << safe_sql;
  }

  for (std::string_view unsafe_sql : {
           "SELECT * FROM t WHERE s LIKE 'a\\\\';",
           "SELECT * FROM t WHERE s NOT LIKE 'a\\\\';",
           "SELECT * FROM t WHERE s ILIKE 'a\\\\';",
           "SELECT * FROM t WHERE s NOT ILIKE 'a\\\\';",
           "SELECT * FROM t WHERE s LIKE /*c*/ 'a\\\\';",
           "SELECT * FROM t WHERE s LIKE ('a\\\\');",
           "SELECT * FROM t WHERE s LIKE ANY ('a%', 'b\\\\');",
           "SELECT * FROM t WHERE s LIKE ALL ('a%', 'b\\\\');",
           "SELECT * FROM t WHERE s LIKE r'a\\';",
           "SELECT * FROM t WHERE s LIKE $$a\\$$;",
           "SELECT * FROM t WHERE s LIKE b'a%';",
           "SELECT * FROM t WHERE s LIKE '%ok%' AND s2 LIKE 'bad\\\\';",
           "SELECT * FROM t WHERE s LIKE # c\n '%tomato%';",
           "SELECT * FROM t WHERE s LIKE # c\n 'bad\\\\';",
           "SELECT * FROM t WHERE s LIKE ( # )\n 'bad\\\\' );",
           "SELECT * FROM t WHERE s LIKE ANY # c\n ('a%', 'bad\\\\');",
           "SELECT * FROM t WHERE s LIKE ANY # c\n ('a%', '%b%');",
           "SELECT * FROM t WHERE s LIKE \"\" '%tomato%';",
           "SELECT * FROM t WHERE s LIKE \"\" 'bad\\\\';",
           "SELECT * FROM t WHERE s LIKE r\"\" '%tomato%';",
           "SELECT * FROM t WHERE s LIKE 'a' 'bad\\\\';",
           "SELECT * FROM t WHERE s LIKE 'a' # c\n 'bad\\\\';",
           "SELECT * FROM t WHERE s LIKE 'a' /* c */ 'bad\\\\';",
       }) {
    EXPECT_FALSE(ExtractSqlTemplate(unsafe_sql).templatable) << unsafe_sql;
  }

  const auto dollar_like = ExpandDollarParameters(
      "SELECT * FROM t WHERE s LIKE $1;", {Value("%tomato%")});
  ASSERT_TRUE(dollar_like.HasValue());
  EXPECT_FALSE(dollar_like.Value().templatable);
  EXPECT_EQ(dollar_like.Value().expanded_sql,
            "SELECT * FROM t WHERE s LIKE '%tomato%';");

  for (std::string_view dollar_sql : {
           "SELECT * FROM t WHERE s LIKE ($1);",
           "SELECT * FROM t WHERE s LIKE ANY ('a%', $1);",
           "SELECT * FROM t WHERE s LIKE # c\n $1;",
           "SELECT * FROM t WHERE s LIKE ( # )\n $1 );",
           "SELECT * FROM t WHERE s LIKE ANY # c\n ('a%', $1);",
           "SELECT * FROM t WHERE s LIKE \"\" $1;",
       }) {
    const auto dp = ExpandDollarParameters(dollar_sql, {Value("%tomato%")});
    ASSERT_TRUE(dp.HasValue()) << dollar_sql;
    EXPECT_FALSE(dp.Value().templatable) << dollar_sql;
  }

  const auto inline_like_other_param = ExpandDollarParameters(
      "SELECT * FROM t WHERE s LIKE '%tomato%' AND k = $1;",
      {Value(int64_t{7})});
  ASSERT_TRUE(inline_like_other_param.HasValue());
  EXPECT_TRUE(inline_like_other_param.Value().templatable);

  auto stmt = ParseSql("SELECT * FROM t WHERE s LIKE 'a%';");
  ASSERT_NE(stmt, nullptr);
  EXPECT_TRUE(BindStatementLiterals(*stmt, {Value("%ok%")}).HasValue());
  EXPECT_FALSE(BindStatementLiterals(*stmt, {Value("bad\\")}).HasValue());
  EXPECT_FALSE(BindStatementLiterals(*stmt, {Value("a_b")}).HasValue());

  auto not_stmt = ParseSql("SELECT * FROM t WHERE s NOT LIKE 'a%';");
  ASSERT_NE(not_stmt, nullptr);
  EXPECT_FALSE(BindStatementLiterals(*not_stmt, {Value("bad\\")}).HasValue());
  EXPECT_FALSE(BindStatementLiterals(*not_stmt, {Value("a_b")}).HasValue());

  auto db_or = Database::Create("sql_template_like_safe-" + RandomString());
  ASSERT_TRUE(db_or.HasValue()) << db_or.GetStatus();
  auto db = db_or.MoveValue();
  const auto cleanup = [&] { db->DeleteAll(); };
  TransactionContext ctx = db->BeginContext();
  SqlEngine engine(*db);
  auto exec_rows = [&](std::string_view sql) -> StatusOr<std::vector<Row>> {
    auto res = engine.Execute(ctx, sql);
    if (!res.HasValue()) {
      return res.GetStatus();
    }
    auto q = res.MoveValue();
    auto rows = q.Collect();
    if (!q.GetStatus().ok()) {
      return q.GetStatus();
    }
    return rows;
  };
  ASSERT_TRUE(exec_rows("CREATE TABLE a (id INT64, s STRING, ci STRING COLLATE "
                        "'und:ci');")
                  .HasValue());
  ASSERT_TRUE(exec_rows("CREATE TABLE b (id INT64);").HasValue());
  ASSERT_TRUE(exec_rows("CREATE TABLE c (id INT64);").HasValue());
  ASSERT_TRUE(
      exec_rows("INSERT INTO a VALUES (1, 'red tomato', 'Alpha'), (2, NULL, "
                "NULL), (3, 'blue berry', 'Beta');")
          .HasValue());
  ASSERT_TRUE(exec_rows("INSERT INTO c VALUES (1), (2), (3);").HasValue());
  ASSERT_SUCCESS(ctx.PreCommit());
  ctx = db->BeginContext();
  PreparedPlanSessionCache session;
  ScopedPreparedPlanSession scope(&session);

  // Fill PlanCache with safe LIKE pushdown, then verify replay & exact rows.
  const auto r1 = exec_rows(
      "SELECT a.id FROM a JOIN b ON a.id = b.id WHERE a.s LIKE '%tomato%';");
  ASSERT_TRUE(r1.HasValue()) << r1.GetStatus();
  EXPECT_TRUE(r1.Value().empty());

  const auto r_match = exec_rows(
      "SELECT a.id FROM a JOIN c ON a.id = c.id WHERE a.s LIKE '%tomato%';");
  ASSERT_TRUE(r_match.HasValue()) << r_match.GetStatus();
  ASSERT_EQ(r_match.Value().size(), 1U);
  EXPECT_EQ(r_match.Value()[0][0], Value(int64_t{1}));

  const uint64_t replays_before = PlanCacheStats().replays.load();
  const auto r_replay = exec_rows(
      "SELECT a.id FROM a JOIN c ON a.id = c.id WHERE a.s LIKE '%berry%';");
  ASSERT_TRUE(r_replay.HasValue()) << r_replay.GetStatus();
  ASSERT_EQ(r_replay.Value().size(), 1U);
  EXPECT_EQ(r_replay.Value()[0][0], Value(int64_t{3}));
  EXPECT_GT(PlanCacheStats().replays.load(), replays_before);

  // Trailing backslash must NOT reuse the pushed-down cached plan and must not
  // throw when b is empty or guarded by FALSE.
  const auto r_bs_empty = exec_rows(
      "SELECT a.id FROM a JOIN b ON a.id = b.id WHERE a.s LIKE 'bad\\\\';");
  ASSERT_TRUE(r_bs_empty.HasValue()) << engine.LastError();
  EXPECT_TRUE(r_bs_empty.Value().empty());

  const auto r_false_bs =
      exec_rows("SELECT a.id FROM a WHERE FALSE AND (a.s LIKE 'bad\\\\');");
  ASSERT_TRUE(r_false_bs.HasValue()) << engine.LastError();
  EXPECT_TRUE(r_false_bs.Value().empty());

  const auto r_bs_throw = exec_rows(
      "SELECT a.id FROM a JOIN c ON a.id = c.id WHERE a.s LIKE 'bad\\\\';");
  EXPECT_FALSE(r_bs_throw.HasValue());

  // Parameterized PGWire path: safe $1 then throwing $1.
  {
    auto p_ok = engine.ExecuteParameterized(
        ctx, "SELECT a.id FROM a JOIN b ON a.id = b.id WHERE a.s LIKE $1;",
        {Value("%tomato%")});
    ASSERT_TRUE(p_ok.HasValue()) << engine.LastError();
    auto q = p_ok.MoveValue();
    EXPECT_TRUE(q.Collect().empty());
    EXPECT_EQ(q.GetStatus(), Status::kSuccess);

    auto p_bad = engine.ExecuteParameterized(
        ctx, "SELECT a.id FROM a JOIN b ON a.id = b.id WHERE a.s LIKE $1;",
        {Value("bad\\")});
    ASSERT_TRUE(p_bad.HasValue()) << engine.LastError();
    auto qb = p_bad.MoveValue();
    EXPECT_TRUE(qb.Collect().empty());
    EXPECT_EQ(qb.GetStatus(), Status::kSuccess);

    auto p_null = engine.ExecuteParameterized(
        ctx, "SELECT a.id FROM a JOIN c ON a.id = c.id WHERE a.s LIKE $1;",
        {Value()});
    ASSERT_TRUE(p_null.HasValue()) << engine.LastError();
    auto qn = p_null.MoveValue();
    EXPECT_TRUE(qn.Collect().empty());
    EXPECT_EQ(qn.GetStatus(), Status::kSuccess);
  }

  // Case-insensitive und:ci column: safe '%' then throwing '_'.
  const auto r_ci_ok = exec_rows(
      "SELECT a.id FROM a JOIN b ON a.id = b.id WHERE a.ci LIKE 'alp%';");
  ASSERT_TRUE(r_ci_ok.HasValue()) << engine.LastError();
  EXPECT_TRUE(r_ci_ok.Value().empty());

  const auto r_ci_us_empty = exec_rows(
      "SELECT a.id FROM a JOIN b ON a.id = b.id WHERE a.ci LIKE 'a_';");
  ASSERT_TRUE(r_ci_us_empty.HasValue()) << engine.LastError();
  EXPECT_TRUE(r_ci_us_empty.Value().empty());

  const auto r_ci_us_throw = exec_rows(
      "SELECT a.id FROM a JOIN c ON a.id = c.id WHERE a.ci LIKE 'a_';");
  EXPECT_FALSE(r_ci_us_throw.HasValue());

  // GoogleSQL `#` line comments and adjacent double-quoted strings inside LIKE
  // RHS must not cache/replay a pushed-down plan onto a throwing pattern.
  for (const auto& [prime_sql, replay_sql] :
       std::vector<std::pair<std::string_view, std::string_view>>{
           {"SELECT a.id FROM a JOIN b ON a.id = b.id WHERE a.s LIKE # c\n "
            "'%tomato%';",
            "SELECT a.id FROM a JOIN b ON a.id = b.id WHERE a.s LIKE # c\n "
            "'bad\\\\';"},
           {"SELECT a.id FROM a JOIN b ON a.id = b.id WHERE a.s LIKE ( # )\n "
            "'%a%' );",
            "SELECT a.id FROM a JOIN b ON a.id = b.id WHERE a.s LIKE ( # )\n "
            "'bad\\\\' );"},
           {"SELECT a.id FROM a JOIN b ON a.id = b.id WHERE a.s LIKE \"\" "
            "'%tomato%';",
            "SELECT a.id FROM a JOIN b ON a.id = b.id WHERE a.s LIKE \"\" "
            "'bad\\\\';"},
       }) {
    const auto rp = exec_rows(prime_sql);
    ASSERT_TRUE(rp.HasValue()) << prime_sql << " err=" << engine.LastError();
    EXPECT_TRUE(rp.Value().empty()) << prime_sql;
    const auto rr = exec_rows(replay_sql);
    ASSERT_TRUE(rr.HasValue()) << replay_sql << " err=" << engine.LastError();
    EXPECT_TRUE(rr.Value().empty()) << replay_sql;
  }
  {
    constexpr std::string_view kHashParam =
        "SELECT a.id FROM a JOIN b ON a.id = b.id WHERE a.s LIKE # c\n $1;";
    auto p_ok = engine.ExecuteParameterized(ctx, kHashParam, {Value("%a%")});
    ASSERT_TRUE(p_ok.HasValue()) << engine.LastError();
    auto q = p_ok.MoveValue();
    EXPECT_TRUE(q.Collect().empty());
    EXPECT_EQ(q.GetStatus(), Status::kSuccess);

    auto p_bad = engine.ExecuteParameterized(ctx, kHashParam, {Value("bad\\")});
    ASSERT_TRUE(p_bad.HasValue()) << engine.LastError();
    auto qb = p_bad.MoveValue();
    EXPECT_TRUE(qb.Collect().empty());
    EXPECT_EQ(qb.GetStatus(), Status::kSuccess);
  }

  cleanup();
}

TEST(SqlTemplateTest, Opt27BoolLiteralsStayStructuralAndDistinctFromInt64) {
  const SqlTemplate t1 =
      ExtractSqlTemplate("SELECT a FROM t WHERE a = 1 AND TRUE;");
  const SqlTemplate t2 =
      ExtractSqlTemplate("select a from t where a = 9 and true;");
  const SqlTemplate f1 =
      ExtractSqlTemplate("SELECT a FROM t WHERE a = 1 AND FALSE;");
  const SqlTemplate i1 =
      ExtractSqlTemplate("SELECT a FROM t WHERE a = 1 AND 1;");
  const SqlTemplate bare_bool = ExtractSqlTemplate("SELECT TRUE AS b FROM t;");
  const SqlTemplate dot_true =
      ExtractSqlTemplate("SELECT t.true, t.from, t.limit FROM t WHERE a = 1;");

  EXPECT_TRUE(t1.templatable);
  EXPECT_EQ(t1.fingerprint, t2.fingerprint);
  EXPECT_EQ(t1.fingerprint, "SELECT a FROM t WHERE a = 0 AND TRUE;");
  EXPECT_EQ(t1.parameters, (std::vector<Value>{Value(int64_t{1})}));
  EXPECT_EQ(t2.parameters, (std::vector<Value>{Value(int64_t{9})}));
  EXPECT_NE(t1.fingerprint, f1.fingerprint);
  EXPECT_NE(t1.fingerprint, i1.fingerprint);
  EXPECT_FALSE(bare_bool.templatable);
  EXPECT_TRUE(bare_bool.parameters.empty());
  EXPECT_TRUE(dot_true.templatable);
  EXPECT_EQ(dot_true.fingerprint,
            "SELECT t.true, t.from, t.limit FROM t WHERE a = 0;");

  const Expression bool_const = std::make_shared<ConstantValue>(
      Value(true), /*from_column=*/false, /*is_bool_literal=*/true);
  const Expression int_const = ConstantValueExp(Value(int64_t{1}));
  const Expression folded_bool = FoldedConstantExp(bool_const, Value(true));
  const Expression folded_int = FoldedConstantExp(int_const, Value(int64_t{1}));
  size_t cursor = 0;
  bool ok = true;
  const std::vector<Value> expected{};
  const Expression unslotted =
      SlotizeLiterals(bool_const, &cursor, &ok, &expected);

  EXPECT_FALSE(SameQuerySubtrees(bool_const, int_const));
  EXPECT_TRUE(SameQuerySubtrees(bool_const, folded_bool));
  EXPECT_TRUE(folded_bool->AsConstantValue().IsBoolLiteral());
  EXPECT_FALSE(folded_int->AsConstantValue().IsBoolLiteral());
  EXPECT_NE(ScalarExpressionCacheKey({bool_const}, Schema{}),
            ScalarExpressionCacheKey({int_const}, Schema{}));
  EXPECT_TRUE(ok);
  EXPECT_EQ(cursor, 0U);
  EXPECT_EQ(dynamic_cast<const ParameterSlot*>(unslotted.get()), nullptr);

  if (!GoogleSqlFrontend::Available()) {
    return;
  }

  for (std::string_view sql : {
           "SELECT a FROM t WHERE a = 1 AND TRUE;",
           "SELECT a FROM t WHERE a = 1 AND x IS TRUE;",
           "SELECT a FROM t WHERE a = 1 AND x IS NOT FALSE;",
           "SELECT CAST(TRUE AS STRING) FROM t WHERE a = 1;",
           "SELECT TO_JSON(TRUE) FROM t WHERE a = 1;",
       }) {
    auto parsed = ParseSql(sql);
    ASSERT_NE(parsed, nullptr) << sql;
    auto bound = BindStatementLiterals(*parsed, {Value(int64_t{42})});
    ASSERT_TRUE(bound.HasValue()) << sql << ": " << bound.GetStatus();
    const auto& sel = dynamic_cast<const SelectStatement&>(*bound.Value());
    EXPECT_NE(sel.WhereClause()->ToString().find("42"), std::string::npos)
        << sql;
  }

  auto db_or = Database::Create("sql_template_opt27_bool-" + RandomString());
  ASSERT_TRUE(db_or.HasValue()) << db_or.GetStatus();
  auto db = db_or.MoveValue();
  const std::string tbl = "t_bool_" + RandomString();
  TransactionContext ctx = db->BeginContext();
  SqlEngine engine(*db);
  auto run_rows = [&](std::string_view sql) -> std::vector<Row> {
    auto res = engine.Execute(ctx, sql);
    EXPECT_TRUE(res.HasValue()) << sql << ": " << engine.LastError();
    if (!res.HasValue()) {
      return {};
    }
    auto q = res.MoveValue();
    auto rows = q.Collect();
    EXPECT_EQ(q.GetStatus(), Status::kSuccess) << sql << ": " << q.GetStatus();
    return rows;
  };
  (void)run_rows("CREATE TABLE " + tbl + " (a INT64, v INT64);");
  (void)run_rows("INSERT INTO " + tbl + " VALUES (1, 10), (2, 20);");
  ASSERT_SUCCESS(ctx.PreCommit());
  ctx = db->BeginReadOnlyContext();
  PreparedPlanSessionCache session;
  ScopedPreparedPlanSession scope(&session);

  const uint64_t fills0 = PlanCacheStats().template_fills.load();
  EXPECT_EQ(run_rows("SELECT v FROM " + tbl + " WHERE a = 1 AND TRUE;"),
            (std::vector<Row>{Row({Value(int64_t{10})})}));
  EXPECT_GT(PlanCacheStats().template_fills.load(), fills0);
  EXPECT_EQ(run_rows("SELECT v FROM " + tbl + " WHERE a = 2 AND TRUE;"),
            (std::vector<Row>{Row({Value(int64_t{20})})}));
  EXPECT_TRUE(
      run_rows("SELECT v FROM " + tbl + " WHERE a = 2 AND FALSE;").empty());
  for (int id : {1, 2}) {
    const auto json_rows = run_rows("SELECT TO_JSON(TRUE) FROM " + tbl +
                                    " WHERE a = " + std::to_string(id) + ";");
    ASSERT_EQ(json_rows.size(), 1U);
    ASSERT_EQ(json_rows[0][0].type, ValueType::kVarChar);
    EXPECT_TRUE(json_rows[0][0].IsJson());
    EXPECT_EQ(json_rows[0][0].AsStringView(), "true");
    const auto cast_rows = run_rows("SELECT CAST(TRUE AS STRING) FROM " + tbl +
                                    " WHERE a = " + std::to_string(id) + ";");
    ASSERT_EQ(cast_rows.size(), 1U);
    ASSERT_EQ(cast_rows[0][0].type, ValueType::kVarChar);
    EXPECT_EQ(cast_rows[0][0].AsStringView(), "true");
  }
  db->DeleteAll();
}

TEST(SqlTemplateTest, Opt27NumericDatetimeTimeAndTypeGuards) {
  const SqlTemplate n1 =
      ExtractSqlTemplate("SELECT k FROM t WHERE k = NUMERIC '1.23';");
  const SqlTemplate n2 =
      ExtractSqlTemplate("SELECT k FROM t WHERE k = numeric /* c */ '-4.5';");
  const SqlTemplate d1 =
      ExtractSqlTemplate("SELECT k FROM t WHERE k = DECIMAL '1.23';");
  const SqlTemplate cast_num = ExtractSqlTemplate(
      "SELECT CAST(NUMERIC '1.23' AS DECIMAL(10, 2)) FROM t WHERE a = 1;");
  const SqlTemplate dt_col =
      ExtractSqlTemplate("SELECT datetime, time FROM t WHERE a = 1;");
  const SqlTemplate dt_lit =
      ExtractSqlTemplate("SELECT datetime '2026-03-04' FROM t WHERE a = 1;");
  const SqlTemplate tm_lit =
      ExtractSqlTemplate("SELECT time '09:10:11' FROM t WHERE a = 1;");

  ASSERT_TRUE(n1.templatable);
  ASSERT_TRUE(n2.templatable);
  EXPECT_EQ(n1.fingerprint, n2.fingerprint);
  EXPECT_EQ(n1.fingerprint, "SELECT k FROM t WHERE k = NUMERIC '?';");
  EXPECT_NE(n1.fingerprint, d1.fingerprint);
  ASSERT_EQ(n1.parameters.size(), 1U);
  EXPECT_EQ(n1.parameters[0].type, ValueType::kNumeric);
  EXPECT_EQ(n1.parameters[0].AsNumeric(), Numeric128::Parse("1.23").Value());
  EXPECT_EQ(n2.parameters[0].AsNumeric(), Numeric128::Parse("-4.5").Value());
  EXPECT_TRUE(d1.templatable);
  EXPECT_TRUE(cast_num.templatable);
  ASSERT_EQ(cast_num.parameters.size(), 2U);
  EXPECT_EQ(cast_num.parameters[0].type, ValueType::kNumeric);
  EXPECT_EQ(cast_num.parameters[1], Value(int64_t{1}));
  EXPECT_EQ(dt_col.fingerprint, "SELECT datetime, time FROM t WHERE a = 0;");
  EXPECT_TRUE(dt_lit.templatable);
  EXPECT_EQ(dt_lit.fingerprint, "SELECT DATETIME '?' FROM t WHERE a = 0;");
  EXPECT_TRUE(tm_lit.templatable);
  EXPECT_EQ(tm_lit.fingerprint, "SELECT TIME '?' FROM t WHERE a = 0;");

  for (std::string_view bad : {
           "SELECT NUMERIC 'not-a-num';",
           "SELECT NUMERIC '';",
           "SELECT NUMERIC '99999999999999999999999999999999999';",
           "SELECT NUMERIC r'1.23';",
           "SELECT NUMERIC \"1.23\";",
           "SELECT DATETIME 'bogus';",
           "SELECT DATETIME r'2026-01-01';",
           "SELECT DATETIME \"2026-01-01\";",
           "SELECT TIME '23:59:60';",
           "SELECT TIME '24:00:00';",
           "SELECT TIME r'01:02:03';",
           "SELECT TIME \"01:02:03\";",
       }) {
    EXPECT_FALSE(ExtractSqlTemplate(bad).templatable) << bad;
  }

  const Value num_s9 = Value::Numeric(Numeric128::Parse("1.23", 38, 9).Value());
  const Value num_s2 = Value::Numeric(Numeric128::Parse("1.23", 38, 2).Value());
  const auto dollar_num = ExpandDollarParameters("SELECT $1;", {num_s9});
  ASSERT_TRUE(dollar_num.HasValue());
  EXPECT_FALSE(dollar_num.Value().templatable);

  SelectStatement num_stmt({NamedExpression("n", ConstantValueExp(num_s9))}, {},
                           Expression{});
  EXPECT_TRUE(BindStatementLiterals(num_stmt, {num_s9}).HasValue());
  EXPECT_FALSE(BindStatementLiterals(num_stmt, {num_s2}).HasValue());
  EXPECT_FALSE(BindStatementLiterals(num_stmt, {Value(int64_t{1})}).HasValue());
  EXPECT_FALSE(BindStatementLiterals(num_stmt, {Value("1.23")}).HasValue());

  SelectStatement int_stmt(
      {NamedExpression("i", ConstantValueExp(Value(int64_t{1})))}, {},
      Expression{});
  EXPECT_FALSE(BindStatementLiterals(int_stmt, {Value(1.0)}).HasValue());
  EXPECT_FALSE(BindStatementLiterals(int_stmt, {Value("1")}).HasValue());
  EXPECT_FALSE(BindStatementLiterals(int_stmt, {num_s9}).HasValue());
  EXPECT_FALSE(
      BindStatementLiterals(int_stmt, {Value(int64_t{1}).WithUnsigned()})
          .HasValue());
  const auto dollar_u64 =
      ExpandDollarParameters("SELECT $1;", {Value(int64_t{1}).WithUnsigned()});
  ASSERT_TRUE(dollar_u64.HasValue());
  EXPECT_FALSE(dollar_u64.Value().templatable);
}

TEST(SqlTemplateTest, Opt27LimitOffsetFetchAndPlanCacheIsolation) {
  const SqlTemplate l1 =
      ExtractSqlTemplate("SELECT a FROM t WHERE a = 1 LIMIT 5 OFFSET 10;");
  const SqlTemplate l2 = ExtractSqlTemplate(
      "SELECT a FROM t WHERE a = 2 LIMIT /*c*/ 50 OFFSET 2;");
  const SqlTemplate l0 =
      ExtractSqlTemplate("SELECT a FROM t WHERE a = 1 LIMIT 0;");
  const SqlTemplate o0 =
      ExtractSqlTemplate("SELECT a FROM t WHERE a = 1 LIMIT 5 OFFSET 0;");
  const SqlTemplate lall =
      ExtractSqlTemplate("SELECT a FROM t WHERE a = 1 LIMIT ALL;");
  const SqlTemplate sub =
      ExtractSqlTemplate("SELECT arr[OFFSET(0)] FROM t WHERE a = 1;");
  const SqlTemplate unnest =
      ExtractSqlTemplate("SELECT x FROM UNNEST([1]) WITH OFFSET pos;");
  const SqlTemplate off_col =
      ExtractSqlTemplate("SELECT offset FROM t WHERE a = 1;");
  const SqlTemplate pipe = ExtractSqlTemplate("FROM t |> LIMIT 5 |> SELECT a;");

  EXPECT_TRUE(l1.templatable);
  EXPECT_EQ(l1.fingerprint, l2.fingerprint);
  EXPECT_EQ(l1.fingerprint, "SELECT a FROM t WHERE a = 0 LIMIT ? OFFSET ?;");
  EXPECT_EQ(l1.parameters, (std::vector<Value>{Value(1), Value(5), Value(10)}));
  EXPECT_NE(l0.fingerprint, l1.fingerprint);
  EXPECT_EQ(l0.fingerprint, "SELECT a FROM t WHERE a = 0 LIMIT 0;");
  EXPECT_EQ(l0.parameters, (std::vector<Value>{Value(1)}));
  EXPECT_EQ(o0.fingerprint, "SELECT a FROM t WHERE a = 0 LIMIT ? OFFSET 0;");
  EXPECT_EQ(o0.parameters, (std::vector<Value>{Value(1), Value(5)}));
  EXPECT_TRUE(lall.templatable);
  EXPECT_EQ(lall.parameters, (std::vector<Value>{Value(1)}));
  EXPECT_TRUE(sub.templatable);
  EXPECT_EQ(sub.parameters, (std::vector<Value>{Value(0), Value(1)}));
  EXPECT_TRUE(unnest.templatable);
  EXPECT_EQ(unnest.parameters, (std::vector<Value>{Value(1)}));
  EXPECT_TRUE(off_col.templatable);
  EXPECT_EQ(off_col.fingerprint, "SELECT offset FROM t WHERE a = 0;");
  EXPECT_FALSE(pipe.templatable);
  EXPECT_FALSE(
      ExtractSqlTemplate("FROM t |> LIMIT 5 |> SELECT a + 1;").templatable);
  EXPECT_FALSE(ExtractSqlTemplate("FROM t |> LIMIT 5 OFFSET 2 |> SELECT a + 1;")
                   .templatable);

  for (std::string_view bad : {
           "SELECT a FROM t LIMIT -1;",
           "SELECT a FROM t LIMIT +5;",
           "SELECT a FROM t LIMIT (5);",
           "SELECT a FROM t LIMIT 1.5;",
           "SELECT a FROM t LIMIT 1e2;",
           "SELECT a FROM t LIMIT 0x10;",
           "SELECT a FROM t LIMIT 9223372036854775808;",
           "SELECT a FROM t LIMIT 1 + 2;",
           "SELECT a FROM t LIMIT 0 + 1;",
           "SELECT a FROM t LIMIT CAST('5' AS INT64);",
           "SELECT a FROM t LIMIT 5 OFFSET -2;",
           "SELECT a FROM t LIMIT 5 OFFSET (2);",
           "SELECT a FROM t LIMIT 5 OFFSET 1 + 1;",
           "SELECT a FROM t FETCH FIRST ROW ONLY;",
           "SELECT a FROM t FETCH FIRST 2 PERCENT ROWS ONLY;",
           "SELECT a FROM t OFFSET 2 ROWS FETCH NEXT 5 ROWS ONLY;",
           "SELECT a FROM t LIMIT 5 # c\n + 1;",
       }) {
    EXPECT_FALSE(ExtractSqlTemplate(bad).templatable) << bad;
  }

  SelectStatement lim_stmt({NamedExpression("a", ColumnValueExp("a"))}, {"t"},
                           Expression{}, {}, /*limit=*/5, /*offset=*/2);
  lim_stmt.SetLimit(5);
  EXPECT_TRUE(
      BindStatementLiterals(lim_stmt, {Value(int64_t{9}), Value(int64_t{4})})
          .HasValue());
  EXPECT_FALSE(
      BindStatementLiterals(lim_stmt, {Value(int64_t{0}), Value(int64_t{4})})
          .HasValue());
  EXPECT_FALSE(
      BindStatementLiterals(lim_stmt, {Value(int64_t{-1}), Value(int64_t{4})})
          .HasValue());
  EXPECT_FALSE(
      BindStatementLiterals(lim_stmt, {Value(int64_t{5}), Value(int64_t{0})})
          .HasValue());
  EXPECT_FALSE(
      BindStatementLiterals(
          lim_stmt, {Value(int64_t{5}).WithUnsigned(), Value(int64_t{2})})
          .HasValue());
  EXPECT_FALSE(BindStatementLiterals(lim_stmt, {Value("5"), Value(int64_t{2})})
                   .HasValue());

  if (!GoogleSqlFrontend::Available()) {
    return;
  }

  auto agg_stmt = ParseSql("SELECT ARRAY_AGG(x LIMIT 3) FROM t;");
  ASSERT_NE(agg_stmt, nullptr);
  auto agg_bound = BindStatementLiterals(*agg_stmt, {Value(int64_t{7})});
  ASSERT_TRUE(agg_bound.HasValue()) << agg_bound.GetStatus();
  const auto& agg_sel =
      dynamic_cast<const SelectStatement&>(*agg_bound.Value());
  EXPECT_EQ(
      agg_sel.SelectList()[0].expression->AsAggregateExpression().InnerLimit(),
      std::optional<size_t>(7U));

  auto db_or = Database::Create("sql_template_opt27_lim-" + RandomString());
  ASSERT_TRUE(db_or.HasValue()) << db_or.GetStatus();
  auto db = db_or.MoveValue();
  const std::string tbl = "t_lim_" + RandomString();
  TransactionContext ctx = db->BeginContext();
  SqlEngine engine(*db);
  auto run_rows = [&](std::string_view sql) -> std::vector<Row> {
    auto res = engine.Execute(ctx, sql);
    EXPECT_TRUE(res.HasValue()) << sql << ": " << engine.LastError();
    if (!res.HasValue()) {
      return {};
    }
    auto q = res.MoveValue();
    auto rows = q.Collect();
    EXPECT_EQ(q.GetStatus(), Status::kSuccess) << sql << ": " << q.GetStatus();
    return rows;
  };
  (void)run_rows("CREATE TABLE " + tbl + " (a INT64);");
  (void)run_rows("INSERT INTO " + tbl + " VALUES (1), (2), (3), (4), (5);");
  ASSERT_SUCCESS(ctx.PreCommit());
  ctx = db->BeginReadOnlyContext();
  PreparedPlanSessionCache session;
  ScopedPreparedPlanSession scope(&session);

  EXPECT_EQ(run_rows("SELECT a FROM " + tbl + " ORDER BY a LIMIT 1;"),
            (std::vector<Row>{Row({Value(int64_t{1})})}));
  const uint64_t replays_before = PlanCacheStats().replays.load();
  const uint64_t thits_before = PlanCacheStats().template_hits.load();
  const uint64_t mm_before = PlanCacheStats().parameter_mismatches.load();
  EXPECT_EQ(
      run_rows("SELECT a FROM " + tbl + " ORDER BY a LIMIT 3;"),
      (std::vector<Row>{Row({Value(int64_t{1})}), Row({Value(int64_t{2})}),
                        Row({Value(int64_t{3})})}));
  EXPECT_EQ(PlanCacheStats().replays.load(), replays_before);
  EXPECT_GT(PlanCacheStats().template_hits.load(), thits_before);
  EXPECT_GT(PlanCacheStats().parameter_mismatches.load(), mm_before);

  EXPECT_EQ(
      run_rows("SELECT a FROM " + tbl + " ORDER BY a LIMIT 2 OFFSET 1;"),
      (std::vector<Row>{Row({Value(int64_t{2})}), Row({Value(int64_t{3})})}));
  const uint64_t off_replays = PlanCacheStats().replays.load();
  const uint64_t off_thits = PlanCacheStats().template_hits.load();
  EXPECT_EQ(
      run_rows("SELECT a FROM " + tbl + " ORDER BY a LIMIT 2 OFFSET 2;"),
      (std::vector<Row>{Row({Value(int64_t{3})}), Row({Value(int64_t{4})})}));
  EXPECT_EQ(PlanCacheStats().replays.load(), off_replays);
  EXPECT_GT(PlanCacheStats().template_hits.load(), off_thits);
  EXPECT_EQ(
      run_rows("SELECT a FROM " + tbl + " ORDER BY a LIMIT 2 OFFSET 0;"),
      (std::vector<Row>{Row({Value(int64_t{1})}), Row({Value(int64_t{2})})}));
  EXPECT_TRUE(
      run_rows("SELECT a FROM " + tbl + " ORDER BY a LIMIT 0;").empty());
  db->DeleteAll();
}

TEST(SqlTemplateTest, Opt27LikeUnderscoreIsolationAndCommentsWhitespace) {
  const SqlTemplate u1 =
      ExtractSqlTemplate("SELECT * FROM t WHERE s LIKE 'a_b';");
  const SqlTemplate u2 =
      ExtractSqlTemplate("SELECT * FROM t WHERE s LIKE 'c_d';");
  const SqlTemplate u_bs =
      ExtractSqlTemplate("SELECT * FROM t WHERE s LIKE 'a\\\\\\\\_b';");
  const SqlTemplate u_dq =
      ExtractSqlTemplate("SELECT * FROM t WHERE s LIKE $$a_b$$;");
  const SqlTemplate u_esc =
      ExtractSqlTemplate("SELECT * FROM t WHERE s LIKE 'a\\\\_b';");
  const SqlTemplate pct =
      ExtractSqlTemplate("SELECT * FROM t WHERE s LIKE 'a%';");

  EXPECT_TRUE(u1.templatable);
  EXPECT_TRUE(u_bs.templatable);
  EXPECT_TRUE(u_dq.templatable);
  EXPECT_EQ(u1.fingerprint, "SELECT * FROM t WHERE s LIKE '?_';");
  EXPECT_EQ(u1.fingerprint, u2.fingerprint);
  EXPECT_EQ(u1.fingerprint, u_bs.fingerprint);
  EXPECT_EQ(u1.fingerprint, u_dq.fingerprint);
  EXPECT_NE(u1.fingerprint, pct.fingerprint);
  EXPECT_NE(u1.fingerprint, u_esc.fingerprint);
  EXPECT_FALSE(
      ExtractSqlTemplate("SELECT * FROM t WHERE s LIKE 'a_\\\\';").templatable);

  const SqlTemplate c1 =
      ExtractSqlTemplate("SELECT /* id=1 */ a FROM t WHERE a = 1");
  const SqlTemplate c2 =
      ExtractSqlTemplate("  select   a\t\nfrom\r\n/* id=2 */ t where a = 2  ");
  const SqlTemplate c3 =
      ExtractSqlTemplate("SELECT a FROM t WHERE a = 3 -- tail\r\n");
  const SqlTemplate ins_c = ExtractSqlTemplate("INSERT/*c*/INTO t VALUES (1);");
  const SqlTemplate ins_s = ExtractSqlTemplate("INSERT INTO t VALUES (2);");
  const SqlTemplate hint =
      ExtractSqlTemplate("SELECT /*+ hint */ a FROM t WHERE a = 1;");

  EXPECT_TRUE(c1.templatable);
  EXPECT_EQ(c1.fingerprint, "SELECT a FROM t WHERE a = 0");
  EXPECT_EQ(c1.fingerprint, c2.fingerprint);
  EXPECT_EQ(c1.fingerprint, c3.fingerprint);
  EXPECT_EQ(ins_c.fingerprint, ins_s.fingerprint);
  EXPECT_TRUE(hint.templatable);
  EXPECT_NE(hint.fingerprint.find("/*+ hint */"), std::string::npos);
  EXPECT_FALSE(ExtractSqlTemplate("SELECT 1 /* unclosed").templatable);
  EXPECT_FALSE(
      ExtractSqlTemplate("SELECT 1 /* outer /* inner */ */").templatable);
  EXPECT_FALSE(ExtractSqlTemplate("SELECT 1 -- bad\rline\n").templatable);

  if (!GoogleSqlFrontend::Available()) {
    return;
  }

  auto u_stmt = ParseSql("SELECT * FROM t WHERE s LIKE 'a_b';");
  ASSERT_NE(u_stmt, nullptr);
  EXPECT_TRUE(BindStatementLiterals(*u_stmt, {Value("c_d")}).HasValue());
  EXPECT_FALSE(BindStatementLiterals(*u_stmt, {Value("c%")}).HasValue());
  EXPECT_FALSE(BindStatementLiterals(*u_stmt, {Value("c_\\")}).HasValue());
}

TEST(SqlTemplateTest, Opt27PipeAggFilterAndStructProtoGuards) {
  for (std::string_view bad : {
           "SELECT ARRAY_AGG(x LIMIT 3) FILTER (WHERE y = 1) FROM t;",
           "SELECT ARRAY_AGG(x LIMIT 3) /*c*/ filter /*c*/ (WHERE y = 1) "
           "FROM t;",
           "SELECT ARRAY_AGG(x LIMIT 3) # c\n FILTER (WHERE y = 1) FROM t;",
           "SELECT ARRAY_AGG(x LIMIT 3) # c1\n FILTER # c2\n (WHERE y = 1) "
           "FROM t;",
           "SELECT NEW pkg.Msg(TRUE AS b, 1 AS x);",
           "SELECT AS pkg.Msg TRUE, 1;",
           "SELECT ALL AS pkg.Msg TRUE, 1;",
           "SELECT DISTINCT /*c*/ AS /*c*/ pkg.Msg TRUE, 1;",
           "SELECT AS `pkg.Msg` TRUE, 1;",
           "SELECT AS `VALUE` 1;",
           "SELECT @{a=1} AS pkg.Msg TRUE, 1;",
           "SELECT AS # c\n pkg.Msg TRUE, 1;",
       }) {
    EXPECT_FALSE(ExtractSqlTemplate(bad).templatable) << bad;
  }

  const SqlTemplate agg_where =
      ExtractSqlTemplate("SELECT ARRAY_AGG(x WHERE y = 1 LIMIT 3) FROM t;");
  EXPECT_TRUE(agg_where.templatable);
  EXPECT_EQ(agg_where.parameters,
            (std::vector<Value>{Value(int64_t{1}), Value(int64_t{3})}));
  for (std::string_view ok : {
           "SELECT AS VALUE 1;",
           "SELECT t.new FROM t WHERE a = 1;",
           "SELECT 1 AS new FROM t WHERE a = 2;",
           "SELECT DISTINCT ON (a) a AS x FROM t WHERE a = 1;",
       }) {
    EXPECT_TRUE(ExtractSqlTemplate(ok).templatable) << ok;
  }

  if (!GoogleSqlFrontend::Available()) {
    return;
  }

  auto aw_stmt = ParseSql("SELECT ARRAY_AGG(x WHERE y = 1 LIMIT 3) FROM t;");
  ASSERT_NE(aw_stmt, nullptr);
  auto aw_bound =
      BindStatementLiterals(*aw_stmt, {Value(int64_t{9}), Value(int64_t{7})});
  ASSERT_TRUE(aw_bound.HasValue()) << aw_bound.GetStatus();
  const auto& aw_agg = dynamic_cast<const SelectStatement&>(*aw_bound.Value())
                           .SelectList()[0]
                           .expression->AsAggregateExpression();
  EXPECT_EQ(aw_agg.InnerLimit(), std::optional<size_t>(7U));
  EXPECT_NE(aw_agg.WhereFilter()->ToString().find("9"), std::string::npos);

  auto shift_stmt =
      ParseSql("SELECT (CAST(TRUE AS INT64), a), (1, NULL) FROM t;");
  ASSERT_NE(shift_stmt, nullptr);
  EXPECT_FALSE(
      BindStatementLiterals(*shift_stmt, {Value(int64_t{99})}).HasValue());

  auto str_stmt =
      ParseSql("SELECT (CAST(TRUE AS STRING), a) FROM t WHERE s = 'x';");
  ASSERT_NE(str_stmt, nullptr);
  EXPECT_TRUE(BindStatementLiterals(*str_stmt, {Value("y")}).HasValue());

  auto db_or = Database::Create("sql_template_opt27_p1-" + RandomString());
  ASSERT_TRUE(db_or.HasValue()) << db_or.GetStatus();
  auto db = db_or.MoveValue();
  const std::string tbl = "t_p1_" + RandomString();
  TransactionContext ctx = db->BeginContext();
  SqlEngine engine(*db);
  auto run_rows = [&](std::string_view sql) -> std::vector<Row> {
    auto res = engine.Execute(ctx, sql);
    EXPECT_TRUE(res.HasValue()) << sql << ": " << engine.LastError();
    if (!res.HasValue()) {
      return {};
    }
    auto q = res.MoveValue();
    auto rows = q.Collect();
    EXPECT_EQ(q.GetStatus(), Status::kSuccess) << sql << ": " << q.GetStatus();
    return rows;
  };
  auto run_param = [&](std::string_view sql,
                       const std::vector<Value>& params) -> std::vector<Row> {
    auto res = engine.ExecuteParameterized(ctx, sql, params);
    EXPECT_TRUE(res.HasValue()) << sql << ": " << engine.LastError();
    if (!res.HasValue()) {
      return {};
    }
    auto q = res.MoveValue();
    auto rows = q.Collect();
    EXPECT_EQ(q.GetStatus(), Status::kSuccess) << sql << ": " << q.GetStatus();
    return rows;
  };
  (void)run_rows("CREATE TABLE " + tbl + " (a INT64, y INT64, s STRING);");
  (void)run_rows("INSERT INTO " + tbl +
                 " VALUES (10, 1, 'a'), (20, 1, 'a'), (30, 2, 'b');");
  ASSERT_SUCCESS(ctx.PreCommit());
  ctx = db->BeginReadOnlyContext();
  PreparedPlanSessionCache session;
  ScopedPreparedPlanSession scope(&session);

  EXPECT_EQ(
      run_rows("FROM " + tbl + " |> ORDER BY a |> LIMIT 1 |> SELECT a + 2;"),
      (std::vector<Row>{Row({Value(int64_t{12})})}));
  EXPECT_EQ(
      run_rows("FROM " + tbl + " |> ORDER BY a |> LIMIT 3 |> SELECT a + 10;"),
      (std::vector<Row>{Row({Value(int64_t{20})}), Row({Value(int64_t{30})}),
                        Row({Value(int64_t{40})})}));

  const std::string aw_sql =
      "SELECT ARRAY_AGG(a WHERE y = $1 ORDER BY a LIMIT 3) FROM " + tbl + ";";
  const std::string af_sql =
      "SELECT ARRAY_AGG(a ORDER BY a LIMIT 3) FILTER (WHERE y = $1) FROM " +
      tbl + ";";
  for (const std::string& sql : {aw_sql, af_sql}) {
    const auto r1 = run_param(sql, {Value(int64_t{1})});
    const auto r2 = run_param(sql, {Value(int64_t{2})});
    const auto r3 = run_param(sql, {Value(int64_t{-5})});
    ASSERT_EQ(r1.size(), 1U) << sql;
    ASSERT_EQ(r2.size(), 1U) << sql;
    ASSERT_EQ(r3.size(), 1U) << sql;
    EXPECT_EQ(r1[0][0].AsString(), "ARRAY<INT64>[10, 20]") << sql;
    EXPECT_EQ(r2[0][0].AsString(), "ARRAY<INT64>[30]") << sql;
    EXPECT_TRUE(r3[0][0].IsNull()) << sql;
  }

  for (std::string_view expr : {
           "CAST(TRUE AS STRING)",
           "CAST(TRUE AS INT64)",
           "(TRUE)",
           "NOT TRUE",
           "TRUE AND FALSE",
       }) {
    const std::string by_s =
        "SELECT (" + std::string(expr) + ", a) FROM " + tbl + " WHERE s = $1;";
    EXPECT_EQ(run_param(by_s, {Value("a")}).size(), 2U) << by_s;
    EXPECT_EQ(run_param(by_s, {Value("b")}).size(), 1U) << by_s;
    const std::string by_y =
        "SELECT (" + std::string(expr) + ", a) FROM " + tbl + " WHERE y = $1;";
    EXPECT_TRUE(run_param(by_y, {Value(int64_t{-1})}).empty()) << by_y;
  }

  const auto s1 = run_rows("SELECT (CAST(TRUE AS INT64), a), (1, NULL) FROM " +
                           tbl + " WHERE s = 'b';");
  const auto s2 = run_rows("SELECT (CAST(TRUE AS INT64), a), (99, NULL) FROM " +
                           tbl + " WHERE s = 'b';");
  ASSERT_EQ(s1.size(), 1U);
  ASSERT_EQ(s2.size(), 1U);
  EXPECT_EQ(s2[0][0], s1[0][0]);
  EXPECT_NE(s2[0][1], s1[0][1]);

  const auto m1 = run_rows("SELECT (1 + CAST(TRUE AS INT64), a) FROM " + tbl +
                           " WHERE s = 'b';");
  const auto m2 = run_rows("SELECT (5 + CAST(TRUE AS INT64), a) FROM " + tbl +
                           " WHERE s = 'b';");
  const auto ref2 = run_rows("SELECT (2, a) FROM " + tbl + " WHERE s = 'b';");
  const auto ref6 = run_rows("SELECT (6, a) FROM " + tbl + " WHERE s = 'b';");
  ASSERT_EQ(m1.size(), 1U);
  ASSERT_EQ(m2.size(), 1U);
  ASSERT_EQ(ref2.size(), 1U);
  ASSERT_EQ(ref6.size(), 1U);
  EXPECT_EQ(m1[0][0], ref2[0][0]);
  EXPECT_EQ(m2[0][0], ref6[0][0]);

  const auto ts1 = run_rows(
      "SELECT STRUCT<x INT64, y INT64>(1 + CAST(TRUE AS INT64), a) FROM " +
      tbl + " WHERE s = 'b';");
  const auto ts2 = run_rows(
      "SELECT STRUCT<x INT64, y INT64>(5 + CAST(TRUE AS INT64), a) FROM " +
      tbl + " WHERE s = 'b';");
  const auto tsref2 = run_rows("SELECT STRUCT<x INT64, y INT64>(2, a) FROM " +
                               tbl + " WHERE s = 'b';");
  const auto tsref6 = run_rows("SELECT STRUCT<x INT64, y INT64>(6, a) FROM " +
                               tbl + " WHERE s = 'b';");
  ASSERT_EQ(ts1.size(), 1U);
  ASSERT_EQ(ts2.size(), 1U);
  ASSERT_EQ(tsref2.size(), 1U);
  ASSERT_EQ(tsref6.size(), 1U);
  EXPECT_EQ(ts1[0][0], tsref2[0][0]);
  EXPECT_EQ(ts2[0][0], tsref6[0][0]);

  const std::string tb_sql =
      "SELECT STRUCT<b BOOL, y INT64>(CAST(TRUE AS INT64) = 1, a) FROM " + tbl +
      " WHERE y = $1;";
  const auto tb_neg = run_param(tb_sql, {Value(int64_t{-1})});
  const auto tb_r1 = run_param(tb_sql, {Value(int64_t{1})});
  const auto tb_r2 = run_param(tb_sql, {Value(int64_t{2})});
  const auto tb_ref = run_rows("SELECT STRUCT<b BOOL, y INT64>(TRUE, a) FROM " +
                               tbl + " WHERE y = 2;");
  EXPECT_TRUE(tb_neg.empty());
  EXPECT_EQ(tb_r1.size(), 2U);
  ASSERT_EQ(tb_r2.size(), 1U);
  ASSERT_EQ(tb_ref.size(), 1U);
  EXPECT_EQ(tb_r2[0][0], tb_ref[0][0]);

  const auto n1 =
      run_rows("SELECT (-NUMERIC '1.5', a) FROM " + tbl + " WHERE s = 'b';");
  const auto n2 =
      run_rows("SELECT (-NUMERIC '2.5', a) FROM " + tbl + " WHERE s = 'b';");
  const auto nref1 =
      run_rows("SELECT (NUMERIC '-1.5', a) FROM " + tbl + " WHERE s = 'b';");
  const auto nref2 =
      run_rows("SELECT (NUMERIC '-2.5', a) FROM " + tbl + " WHERE s = 'b';");
  ASSERT_EQ(n1.size(), 1U);
  ASSERT_EQ(n2.size(), 1U);
  ASSERT_EQ(nref1.size(), 1U);
  ASSERT_EQ(nref2.size(), 1U);
  EXPECT_EQ(n1[0][0], nref1[0][0]);
  EXPECT_EQ(n2[0][0], nref2[0][0]);

  db->DeleteAll();
}

TEST(SqlTemplateTest, Opt27ParamTypesSignatureDistinguishesValueMetadata) {
  if (!GoogleSqlFrontend::Available()) {
    return;
  }

  auto db_or = Database::Create("sql_template_opt27_sig-" + RandomString());
  ASSERT_TRUE(db_or.HasValue()) << db_or.GetStatus();
  auto db = db_or.MoveValue();
  TransactionContext ctx = db->BeginReadOnlyContext();
  SqlEngine engine(*db);
  PreparedPlanSessionCache session;
  ScopedPreparedPlanSession scope(&session);
  const std::string sql = "SELECT $1;";
  auto run_one = [&](const Value& p) -> Value {
    auto res = engine.ExecuteParameterized(ctx, sql, {p});
    EXPECT_TRUE(res.HasValue()) << engine.LastError();
    if (!res.HasValue()) {
      return Value();
    }
    auto q = res.MoveValue();
    auto rows = q.Collect();
    EXPECT_EQ(q.GetStatus(), Status::kSuccess) << q.GetStatus();
    EXPECT_EQ(rows.size(), 1U);
    return rows.empty() ? Value() : rows[0][0];
  };

  const Value v_s1 = run_one(Value(int64_t{1}));
  const uint64_t cached_before =
      PlanCacheStats().template_hits.load() + PlanCacheStats().replays.load();
  const Value v_s2 = run_one(Value(int64_t{2}));
  const uint64_t cached_after =
      PlanCacheStats().template_hits.load() + PlanCacheStats().replays.load();
  const Value v_u = run_one(Value(int64_t{3}).WithUnsigned());
  const Value v_b = run_one(Value(int64_t{4}).WithCollation(4));
  const Value v_s5 = run_one(Value(int64_t{5}));
  const Value v_str = run_one(Value("a"));
  const Value v_bin = run_one(Value("b").WithCollation(1));
  const Value v_ci = run_one(Value("c").WithCollation(2));
  const Value v_json = run_one(Value("{\"k\":1}").WithJson());
  const Value num_s9 = Value::Numeric(Numeric128::Parse("1.23", 38, 9).Value());
  const Value num_s2 = Value::Numeric(Numeric128::Parse("4.50", 38, 2).Value());
  const Value v_n9 = run_one(num_s9);
  const Value v_n2 = run_one(num_s2);

  EXPECT_EQ(v_s1, Value(int64_t{1}));
  EXPECT_EQ(v_s2, Value(int64_t{2}));
  EXPECT_GT(cached_after, cached_before);
  EXPECT_EQ(v_u.type, ValueType::kInt64);
  EXPECT_TRUE(v_u.IsUnsigned());
  EXPECT_EQ(v_u.AsInt64(), 3);
  EXPECT_EQ(v_b.type, ValueType::kInt64);
  EXPECT_EQ(v_b.AsInt64(), 1);
  EXPECT_EQ(v_s5, Value(int64_t{5}));
  ASSERT_EQ(v_str.type, ValueType::kVarChar);
  EXPECT_EQ(v_str.AsStringView(), "a");
  ASSERT_EQ(v_bin.type, ValueType::kVarChar);
  EXPECT_EQ(v_bin.AsStringView(), "b");
  ASSERT_EQ(v_ci.type, ValueType::kVarChar);
  EXPECT_EQ(v_ci.AsStringView(), "c");
  ASSERT_EQ(v_json.type, ValueType::kVarChar);
  EXPECT_EQ(v_json.AsStringView(), "{\"k\":1}");
  ASSERT_EQ(v_n9.type, ValueType::kNumeric);
  EXPECT_EQ(v_n9.AsNumeric(), num_s9.AsNumeric());
  ASSERT_EQ(v_n2.type, ValueType::kNumeric);
  EXPECT_EQ(v_n2.AsNumeric(), num_s2.AsNumeric());

  db->DeleteAll();
}

TEST(SqlTemplateTest, Opt27DecimalAndNumericAliasesPreserveCasing) {
  const SqlTemplate n_low =
      ExtractSqlTemplate("SELECT * FROM (SELECT 1 AS numeric) t;");
  const SqlTemplate n_up =
      ExtractSqlTemplate("SELECT * FROM (SELECT 2 AS NUMERIC) t;");
  const SqlTemplate d_low =
      ExtractSqlTemplate("SELECT * FROM (SELECT 1 AS decimal) t;");
  const SqlTemplate d_up =
      ExtractSqlTemplate("SELECT * FROM (SELECT 2 AS DECIMAL) t;");
  const SqlTemplate cast_up = ExtractSqlTemplate(
      "SELECT CAST(x AS NUMERIC(10, 2)) FROM t WHERE a = 1;");
  const SqlTemplate cast_low = ExtractSqlTemplate(
      "SELECT CAST(x AS numeric(10, 2)) FROM t WHERE a = 2;");
  const SqlTemplate cast_bare =
      ExtractSqlTemplate("SELECT CAST(x AS NUMERIC) FROM t WHERE a = 1;");

  EXPECT_EQ(n_low.fingerprint, "SELECT * FROM (SELECT 0 AS numeric) t;");
  EXPECT_EQ(n_up.fingerprint, "SELECT * FROM (SELECT 0 AS NUMERIC) t;");
  EXPECT_NE(n_low.fingerprint, n_up.fingerprint);
  EXPECT_EQ(d_low.fingerprint, "SELECT * FROM (SELECT 0 AS decimal) t;");
  EXPECT_EQ(d_up.fingerprint, "SELECT * FROM (SELECT 0 AS DECIMAL) t;");
  EXPECT_NE(d_low.fingerprint, d_up.fingerprint);
  EXPECT_TRUE(cast_up.templatable);
  EXPECT_EQ(cast_up.fingerprint,
            "SELECT CAST(x AS NUMERIC(10, 2)) FROM t WHERE a = 0;");
  EXPECT_TRUE(cast_low.templatable);
  EXPECT_EQ(cast_low.fingerprint,
            "SELECT CAST(x AS numeric(10, 2)) FROM t WHERE a = 0;");
  EXPECT_TRUE(cast_bare.templatable);
  EXPECT_EQ(cast_bare.fingerprint,
            "SELECT CAST(x AS NUMERIC) FROM t WHERE a = 0;");

  if (!GoogleSqlFrontend::Available()) {
    return;
  }

  auto db_or = Database::Create("sql_template_opt27_alias-" + RandomString());
  ASSERT_TRUE(db_or.HasValue()) << db_or.GetStatus();
  auto db = db_or.MoveValue();
  TransactionContext ctx = db->BeginReadOnlyContext();
  SqlEngine engine(*db);
  PreparedPlanSessionCache session;
  ScopedPreparedPlanSession scope(&session);
  auto run_check = [&](std::string_view sql, std::string_view expected_col,
                       int64_t expected_val) {
    auto res = engine.Execute(ctx, sql);
    ASSERT_TRUE(res.HasValue()) << sql << ": " << engine.LastError();
    auto q = res.MoveValue();
    auto rows = q.Collect();
    ASSERT_EQ(q.GetStatus(), Status::kSuccess) << sql << ": " << q.GetStatus();
    ASSERT_EQ(engine.ResultColumnNames().size(), 1U) << sql;
    EXPECT_EQ(engine.ResultColumnNames()[0], expected_col) << sql;
    ASSERT_EQ(rows.size(), 1U) << sql;
    EXPECT_EQ(rows[0][0], Value(expected_val)) << sql;
  };

  run_check("SELECT * FROM (SELECT 1 AS numeric) t;", "numeric", 1);
  run_check("SELECT * FROM (SELECT 2 AS NUMERIC) t;", "NUMERIC", 2);
  run_check("SELECT * FROM (SELECT 3 AS decimal) t;", "decimal", 3);
  run_check("SELECT * FROM (SELECT 4 AS DECIMAL) t;", "DECIMAL", 4);
  run_check("SELECT * FROM (SELECT 5 AS numeric) t;", "numeric", 5);
  run_check("SELECT * FROM (SELECT 6 AS DECIMAL) t;", "DECIMAL", 6);

  db->DeleteAll();
}

TEST(SqlTemplateTest, Opt27TaggedVarCharColdVsWarmAndNonTemplatableParity) {
  const auto exp_ci =
      ExpandDollarParameters("SELECT $1 = 'A';", {Value("a").WithCollation(2)});
  const auto exp_bin =
      ExpandDollarParameters("SELECT $1 = 'A';", {Value("a").WithCollation(1)});
  const auto exp_json = ExpandDollarParameters(
      "SELECT TO_JSON_STRING($1);", {Value("{\"k\":\"a'b\"}").WithJson()});
  const auto exp_ts = ExpandDollarParameters(
      "SELECT TIMESTAMP $1;", {Value("2026-01-01").WithCollation(2)});

  ASSERT_TRUE(exp_ci.HasValue());
  EXPECT_TRUE(exp_ci.Value().templatable);
  EXPECT_EQ(exp_ci.Value().expanded_sql,
            "SELECT COLLATE('a', 'und:ci') = 'A';");
  EXPECT_EQ(exp_ci.Value().parse_sql, "SELECT 'a' = 'A';");
  ASSERT_TRUE(exp_bin.HasValue());
  EXPECT_TRUE(exp_bin.Value().templatable);
  EXPECT_EQ(exp_bin.Value().expanded_sql,
            "SELECT COLLATE('a', 'binary') = 'A';");
  EXPECT_EQ(exp_bin.Value().parse_sql, "SELECT 'a' = 'A';");
  ASSERT_TRUE(exp_json.HasValue());
  EXPECT_TRUE(exp_json.Value().templatable);
  EXPECT_EQ(exp_json.Value().expanded_sql,
            "SELECT TO_JSON_STRING(PARSE_JSON('{\"k\":\"a\\'b\"}'));");
  EXPECT_EQ(exp_json.Value().parse_sql,
            "SELECT TO_JSON_STRING('{\"k\":\"a\\'b\"}');");
  ASSERT_TRUE(exp_ts.HasValue());
  EXPECT_EQ(exp_ts.Value().expanded_sql, "SELECT TIMESTAMP '2026-01-01';");

  if (!GoogleSqlFrontend::Available()) {
    return;
  }

  auto db_or = Database::Create("sql_template_opt27_tag-" + RandomString());
  ASSERT_TRUE(db_or.HasValue()) << db_or.GetStatus();
  auto db = db_or.MoveValue();
  TransactionContext ctx = db->BeginReadOnlyContext();
  SqlEngine engine(*db);
  PreparedPlanSessionCache session;
  ScopedPreparedPlanSession scope(&session);
  const std::string tag = RandomString();
  auto run_one = [&](std::string_view sql, const Value& p) -> Value {
    auto res = engine.ExecuteParameterized(ctx, sql, {p});
    EXPECT_TRUE(res.HasValue()) << sql << ": " << engine.LastError();
    if (!res.HasValue()) {
      return Value();
    }
    auto q = res.MoveValue();
    auto rows = q.Collect();
    EXPECT_EQ(q.GetStatus(), Status::kSuccess) << sql << ": " << q.GetStatus();
    EXPECT_EQ(rows.size(), 1U) << sql;
    return rows.empty() ? Value() : rows[0][0];
  };
  auto run_fails = [&](std::string_view sql, const Value& p) -> bool {
    auto res = engine.ExecuteParameterized(ctx, sql, {p});
    if (!res.HasValue()) {
      return true;
    }
    auto q = res.MoveValue();
    (void)q.Collect();
    return q.GetStatus() != Status::kSuccess;
  };

  // Fresh unique SQL strings guarantee Call 1 hits a cold spec cache.
  const std::string ci_sql = "SELECT $1 = 'A' AS ci_" + tag + ";";
  const Value ci_cold = run_one(ci_sql, Value("a").WithCollation(2));
  const Value ci_warm = run_one(ci_sql, Value("a").WithCollation(2));
  const Value ci_plain = run_one(ci_sql, Value("a"));
  EXPECT_EQ(ci_cold, Value(int64_t{1}));
  EXPECT_EQ(ci_warm, Value(int64_t{1}));
  EXPECT_EQ(ci_plain, Value(int64_t{0}));

  const std::string bin_eq_sql = "SELECT $1 = 'A' AS bin_" + tag + ";";
  EXPECT_EQ(run_one(bin_eq_sql, Value("a").WithCollation(1)),
            Value(int64_t{0}));
  EXPECT_EQ(run_one(bin_eq_sql, Value("a").WithCollation(1)),
            Value(int64_t{0}));

  const std::string bin_conflict_sql =
      "SELECT $1 = COLLATE('A', 'und:ci') AS bc_" + tag + ";";
  EXPECT_TRUE(run_fails(bin_conflict_sql, Value("a").WithCollation(1)));
  EXPECT_TRUE(run_fails(bin_conflict_sql, Value("a").WithCollation(1)));

  const std::string json_sql = "SELECT TO_JSON_STRING($1) AS j_" + tag + ";";
  const Value j_cold = run_one(json_sql, Value("{\"k\":1}").WithJson());
  const Value j_warm = run_one(json_sql, Value("{\"k\":2}").WithJson());
  ASSERT_EQ(j_cold.type, ValueType::kVarChar);
  EXPECT_EQ(j_cold.AsStringView(), "{\"k\":1}");
  ASSERT_EQ(j_warm.type, ValueType::kVarChar);
  EXPECT_EQ(j_warm.AsStringView(), "{\"k\":2}");

  // Non-templatable fallback paths execute FormatValueAsSqlLiteral output.
  EXPECT_EQ(run_one("SELECT $1 = 'A' AND 0x10 = 16 AS nci_" + tag + ";",
                    Value("a").WithCollation(2)),
            Value(int64_t{1}));
  EXPECT_TRUE(run_fails(
      "SELECT $1 = COLLATE('A', 'und:ci') AND 0x10 = 16 AS nbc_" + tag + ";",
      Value("a").WithCollation(1)));
  const Value j_nt =
      run_one("SELECT TO_JSON_STRING($1) FROM (SELECT 1) WHERE 0x10 = 16;",
              Value("{\"k\":\"a'b\"}").WithJson());
  ASSERT_EQ(j_nt.type, ValueType::kVarChar);
  EXPECT_EQ(j_nt.AsStringView(), "{\"k\":\"a'b\"}");

  db->DeleteAll();
}

TEST(SqlTemplateTest, Opt27JsonKwUint64BoolAndBindJsonPreservation) {
  const auto exp_json_kw =
      ExpandDollarParameters("SELECT JSON $1;", {Value("{\"a\":1}")});
  const auto exp_json_ci = ExpandDollarParameters(
      "SELECT JSON $1;", {Value("{\"a\":1}").WithCollation(2)});
  const auto exp_json_j = ExpandDollarParameters(
      "SELECT JSON $1;", {Value("{\"a\":1}").WithJson()});
  const auto exp_u64 =
      ExpandDollarParameters("SELECT $1;", {Value(int64_t{-1}).WithUnsigned()});
  const auto exp_bt = ExpandDollarParameters(
      "SELECT $1;", {Value(int64_t{1}).WithCollation(4)});
  const auto exp_bf = ExpandDollarParameters(
      "SELECT $1;", {Value(int64_t{0}).WithCollation(4)});
  const auto exp_arr =
      ExpandDollarParameters("SELECT TO_JSON_STRING($1);",
                             {Value::Array({Value(int64_t{1}).WithCollation(4),
                                            Value(int64_t{0}).WithCollation(4)},
                                           "BOOL")});
  const auto exp_struct = ExpandDollarParameters(
      "SELECT TO_JSON_STRING($1);",
      {Value::Struct({{"u", Value(int64_t{-1}).WithUnsigned()},
                      {"b", Value(int64_t{1}).WithCollation(4)}})});

  ASSERT_TRUE(exp_json_kw.HasValue());
  EXPECT_FALSE(exp_json_kw.Value().templatable);
  EXPECT_EQ(exp_json_kw.Value().expanded_sql, "SELECT JSON '{\"a\":1}';");
  ASSERT_TRUE(exp_json_ci.HasValue());
  EXPECT_FALSE(exp_json_ci.Value().templatable);
  EXPECT_EQ(exp_json_ci.Value().expanded_sql, "SELECT JSON '{\"a\":1}';");
  ASSERT_TRUE(exp_json_j.HasValue());
  EXPECT_FALSE(exp_json_j.Value().templatable);
  EXPECT_EQ(exp_json_j.Value().expanded_sql, "SELECT JSON '{\"a\":1}';");
  ASSERT_TRUE(exp_u64.HasValue());
  EXPECT_FALSE(exp_u64.Value().templatable);
  EXPECT_EQ(exp_u64.Value().expanded_sql,
            "SELECT CAST('18446744073709551615' AS UINT64);");
  ASSERT_TRUE(exp_bt.HasValue());
  EXPECT_EQ(exp_bt.Value().expanded_sql, "SELECT TRUE;");
  ASSERT_TRUE(exp_bf.HasValue());
  EXPECT_EQ(exp_bf.Value().expanded_sql, "SELECT FALSE;");
  ASSERT_TRUE(exp_arr.HasValue());
  EXPECT_EQ(exp_arr.Value().expanded_sql,
            "SELECT TO_JSON_STRING([TRUE, FALSE]);");
  ASSERT_TRUE(exp_struct.HasValue());
  EXPECT_EQ(exp_struct.Value().expanded_sql,
            "SELECT TO_JSON_STRING(STRUCT(CAST('18446744073709551615' AS "
            "UINT64) AS `u`, TRUE AS `b`));");

  SelectStatement json_stmt(
      {NamedExpression("j", ConstantValueExp(Value("{\"a\":1}").WithJson()))},
      {}, Expression{});
  auto json_bound = BindStatementLiterals(json_stmt, {Value("{\"b\":2}")});
  ASSERT_TRUE(json_bound.HasValue()) << json_bound.GetStatus();
  const auto& json_val =
      dynamic_cast<const SelectStatement&>(*json_bound.Value())
          .SelectList()[0]
          .expression->AsConstantValue()
          .GetValue();
  EXPECT_TRUE(json_val.IsJson());
  EXPECT_EQ(json_val.AsStringView(), "{\"b\":2}");
  EXPECT_FALSE(
      BindStatementLiterals(json_stmt, {Value("{\"b\":2}").WithCollation(2)})
          .HasValue());

  if (!GoogleSqlFrontend::Available()) {
    return;
  }

  auto db_or = Database::Create("sql_template_opt27_r3-" + RandomString());
  ASSERT_TRUE(db_or.HasValue()) << db_or.GetStatus();
  auto db = db_or.MoveValue();
  TransactionContext ctx = db->BeginReadOnlyContext();
  SqlEngine engine(*db);
  PreparedPlanSessionCache session;
  ScopedPreparedPlanSession scope(&session);
  const std::string tag = RandomString();
  auto run_one = [&](std::string_view sql, const Value& p) -> Value {
    auto res = engine.ExecuteParameterized(ctx, sql, {p});
    EXPECT_TRUE(res.HasValue()) << sql << ": " << engine.LastError();
    if (!res.HasValue()) {
      return Value();
    }
    auto q = res.MoveValue();
    auto rows = q.Collect();
    EXPECT_EQ(q.GetStatus(), Status::kSuccess) << sql << ": " << q.GetStatus();
    EXPECT_EQ(rows.size(), 1U) << sql;
    return rows.empty() ? Value() : rows[0][0];
  };

  const std::string jkw_sql =
      "SELECT TO_JSON_STRING(JSON $1) AS jk_" + tag + ";";
  for (const Value& p :
       {Value("{\"k\":1}"), Value("{\"k\":1}").WithCollation(2),
        Value("{\"k\":1}").WithJson()}) {
    const Value r = run_one(jkw_sql, p);
    ASSERT_EQ(r.type, ValueType::kVarChar);
    EXPECT_EQ(r.AsStringView(), "{\"k\":1}");
  }
  const Value jkw_nt =
      run_one("SELECT TO_JSON_STRING(JSON $1) FROM (SELECT 1) WHERE 0x10 = 16;",
              Value("{\"k\":2}"));
  ASSERT_EQ(jkw_nt.type, ValueType::kVarChar);
  EXPECT_EQ(jkw_nt.AsStringView(), "{\"k\":2}");

  const Value umax = run_one("SELECT $1;", Value(int64_t{-1}).WithUnsigned());
  ASSERT_EQ(umax.type, ValueType::kInt64);
  EXPECT_TRUE(umax.IsUnsigned());
  EXPECT_EQ(static_cast<uint64_t>(umax.AsInt64()), UINT64_MAX);

  const Value bt_json =
      run_one("SELECT TO_JSON_STRING($1);", Value(int64_t{1}).WithCollation(4));
  const Value bf_json =
      run_one("SELECT TO_JSON_STRING($1);", Value(int64_t{0}).WithCollation(4));
  ASSERT_EQ(bt_json.type, ValueType::kVarChar);
  EXPECT_EQ(bt_json.AsStringView(), "true");
  ASSERT_EQ(bf_json.type, ValueType::kVarChar);
  EXPECT_EQ(bf_json.AsStringView(), "false");

  const Value arr_json =
      run_one("SELECT TO_JSON_STRING($1);",
              Value::Array({Value(int64_t{1}).WithCollation(4),
                            Value(int64_t{0}).WithCollation(4)},
                           "BOOL"));
  ASSERT_EQ(arr_json.type, ValueType::kVarChar);
  EXPECT_EQ(arr_json.AsStringView(), "[true,false]");

  const Value st_json =
      run_one("SELECT TO_JSON_STRING($1);",
              Value::Struct({{"u", Value(int64_t{-1}).WithUnsigned()},
                             {"b", Value(int64_t{1}).WithCollation(4)}}));
  ASSERT_EQ(st_json.type, ValueType::kVarChar);
  EXPECT_EQ(st_json.AsStringView(),
            "{\"u\":\"18446744073709551615\",\"b\":true}");

  db->DeleteAll();
}

}  // namespace
}  // namespace tinylamb
