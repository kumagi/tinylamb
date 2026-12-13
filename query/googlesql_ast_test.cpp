/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "query/googlesql_ast.hpp"

#include <gtest/gtest.h>

#include <array>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "common/constants.hpp"
#include "common/scope_exit.hpp"
#include "common/set_operation.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/constant_value.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/unary_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "query/googlesql_ast_visitor.hpp"
#include "query/googlesql_ast_visitor_internal.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/sql_template.hpp"
#include "query/statement.hpp"
#include "type/interval.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {

TEST(GoogleSqlAstTest, TimestampNormalizationPreservesFractionAndOffset) {
  const std::string fraction = "." + std::string(64, '9');
  EXPECT_EQ(NormalizeTimestampText("2026-01-01 00:00:59" + fraction + "+02:00"),
            "2025-12-31 22:00:59.999999999+00");
}

namespace {

std::unique_ptr<Statement> VisitSql(std::string_view sql) {
  GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(sql);
  EXPECT_TRUE(parsed.ok) << parsed.error;
  if (!parsed.ok) {
    return nullptr;
  }
  StatusOr<std::unique_ptr<GoogleSqlAstNode>> ast =
      GoogleSqlAstParser::Parse(parsed.ast);
  EXPECT_EQ(ast.GetStatus(), Status::kSuccess);
  if (!ast.HasValue()) {
    return nullptr;
  }
  auto visited = GoogleSqlAstVisitor::Visit(*ast.Value(), sql);
  return visited.HasValue() ? visited.MoveValue() : nullptr;
}

std::unique_ptr<Statement> VisitSqlOrThrow(std::string_view sql) {
  GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(sql);
  EXPECT_TRUE(parsed.ok) << parsed.error;
  StatusOr<std::unique_ptr<GoogleSqlAstNode>> ast =
      GoogleSqlAstParser::Parse(parsed.ast);
  if (!ast.HasValue()) {
    throw std::runtime_error(ast.GetStatus().GetMessage());
  }
  auto visited = GoogleSqlAstVisitor::Visit(*ast.Value(), sql);
  if (!visited.HasValue()) {
    throw std::runtime_error(visited.GetStatus().GetMessage());
  }
  return visited.MoveValue();
}

}  // namespace

TEST(GoogleSqlAstAuditTest, BoundsDepthBeforeRecursiveWalks) {
  std::string dump;
  GoogleSqlAstNode root;
  root.kind = "QueryStatement";
  GoogleSqlAstNode* leaf = &root;
  for (size_t depth = 0; depth < 512; ++depth) {
    dump += std::string(depth * 2, ' ') + "Query\n";
    leaf->children.push_back(std::make_unique<GoogleSqlAstNode>());
    leaf = leaf->children.back().get();
    leaf->kind = "Query";
  }
  EXPECT_FALSE(GoogleSqlAstParser::Parse(dump).HasValue());
  const auto visited = GoogleSqlAstVisitor::Visit(root);
  ASSERT_FALSE(visited.HasValue());
  EXPECT_NE(visited.GetStatus().GetMessage().find("depth"), std::string::npos);
}

TEST(GoogleSqlAstAuditTest, SelectAsValueRequiresOneExpression) {
  constexpr std::string_view sql = "SELECT AS VALUE 1, 2";
  const auto parsed = GoogleSqlFrontend::Parse(sql);
  ASSERT_TRUE(parsed.ok) << parsed.error;
  const auto ast = GoogleSqlAstParser::Parse(parsed.ast);
  ASSERT_TRUE(ast.HasValue());
  const auto visited = GoogleSqlAstVisitor::Visit(*ast.Value(), sql);
  ASSERT_FALSE(visited.HasValue());
  EXPECT_NE(visited.GetStatus().GetMessage().find("exactly one expression"),
            std::string::npos);
  EXPECT_NE(VisitSql("SELECT AS VALUE 1"), nullptr);
}

TEST(GoogleSqlAstAuditTest, RecursiveDepthRejectsValuesOutsideInt64) {
  constexpr std::string_view sql =
      "WITH RECURSIVE t AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM t "
      "WHERE n < 3) WITH DEPTH BETWEEN 0 AND 9223372036854775808 "
      "SELECT n, depth FROM t";
  const auto parsed = GoogleSqlFrontend::Parse(sql);
  ASSERT_TRUE(parsed.ok) << parsed.error;
  const auto ast = GoogleSqlAstParser::Parse(parsed.ast);
  ASSERT_TRUE(ast.HasValue());
  const auto visited = GoogleSqlAstVisitor::Visit(*ast.Value(), sql);
  ASSERT_FALSE(visited.HasValue());
  EXPECT_NE(visited.GetStatus().GetMessage().find("WITH DEPTH bound"),
            std::string::npos);
}

TEST(GoogleSqlAstAuditTest, DuplicateNamedWindowsAreRejected) {
  constexpr std::string_view sql =
      "SELECT SUM(v) OVER w FROM t WINDOW w AS (ORDER BY a), "
      "w AS (ORDER BY b DESC)";
  const auto parsed = GoogleSqlFrontend::Parse(sql);
  ASSERT_TRUE(parsed.ok) << parsed.error;
  const auto ast = GoogleSqlAstParser::Parse(parsed.ast);
  ASSERT_TRUE(ast.HasValue());
  const auto visited = GoogleSqlAstVisitor::Visit(*ast.Value(), sql);
  ASSERT_FALSE(visited.HasValue());
  EXPECT_NE(visited.GetStatus().GetMessage().find("duplicate named window"),
            std::string::npos);
  EXPECT_NE(VisitSql("SELECT SUM(v) OVER w FROM t WINDOW w AS (ORDER BY a)"),
            nullptr);
}

TEST(GoogleSqlAstAuditTest, MultilineLiteralIgnoresFakeLocationsAndParens) {
  for (std::string text :
       {"first [1-2]\nsecond", "first ) [1-2]\nsecond", "first )\nsecond",
        "first (\nsecond", "first [1x-2y]\nsecond"}) {
    const auto statement = VisitSql("SELECT '''" + text + "'''");
    ASSERT_NE(statement, nullptr) << text;
    const auto* select = dynamic_cast<const SelectStatement*>(statement.get());
    ASSERT_NE(select, nullptr);
    ASSERT_EQ(select->SelectList().size(), 1U);
    auto value =
        select->SelectList()[0].expression->TryEvaluate(Row(), Schema());
    ASSERT_TRUE(value.HasValue()) << value.GetStatus();
    EXPECT_EQ(value.Value(), Value(std::string(text)));
  }
}

TEST(GoogleSqlAstAuditTest, BacktickDetailParensDoNotAbsorbSiblingLines) {
  // A raw dump whose Identifier detail contains an unbalanced '('. The line
  // is complete; only the paren inside the backticks is unbalanced. Counting
  // it as structural made LabelContinues join every following line into this
  // node, dropping the second SelectColumn from the tree.
  const std::string dump =
      "QueryStatement\n"
      "  Query\n"
      "    SelectList\n"
      "      SelectColumn\n"
      "        Identifier(`a(`) [7-11]\n"
      "      SelectColumn\n"
      "        IntLiteral(1) [15-15]\n";
  const auto ast = GoogleSqlAstParser::Parse(dump);
  ASSERT_TRUE(ast.HasValue());
  const auto* query = ast.Value()->Child("Query");
  ASSERT_NE(query, nullptr);
  const auto* select_list = query->Child("SelectList");
  ASSERT_NE(select_list, nullptr);
  EXPECT_EQ(select_list->Children("SelectColumn").size(), 2U);
}

TEST(GoogleSqlAstAuditTest, SourceLessUnionKeepsDistinctMode) {
  for (const auto& [mode, expected] :
       std::vector<std::pair<std::string, SetOperationKind>>{
           {"", SetOperationKind::kUnion},
           {" ALL", SetOperationKind::kUnionAll},
           {" DISTINCT", SetOperationKind::kUnion}}) {
    const std::string dump =
        "QueryStatement\n  Query\n    SetOperation(UNION" + mode +
        ")\n      Select\n        SelectList\n          SelectColumn\n         "
        "   IntLiteral(1)\n      Select\n        SelectList\n          "
        "SelectColumn\n            IntLiteral(1)\n";
    const auto ast = GoogleSqlAstParser::Parse(dump);
    ASSERT_TRUE(ast.HasValue());
    const auto visited = GoogleSqlAstVisitor::Visit(*ast.Value());
    ASSERT_TRUE(visited.HasValue()) << visited.GetStatus();
    const auto* select =
        dynamic_cast<const SelectStatement*>(visited.Value().get());
    ASSERT_NE(select, nullptr);
    ASSERT_EQ(select->SetOperationKinds().size(), 1U);
    EXPECT_EQ(select->SetOperationKinds()[0], expected) << mode;
  }
}

TEST(GoogleSqlAstAuditTest, StructCastAndRequiredProtoValidationPropagate) {
  for (std::string_view sql :
       {"SELECT CAST(STRUCT('not-an-int' AS n) AS STRUCT<n INT64>)",
        "SELECT AS "
        "googlesql_test.KitchenSinkPB.NestedWithRequiredNumericFields 1 AS "
        "nested_int64"}) {
    const auto parsed = GoogleSqlFrontend::Parse(sql);
    ASSERT_TRUE(parsed.ok) << parsed.error;
    const auto ast = GoogleSqlAstParser::Parse(parsed.ast);
    ASSERT_TRUE(ast.HasValue());
    EXPECT_FALSE(GoogleSqlAstVisitor::Visit(*ast.Value(), sql).HasValue())
        << sql;
  }
}

TEST(GoogleSqlAstAuditTest, InvalidEnumLiteralAssignmentsAreRejected) {
  // ValidateEnumLiteralValue must propagate its reject() Status: an unknown
  // member name, an integer overflowing int32, and a closed-enum ordinal
  // with no member (TestEnum is closed, so 17 is out of range) all fail.
  for (std::string_view sql :
       {"SELECT NEW googlesql_test.KitchenSinkPB(5 AS int64_key_1,"
        " 6 AS int64_key_2, 'NO_SUCH_ENUM' AS test_enum)",
        "SELECT NEW googlesql_test.KitchenSinkPB(5 AS int64_key_1,"
        " 6 AS int64_key_2, 2147483648 AS test_enum)",
        "SELECT NEW googlesql_test.KitchenSinkPB(5 AS int64_key_1,"
        " 6 AS int64_key_2, 17 AS test_enum)",
        "SELECT AS googlesql_test.KitchenSinkPB 'NO_SUCH_ENUM' AS test_enum"}) {
    const auto parsed = GoogleSqlFrontend::Parse(sql);
    ASSERT_TRUE(parsed.ok) << parsed.error;
    const auto ast = GoogleSqlAstParser::Parse(parsed.ast);
    ASSERT_TRUE(ast.HasValue());
    const auto visited = GoogleSqlAstVisitor::Visit(*ast.Value(), sql);
    ASSERT_FALSE(visited.HasValue()) << sql;
    EXPECT_NE(visited.GetStatus().GetMessage().find("test_enum"),
              std::string::npos)
        << sql;
  }
  // Valid literals on the same field still pass.
  for (std::string_view sql :
       {"SELECT NEW googlesql_test.KitchenSinkPB(5 AS int64_key_1,"
        " 6 AS int64_key_2, 'TESTENUM1' AS test_enum)",
        "SELECT NEW googlesql_test.KitchenSinkPB(5 AS int64_key_1,"
        " 6 AS int64_key_2, 2 AS test_enum)"}) {
    const auto parsed = GoogleSqlFrontend::Parse(sql);
    ASSERT_TRUE(parsed.ok) << parsed.error;
    const auto ast = GoogleSqlAstParser::Parse(parsed.ast);
    ASSERT_TRUE(ast.HasValue());
    EXPECT_TRUE(GoogleSqlAstVisitor::Visit(*ast.Value(), sql).HasValue())
        << sql;
  }
}

TEST(GoogleSqlAstAuditTest, SetOperationOffsetFoldsExpression) {
  const std::string sql =
      "SELECT 1 UNION ALL SELECT 2 LIMIT 2 OFFSET CAST(1 AS INT64)";
  const auto parsed = GoogleSqlFrontend::Parse(sql);
  ASSERT_TRUE(parsed.ok) << parsed.error;
  const auto ast = GoogleSqlAstParser::Parse(parsed.ast);
  ASSERT_TRUE(ast.HasValue());
  const auto visited = GoogleSqlAstVisitor::Visit(*ast.Value(), sql);
  ASSERT_TRUE(visited.HasValue()) << visited.GetStatus();
  const auto* select =
      dynamic_cast<const SelectStatement*>(visited.Value().get());
  ASSERT_NE(select, nullptr);
  EXPECT_EQ(select->Offset(), 1U);
  auto* query = ast.Value()->children[0].get();
  for (auto& child : query->children) {
    if (child->kind != "LimitOffset") {
      continue;
    }
    for (auto& operand : child->children) {
      if (operand->kind != "CastExpression") {
        continue;
      }
      auto wrapper = std::make_unique<GoogleSqlAstNode>();
      wrapper->kind = "Offset";
      wrapper->children.push_back(std::move(operand));
      operand = std::move(wrapper);
    }
  }
  const auto wrapped = GoogleSqlAstVisitor::Visit(*ast.Value(), sql);
  ASSERT_TRUE(wrapped.HasValue()) << wrapped.GetStatus();
  EXPECT_EQ(
      dynamic_cast<const SelectStatement*>(wrapped.Value().get())->Offset(),
      1U);
}

TEST(GoogleSqlAstAuditTest, PipeOffsetValidatesOperandsInLegacyWrapper) {
  const auto find_limit_offset =
      [](auto&& self, GoogleSqlAstNode& node) -> GoogleSqlAstNode* {
    if (node.kind == "LimitOffset") {
      return &node;
    }
    for (const auto& child : node.children) {
      if (auto* found = self(self, *child); found != nullptr) {
        return found;
      }
    }
    return nullptr;
  };
  for (const std::string_view value : {"1", "NULL", "-1"}) {
    const std::string sql = "FROM t |> LIMIT 5 OFFSET " + std::string(value);
    const auto parsed = GoogleSqlFrontend::Parse(sql);
    ASSERT_TRUE(parsed.ok) << parsed.error;
    const auto ast = GoogleSqlAstParser::Parse(parsed.ast);
    ASSERT_TRUE(ast.HasValue()) << ast.GetStatus();
    auto* clause = find_limit_offset(find_limit_offset, *ast.Value());
    ASSERT_NE(clause, nullptr);
    bool wrapped = false;
    for (auto& operand : clause->children) {
      if (operand->kind == "Limit" || operand->kind == "Location" ||
          operand->kind == "Hint") {
        continue;
      }
      auto wrapper = std::make_unique<GoogleSqlAstNode>();
      wrapper->kind = "Offset";
      wrapper->children.push_back(std::move(operand));
      operand = std::move(wrapper);
      wrapped = true;
      break;
    }
    ASSERT_TRUE(wrapped);
    const auto visited = GoogleSqlAstVisitor::Visit(*ast.Value(), sql);
    if (value == "1") {
      ASSERT_TRUE(visited.HasValue()) << visited.GetStatus();
      const auto* select =
          dynamic_cast<const SelectStatement*>(visited.Value().get());
      ASSERT_NE(select, nullptr);
      EXPECT_EQ(select->Offset(), 1U);
    } else {
      ASSERT_FALSE(visited.HasValue()) << sql;
      EXPECT_NE(visited.GetStatus().GetMessage().find("OFFSET"),
                std::string::npos);
    }
  }
}

// The dump parser must reject a depth jump deeper than one level per line
// instead of grafting the node onto a stale ancestor (depths 0,1,2,1,3).
TEST(GoogleSqlAstTest, ParserRejectsMalformedDepthJumps) {
  const std::string dump =
      "QueryStatement\n"
      "  QueryExpression\n"
      "    SelectStatement\n"
      "  QueryExpression\n"
      "      SelectStatement\n";
  const auto ast = GoogleSqlAstParser::Parse(dump);
  EXPECT_FALSE(ast.HasValue());
}

// GoogleSQL has no DELETE ... USING, and the frontend's parser rejects the
// syntax.  A dump that carries a FromClause must still be refused instead of
// dropping the clause: a silently ignored join would delete rows the WHERE
// never matched.
TEST(GoogleSqlAstTest, DeleteRejectsUsingClauseInsteadOfDroppingIt) {
  const std::string dump =
      "DeleteStatement\n"
      "  PathExpression\n"
      "    Identifier(t)\n"
      "  FromClause\n"
      "    TableExpression\n"
      "      PathExpression\n"
      "        Identifier(u)\n";
  const auto ast = GoogleSqlAstParser::Parse(dump);
  ASSERT_TRUE(ast.HasValue());
  const StatusOr<std::unique_ptr<Statement>> visited =
      GoogleSqlAstVisitor::Visit(*ast.Value(), "DELETE FROM t USING u");
  ASSERT_FALSE(visited.HasValue());
  EXPECT_NE(visited.GetStatus().GetMessage().find("USING"), std::string::npos)
      << visited.GetStatus().GetMessage();
}

TEST(GoogleSqlAstTest, PreservesNestedSetOperationKinds) {
  const std::string sql =
      "(SELECT 1 UNION ALL SELECT 1) INTERSECT DISTINCT SELECT 1;";
  GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(sql);
  ASSERT_TRUE(parsed.ok) << parsed.error;
  StatusOr<std::unique_ptr<GoogleSqlAstNode>> ast =
      GoogleSqlAstParser::Parse(parsed.ast);
  ASSERT_TRUE(ast.HasValue());
  std::unique_ptr<Statement> statement =
      GoogleSqlAstVisitor::Visit(*ast.Value(), sql).MoveValue();
  ASSERT_NE(statement, nullptr);
  const auto* select = dynamic_cast<const SelectStatement*>(statement.get());
  ASSERT_NE(select, nullptr);
  ASSERT_EQ(select->SetOperationKinds().size(), 2U);
  EXPECT_EQ(select->SetOperationKinds()[0], SetOperationKind::kUnionAll);
  EXPECT_EQ(select->SetOperationKinds()[1], SetOperationKind::kIntersect);
  ASSERT_NE(select->GetSetOperationTree(), nullptr);
  EXPECT_TRUE(select->GetSetOperationTree()->grouped);
}

TEST(GoogleSqlAstTest, PreservesExplicitNullOrdering) {
  const std::string sql =
      "SELECT x FROM nls ORDER BY x ASC NULLS LAST, x DESC NULLS FIRST;";
  GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(sql);
  ASSERT_TRUE(parsed.ok) << parsed.error;
  StatusOr<std::unique_ptr<GoogleSqlAstNode>> ast =
      GoogleSqlAstParser::Parse(parsed.ast);
  ASSERT_TRUE(ast.HasValue());
  std::unique_ptr<Statement> statement =
      GoogleSqlAstVisitor::Visit(*ast.Value(), sql).MoveValue();
  const auto& select = dynamic_cast<const SelectStatement&>(*statement);
  ASSERT_EQ(select.OrderBy().size(), 2U);
  ASSERT_TRUE(select.OrderBy()[0].nulls_first.has_value());
  EXPECT_FALSE(select.OrderBy()[0].nulls_first.value_or(true));
  ASSERT_TRUE(select.OrderBy()[1].nulls_first.has_value());
  EXPECT_TRUE(select.OrderBy()[1].nulls_first.value_or(false));
}

TEST(GoogleSqlAstTest, VisitsRichQueryWithoutReparsingSql) {
  GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(
      "SELECT n_name, SUM(l_quantity) AS quantity FROM nation, lineitem "
      "WHERE l_quantity BETWEEN 1 AND 10 GROUP BY n_name "
      "HAVING SUM(l_quantity) > 0 ORDER BY quantity DESC LIMIT 3;");
  ASSERT_TRUE(parsed.ok) << parsed.error;

  StatusOr<std::unique_ptr<GoogleSqlAstNode>> ast =
      GoogleSqlAstParser::Parse(parsed.ast);
  ASSERT_TRUE(ast.HasValue());
  EXPECT_EQ(ast.Value()->kind, "QueryStatement");

  std::unique_ptr<Statement> statement =
      GoogleSqlAstVisitor::Visit(*ast.Value()).MoveValue();
  ASSERT_EQ(statement->Type(), StatementType::kSelect);
  const auto& select = dynamic_cast<const SelectStatement&>(*statement);
  EXPECT_TRUE(select.RequiresRelationalEvaluation());
  EXPECT_EQ(select.Sources().size(), 2);
  EXPECT_EQ(select.GroupBy().size(), 1);
  EXPECT_TRUE(select.Having());
  EXPECT_EQ(select.OrderBy().size(), 1);
  EXPECT_EQ(select.Limit(), 3);
}

TEST(GoogleSqlAstTest, SelectStarAndAllLiteralKinds) {
  auto statement = VisitSql(
      "SELECT *, 1, 1.5, TRUE, FALSE, NULL, DATE '2020-01-01', 'hello' "
      "FROM t;");
  ASSERT_TRUE(statement);
  ASSERT_EQ(statement->Type(), StatementType::kSelect);
  const auto& select = dynamic_cast<const SelectStatement&>(*statement);
  ASSERT_EQ(select.SelectList().size(), 8);
  EXPECT_EQ(select.FromClause().size(), 1);
  EXPECT_EQ(select.FromClause()[0], "t");

  EXPECT_EQ(select.SelectList()[0].expression->Type(), TypeTag::kColumnValue);
  EXPECT_EQ(select.SelectList()[0].expression->ToString(), "*");
  EXPECT_EQ(select.SelectList()[1].expression->ToString(), "1");
  EXPECT_DOUBLE_EQ(select.SelectList()[2]
                       .expression->AsConstantValue()
                       .GetValue()
                       .value.double_value,
                   1.5);
  EXPECT_EQ(select.SelectList()[3].expression->AsConstantValue().GetValue(),
            Value(true));
  EXPECT_EQ(select.SelectList()[4].expression->AsConstantValue().GetValue(),
            Value(false));
  EXPECT_TRUE(
      select.SelectList()[5].expression->AsConstantValue().GetValue().IsNull());
  EXPECT_EQ(select.SelectList()[6].expression->AsConstantValue().GetValue(),
            Value::Date("2020-01-01"));
  EXPECT_EQ(select.SelectList()[7].expression->AsConstantValue().GetValue(),
            Value("hello"));
}

TEST(GoogleSqlAstTest, WhereClauseOperatorForms) {
  auto statement = VisitSql(
      "SELECT * FROM t WHERE a LIKE 'x%' AND b NOT LIKE 'y%' AND c IS NULL "
      "AND d IS NOT NULL AND e NOT BETWEEN 1 AND 2 AND f IN (1, 2, 3) AND "
      "g NOT IN (4, 5);");
  ASSERT_TRUE(statement);
  const auto& select = dynamic_cast<const SelectStatement&>(*statement);
  ASSERT_TRUE(select.WhereClause());
  const std::string where = select.WhereClause()->ToString();

  EXPECT_NE(where.find("LIKE"), std::string::npos) << where;
  EXPECT_NE(where.find("NOT LIKE"), std::string::npos) << where;
  EXPECT_NE(where.find("IS NULL"), std::string::npos) << where;
  EXPECT_NE(where.find("IS NOT NULL"), std::string::npos) << where;
  EXPECT_NE(where.find("IN (1, 2, 3)"), std::string::npos) << where;
  EXPECT_NE(where.find("NOT"), std::string::npos) << where;
}

TEST(GoogleSqlAstTest, NotLikeQuantifiedListUsesDeMorgan) {
  auto parse_where = [](std::string_view sql) -> Expression {
    auto statement = VisitSql(sql);
    if (!statement) {
      return nullptr;
    }
    const auto& select = dynamic_cast<const SelectStatement&>(*statement);
    return select.WhereClause();
  };

  // x NOT LIKE ANY (p1, p2) == (x NOT LIKE p1) AND (x NOT LIKE p2).
  auto any = parse_where("SELECT * FROM t WHERE a NOT LIKE ANY ('x%', 'y%');");
  ASSERT_TRUE(any);
  ASSERT_EQ(any->Type(), TypeTag::kBinaryExp);
  const auto& any_root = any->AsBinaryExpression();
  EXPECT_EQ(any_root.Op(), BinaryOperation::kAnd);
  ASSERT_EQ(any_root.Left()->Type(), TypeTag::kUnaryExp);
  EXPECT_EQ(any_root.Left()->AsUnaryExpression().Op(), UnaryOperation::kNot);
  ASSERT_EQ(any_root.Right()->Type(), TypeTag::kUnaryExp);
  EXPECT_EQ(any_root.Right()->AsUnaryExpression().Op(), UnaryOperation::kNot);

  // x NOT LIKE ALL (p1, p2) == (x NOT LIKE p1) OR (x NOT LIKE p2).
  auto all = parse_where("SELECT * FROM t WHERE a NOT LIKE ALL ('x%', 'y%');");
  ASSERT_TRUE(all);
  ASSERT_EQ(all->Type(), TypeTag::kBinaryExp);
  const auto& all_root = all->AsBinaryExpression();
  EXPECT_EQ(all_root.Op(), BinaryOperation::kOr);
  ASSERT_EQ(all_root.Left()->Type(), TypeTag::kUnaryExp);
  EXPECT_EQ(all_root.Left()->AsUnaryExpression().Op(), UnaryOperation::kNot);

  // The non-negated forms keep the original quantifier operators.
  auto plain_any =
      parse_where("SELECT * FROM t WHERE a LIKE ANY ('x%', 'y%');");
  ASSERT_TRUE(plain_any);
  ASSERT_EQ(plain_any->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(plain_any->AsBinaryExpression().Op(), BinaryOperation::kOr);
  auto plain_all =
      parse_where("SELECT * FROM t WHERE a LIKE ALL ('x%', 'y%');");
  ASSERT_TRUE(plain_all);
  ASSERT_EQ(plain_all->Type(), TypeTag::kBinaryExp);
  EXPECT_EQ(plain_all->AsBinaryExpression().Op(), BinaryOperation::kAnd);
}

TEST(GoogleSqlAstTest, NotBetweenAndInListSemantics) {
  auto not_between = VisitSql("SELECT * FROM t WHERE a NOT BETWEEN 1 AND 2;");
  ASSERT_TRUE(not_between);
  const auto& not_between_select =
      dynamic_cast<const SelectStatement&>(*not_between);
  ASSERT_TRUE(not_between_select.WhereClause());
  EXPECT_EQ(not_between_select.WhereClause()->Type(), TypeTag::kUnaryExp);

  auto in_list = VisitSql("SELECT * FROM t WHERE a IN (1, 2, 3);");
  ASSERT_TRUE(in_list);
  const auto& in_select = dynamic_cast<const SelectStatement&>(*in_list);
  ASSERT_TRUE(in_select.WhereClause());
  EXPECT_EQ(in_select.WhereClause()->Type(), TypeTag::kInExp);
  EXPECT_EQ(in_select.WhereClause()->ToString(), "a IN (1, 2, 3)");
  EXPECT_EQ(in_select.WhereClause()->AsInExpression().list_.size(), 3);
}

TEST(GoogleSqlAstTest, InSubqueryAndScalarSubquery) {
  auto in_subquery = VisitSql("SELECT * FROM t WHERE a IN (SELECT b FROM t2);");
  ASSERT_TRUE(in_subquery);
  const auto& in_select = dynamic_cast<const SelectStatement&>(*in_subquery);
  ASSERT_TRUE(in_select.WhereClause());
  EXPECT_EQ(in_select.WhereClause()->Type(), TypeTag::kQueryExp);
  EXPECT_TRUE(in_select.RequiresRelationalEvaluation());

  auto scalar = VisitSql("SELECT (SELECT 1);");
  ASSERT_TRUE(scalar);
  const auto& scalar_select = dynamic_cast<const SelectStatement&>(*scalar);
  ASSERT_EQ(scalar_select.SelectList().size(), 1);
  EXPECT_EQ(scalar_select.SelectList()[0].expression->Type(),
            TypeTag::kQueryExp);

  auto exists = VisitSql("SELECT * FROM t WHERE EXISTS (SELECT 1);");
  ASSERT_TRUE(exists);
  const auto& exists_select = dynamic_cast<const SelectStatement&>(*exists);
  ASSERT_TRUE(exists_select.WhereClause());
  EXPECT_EQ(exists_select.WhereClause()->Type(), TypeTag::kQueryExp);
  EXPECT_TRUE(exists_select.RequiresRelationalEvaluation());
}

TEST(GoogleSqlAstTest, CaseExtractIntervalAndUnary) {
  auto case_stmt =
      VisitSql("SELECT CASE WHEN a > 1 THEN 'big' ELSE 'small' END;");
  ASSERT_TRUE(case_stmt);
  const auto& case_select = dynamic_cast<const SelectStatement&>(*case_stmt);
  ASSERT_EQ(case_select.SelectList().size(), 1);
  EXPECT_EQ(case_select.SelectList()[0].expression->Type(), TypeTag::kCaseExp);
  EXPECT_NE(case_select.SelectList()[0].expression->ToString().find("CASE"),
            std::string::npos);

  auto extract = VisitSql("SELECT EXTRACT(YEAR FROM '2020-01-01');");
  ASSERT_TRUE(extract);
  const auto& extract_select = dynamic_cast<const SelectStatement&>(*extract);
  ASSERT_EQ(extract_select.SelectList().size(), 1);
  EXPECT_EQ(extract_select.SelectList()[0].expression->Type(),
            TypeTag::kFunctionCallExp);
  EXPECT_EQ(extract_select.SelectList()[0].expression->ToString(),
            "extract_year(\"2020-01-01\")");
  EXPECT_TRUE(extract_select.RequiresRelationalEvaluation());

  auto interval = VisitSql("SELECT INTERVAL 1 DAY;");
  ASSERT_TRUE(interval);
  const auto& interval_select = dynamic_cast<const SelectStatement&>(*interval);
  ASSERT_EQ(interval_select.SelectList().size(), 1);
  EXPECT_EQ(interval_select.SelectList()[0].expression->Type(),
            TypeTag::kIntervalExp);
  EXPECT_TRUE(interval_select.RequiresRelationalEvaluation());

  auto unary = VisitSql("SELECT -5;");
  ASSERT_TRUE(unary);
  const auto& unary_select = dynamic_cast<const SelectStatement&>(*unary);
  ASSERT_EQ(unary_select.SelectList().size(), 1);
  EXPECT_EQ(unary_select.SelectList()[0].expression->Type(),
            TypeTag::kUnaryExp);
  EXPECT_EQ(unary_select.SelectList()[0].expression->ToString(), "(-5)");
}

TEST(GoogleSqlAstTest, NonAggregateFunctionCalls) {
  auto statement = VisitSql("SELECT CONCAT('a', 'b'), SUBSTR('hello', 2);");
  ASSERT_TRUE(statement);
  const auto& select = dynamic_cast<const SelectStatement&>(*statement);
  ASSERT_EQ(select.SelectList().size(), 2);
  EXPECT_EQ(select.SelectList()[0].expression->Type(),
            TypeTag::kFunctionCallExp);
  EXPECT_EQ(select.SelectList()[0].expression->ToString(),
            "concat(\"a\", \"b\")");
  EXPECT_EQ(select.SelectList()[1].expression->Type(),
            TypeTag::kFunctionCallExp);
  EXPECT_EQ(select.SelectList()[1].expression->ToString(),
            "substr(\"hello\", 2)");
}

TEST(GoogleSqlAstTest, AggregateFunctionsIncludingDistinct) {
  auto statement = VisitSql(
      "SELECT COUNT(*), SUM(a), AVG(b), MIN(c), MAX(d), COUNT(DISTINCT e) "
      "FROM t;");
  ASSERT_TRUE(statement);
  const auto& select = dynamic_cast<const SelectStatement&>(*statement);
  ASSERT_EQ(select.SelectList().size(), 6);
  EXPECT_EQ(select.SelectList()[0].expression->ToString(), "COUNT(*)");
  EXPECT_EQ(select.SelectList()[1].expression->ToString(), "SUM(a)");
  EXPECT_EQ(select.SelectList()[2].expression->ToString(), "AVG(b)");
  EXPECT_EQ(select.SelectList()[3].expression->ToString(), "MIN(c)");
  EXPECT_EQ(select.SelectList()[4].expression->ToString(), "MAX(d)");
  EXPECT_EQ(select.SelectList()[5].expression->ToString(), "COUNT(DISTINCT e)");
}

TEST(GoogleSqlAstTest, CountRejectsMultipleArguments) {
  EXPECT_EQ(VisitSql("SELECT COUNT(1, 2) FROM UNNEST([1, 2]) AS x"), nullptr);
  EXPECT_EQ(VisitSql("SELECT COUNT(1, 2) OVER () FROM UNNEST([1, 2]) AS x"),
            nullptr);
  EXPECT_NE(VisitSql("SELECT COUNT(*) OVER (), COUNT(x) OVER () "
                     "FROM UNNEST([1, 2]) AS x"),
            nullptr);
}

TEST(GoogleSqlAstTest, NestedUpdateRejectsFromBeforeExecution) {
  constexpr std::string_view sql =
      "UPDATE t SET (UPDATE arr SET x = 1 FROM other WHERE TRUE) WHERE TRUE";
  const auto parsed = GoogleSqlFrontend::Parse(sql);
  ASSERT_TRUE(parsed.ok) << parsed.error;
  auto ast = GoogleSqlAstParser::Parse(parsed.ast);
  ASSERT_TRUE(ast.HasValue());
  const auto visited = GoogleSqlAstVisitor::Visit(*ast.Value(), sql);
  ASSERT_FALSE(visited.HasValue());
  EXPECT_NE(visited.GetStatus().GetMessage().find("nested DML FROM"),
            std::string::npos);
}

TEST(GoogleSqlAstTest, NestedInsertRejectsReturningClause) {
  EXPECT_NE(VisitSql("UPDATE t SET (INSERT arr VALUES (1)) WHERE id = 1"),
            nullptr);
  constexpr std::string_view sql =
      "UPDATE t SET (INSERT arr VALUES (1) THEN RETURN *) WHERE id = 1";
  const auto parsed = GoogleSqlFrontend::Parse(sql);
  ASSERT_TRUE(parsed.ok) << parsed.error;
  auto ast = GoogleSqlAstParser::Parse(parsed.ast);
  ASSERT_TRUE(ast.HasValue()) << ast.GetStatus();
  const auto visited = GoogleSqlAstVisitor::Visit(*ast.Value(), sql);
  ASSERT_FALSE(visited.HasValue());
  EXPECT_NE(visited.GetStatus().GetMessage().find("nested DML RETURNING"),
            std::string::npos);
}

TEST(GoogleSqlAstTest, FoldBooleanChains) {
  auto statement = VisitSql("SELECT * FROM t WHERE a = 1 AND b = 2 AND c = 3;");
  ASSERT_TRUE(statement);
  const auto& select = dynamic_cast<const SelectStatement&>(*statement);
  ASSERT_TRUE(select.WhereClause());
  EXPECT_NE(select.WhereClause()->ToString().find("a = 1"), std::string::npos);
  EXPECT_NE(select.WhereClause()->ToString().find("b = 2"), std::string::npos);
  EXPECT_NE(select.WhereClause()->ToString().find("c = 3"), std::string::npos);

  auto or_stmt = VisitSql("SELECT * FROM t WHERE a = 1 OR b = 2;");
  ASSERT_TRUE(or_stmt);
  const auto& or_select = dynamic_cast<const SelectStatement&>(*or_stmt);
  ASSERT_TRUE(or_select.WhereClause());
  EXPECT_EQ(or_select.WhereClause()->Type(), TypeTag::kBinaryExp);
}

TEST(GoogleSqlAstTest, JoinsAndTableSubqueries) {
  auto join = VisitSql("SELECT * FROM t JOIN t2 ON t.a = t2.a;");
  ASSERT_TRUE(join);
  const auto& join_select = dynamic_cast<const SelectStatement&>(*join);
  ASSERT_EQ(join_select.Sources().size(), 2);
  EXPECT_EQ(join_select.Sources()[0].table, "t");
  EXPECT_EQ(join_select.Sources()[1].table, "t2");
  // Phase 8: plain cross/inner joins stay on the cost-based optimizer path;
  // the engine folds the ON condition into the WHERE conjunction.
  EXPECT_FALSE(join_select.RequiresRelationalEvaluation());
  EXPECT_TRUE(join_select.Sources()[1].join_condition);

  auto left_join = VisitSql("SELECT * FROM t LEFT JOIN t2 ON t.a = t2.a;");
  ASSERT_TRUE(left_join);
  const auto& left_select = dynamic_cast<const SelectStatement&>(*left_join);
  ASSERT_EQ(left_select.Sources().size(), 2);
  EXPECT_EQ(left_select.Sources()[1].join_type, JoinType::kLeft);

  auto subquery = VisitSql("SELECT * FROM (SELECT 1 AS x) AS s;");
  ASSERT_TRUE(subquery);
  const auto& sub_select = dynamic_cast<const SelectStatement&>(*subquery);
  ASSERT_EQ(sub_select.Sources().size(), 1);
  EXPECT_TRUE(sub_select.Sources()[0].query);
  EXPECT_EQ(sub_select.Sources()[0].alias, "s");
  EXPECT_TRUE(sub_select.RequiresRelationalEvaluation());
}

TEST(GoogleSqlAstTest, WithClause) {
  auto statement = VisitSql("WITH cte AS (SELECT 1 AS x) SELECT * FROM cte;");
  ASSERT_TRUE(statement);
  const auto& select = dynamic_cast<const SelectStatement&>(*statement);
  EXPECT_EQ(select.WithQueries().size(), 1);
  EXPECT_TRUE(select.RequiresRelationalEvaluation());
}

TEST(GoogleSqlAstTest, CreateTableColumnTypes) {
  auto statement = VisitSql(
      "CREATE TABLE t (i INT, f FLOAT, n NUMERIC, d DOUBLE, s STRING, "
      "c CHAR, ts TIMESTAMP, dt DATETIME, dd DATE, b BOOL);");
  ASSERT_TRUE(statement);
  ASSERT_EQ(statement->Type(), StatementType::kCreateTable);
  const auto& create = dynamic_cast<const CreateTableStatement&>(*statement);
  EXPECT_EQ(create.TableName(), "t");
  ASSERT_EQ(create.Columns().size(), 10);
  EXPECT_EQ(create.Columns()[0].Type(), ValueType::kInt64);
  EXPECT_EQ(create.Columns()[1].Type(), ValueType::kDouble);
  EXPECT_EQ(create.Columns()[2].Type(), ValueType::kNumeric);
  EXPECT_EQ(create.Columns()[3].Type(), ValueType::kDouble);
  EXPECT_EQ(create.Columns()[4].Type(), ValueType::kVarChar);
  EXPECT_EQ(create.Columns()[5].Type(), ValueType::kVarChar);
  EXPECT_EQ(create.Columns()[6].Type(), ValueType::kVarChar);
  EXPECT_EQ(create.Columns()[7].Type(), ValueType::kVarChar);
  EXPECT_EQ(create.Columns()[8].Type(), ValueType::kDate);
  EXPECT_EQ(create.Columns()[9].Type(), ValueType::kInt64);
}

// P557/596: the validated ENGINE=/USING/OPTIONS(engine=) value is transcribed
// into CreateTableStatement's IR dump (it used to be checked and dropped).
TEST(GoogleSqlAstTest, CreateTableEngineIsTranscribed) {
  struct Case {
    const char* sql;
    const char* engine;
  };
  const std::array<Case, 6> cases = {{
      {.sql = "CREATE TABLE e1 (a INT64) ENGINE=LSTABLE;", .engine = "lstable"},
      {.sql = "CREATE TABLE e2 (a INT64) ENGINE=PAX;", .engine = "pax"},
      {.sql = "CREATE TABLE e3 (a INT64) USING COLUMNAR;",
       .engine = "columnar"},
      {.sql = "CREATE TABLE e4 (a INT64) OPTIONS (engine = 'default');",
       .engine = "default"},
      {.sql = "CREATE TABLE e5 (a INT64);", .engine = ""},
      {.sql = "CREATE TABLE e6 ENGINE=LST AS SELECT 1 AS a;", .engine = "lst"},
  }};
  for (const auto& c : cases) {
    SCOPED_TRACE(c.sql);
    auto statement = VisitSql(c.sql);
    ASSERT_NE(statement, nullptr);
    std::ostringstream out;
    statement->Dump(out);
    if (c.engine[0] == '\0') {
      EXPECT_EQ(out.str().find("engine="), std::string::npos) << out.str();
    } else {
      EXPECT_NE(out.str().find(std::string("engine=") + c.engine),
                std::string::npos)
          << out.str();
    }
  }
  // Unknown engines stay rejected; conflicting duplicates are loud.
  EXPECT_EQ(VisitSql("CREATE TABLE e7 (a INT64) ENGINE=ROCKSDB;"), nullptr);
  EXPECT_EQ(VisitSql("CREATE TABLE e8 (a INT64) "
                     "OPTIONS (engine='pax', engine='columnar');"),
            nullptr);
}

TEST(GoogleSqlAstTest, CreateIndexPreservesKeysStoringAndModifiers) {
  auto statement = VisitSql(
      "CREATE /*comment*/ UNIQUE INDEX IF NOT EXISTS "
      "idx ON t(a, b) STORING(c)");
  ASSERT_NE(statement, nullptr);
  ASSERT_EQ(statement->Type(), StatementType::kCreateIndex);
  const auto& index = dynamic_cast<const CreateIndexStatement&>(*statement);
  EXPECT_EQ(index.Name(), "idx");
  EXPECT_EQ(index.TableName(), "t");
  EXPECT_EQ(index.Keys(), (std::vector<std::string>{"a", "b"}));
  EXPECT_EQ(index.Storing(), (std::vector<std::string>{"c"}));
  EXPECT_TRUE(index.Unique());
  EXPECT_TRUE(index.IfNotExists());
  for (const auto* sql :
       {"CREATE INDEX idx ON t(a DESC)", "CREATE INDEX idx ON t((a + 1))",
        "CREATE INDEX idx ON t(a) OPTIONS(foo=1)",
        "CREATE OR REPLACE INDEX idx ON t(a)",
        "CREATE SEARCH INDEX idx ON t(ALL COLUMNS)"}) {
    SCOPED_TRACE(sql);
    EXPECT_EQ(VisitSql(sql), nullptr);
  }
}

TEST(GoogleSqlAstTest, CreateTableExtendedColumnTypes) {
  auto statement = VisitSql(
      "CREATE TABLE t (u UINT64, u32 UINT32, i32 INT32, f32 FLOAT32, "
      "b BYTES, js JSON, bn BIGNUMERIC);");
  ASSERT_TRUE(statement);
  ASSERT_EQ(statement->Type(), StatementType::kCreateTable);
  const auto& create = dynamic_cast<const CreateTableStatement&>(*statement);
  EXPECT_EQ(create.TableName(), "t");
  ASSERT_EQ(create.Columns().size(), 7);
  EXPECT_EQ(create.Columns()[0].Type(), ValueType::kInt64);
  EXPECT_TRUE(create.Columns()[0].IsUnsigned());
  EXPECT_EQ(create.Columns()[1].Type(), ValueType::kInt64);
  EXPECT_TRUE(create.Columns()[1].IsUnsigned());
  EXPECT_EQ(create.Columns()[2].Type(), ValueType::kInt64);
  EXPECT_FALSE(create.Columns()[2].IsUnsigned());
  EXPECT_EQ(create.Columns()[3].Type(), ValueType::kDouble);
  EXPECT_EQ(create.Columns()[4].Type(), ValueType::kBytes);
  EXPECT_EQ(create.Columns()[5].Type(), ValueType::kVarChar);
  EXPECT_EQ(create.Columns()[6].Type(), ValueType::kNumeric);
}

TEST(GoogleSqlAstTest, InsertWithAndWithoutColumnList) {
  auto with_columns = VisitSql("INSERT INTO t (a, b) VALUES (1, 2);");
  ASSERT_TRUE(with_columns);
  ASSERT_EQ(with_columns->Type(), StatementType::kInsert);
  const auto& insert = dynamic_cast<const InsertStatement&>(*with_columns);
  EXPECT_EQ(insert.TableName(), "t");
  EXPECT_EQ(insert.Columns().size(), 2);
  EXPECT_EQ(insert.Columns()[0], "a");
  EXPECT_EQ(insert.Columns()[1], "b");
  ASSERT_EQ(insert.Values().size(), 1);
  EXPECT_EQ(insert.Values()[0].size(), 2);

  auto multi_row = VisitSql("INSERT INTO t VALUES (1, 'x'), (2, 'y');");
  ASSERT_TRUE(multi_row);
  const auto& multi = dynamic_cast<const InsertStatement&>(*multi_row);
  EXPECT_TRUE(multi.Columns().empty());
  ASSERT_EQ(multi.Values().size(), 2);
  EXPECT_EQ(multi.Values()[0].size(), 2);
  EXPECT_EQ(multi.Values()[1].size(), 2);
}

TEST(GoogleSqlAstTest, UpdateAndDeleteStatements) {
  auto update = VisitSql("UPDATE t SET a = 1 WHERE b = 2;");
  ASSERT_TRUE(update);
  ASSERT_EQ(update->Type(), StatementType::kUpdate);
  const auto& update_stmt = dynamic_cast<const UpdateStatement&>(*update);
  EXPECT_EQ(update_stmt.TableName(), "t");
  ASSERT_EQ(update_stmt.SetClause().size(), 1);
  EXPECT_EQ(update_stmt.SetClause()[0].first.name, "a");
  ASSERT_TRUE(update_stmt.WhereClause());
  EXPECT_EQ(update_stmt.WhereClause()->ToString(), "(b = 2)");

  auto delete_stmt = VisitSql("DELETE FROM t WHERE a = 1;");
  ASSERT_TRUE(delete_stmt);
  ASSERT_EQ(delete_stmt->Type(), StatementType::kDelete);
  const auto& delete_st = dynamic_cast<const DeleteStatement&>(*delete_stmt);
  EXPECT_EQ(delete_st.TableName(), "t");
  ASSERT_TRUE(delete_st.WhereClause());
  EXPECT_EQ(delete_st.WhereClause()->ToString(), "(a = 1)");
}

TEST(GoogleSqlAstTest, DropTableStatement) {
  auto statement = VisitSql("DROP TABLE t;");
  ASSERT_TRUE(statement);
  ASSERT_EQ(statement->Type(), StatementType::kDropTable);
  const auto& drop = dynamic_cast<const DropTableStatement&>(*statement);
  EXPECT_EQ(drop.TableName(), "t");
}

TEST(GoogleSqlAstTest, CaseWhenConditionNeedsRelationalEvaluation) {
  auto statement = VisitSql(
      "SELECT CASE WHEN EXTRACT(YEAR FROM '2020-01-01') > 2000 THEN 'new' "
      "ELSE 'old' END;");
  ASSERT_TRUE(statement);
  const auto& select = dynamic_cast<const SelectStatement&>(*statement);
  ASSERT_EQ(select.SelectList().size(), 1);
  EXPECT_EQ(select.SelectList()[0].expression->Type(), TypeTag::kCaseExp);
  EXPECT_TRUE(select.RequiresRelationalEvaluation());
}

TEST(GoogleSqlAstTest, ArrayConstructor) {
  auto statement = VisitSqlOrThrow("SELECT ARRAY[1, 2];");
  ASSERT_EQ(statement->Type(), StatementType::kSelect);
  const auto& select = dynamic_cast<const SelectStatement&>(*statement);
  ASSERT_EQ(select.SelectList().size(), 1);
  EXPECT_EQ(select.SelectList()[0].expression->Type(), TypeTag::kArrayExp);
  const Value got =
      select.SelectList()[0].expression->Evaluate(Row(), Schema());
  ASSERT_TRUE(got.IsArray());
  EXPECT_EQ(got.ArrayElementSqlType(), "INT64");
  ASSERT_EQ(got.ArrayElements().size(), 2);
  EXPECT_EQ(got.ArrayElements()[0], Value(int64_t{1}));
  EXPECT_EQ(got.ArrayElements()[1], Value(int64_t{2}));
}

TEST(GoogleSqlAstTest, UnsupportedConstructsThrow) {
  // Unknown column types are rejected while building CREATE TABLE.
  EXPECT_THROW(VisitSqlOrThrow("CREATE TABLE t (x BLOB);"), std::runtime_error);
  // Only DROP TABLE is translated; other DROP kinds are unsupported.
  EXPECT_THROW(VisitSqlOrThrow("DROP DATABASE t;"), std::runtime_error);
}

TEST(GoogleSqlAstTest, UnsupportedCreateConstraintsThrow) {
  // The parser accepts these but the catalog cannot enforce them: skipping
  // them would create a table that silently accepts rows the DDL forbids.
  EXPECT_THROW(
      VisitSqlOrThrow("CREATE TABLE t (k INT64, v INT64, CHECK (v > 0));"),
      std::runtime_error);
  EXPECT_THROW(
      VisitSqlOrThrow("CREATE TABLE t (k INT64, v INT64 OPTIONS (description = "
                      "'x'));"),
      std::runtime_error);
}

namespace {

template <typename Fn>
std::string ThrowMessage(Fn&& fn) {
  try {
    fn();
  } catch (const std::exception& e) {
    // Visitor errors are runtime_error, but catch std::exception so a stray
    // logic_error (e.g. from a numeric parse) fails the message assertion
    // instead of aborting the test binary.
    return e.what();
  }
  return {};
}

}  // namespace

TEST(GoogleSqlAstTest, BacktickIdentifiersAreDecoded) {
  // The GoogleSQL AST keeps backticks in the Identifier detail for names that
  // are not plain identifiers (for example names containing a space). The
  // visitor must strip them both for columns, aliases, and table paths.
  auto statement =
      VisitSql("SELECT `my col` AS `alias name` FROM `table name`;");
  ASSERT_TRUE(statement);
  ASSERT_EQ(statement->Type(), StatementType::kSelect);
  const auto& select = dynamic_cast<const SelectStatement&>(*statement);
  ASSERT_EQ(select.SelectList().size(), 1);
  EXPECT_EQ(select.SelectList()[0].name, "alias name");
  EXPECT_EQ(select.SelectList()[0].expression->ToString(), "my col");
  ASSERT_EQ(select.FromClause().size(), 1);
  EXPECT_EQ(select.FromClause()[0], "table name");
}

TEST(GoogleSqlAstAuditTest,
     BacktickIdentifierWithUnbalancedParenKeepsSiblingColumns) {
  // A backtick-quoted identifier may contain an unbalanced '(' in its raw AST
  // detail ("Identifier(`a(`) [s-e]"). The line is complete, but counting that
  // '(' as structural made LabelContinues swallow every following dump line,
  // silently dropping later select columns (or ORDER BY / LIMIT).
  auto statement = VisitSql("SELECT `a(` AS x, 1 AS y;");
  ASSERT_NE(statement, nullptr);
  const auto* select = dynamic_cast<const SelectStatement*>(statement.get());
  ASSERT_NE(select, nullptr);
  ASSERT_EQ(select->SelectList().size(), 2U);
  EXPECT_EQ(select->SelectList()[0].name, "x");
  EXPECT_EQ(select->SelectList()[0].expression->ToString(), "a(");
  EXPECT_EQ(select->SelectList()[1].name, "y");
}

TEST(GoogleSqlAstTest, TripleQuotedStringDecodesEmbeddedQuote) {
  // GoogleSQL allows a triple-quoted string literal that contains an escaped
  // single quote (''), which the visitor must decode into one quote character.
  auto statement = VisitSql("SELECT '''a''b''';");
  ASSERT_TRUE(statement);
  const auto& select = dynamic_cast<const SelectStatement&>(*statement);
  ASSERT_EQ(select.SelectList().size(), 1);
  EXPECT_EQ(select.SelectList()[0].expression->AsConstantValue().GetValue(),
            Value("a'b"));
}

TEST(GoogleSqlAstTest, InsertSelectMapsToQuerySource) {
  // INSERT ... SELECT parses into an InsertStatement with a Query child; the
  // visitor maps it to a query-backed InsertStatement instead of rejecting it.
  auto statement = VisitSqlOrThrow("INSERT INTO t SELECT * FROM s;");
  const auto* insert = dynamic_cast<const InsertStatement*>(statement.get());
  ASSERT_NE(insert, nullptr);
  EXPECT_EQ(insert->TableName(), "t");
  EXPECT_NE(insert->Query(), nullptr);
}

TEST(GoogleSqlAstTest, TableValuedFunctionExpandsStoredBody) {
  // A table-valued function in FROM parses into a TVF node; the visitor
  // expands the stored defining query with the call-site arguments (unknown
  // functions and non-constant arguments stay explicit errors).
  EXPECT_THROW(VisitSqlOrThrow("SELECT * FROM my_func(1);"), std::exception);
  // T2552: CREATE FUNCTION visits into a CreateObjectStatement; the
  // thread_local registration runs when the statement executes.  Drive the
  // side effect explicitly here (this test exercises the visitor, not the
  // engine's PrepareStatement dispatch).
  const std::unique_ptr<Statement>& create =
      VisitSqlOrThrow("CREATE TABLE FUNCTION my_func(x INT64) AS SELECT x;");
  ASSERT_EQ(create->Type(), StatementType::kCreateFunction);
  EXPECT_EQ(
      dynamic_cast<const CreateObjectStatement*>(
          create
              .get())  // NOLINT(cppcoreguidelines-pro-type-static-cast-downcast)
          ->RunSideEffect(),
      Status::kSuccess);
  const std::unique_ptr<Statement>& statement =
      VisitSqlOrThrow("SELECT * FROM my_func(1);");
  const auto* select = dynamic_cast<const SelectStatement*>(statement.get());
  ASSERT_NE(select, nullptr);
  ASSERT_EQ(select->Sources().size(), 1U);
  EXPECT_NE(select->Sources()[0].query, nullptr);
  // A non-constant argument cannot parameterize the expansion.
  const std::string message = ThrowMessage([] {
    VisitSqlOrThrow("SELECT * FROM my_func(1+CAST(RAND() AS INT64));");
  });
  EXPECT_NE(message.find("must be constant"), std::string::npos) << message;
}

TEST(GoogleSqlAstTest, UnsupportedStatementKindsThrow) {
  // Statements beyond SELECT / CREATE TABLE / INSERT / UPDATE / DELETE / DROP
  // TABLE / CREATE INDEX / MERGE / ALTER TABLE RENAME have no translation and
  // must be rejected explicitly.
  for (const char* sql : {"EXPLAIN SELECT 1;", "SHOW TABLES;", "BEGIN;",
                          "COMMIT;", "CREATE SCHEMA s;", "DESCRIBE t;"}) {
    const std::string message = ThrowMessage([sql] { VisitSqlOrThrow(sql); });
    EXPECT_NE(message.find("unsupported statement"), std::string::npos)
        << sql << "\n"
        << message;
  }
  // ALTER TABLE is partially supported: catalog-level renames translate, but
  // row-layout actions are rejected with a dedicated diagnostic naming the
  // unsupported action (not the generic unsupported-statement text).
  {
    const std::string message = ThrowMessage(
        [] { VisitSqlOrThrow("ALTER TABLE t ADD COLUMN b INT64;"); });
    EXPECT_NE(message.find("ALTER TABLE ADD COLUMN is not supported"),
              std::string::npos)
        << message;
  }
  {
    const std::unique_ptr<Statement> statement =
        VisitSqlOrThrow("ALTER TABLE t RENAME TO u;");
    const auto* alter =
        dynamic_cast<const AlterTableStatement*>(statement.get());
    ASSERT_NE(alter, nullptr);
    EXPECT_EQ(alter->TableName(), "t");
    EXPECT_EQ(alter->Action().kind, AlterTableAction::Kind::kRenameTo);
    EXPECT_EQ(alter->Action().new_name, "u");
  }
  {
    const std::unique_ptr<Statement> statement =
        VisitSqlOrThrow("ALTER TABLE t RENAME COLUMN a TO b;");
    const auto* alter =
        dynamic_cast<const AlterTableStatement*>(statement.get());
    ASSERT_NE(alter, nullptr);
    EXPECT_EQ(alter->Action().kind, AlterTableAction::Kind::kRenameColumn);
    EXPECT_EQ(alter->Action().old_column, "a");
    EXPECT_EQ(alter->Action().new_name, "b");
  }
}

TEST(GoogleSqlAstTest, UnsupportedExpressionKindsThrow) {
  // Expression node kinds without a mapping must be rejected with a precise
  // diagnostic instead of silently producing a malformed plan.
  for (const char* sql : {"SELECT f(x => 1);"}) {
    const std::string message = ThrowMessage([sql] { VisitSqlOrThrow(sql); });
    EXPECT_NE(message.find("unsupported expression"), std::string::npos)
        << sql << "\n"
        << message;
  }
}

TEST(GoogleSqlAstTest, DeeplyNestedExpressionsFailWithDiagnostic) {
  // Reject excessive depth in dump parsing or visitation before recursive
  // walks and tree destruction can exhaust the native stack.
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  std::string sql = "SELECT 1";
  sql.reserve(sql.size() + (size_t{600} * 2) + 1);
  for (int i = 0; i < 600; ++i) {
    sql += "+1";
  }
  sql += ";";
  const std::string message = ThrowMessage([&sql] { VisitSqlOrThrow(sql); });
  // Either layer must reject the input instead of overflowing the stack: the
  // ZetaSQL parser ("binary expression arity") or the visitor depth cap
  // ("nesting exceeds").
  EXPECT_TRUE(message.find("nesting exceeds") != std::string::npos ||
              message.find("arity") != std::string::npos ||
              message.find("depth limit") != std::string::npos)
      << message;
}

TEST(GoogleSqlAstTest, ExplicitZeroLimitDistinguishesFromAbsent) {
  auto zero = VisitSql("SELECT a FROM t LIMIT 0;");
  ASSERT_TRUE(zero);
  const auto& zero_select = dynamic_cast<const SelectStatement&>(*zero);
  EXPECT_TRUE(zero_select.HasLimit());
  EXPECT_EQ(zero_select.Limit(), 0U);

  auto none = VisitSql("SELECT a FROM t;");
  ASSERT_TRUE(none);
  const auto& none_select = dynamic_cast<const SelectStatement&>(*none);
  EXPECT_FALSE(none_select.HasLimit());
}

// Tests below are derived from googlesql_ast_fuzzer: the AST dump arrives
// from an external parser process, so the dump parser and the visitor must
// treat arbitrary text as untrusted input - reject, never crash.
TEST(GoogleSqlAstTest, MalformedDumpsAreRejectedWithoutCrashing) {
  const std::array<std::string_view, 6> broken_dumps = {
      "",                             // empty: no root
      "\n",                           // only blank lines
      "  bad\n",                      // odd indentation
      "a\nb\n",                       // two roots at depth zero
      "root\n   three-space\n",       // odd indent below root
      "root\n  child\n grandchild\n"  // depth jumps by one level only
  };
  for (const std::string_view dump : broken_dumps) {
    SCOPED_TRACE(testing::Message() << "dump=[" << dump << "]");
    const StatusOr<std::unique_ptr<GoogleSqlAstNode>> ast =
        GoogleSqlAstParser::Parse(dump);
    EXPECT_FALSE(ast.HasValue());
  }
}

TEST(GoogleSqlAstTest, LabelsWithoutRangeSuffixAreAcceptedLeniently) {
  // A location suffix only counts when the label ends in ']'; anything else
  // becomes the node's literal kind. Leniency pins from the fuzzer corpus:
  // unparsable ranges survive as opaque nodes.
  for (const std::string_view dump : {"q [0-1] extra\n", "x [not-a-range]\n"}) {
    SCOPED_TRACE(testing::Message() << "dump=[" << dump << "]");
    const StatusOr<std::unique_ptr<GoogleSqlAstNode>> ast =
        GoogleSqlAstParser::Parse(dump);
    ASSERT_TRUE(ast.HasValue());
    EXPECT_EQ(ast.Value()->children.size(), 0U);
  }
}

TEST(GoogleSqlAstTest, RejectsUnterminatedContinuedLabel) {
  EXPECT_FALSE(GoogleSqlAstParser::Parse("y(-\n").HasValue());
}

TEST(GoogleSqlAstTest, DeeplyIndentedDumpParsesIteratively) {
  // Iterative construction accepts the maximum supported depth. The next
  // level is rejected by BoundsDepthBeforeRecursiveWalks.
  std::string dump = "root\n";
  dump.reserve(2 * kMaxGoogleSqlAstDepth * kMaxGoogleSqlAstDepth);
  for (size_t i = 1; i < kMaxGoogleSqlAstDepth; ++i) {
    dump.append(i * 2, ' ');
    dump.append("node\n");
  }
  const StatusOr<std::unique_ptr<GoogleSqlAstNode>> ast =
      GoogleSqlAstParser::Parse(dump);
  ASSERT_TRUE(ast.HasValue());
  EXPECT_EQ(ast.Value()->kind, "root");
  EXPECT_EQ(ast.Value()->children.size(), 1U);
}

TEST(GoogleSqlAstTest, UnknownStatementKindThrowsDiagnosticForVisitor) {
  // The visitor reports trees whose root it does not understand by throwing;
  // sql_engine catches. Pin that contract including the message shape.
  const StatusOr<std::unique_ptr<GoogleSqlAstNode>> ast =
      GoogleSqlAstParser::Parse("Statement\n  WeirdThing(zzz)\n");
  ASSERT_TRUE(ast.HasValue());
  auto visited = GoogleSqlAstVisitor::Visit(*ast.Value());
  ASSERT_FALSE(visited.HasValue());
  EXPECT_NE(visited.GetStatus().GetMessage().find("unsupported"),
            std::string::npos);
}

TEST(GoogleSqlAstTest, ChildAccessorOccurrenceSemantics) {
  // Visitor code relies on Child(kind, n) returning the n-th matching child
  // and nullptr past the last one; pin it with same-kind siblings.
  const StatusOr<std::unique_ptr<GoogleSqlAstNode>> ast =
      GoogleSqlAstParser::Parse(
          "root\n"
          "  leaf(a)\n"
          "  other(x)\n"
          "  leaf(b)\n");
  ASSERT_TRUE(ast.HasValue());
  const GoogleSqlAstNode& root = *ast.Value();
  ASSERT_NE(root.Child("leaf", 0), nullptr);
  EXPECT_EQ(root.Child("leaf", 0)->detail, "a");
  ASSERT_NE(root.Child("leaf", 1), nullptr);
  EXPECT_EQ(root.Child("leaf", 1)->detail, "b");
  EXPECT_EQ(root.Child("leaf", 2), nullptr);
  EXPECT_EQ(root.Child("missing", 0), nullptr);
  EXPECT_EQ(root.Children("leaf").size(), 2U);
}

TEST(GoogleSqlAstTest, ParsesLateralTableSubquery) {
  const std::string sql =
      "SELECT o.name, i.score FROM lat_outer o, LATERAL (SELECT score FROM "
      "lat_inner WHERE outer_id = o.id) i;";
  GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(sql);
  ASSERT_TRUE(parsed.ok) << parsed.error;
  StatusOr<std::unique_ptr<GoogleSqlAstNode>> ast =
      GoogleSqlAstParser::Parse(parsed.ast);
  ASSERT_TRUE(ast.HasValue());
  std::unique_ptr<Statement> stmt =
      GoogleSqlAstVisitor::Visit(*ast.Value(), sql).MoveValue();
  ASSERT_NE(stmt, nullptr);
  auto* select = dynamic_cast<SelectStatement*>(stmt.get());
  ASSERT_NE(select, nullptr);
  ASSERT_EQ(select->Sources().size(), 2U);
  EXPECT_TRUE(select->Sources()[1].is_lateral);
}

TEST(GoogleSqlAstTest, DistinguishesLateralFromMultilineDerivedTable) {
  struct Case {
    std::string sql;
    bool is_lateral;
  };
  const std::vector<Case> cases{
      {"SELECT x FROM (       SELECT 1 AS x) x", false},
      {"SELECT x FROM (/* LATERAL */ SELECT 1 AS x) x", false},
      {"SELECT x FROM (SELECT 'LATERAL' AS value) x", false},
      {"SELECT x FROM (SELECT 1 AS lateral_value) x", false},
      {"SELECT x FROM LATERAL (SELECT 1 AS x) x", true},
      {"select x from lateral(select 1 as x) x", true},
      {"SELECT x FROM LATERAL /* comment */ (SELECT 1 AS x) x", true},
  };
  for (const Case& test : cases) {
    std::unique_ptr<Statement> statement = VisitSql(test.sql);
    ASSERT_NE(statement, nullptr) << test.sql;
    const auto* select = dynamic_cast<const SelectStatement*>(statement.get());
    ASSERT_NE(select, nullptr) << test.sql;
    ASSERT_EQ(select->Sources().size(), 1U) << test.sql;
    EXPECT_EQ(select->Sources()[0].is_lateral, test.is_lateral) << test.sql;
  }
}

TEST(GoogleSqlAstTest, RejectsMultipleUnnestArraysWithoutDroppingOperands) {
  const std::string sql = "SELECT * FROM UNNEST([1, 2], [3, 4])";
  const auto parsed = GoogleSqlFrontend::Parse(sql);
  ASSERT_TRUE(parsed.ok) << parsed.error;
  const auto ast = GoogleSqlAstParser::Parse(parsed.ast);
  ASSERT_TRUE(ast.HasValue());
  const auto result = GoogleSqlAstVisitor::Visit(*ast.Value(), sql);
  ASSERT_FALSE(result.HasValue());
  EXPECT_NE(result.GetStatus().GetMessage().find(
                "UNNEST with multiple arrays is not supported"),
            std::string::npos);

  const auto single =
      VisitSql("SELECT item, i FROM UNNEST([1, 2]) AS item WITH OFFSET AS i");
  const auto* select = dynamic_cast<const SelectStatement*>(single.get());
  ASSERT_NE(select, nullptr);
  ASSERT_EQ(select->Sources().size(), 1U);
  EXPECT_EQ(select->Sources()[0].alias, "item");
  EXPECT_EQ(select->Sources()[0].offset_alias, "i");
  EXPECT_TRUE(select->Sources()[0].unnest);
}

TEST(GoogleSqlAstTest, DistinctOnAstVisitor) {
  const std::string sql =
      "SELECT DISTINCT ON (dept) dept, salary FROM employees ORDER BY dept, "
      "salary DESC;";
  GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(sql);
  ASSERT_TRUE(parsed.ok) << parsed.error;
  StatusOr<std::unique_ptr<GoogleSqlAstNode>> ast =
      GoogleSqlAstParser::Parse(parsed.ast);
  ASSERT_TRUE(ast.HasValue());
  std::unique_ptr<Statement> stmt =
      GoogleSqlAstVisitor::Visit(*ast.Value()).MoveValue();
  ASSERT_NE(stmt, nullptr);
  auto* select = dynamic_cast<SelectStatement*>(stmt.get());
  ASSERT_NE(select, nullptr);
  EXPECT_TRUE(select->Distinct());
  EXPECT_TRUE(select->HasDistinctOn());
  ASSERT_EQ(select->DistinctOn().size(), 1U);
}

TEST(GoogleSqlAstTest, FetchFirstWithTiesAstVisitor) {
  const std::string sql =
      "SELECT name, score FROM students ORDER BY score DESC FETCH FIRST 3 ROWS "
      "WITH TIES;";
  GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(sql);
  ASSERT_TRUE(parsed.ok) << parsed.error;
  StatusOr<std::unique_ptr<GoogleSqlAstNode>> ast =
      GoogleSqlAstParser::Parse(parsed.ast);
  ASSERT_TRUE(ast.HasValue());
  std::unique_ptr<Statement> stmt =
      GoogleSqlAstVisitor::Visit(*ast.Value()).MoveValue();
  ASSERT_NE(stmt, nullptr);
  auto* select = dynamic_cast<SelectStatement*>(stmt.get());
  ASSERT_NE(select, nullptr);
  EXPECT_TRUE(select->WithTies());
  EXPECT_EQ(select->Limit(), 3U);
}

TEST(GoogleSqlAstTest, LimitCastLiteralFoldsToConstant) {
  // Fixed: LIMIT (cast(1 as int32)) (e.g. after parameter substitution) was
  // silently treated as unlimited; constant-foldable operands must bind.
  std::unique_ptr<Statement> stmt =
      VisitSql("SELECT a FROM (SELECT 1 a) LIMIT (cast(1 as int32));");
  ASSERT_NE(stmt, nullptr);
  auto* select = dynamic_cast<SelectStatement*>(stmt.get());
  ASSERT_NE(select, nullptr);
  EXPECT_EQ(select->Limit(), 1U);
}

TEST(GoogleSqlAstTest, GroupByAllAndDistinctAstVisitor) {
  const std::string sql_all =
      "SELECT dept, job, count(1) AS c FROM employees GROUP BY ALL;";
  GoogleSqlParseResult parsed_all = GoogleSqlFrontend::Parse(sql_all);
  ASSERT_TRUE(parsed_all.ok) << parsed_all.error;
  StatusOr<std::unique_ptr<GoogleSqlAstNode>> ast_all =
      GoogleSqlAstParser::Parse(parsed_all.ast);
  ASSERT_TRUE(ast_all.HasValue());
  std::unique_ptr<Statement> stmt_all =
      GoogleSqlAstVisitor::Visit(*ast_all.Value()).MoveValue();
  ASSERT_NE(stmt_all, nullptr);
  auto* select_all = dynamic_cast<SelectStatement*>(stmt_all.get());
  ASSERT_NE(select_all, nullptr);
  EXPECT_EQ(select_all->GroupBy().size(), 2U);

  const std::string sql_distinct =
      "SELECT dept, count(1) AS c FROM employees GROUP BY DISTINCT dept;";
  GoogleSqlParseResult parsed_dist = GoogleSqlFrontend::Parse(sql_distinct);
  ASSERT_TRUE(parsed_dist.ok) << parsed_dist.error;
  StatusOr<std::unique_ptr<GoogleSqlAstNode>> ast_dist =
      GoogleSqlAstParser::Parse(parsed_dist.ast);
  ASSERT_TRUE(ast_dist.HasValue());
  std::unique_ptr<Statement> stmt_dist =
      GoogleSqlAstVisitor::Visit(*ast_dist.Value()).MoveValue();
  ASSERT_NE(stmt_dist, nullptr);
  auto* select_dist = dynamic_cast<SelectStatement*>(stmt_dist.get());
  ASSERT_NE(select_dist, nullptr);
  EXPECT_EQ(select_dist->GroupBy().size(), 1U);
}

TEST(GoogleSqlAstTest, RecoversAnalyticNullTreatmentModifiers) {
  auto statement = VisitSql(
      "SELECT ARRAY_AGG('RESPECT NULLS' IGNORE NULLS) "
      "OVER (), "
      "FIRST_VALUE(v IGNORE NULLS) OVER (), "
      "LAST_VALUE(v RESPECT NULLS) OVER (), "
      "NTH_VALUE(v, 2 IGNORE NULLS) OVER () FROM t");
  ASSERT_NE(statement, nullptr);
  const auto& select = dynamic_cast<const SelectStatement&>(*statement);
  ASSERT_EQ(select.SelectList().size(), 4U);
  for (const NamedExpression& item : select.SelectList()) {
    ASSERT_EQ(item.expression->Type(), TypeTag::kWindowFunctionExp);
  }

  const auto& array_agg =
      select.SelectList()[0].expression->AsWindowFunctionCallExpression();
  EXPECT_TRUE(array_agg.ignore_nulls);
  EXPECT_FALSE(array_agg.respect_nulls);
  const auto& first_value =
      select.SelectList()[1].expression->AsWindowFunctionCallExpression();
  EXPECT_TRUE(first_value.ignore_nulls);
  EXPECT_FALSE(first_value.respect_nulls);
  const auto& last_value =
      select.SelectList()[2].expression->AsWindowFunctionCallExpression();
  EXPECT_FALSE(last_value.ignore_nulls);
  EXPECT_TRUE(last_value.respect_nulls);
  const auto& nth_value =
      select.SelectList()[3].expression->AsWindowFunctionCallExpression();
  EXPECT_TRUE(nth_value.ignore_nulls);
  EXPECT_FALSE(nth_value.respect_nulls);
}

TEST(GoogleSqlAstTest, RecoversAggregateNullTreatmentModifiers) {
  auto statement = VisitSql("SELECT ARRAY_AGG(v IGNORE NULLS) FROM t");
  ASSERT_NE(statement, nullptr);
  const auto& select = dynamic_cast<const SelectStatement&>(*statement);
  ASSERT_EQ(select.SelectList().size(), 1U);
  const auto& aggregate =
      select.SelectList()[0].expression->AsAggregateExpression();
  EXPECT_TRUE(aggregate.IgnoreNulls());
}

TEST(GoogleSqlAstTest, WindowPartitionKeepsArbitraryExpressions) {
  // Partition keys are arbitrary expressions; only column paths used to
  // survive the AST visit and anything else silently degraded to one global
  // partition.
  auto statement = VisitSql(
      "SELECT k, RANK() OVER (PARTITION BY grp + 1, UPPER(k) ORDER BY v DESC) "
      "AS rk FROM t");
  ASSERT_NE(statement, nullptr);
  const auto& select = dynamic_cast<const SelectStatement&>(*statement);
  ASSERT_EQ(select.SelectList().size(), 2U);
  const auto& window =
      select.SelectList()[1].expression->AsWindowFunctionCallExpression();
  ASSERT_EQ(window.partition_by.size(), 2U);
  EXPECT_EQ(window.partition_by[0]->ToString(), "(grp + 1)");
  EXPECT_EQ(window.partition_by[1]->ToString(), "upper(k)");
  ASSERT_EQ(window.order_by.size(), 1U);
  EXPECT_EQ(window.order_by[0].expression->ToString(), "v");
  EXPECT_FALSE(window.order_by[0].ascending);
}

TEST(GoogleSqlAstTest, QualifyAstVisitor) {
  const std::string sql =
      "SELECT name, row_number() OVER (PARTITION BY dept ORDER BY salary DESC) "
      "as rn FROM emp QUALIFY rn <= 2;";
  GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(sql);
  ASSERT_TRUE(parsed.ok) << parsed.error;
  StatusOr<std::unique_ptr<GoogleSqlAstNode>> ast =
      GoogleSqlAstParser::Parse(parsed.ast);
  ASSERT_TRUE(ast.HasValue());
  std::unique_ptr<Statement> stmt =
      GoogleSqlAstVisitor::Visit(*ast.Value()).MoveValue();
  ASSERT_NE(stmt, nullptr);
  auto* select = dynamic_cast<SelectStatement*>(stmt.get());
  ASSERT_NE(select, nullptr);
  EXPECT_NE(select->Qualify(), nullptr);
}

TEST(GoogleSqlAstTest, PivotAndUnpivotAstVisitor) {
  const std::string pivot_sql =
      "SELECT * FROM (SELECT amount AS amount, quarter AS quarter FROM sales) "
      "PIVOT(sum(amount) FOR quarter IN ('Q1', 'Q2')) AS "
      "p;";
  GoogleSqlParseResult parsed_p = GoogleSqlFrontend::Parse(pivot_sql);
  ASSERT_TRUE(parsed_p.ok) << parsed_p.error;
  StatusOr<std::unique_ptr<GoogleSqlAstNode>> ast_p =
      GoogleSqlAstParser::Parse(parsed_p.ast);
  ASSERT_TRUE(ast_p.HasValue());
  std::unique_ptr<Statement> stmt_p =
      GoogleSqlAstVisitor::Visit(*ast_p.Value()).MoveValue();
  ASSERT_NE(stmt_p, nullptr);
  auto* select_p = dynamic_cast<SelectStatement*>(stmt_p.get());
  ASSERT_NE(select_p, nullptr);
  ASSERT_FALSE(select_p->Sources().empty());
  EXPECT_NE(select_p->Sources()[0].query, nullptr);

  const std::string unpivot_sql =
      "SELECT * FROM widetab UNPIVOT(val FOR col IN (q1, q2)) AS u;";
  GoogleSqlParseResult parsed_u = GoogleSqlFrontend::Parse(unpivot_sql);
  ASSERT_TRUE(parsed_u.ok) << parsed_u.error;
  StatusOr<std::unique_ptr<GoogleSqlAstNode>> ast_u =
      GoogleSqlAstParser::Parse(parsed_u.ast);
  ASSERT_TRUE(ast_u.HasValue());
  std::unique_ptr<Statement> stmt_u =
      GoogleSqlAstVisitor::Visit(*ast_u.Value()).MoveValue();
  ASSERT_NE(stmt_u, nullptr);
  auto* select_u = dynamic_cast<SelectStatement*>(stmt_u.get());
  ASSERT_NE(select_u, nullptr);
  ASSERT_FALSE(select_u->Sources().empty());
  EXPECT_NE(select_u->Sources()[0].query, nullptr);
}

TEST(GoogleSqlAstTest, AuditRejectsInvalidUnicodeEscapeScalars) {
  auto parsed = GoogleSqlFrontend::Parse("SELECT 'valid'");
  ASSERT_TRUE(parsed.ok) << parsed.error;
  for (const char* bad : {R"('\uD800')", R"('\uDFFF')", R"('\U00110000')",
                          R"('\UFFFFFFFF')", R"('\u12xz')", R"('\u123')"}) {
    auto ast = GoogleSqlAstParser::Parse(parsed.ast);
    ASSERT_TRUE(ast.HasValue());
    std::vector<GoogleSqlAstNode*> pending{ast.Value().get()};
    bool mutated = false;
    while (!pending.empty()) {
      auto* node = pending.back();
      pending.pop_back();
      if (node->kind == "StringLiteralComponent") {
        node->detail = bad;
        mutated = true;
        break;
      }
      for (auto& child : node->children) {
        pending.push_back(child.get());
      }
    }
    ASSERT_TRUE(mutated);
    EXPECT_FALSE(GoogleSqlAstVisitor::Visit(*ast.Value()).HasValue()) << bad;
  }
}

TEST(GoogleSqlAstTest, AuditRejectsEmptyOrMalformedUnpivotItems) {
  const std::string sql =
      "SELECT * FROM widetab UNPIVOT(val FOR col IN (q1, q2)) AS u";
  auto parsed = GoogleSqlFrontend::Parse(sql);
  ASSERT_TRUE(parsed.ok) << parsed.error;
  for (bool missing_expression : {false, true}) {
    auto ast = GoogleSqlAstParser::Parse(parsed.ast);
    ASSERT_TRUE(ast.HasValue());
    std::vector<GoogleSqlAstNode*> pending{ast.Value().get()};
    bool mutated = false;
    while (!pending.empty()) {
      auto* node = pending.back();
      pending.pop_back();
      if (node->kind == "UnpivotInItemList") {
        if (missing_expression) {
          for (auto& child : node->children) {
            child->children.clear();
          }
        } else {
          node->children.clear();
        }
        mutated = true;
        break;
      }
      for (auto& child : node->children) {
        pending.push_back(child.get());
      }
    }
    ASSERT_TRUE(mutated);
    EXPECT_FALSE(GoogleSqlAstVisitor::Visit(*ast.Value(), sql).HasValue());
  }
}

TEST(GoogleSqlAstTest, UnitlessIntervalLiteralsReturnStatusNotThrow) {
  // Fuzz regression: an IntervalExpr whose literal/unit resolve to the
  // unparsable pair ("" amount, "" unit) made the eager
  // IntervalExpression constructor throw out_of_range straight through
  // Visit(), killing the process instead of surfacing an error.
  const std::string dump =
      "QueryStatement\n  IntervalExpr\n    StringLiteral ''\"''\"\n";
  StatusOr<std::unique_ptr<GoogleSqlAstNode>> ast =
      GoogleSqlAstParser::Parse(dump);
  ASSERT_TRUE(ast.HasValue()) << ToString(ast.GetStatus());
  // Any outcome is fine as long as it is a Status, never an exception.
  StatusOr<std::unique_ptr<Statement>> visited = Status::kSuccess;
  EXPECT_NO_THROW(visited = GoogleSqlAstVisitor::Visit(*ast.Value()));
  EXPECT_FALSE(visited.HasValue())
      << "malformed interval literal must surface a Status, not a Value";

  // A hand-built dump cannot express every malformed shape; also feed the
  // original crash input verbatim (opaque bytes are valid here because the
  // AST parser is a line-oriented text reader that must reject garbage).
  static const std::string_view kCrashInput =
      "DeleteStatement\n  CastExpression\n    IntervalExpr\n      esl\n";
  bool exercised = false;
  EXPECT_NO_THROW({
    auto parsed = GoogleSqlAstParser::Parse(kCrashInput);
    if (parsed.HasValue()) {
      (void)GoogleSqlAstVisitor::Visit(*parsed.Value());
      exercised = true;
    } else {
      EXPECT_NE(parsed.GetStatus(), Status::kSuccess);
      exercised = true;
    }
  });
  // The original crash input must actually reach one of the two paths; a
  // parser that rejects it before parsing must still do so without throwing.
  EXPECT_TRUE(exercised) << kCrashInput;
}

TEST(GoogleSqlAstTest, UdfDefinitionsAreScopedToTheirSession) {
  // CREATE [TEMP] FUNCTION stores definitions in a thread-local registry. The
  // server runs many sessions on one event-loop thread, so a definition must
  // only resolve for the connection that created it (and must be purgeable on
  // disconnect).
  constexpr uint64_t kSessionA = 0x5E5510AAULL;
  constexpr uint64_t kSessionB = 0x5E5510BBULL;
  ast_visitor_detail::SqlUdf udf;
  udf.name = "f";

  struct ScopeGuard {  // NOLINT(cppcoreguidelines-special-member-functions)
    ~ScopeGuard() {
      ast_visitor_detail::SetUdfSessionScope(0);
      ast_visitor_detail::PurgeUdfSessionDefinitions(kSessionA);
      ast_visitor_detail::PurgeUdfSessionDefinitions(kSessionB);
    }
  } scope_guard;
  ast_visitor_detail::SetUdfSessionScope(kSessionA);
  ast_visitor_detail::RegisterUdf(udf);
  ASSERT_NE(ast_visitor_detail::FindUdf("f"), nullptr);

  ast_visitor_detail::SetUdfSessionScope(kSessionB);
  EXPECT_EQ(ast_visitor_detail::FindUdf("f"), nullptr)
      << "session B resolved session A's UDF";
  ast_visitor_detail::RegisterUdf(udf);
  ASSERT_NE(ast_visitor_detail::FindUdf("f"), nullptr);

  // A same-name definition in B must not replace A's.
  ast_visitor_detail::SetUdfSessionScope(kSessionA);
  ASSERT_NE(ast_visitor_detail::FindUdf("f"), nullptr)
      << "session B's CREATE hid session A's";

  // Disconnect drops only the leaving session's definitions.
  ast_visitor_detail::PurgeUdfSessionDefinitions(kSessionA);
  EXPECT_EQ(ast_visitor_detail::FindUdf("f"), nullptr);
  ast_visitor_detail::SetUdfSessionScope(kSessionB);
  EXPECT_NE(ast_visitor_detail::FindUdf("f"), nullptr);
  ast_visitor_detail::PurgeUdfSessionDefinitions(kSessionB);
  EXPECT_EQ(ast_visitor_detail::FindUdf("f"), nullptr);
  ast_visitor_detail::SetUdfSessionScope(0);
}

// TEMP views and session constants share the event-loop thread with other
// live sessions. Clearing one session's registries must not destroy another's.
TEST(GooglesqlSessionRegistryTest, ClearSessionRegistriesIsSessionScoped) {
  constexpr uint64_t kSessionA = 0x5E5510AAULL;
  constexpr uint64_t kSessionB = 0x5E5510BBULL;
  SetUdfSessionScope(kSessionA);
  ViewRegistry().try_emplace("only_a");
  ast_visitor_detail::SessionConstantExpressions()["c_a"] =
      ConstantValueExp(Value(int64_t{1}));
  SetUdfSessionScope(kSessionB);
  ViewRegistry().try_emplace("only_b");
  ast_visitor_detail::SessionConstantExpressions()["c_b"] =
      ConstantValueExp(Value(int64_t{2}));

  // Clearing B must leave A's view and constant intact.
  ClearSessionRegistries();
  EXPECT_TRUE(ViewRegistry().empty());
  EXPECT_TRUE(ast_visitor_detail::SessionConstantExpressions().empty());
  SetUdfSessionScope(kSessionA);
  EXPECT_EQ(ViewRegistry().count("only_a"), 1U);
  EXPECT_EQ(ast_visitor_detail::SessionConstantExpressions().count("c_a"), 1U);
  EXPECT_EQ(ViewRegistry().count("only_b"), 0U);

  SetUdfSessionScope(kSessionA);
  ClearSessionRegistries();
  EXPECT_TRUE(ViewRegistry().empty());
  EXPECT_TRUE(ast_visitor_detail::SessionConstantExpressions().empty());
  SetUdfSessionScope(0);
}

// A cataloged view whose definition failed to load is pinned in the registry
// as an empty marker; resolving it must surface the recorded reason, not a
// bare "could not be loaded".
TEST(GooglesqlSessionRegistryTest, FailedViewLoadSurfacesReason) {
  ViewRegistry()["failed_load_probe"].load_error =
      "definition parse failed: syntax error near SELECT";

  GoogleSqlParseResult parsed =
      GoogleSqlFrontend::Parse("SELECT * FROM failed_load_probe");
  ASSERT_TRUE(parsed.ok) << parsed.error;
  StatusOr<std::unique_ptr<GoogleSqlAstNode>> ast =
      GoogleSqlAstParser::Parse(parsed.ast);
  ASSERT_TRUE(ast.HasValue());
  auto visited = GoogleSqlAstVisitor::Visit(*ast.Value(),
                                            "SELECT * FROM failed_load_probe");
  ASSERT_FALSE(visited.HasValue());
  EXPECT_EQ(visited.GetStatus().GetCode(), StatusCode::kCorrupt);
  EXPECT_NE(visited.GetStatus().GetMessage().find("failed_load_probe"),
            std::string::npos);
  EXPECT_NE(visited.GetStatus().GetMessage().find("syntax error near SELECT"),
            std::string::npos);

  ViewRegistry().erase("failed_load_probe");
}

// The legacy string-constant ledger shares the event-loop thread with other
// sessions; it must be bucketed by scope exactly like the typed expression
// registry. A name defined in one session must not resolve in another, and a
// disconnect must only drop the leaving session's names.
TEST(GooglesqlSessionRegistryTest, StringConstantsAreSessionScoped) {
  constexpr uint64_t kSessionA = 0x5E5510CCULL;
  constexpr uint64_t kSessionB = 0x5E5510DDULL;
  SetUdfSessionScope(kSessionA);
  SetSessionConstant("c", "from_a");
  ASSERT_TRUE(HasSessionConstant("c"));
  ASSERT_EQ(GetSessionConstant("c"), "from_a");

  SetUdfSessionScope(kSessionB);
  EXPECT_FALSE(HasSessionConstant("c"))
      << "session B resolved session A's string constant";
  EXPECT_EQ(GetSessionConstant("c"), "");
  SetSessionConstant("c", "from_b");
  EXPECT_EQ(GetSessionConstant("c"), "from_b");

  // Clearing B's registries must leave A's string constant intact.
  ClearSessionRegistries();
  EXPECT_FALSE(HasSessionConstant("c"));
  SetUdfSessionScope(kSessionA);
  EXPECT_TRUE(HasSessionConstant("c"));
  EXPECT_EQ(GetSessionConstant("c"), "from_a");

  // Leave no state behind for other tests sharing this thread.
  ClearSessionRegistries();
  SetUdfSessionScope(kSessionB);
  ClearSessionRegistries();
  SetUdfSessionScope(0);
}

TEST(GooglesqlSessionRegistryTest,
     ReadOnlyLookupsAndClearDoNotLeakOuterEntries) {
  constexpr uint64_t kSession = 0x5E5510EEULL;
  SetUdfSessionScope(kSession);

  EXPECT_EQ(FindViewRegistry(), nullptr);
  EXPECT_EQ(ast_visitor_detail::FindSessionConstantExpressions(), nullptr);
  EXPECT_FALSE(HasSessionLocalDefinitions());

  ViewRegistry()["tv"].is_temp = true;
  ast_visitor_detail::SessionConstantExpressions()["k"] =
      ConstantValueExp(Value(int64_t{7}));
  EXPECT_NE(FindViewRegistry(), nullptr);
  EXPECT_NE(ast_visitor_detail::FindSessionConstantExpressions(), nullptr);
  EXPECT_TRUE(HasSessionLocalDefinitions());

  ClearSessionRegistries();

  EXPECT_EQ(FindViewRegistry(), nullptr);
  EXPECT_EQ(ast_visitor_detail::FindSessionConstantExpressions(), nullptr);
  EXPECT_FALSE(HasSessionLocalDefinitions());
  SetUdfSessionScope(0);
}

TEST(GoogleSqlAstTest,
     ParsesCreateTableWithColumnsAndAsSelectAndColumnCollate) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const std::string sql =
      "CREATE TABLE t (a INT64, s STRING COLLATE 'und:ci') "
      "AS SELECT 1 AS a, 'x' AS s";
  GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(sql);
  ASSERT_TRUE(parsed.ok) << parsed.error;
  StatusOr<std::unique_ptr<GoogleSqlAstNode>> ast =
      GoogleSqlAstParser::Parse(parsed.ast);
  ASSERT_TRUE(ast.HasValue());

  auto visited = GoogleSqlAstVisitor::Visit(*ast.Value(), sql);

  ASSERT_TRUE(visited.HasValue()) << visited.GetStatus().GetMessage();
  const auto& create =
      dynamic_cast<const CreateTableStatement&>(*visited.Value());
  EXPECT_TRUE(create.IsAsSelect());
  ASSERT_EQ(create.Columns().size(), 2U);
  EXPECT_EQ(create.Columns()[0].Name().name, "a");
  EXPECT_EQ(create.Columns()[0].Type(), ValueType::kInt64);
  EXPECT_EQ(create.Columns()[1].Name().name, "s");
  EXPECT_EQ(create.Columns()[1].Type(), ValueType::kVarChar);
  EXPECT_EQ(create.Columns()[1].GetCollation(), 2U);

  const std::string bad_sql =
      "CREATE TABLE t2 (s STRING COLLATE 'bogus_spec') AS SELECT 'x' AS s";
  GoogleSqlParseResult bad_parsed = GoogleSqlFrontend::Parse(bad_sql);
  ASSERT_TRUE(bad_parsed.ok) << bad_parsed.error;
  auto bad_ast = GoogleSqlAstParser::Parse(bad_parsed.ast);
  ASSERT_TRUE(bad_ast.HasValue());
  auto bad_visited = GoogleSqlAstVisitor::Visit(*bad_ast.Value(), bad_sql);
  ASSERT_FALSE(bad_visited.HasValue());
  EXPECT_NE(bad_visited.GetStatus().GetMessage().find("COLLATE"),
            std::string::npos)
      << bad_visited.GetStatus().GetMessage();
}

TEST(GoogleSqlAstTest, ParsesWindowFrameExcludeClausesAndNamedWindow) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const std::string sql =
      "SELECT "
      "SUM(x) OVER (ORDER BY y ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING "
      "EXCLUDE CURRENT ROW), "
      "SUM(x) OVER (ORDER BY y RANGE BETWEEN UNBOUNDED PRECEDING AND "
      "CURRENT ROW EXCLUDE GROUP), "
      "SUM(x) OVER (ORDER BY y ROWS 1 PRECEDING EXCLUDE NO OTHERS), "
      "SUM(x) OVER w, "
      "SUM(x) OVER (w) "
      "FROM t "
      "WINDOW w AS (ORDER BY y ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING "
      "EXCLUDE TIES)";

  GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(sql);
  ASSERT_TRUE(parsed.ok) << parsed.error;
  auto ast = GoogleSqlAstParser::Parse(parsed.ast);
  ASSERT_TRUE(ast.HasValue()) << ast.GetStatus().GetMessage();
  auto visited = GoogleSqlAstVisitor::Visit(*ast.Value(), parsed.source_sql);

  ASSERT_TRUE(visited.HasValue()) << visited.GetStatus().GetMessage();
  const auto& select = dynamic_cast<const SelectStatement&>(*visited.Value());
  ASSERT_EQ(select.SelectList().size(), 5U);
  EXPECT_EQ(select.SelectList()[0]
                .expression->AsWindowFunctionCallExpression()
                .exclusion,
            WindowFrameExclusion::kCurrentRow);
  EXPECT_EQ(select.SelectList()[1]
                .expression->AsWindowFunctionCallExpression()
                .exclusion,
            WindowFrameExclusion::kGroup);
  EXPECT_EQ(select.SelectList()[2]
                .expression->AsWindowFunctionCallExpression()
                .exclusion,
            WindowFrameExclusion::kNone);
  EXPECT_EQ(select.SelectList()[3]
                .expression->AsWindowFunctionCallExpression()
                .exclusion,
            WindowFrameExclusion::kTies);
  EXPECT_EQ(select.SelectList()[4]
                .expression->AsWindowFunctionCallExpression()
                .exclusion,
            WindowFrameExclusion::kTies);
}

TEST(GoogleSqlAstTest, RejectsWindowExcludeWithoutFrame) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const std::string sql =
      "SELECT SUM(x) OVER (ORDER BY y EXCLUDE CURRENT ROW) FROM t";

  GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(sql);

  EXPECT_FALSE(parsed.ok);
  EXPECT_NE(parsed.error.find("EXCLUDE"), std::string::npos) << parsed.error;
}

TEST(GoogleSqlAstTest, CreateTableTypeParametersAndFloat32Validation) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const std::string valid_sql =
      "CREATE TABLE tp("
      "f FLOAT32 DEFAULT 1.234567890123456, "
      "s STRING(5) DEFAULT 'hello', "
      "sm STRING(MAX), "
      "b BYTES(4), "
      "n NUMERIC(10, 2) DEFAULT 12.346, "
      "bn BIGNUMERIC(MAX, 4)"
      ")";
  GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(valid_sql);
  ASSERT_TRUE(parsed.ok) << parsed.error;
  auto ast = GoogleSqlAstParser::Parse(parsed.ast);
  ASSERT_TRUE(ast.HasValue()) << ast.GetStatus().GetMessage();
  auto stmt = GoogleSqlAstVisitor::Visit(*ast.Value(), valid_sql);
  ASSERT_TRUE(stmt.HasValue()) << stmt.GetStatus().GetMessage();
  const auto& create = dynamic_cast<const CreateTableStatement&>(*stmt.Value());
  ASSERT_EQ(create.Columns().size(), 6U);

  EXPECT_TRUE(create.Columns()[0].IsFloat32());
  EXPECT_TRUE(create.Columns()[0].HasDefault());
  const auto& float_default = create.Columns()[0].DefaultValue();
  if (!float_default.has_value()) {
    FAIL() << "Expected a column default";
  }
  EXPECT_DOUBLE_EQ(float_default->value.double_value,
                   static_cast<double>(static_cast<float>(1.234567890123456)));

  EXPECT_EQ(create.Columns()[1].MaxLength(), 5U);
  EXPECT_EQ(create.Columns()[2].MaxLength(), 0U);
  EXPECT_EQ(create.Columns()[3].Type(), ValueType::kBytes);
  EXPECT_EQ(create.Columns()[3].MaxLength(), 4U);

  EXPECT_EQ(create.Columns()[4].GetDeclaredNumericKind(),
            DeclaredNumericKind::kNumeric);
  EXPECT_EQ(create.Columns()[4].NumericPrecision(), 10U);
  EXPECT_EQ(create.Columns()[4].NumericScale(), 2U);
  const auto& numeric_default = create.Columns()[4].DefaultValue();
  if (!numeric_default.has_value()) {
    FAIL() << "Expected a column default";
  }
  EXPECT_EQ(numeric_default->type, ValueType::kNumeric);
  EXPECT_EQ(numeric_default->AsNumeric().ToString(), "12.35");

  EXPECT_EQ(create.Columns()[5].GetDeclaredNumericKind(),
            DeclaredNumericKind::kBigNumeric);
  EXPECT_EQ(create.Columns()[5].NumericPrecision(), 0U);
  EXPECT_EQ(create.Columns()[5].NumericScale(), 4U);

  // Invalid type parameter declarations must be rejected at CREATE TABLE time.
  const std::vector<std::string> invalid_ddls = {
      "CREATE TABLE bad1(s STRING(0))",
      "CREATE TABLE bad2(b BYTES(0))",
      "CREATE TABLE bad3(n NUMERIC(40, 2))",
      "CREATE TABLE bad4(n NUMERIC(5, 6))",
      "CREATE TABLE bad5(n NUMERIC(MAX))",
      "CREATE TABLE bad6(x INT64(10))",
      "CREATE TABLE bad7(f FLOAT32(5))",
      "CREATE TABLE bad8(d DATE(8))",
      "CREATE TABLE bad9(s STRING(3) DEFAULT 'toolong')",
      "CREATE TABLE bad10(n NUMERIC(3, 1) DEFAULT 100.0)",
  };
  for (const std::string& ddl : invalid_ddls) {
    GoogleSqlParseResult p = GoogleSqlFrontend::Parse(ddl);
    if (!p.ok) {
      continue;  // Parser itself rejected it.
    }
    auto p_ast = GoogleSqlAstParser::Parse(p.ast);
    ASSERT_TRUE(p_ast.HasValue()) << p_ast.GetStatus().GetMessage();
    auto res = GoogleSqlAstVisitor::Visit(*p_ast.Value(), ddl);
    EXPECT_FALSE(res.HasValue()) << "Expected failure for: " << ddl;
  }
}

TEST(GoogleSqlAstTest, ParseCacheSizeRejectsLeadingWhitespaceSignsAndOverflow) {
  const size_t default_per_shard =
      GoogleSqlFrontend::ParseCachePerShardLimitForTest(nullptr);
  if (default_per_shard == 0) {
    GTEST_SKIP() << "GoogleSQL frontend unavailable";
  }

  EXPECT_EQ(GoogleSqlFrontend::ParseCachePerShardLimitForTest(""),
            default_per_shard);
  EXPECT_EQ(GoogleSqlFrontend::ParseCachePerShardLimitForTest("-1"),
            default_per_shard);
  EXPECT_EQ(GoogleSqlFrontend::ParseCachePerShardLimitForTest(" -1"),
            default_per_shard);
  EXPECT_EQ(GoogleSqlFrontend::ParseCachePerShardLimitForTest("\t-1"),
            default_per_shard);
  EXPECT_EQ(GoogleSqlFrontend::ParseCachePerShardLimitForTest("+64"),
            default_per_shard);
  EXPECT_EQ(GoogleSqlFrontend::ParseCachePerShardLimitForTest(" 64"),
            default_per_shard);
  EXPECT_EQ(GoogleSqlFrontend::ParseCachePerShardLimitForTest("15"),
            default_per_shard);
  EXPECT_EQ(GoogleSqlFrontend::ParseCachePerShardLimitForTest(
                "99999999999999999999999999999999"),
            default_per_shard);
  EXPECT_EQ(GoogleSqlFrontend::ParseCachePerShardLimitForTest("64"), 4U);
}

TEST(GoogleSqlAstTest, VectorSearchArgumentValidation) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }

  auto visit_sql =
      [](const std::string& sql) -> StatusOr<std::unique_ptr<Statement>> {
    GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(sql);
    if (!parsed.ok) {
      return StatusError(StatusCode::kInvalidArgument, parsed.error);
    }
    ASSIGN_OR_RETURN(std::unique_ptr<GoogleSqlAstNode>, ast,
                     GoogleSqlAstParser::Parse(parsed.ast));
    return GoogleSqlAstVisitor::Visit(*ast, sql);
  };

  auto dup_named = visit_sql(
      "SELECT id FROM VECTOR_SEARCH(TABLE t, 'v', CAST('[1,0]' AS VECTOR(2)), "
      "top_k => 5, top_k => 10)");
  auto dup_alias = visit_sql(
      "SELECT id FROM VECTOR_SEARCH(TABLE t, 'v', query => CAST('[1,0]' AS "
      "VECTOR(2)), query_value => CAST('[0,1]' AS VECTOR(2)))");
  auto dup_pos_named = visit_sql(
      "SELECT id FROM VECTOR_SEARCH(TABLE t, 'v', CAST('[1,0]' AS VECTOR(2)), "
      "5, top_k => 10)");
  auto pos_after_named = visit_sql(
      "SELECT id FROM VECTOR_SEARCH(TABLE t, 'v', query => CAST('[1,0]' AS "
      "VECTOR(2)), 5)");
  auto extra_pos = visit_sql(
      "SELECT id FROM VECTOR_SEARCH(TABLE t, 'v', CAST('[1,0]' AS VECTOR(2)), "
      "5, 32, 99)");

  ASSERT_FALSE(dup_named.HasValue());
  EXPECT_NE(dup_named.GetStatus().GetMessage().find("duplicate"),
            std::string::npos)
      << dup_named.GetStatus().GetMessage();
  ASSERT_FALSE(dup_alias.HasValue());
  EXPECT_NE(dup_alias.GetStatus().GetMessage().find("duplicate"),
            std::string::npos)
      << dup_alias.GetStatus().GetMessage();
  ASSERT_FALSE(dup_pos_named.HasValue());
  EXPECT_NE(dup_pos_named.GetStatus().GetMessage().find("duplicate"),
            std::string::npos)
      << dup_pos_named.GetStatus().GetMessage();
  ASSERT_FALSE(pos_after_named.HasValue());
  EXPECT_NE(pos_after_named.GetStatus().GetMessage().find("positional"),
            std::string::npos)
      << pos_after_named.GetStatus().GetMessage();
  ASSERT_FALSE(extra_pos.HasValue());
  EXPECT_NE(extra_pos.GetStatus().GetMessage().find("position 6"),
            std::string::npos)
      << extra_pos.GetStatus().GetMessage();
}

TEST(GoogleSqlAstTest, LimitAllAcceptedInSelectSetOpAndPipe) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }

  auto parse_select =
      [](const std::string& sql) -> StatusOr<std::unique_ptr<Statement>> {
    GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(sql);
    if (!parsed.ok) {
      return StatusError(StatusCode::kInvalidArgument, parsed.error);
    }
    ASSIGN_OR_RETURN(std::unique_ptr<GoogleSqlAstNode>, ast,
                     GoogleSqlAstParser::Parse(parsed.ast));
    return GoogleSqlAstVisitor::Visit(*ast, sql);
  };

  auto plain = parse_select("SELECT a FROM t LIMIT ALL");
  auto with_offset = parse_select("SELECT a FROM t LIMIT ALL OFFSET 2");
  auto set_op = parse_select("(SELECT 1 UNION ALL SELECT 2) LIMIT ALL");
  auto pipe = parse_select("FROM t |> LIMIT ALL");

  ASSERT_TRUE(plain.HasValue()) << plain.GetStatus().GetMessage();
  const auto& plain_sel = dynamic_cast<const SelectStatement&>(*plain.Value());
  EXPECT_FALSE(plain_sel.HasLimit());

  ASSERT_TRUE(with_offset.HasValue()) << with_offset.GetStatus().GetMessage();
  const auto& offset_sel =
      dynamic_cast<const SelectStatement&>(*with_offset.Value());
  EXPECT_FALSE(offset_sel.HasLimit());
  EXPECT_EQ(offset_sel.Offset(), 2U);

  ASSERT_TRUE(set_op.HasValue()) << set_op.GetStatus().GetMessage();
  const auto& set_sel = dynamic_cast<const SelectStatement&>(*set_op.Value());
  EXPECT_FALSE(set_sel.HasLimit());

  ASSERT_TRUE(pipe.HasValue()) << pipe.GetStatus().GetMessage();
  const auto& pipe_sel = dynamic_cast<const SelectStatement&>(*pipe.Value());
  EXPECT_FALSE(pipe_sel.HasLimit());
}

TEST(GoogleSqlAstTest, OverflowLimitErrorStripsCliBanner) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }

  GoogleSqlParseResult parsed =
      GoogleSqlFrontend::Parse("SELECT 1 LIMIT 18446744073709551616");

  EXPECT_FALSE(parsed.ok);
  EXPECT_FALSE(parsed.error.empty());
  EXPECT_EQ(parsed.error.find("Pass --help"), std::string::npos)
      << parsed.error;
  EXPECT_EQ(parsed.error.find("Usage:"), std::string::npos) << parsed.error;
}

TEST(GoogleSqlAstTest, FetchFirstIgnoresOffsetIdentifierBeforeFetch) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  auto parse_select =
      [](const std::string& sql) -> StatusOr<std::unique_ptr<Statement>> {
    GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(sql);
    if (!parsed.ok) {
      return StatusError(StatusCode::kInvalidArgument, parsed.error);
    }
    ASSIGN_OR_RETURN(std::unique_ptr<GoogleSqlAstNode>, ast,
                     GoogleSqlAstParser::Parse(parsed.ast));
    return GoogleSqlAstVisitor::Visit(*ast, parsed.source_sql);
  };

  auto bare_col = parse_select("SELECT offset FROM t FETCH FIRST 3 ROWS ONLY");
  auto dotted_col =
      parse_select("SELECT t.offset FROM t FETCH FIRST 3 ROWS ONLY");
  auto order_desc = parse_select(
      "SELECT offset FROM t ORDER BY offset DESC FETCH FIRST 3 ROWS ONLY");
  auto with_clause = parse_select(
      "SELECT offset FROM t ORDER BY offset OFFSET 2 ROWS FETCH FIRST 3 ROWS "
      "ONLY");

  ASSERT_TRUE(bare_col.HasValue()) << bare_col.GetStatus().GetMessage();
  const auto& s1 = dynamic_cast<const SelectStatement&>(*bare_col.Value());
  EXPECT_EQ(s1.Limit(), 3U);
  EXPECT_EQ(s1.Offset(), 0U);

  ASSERT_TRUE(dotted_col.HasValue()) << dotted_col.GetStatus().GetMessage();
  const auto& s2 = dynamic_cast<const SelectStatement&>(*dotted_col.Value());
  EXPECT_EQ(s2.Limit(), 3U);
  EXPECT_EQ(s2.Offset(), 0U);

  ASSERT_TRUE(order_desc.HasValue()) << order_desc.GetStatus().GetMessage();
  const auto& s3 = dynamic_cast<const SelectStatement&>(*order_desc.Value());
  EXPECT_EQ(s3.Limit(), 3U);
  EXPECT_EQ(s3.Offset(), 0U);

  ASSERT_TRUE(with_clause.HasValue()) << with_clause.GetStatus().GetMessage();
  const auto& s4 = dynamic_cast<const SelectStatement&>(*with_clause.Value());
  EXPECT_EQ(s4.Limit(), 3U);
  EXPECT_EQ(s4.Offset(), 2U);
}

TEST(GoogleSqlAstTest, EscapedBacktickIdentifierDoesNotBlankFollowingIlike) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const std::string sql =
      "SELECT `a\\`b` FROM t WHERE x ILIKE 'y%' GROUP BY DISTINCT `a\\`b`";

  GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(sql);

  ASSERT_TRUE(parsed.ok) << parsed.error;
  auto ast = GoogleSqlAstParser::Parse(parsed.ast);
  ASSERT_TRUE(ast.HasValue()) << ast.GetStatus().GetMessage();
  auto visited = GoogleSqlAstVisitor::Visit(*ast.Value(), parsed.source_sql);
  ASSERT_TRUE(visited.HasValue()) << visited.GetStatus().GetMessage();
}

TEST(GoogleSqlAstTest, WithTiesIgnoresLimitOffsetInsideTripleQuotedString) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const std::string sql =
      "SELECT '''a\nLimitOffset [0-9]\nb''' AS s FROM t "
      "ORDER BY s FETCH FIRST 1 ROWS WITH TIES";

  GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(sql);

  ASSERT_TRUE(parsed.ok) << parsed.error;
  auto ast = GoogleSqlAstParser::Parse(parsed.ast);
  ASSERT_TRUE(ast.HasValue()) << ast.GetStatus().GetMessage();
  auto visited = GoogleSqlAstVisitor::Visit(*ast.Value(), parsed.source_sql);
  ASSERT_TRUE(visited.HasValue()) << visited.GetStatus().GetMessage();
  const auto& select = dynamic_cast<const SelectStatement&>(*visited.Value());
  EXPECT_TRUE(select.WithTies());
  EXPECT_EQ(select.Limit(), 1U);
  ASSERT_EQ(select.SelectList().size(), 1U);
  ASSERT_EQ(select.SelectList()[0].expression->Type(), TypeTag::kConstantValue);
  EXPECT_EQ(select.SelectList()[0].expression->AsConstantValue().GetValue(),
            Value("a\nLimitOffset [0-9]\nb"));
}

TEST(GoogleSqlAstTest, SafeAnalyticFunctionStripsPrefixAndWrapsNullIfError) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const std::string sql =
      "SELECT SAFE.SUM(v) OVER (ORDER BY id), "
      "SAFE.MEDIAN(v) OVER (ORDER BY id), "
      "SAFE.IS_FIRST(0) OVER (ORDER BY id) FROM t";

  GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(sql);

  ASSERT_TRUE(parsed.ok) << parsed.error;
  auto ast = GoogleSqlAstParser::Parse(parsed.ast);
  ASSERT_TRUE(ast.HasValue()) << ast.GetStatus().GetMessage();
  auto visited = GoogleSqlAstVisitor::Visit(*ast.Value(), parsed.source_sql);
  ASSERT_TRUE(visited.HasValue()) << visited.GetStatus().GetMessage();
  const auto& select = dynamic_cast<const SelectStatement&>(*visited.Value());
  ASSERT_EQ(select.SelectList().size(), 3U);

  const std::array<std::string_view, 3> expected_fns = {
      "SUM", "PERCENTILE_CONT", "IS_FIRST"};
  for (size_t i = 0; i < expected_fns.size(); ++i) {
    const Expression& expr = select.SelectList()[i].expression;
    ASSERT_EQ(expr->Type(), TypeTag::kFunctionCallExp) << "index=" << i;
    const auto& fn = expr->AsFunctionCallExpression();
    EXPECT_EQ(fn.FuncName(), "nulliferror");
    ASSERT_EQ(fn.Args().size(), 1U);
    ASSERT_EQ(fn.Args()[0]->Type(), TypeTag::kWindowFunctionExp);
    EXPECT_EQ(fn.Args()[0]->AsWindowFunctionCallExpression().function,
              expected_fns[i]);
  }
}

TEST(GoogleSqlAstTest, NotEnforcedPrimaryKeyAndForeignKeyAreDeclarative) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  auto parse_create =
      [](const std::string& sql) -> StatusOr<std::unique_ptr<Statement>> {
    GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(sql);
    if (!parsed.ok) {
      return StatusError(StatusCode::kInvalidArgument, parsed.error);
    }
    ASSIGN_OR_RETURN(std::unique_ptr<GoogleSqlAstNode>, ast,
                     GoogleSqlAstParser::Parse(parsed.ast));
    return GoogleSqlAstVisitor::Visit(*ast, parsed.source_sql);
  };

  auto col_pk =
      parse_create("CREATE TABLE t1 (k INT64 PRIMARY KEY NOT ENFORCED)");
  auto col_fk =
      parse_create("CREATE TABLE c1 (pid INT64 REFERENCES p(id) NOT ENFORCED)");
  auto tbl_fk = parse_create(
      "CREATE TABLE c2 (pid INT64, FOREIGN KEY (pid) REFERENCES p(id) NOT "
      "ENFORCED)");

  ASSERT_TRUE(col_pk.HasValue()) << col_pk.GetStatus().GetMessage();
  const auto& pk_stmt =
      dynamic_cast<const CreateTableStatement&>(*col_pk.Value());
  ASSERT_EQ(pk_stmt.Columns().size(), 1U);
  EXPECT_EQ(pk_stmt.Columns()[0].GetConstraint().ctype, Constraint::kNothing);

  ASSERT_TRUE(col_fk.HasValue()) << col_fk.GetStatus().GetMessage();
  const auto& cfk_stmt =
      dynamic_cast<const CreateTableStatement&>(*col_fk.Value());
  EXPECT_TRUE(cfk_stmt.ForeignKeys().empty());
  ASSERT_EQ(cfk_stmt.Columns().size(), 1U);
  EXPECT_EQ(cfk_stmt.Columns()[0].GetConstraint().ctype, Constraint::kNothing);

  ASSERT_TRUE(tbl_fk.HasValue()) << tbl_fk.GetStatus().GetMessage();
  const auto& tfk_stmt =
      dynamic_cast<const CreateTableStatement&>(*tbl_fk.Value());
  EXPECT_TRUE(tfk_stmt.ForeignKeys().empty());
}

TEST(GoogleSqlAstTest, DollarInIdentifierBoundaryConsistentInFetchAndTemplate) {
  const SqlTemplate tpl =
      ExtractSqlTemplate("SELECT $tag$hello$tag$, INTERVAL 5 DAY + 1");

  EXPECT_TRUE(tpl.templatable);
  ASSERT_EQ(tpl.parameters.size(), 2U);
  EXPECT_EQ(tpl.parameters[0], Value("hello"));
  EXPECT_EQ(tpl.parameters[1], Value(int64_t{1}));

  // `$` is part of an identifier boundary in template scanning: `INTERVAL$x 5`
  // must NOT match the `INTERVAL` keyword, so `5` is extracted as a parameter.
  const SqlTemplate dollar_ident = ExtractSqlTemplate("SELECT INTERVAL$x, 5");
  ASSERT_EQ(dollar_ident.parameters.size(), 1U);
  EXPECT_EQ(dollar_ident.parameters[0], Value(int64_t{5}));

  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "GoogleSQL frontend unavailable for FETCH rewrite";
  }
  // `a$offset` must not be mistaken for an OFFSET clause before FETCH FIRST;
  // the frontend rewrites FETCH FIRST to LIMIT 2 without truncating at
  // `offset`.
  GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(
      "SELECT a$offset FROM t FETCH FIRST 2 ROWS ONLY");
  EXPECT_FALSE(parsed.ok);
  EXPECT_NE(parsed.error.find("LIMIT 2"), std::string::npos) << parsed.error;
}

TEST(GoogleSqlAstTest, SqlTemplateKeywordScanIsAsciiCaseInsensitive) {
  const SqlTemplate c_tpl = ExtractSqlTemplate("SELECT interval 5 DAY + 1");

  ASSERT_EQ(c_tpl.parameters.size(), 1U);
  EXPECT_EQ(c_tpl.parameters[0], Value(int64_t{1}));
  EXPECT_EQ(c_tpl.fingerprint, "SELECT interval 5 DAY + 0");

  if (const ScopedTestLocale turkish("tr_TR.UTF-8"); turkish.Active()) {
    const SqlTemplate tr_tpl = ExtractSqlTemplate("SELECT interval 5 DAY + 1");

    EXPECT_EQ(tr_tpl.fingerprint, c_tpl.fingerprint);
    EXPECT_EQ(tr_tpl.parameters, c_tpl.parameters);
  }
}

#ifndef _WIN32
TEST(GoogleSqlAstTest, ParseSucceedsUnderSigChldIgnored) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const auto prev_handler = std::signal(SIGCHLD, SIG_IGN);
  ASSERT_NE(prev_handler, SIG_ERR);
  const ScopeExit restore_handler(
      [&] { EXPECT_NE(std::signal(SIGCHLD, prev_handler), SIG_ERR); });

  // Disable zygote so this exercises the direct spawn + reap loop.
  ScopedEnvVar disable_auto("TINYLAMB_DISABLE_AUTO_ZYGOTE", "1");
  ScopedEnvVar disable_socket("TINYLAMB_GOOGLESQL_ZYGOTE_SOCK", nullptr);

  GoogleSqlParseResult parsed =
      GoogleSqlFrontend::Parse("SELECT 1234567 AS sigchld_reap_test");

  EXPECT_TRUE(parsed.ok) << parsed.error;
}
#endif

TEST(GoogleSqlAstTest, PipeLimitWithTiesPreservesWithTiesAndOrderBy) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }

  GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(
      "SELECT x FROM t |> ORDER BY x |> LIMIT 2 WITH TIES");
  ASSERT_TRUE(parsed.ok) << parsed.error;
  auto ast = GoogleSqlAstParser::Parse(parsed.ast);
  ASSERT_TRUE(ast.HasValue()) << ast.GetStatus().GetMessage();

  auto visited = GoogleSqlAstVisitor::Visit(*ast.Value(), parsed.source_sql);

  ASSERT_TRUE(visited.HasValue()) << visited.GetStatus().GetMessage();
  const auto& select = dynamic_cast<const SelectStatement&>(*visited.Value());
  EXPECT_TRUE(select.HasLimit());
  EXPECT_EQ(select.Limit(), 2U);
  EXPECT_TRUE(select.WithTies());
  EXPECT_FALSE(select.OrderBy().empty());
}

TEST(GoogleSqlAstTest, ScalarUdfPreservesDefiningSourceForHavingMin) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const uint64_t prev_scope = ast_visitor_detail::UdfSessionScope();
  constexpr uint64_t kScope = 39811;
  ast_visitor_detail::SetUdfSessionScope(kScope);
  const ScopeExit restore_scope([&] {
    ast_visitor_detail::PurgeUdfSessionDefinitions(kScope);
    ast_visitor_detail::SetUdfSessionScope(prev_scope);
  });

  GoogleSqlParseResult def_parsed = GoogleSqlFrontend::Parse(
      "CREATE FUNCTION f_39811(x INT64) AS (SUM(x HAVING MIN 10))");
  ASSERT_TRUE(def_parsed.ok) << def_parsed.error;
  auto def_ast = GoogleSqlAstParser::Parse(def_parsed.ast);
  ASSERT_TRUE(def_ast.HasValue()) << def_ast.GetStatus().GetMessage();
  auto def_stmt =
      GoogleSqlAstVisitor::Visit(*def_ast.Value(), def_parsed.source_sql);
  ASSERT_TRUE(def_stmt.HasValue()) << def_stmt.GetStatus().GetMessage();
  const auto& create_obj =
      dynamic_cast<const CreateObjectStatement&>(*def_stmt.Value());
  ASSERT_EQ(create_obj.RunSideEffect(), Status::kSuccess);

  GoogleSqlParseResult call_parsed =
      GoogleSqlFrontend::Parse("SELECT f_39811(v) FROM t");
  ASSERT_TRUE(call_parsed.ok) << call_parsed.error;
  auto call_ast = GoogleSqlAstParser::Parse(call_parsed.ast);
  ASSERT_TRUE(call_ast.HasValue()) << call_ast.GetStatus().GetMessage();
  auto call_stmt =
      GoogleSqlAstVisitor::Visit(*call_ast.Value(), call_parsed.source_sql);

  ASSERT_TRUE(call_stmt.HasValue()) << call_stmt.GetStatus().GetMessage();
  const auto& select = dynamic_cast<const SelectStatement&>(*call_stmt.Value());
  ASSERT_EQ(select.SelectList().size(), 1U);
  ASSERT_EQ(select.SelectList()[0].expression->Type(), TypeTag::kAggregateExp);
  EXPECT_EQ(select.SelectList()[0].expression->AsAggregateExpression().Having(),
            AggregateHavingModifier::kMin);
}

TEST(GoogleSqlAstTest, CreateViewPreservesDistinctOnAndFetchWithTies) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  auto parse_and_visit =
      [](const std::string& sql) -> StatusOr<std::unique_ptr<Statement>> {
    GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(sql);
    if (!parsed.ok) {
      return StatusError(StatusCode::kInvalidArgument, parsed.error);
    }
    ASSIGN_OR_RETURN(std::unique_ptr<GoogleSqlAstNode>, ast,
                     GoogleSqlAstParser::Parse(parsed.ast));
    return GoogleSqlAstVisitor::Visit(*ast, parsed.source_sql);
  };

  auto view_don = parse_and_visit(
      "CREATE VIEW v_don_40037 AS "
      "SELECT DISTINCT ON (a) a, b FROM t ORDER BY a, b DESC");
  ASSERT_TRUE(view_don.HasValue()) << view_don.GetStatus().GetMessage();
  const auto& don_stmt =
      dynamic_cast<const CreateViewStatement&>(*view_don.Value());
  auto reparsed_don = parse_and_visit(don_stmt.QueryText());

  ASSERT_TRUE(reparsed_don.HasValue()) << reparsed_don.GetStatus().GetMessage();
  const auto& don_select =
      dynamic_cast<const SelectStatement&>(*reparsed_don.Value());
  EXPECT_TRUE(don_select.HasDistinctOn());
  EXPECT_EQ(don_select.DistinctOn().size(), 1U);

  auto view_ties = parse_and_visit(
      "CREATE VIEW v_ties_40037 AS "
      "SELECT a, b FROM t ORDER BY a FETCH FIRST 3 ROWS WITH TIES");
  ASSERT_TRUE(view_ties.HasValue()) << view_ties.GetStatus().GetMessage();
  const auto& ties_stmt =
      dynamic_cast<const CreateViewStatement&>(*view_ties.Value());
  auto reparsed_ties = parse_and_visit(ties_stmt.QueryText());

  ASSERT_TRUE(reparsed_ties.HasValue())
      << reparsed_ties.GetStatus().GetMessage();
  const auto& ties_select =
      dynamic_cast<const SelectStatement&>(*reparsed_ties.Value());
  EXPECT_TRUE(ties_select.HasLimit());
  EXPECT_EQ(ties_select.Limit(), 3U);
  EXPECT_TRUE(ties_select.WithTies());
}

TEST(GoogleSqlAstTest, PersistentViewRejectsSafePrefixedSessionUdfCapture) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const uint64_t prev_scope = ast_visitor_detail::UdfSessionScope();
  constexpr uint64_t kScope = 40092;
  ast_visitor_detail::SetUdfSessionScope(kScope);
  const ScopeExit restore_scope([&] {
    ast_visitor_detail::PurgeUdfSessionDefinitions(kScope);
    ast_visitor_detail::SetUdfSessionScope(prev_scope);
  });

  auto register_udf = [](const std::string& ddl) {
    GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(ddl);
    ASSERT_TRUE(parsed.ok) << parsed.error;
    auto ast = GoogleSqlAstParser::Parse(parsed.ast);
    ASSERT_TRUE(ast.HasValue()) << ast.GetStatus().GetMessage();
    auto stmt = GoogleSqlAstVisitor::Visit(*ast.Value(), parsed.source_sql);
    ASSERT_TRUE(stmt.HasValue()) << stmt.GetStatus().GetMessage();
    ASSERT_EQ(dynamic_cast<const CreateObjectStatement&>(*stmt.Value())
                  .RunSideEffect(),
              Status::kSuccess);
  };
  register_udf("CREATE TEMP FUNCTION shoutmast(s STRING) AS (UPPER(s))");
  register_udf("CREATE TEMP FUNCTION ucase(s STRING) AS (LOWER(s))");

  GoogleSqlParseResult safe_call =
      GoogleSqlFrontend::Parse("SELECT SAFE.shoutmast(s) AS x FROM names");
  ASSERT_TRUE(safe_call.ok) << safe_call.error;
  auto safe_ast = GoogleSqlAstParser::Parse(safe_call.ast);
  ASSERT_TRUE(safe_ast.HasValue()) << safe_ast.GetStatus().GetMessage();
  const auto safe_hit =
      ast_visitor_detail::FirstSessionLocalUdfReference(*safe_ast.Value());

  ASSERT_TRUE(safe_hit.has_value());
  EXPECT_EQ(*safe_hit, "shoutmast");

  GoogleSqlParseResult safe_builtin =
      GoogleSqlFrontend::Parse("SELECT SAFE.ucase(s) AS x FROM names");
  ASSERT_TRUE(safe_builtin.ok) << safe_builtin.error;
  auto builtin_ast = GoogleSqlAstParser::Parse(safe_builtin.ast);
  ASSERT_TRUE(builtin_ast.HasValue()) << builtin_ast.GetStatus().GetMessage();

  EXPECT_FALSE(
      ast_visitor_detail::FirstSessionLocalUdfReference(*builtin_ast.Value())
          .has_value());
}

TEST(GoogleSqlAstTest, PersistentViewRejectsNonLambdaArrayTransformUdfCapture) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const uint64_t prev_scope = ast_visitor_detail::UdfSessionScope();
  constexpr uint64_t kScope = 40115;
  ast_visitor_detail::SetUdfSessionScope(kScope);
  const ScopeExit restore_scope([&] {
    ast_visitor_detail::PurgeUdfSessionDefinitions(kScope);
    ast_visitor_detail::SetUdfSessionScope(prev_scope);
  });

  auto register_udf = [](const std::string& ddl) {
    GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(ddl);
    ASSERT_TRUE(parsed.ok) << parsed.error;
    auto ast = GoogleSqlAstParser::Parse(parsed.ast);
    ASSERT_TRUE(ast.HasValue()) << ast.GetStatus().GetMessage();
    auto stmt = GoogleSqlAstVisitor::Visit(*ast.Value(), parsed.source_sql);
    ASSERT_TRUE(stmt.HasValue()) << stmt.GetStatus().GetMessage();
    ASSERT_EQ(dynamic_cast<const CreateObjectStatement&>(*stmt.Value())
                  .RunSideEffect(),
              Status::kSuccess);
  };
  register_udf("CREATE TEMP FUNCTION array_transform(x INT64) AS (x + 1)");
  register_udf("CREATE TEMP FUNCTION array_filter(x INT64) AS (x + 2)");
  register_udf("CREATE TEMP FUNCTION array_includes(x INT64) AS (x > 0)");

  auto check_capture =
      [](const std::string& sql) -> std::optional<std::string> {
    GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(sql);
    EXPECT_TRUE(parsed.ok) << parsed.error;
    auto ast = GoogleSqlAstParser::Parse(parsed.ast);
    EXPECT_TRUE(ast.HasValue()) << ast.GetStatus().GetMessage();
    return ast_visitor_detail::FirstSessionLocalUdfReference(*ast.Value());
  };

  EXPECT_EQ(check_capture("SELECT array_transform(v) AS m FROM t"),
            std::optional<std::string>("array_transform"));
  EXPECT_EQ(check_capture("SELECT array_filter(v) AS m FROM t"),
            std::optional<std::string>("array_filter"));
  EXPECT_EQ(check_capture("SELECT array_includes(v) AS m FROM t"),
            std::optional<std::string>("array_includes"));
  EXPECT_EQ(check_capture("SELECT array_transform(arr, x -> x + 1) FROM t"),
            std::nullopt);
}

TEST(GoogleSqlAstTest, NestedLimitWithTiesAttachesToInnerSelectOnly) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }

  GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(
      "SELECT * FROM (SELECT a, b FROM t ORDER BY b LIMIT 1 WITH TIES) "
      "ORDER BY a LIMIT 5");
  ASSERT_TRUE(parsed.ok) << parsed.error;
  auto ast = GoogleSqlAstParser::Parse(parsed.ast);
  ASSERT_TRUE(ast.HasValue()) << ast.GetStatus().GetMessage();

  auto visited = GoogleSqlAstVisitor::Visit(*ast.Value(), parsed.source_sql);

  ASSERT_TRUE(visited.HasValue()) << visited.GetStatus().GetMessage();
  const auto& outer = dynamic_cast<const SelectStatement&>(*visited.Value());
  EXPECT_TRUE(outer.HasLimit());
  EXPECT_EQ(outer.Limit(), 5U);
  EXPECT_FALSE(outer.WithTies());
  ASSERT_EQ(outer.Sources().size(), 1U);
  ASSERT_NE(outer.Sources()[0].query, nullptr);
  EXPECT_TRUE(outer.Sources()[0].query->HasLimit());
  EXPECT_EQ(outer.Sources()[0].query->Limit(), 1U);
  EXPECT_TRUE(outer.Sources()[0].query->WithTies());
}

TEST(GoogleSqlAstTest, ConcatBooleanPredicatePreservesNull) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }

  GoogleSqlParseResult parsed =
      GoogleSqlFrontend::Parse("SELECT CONCAT(a > 5, '!'), (a > 5) || '!'");
  ASSERT_TRUE(parsed.ok) << parsed.error;
  auto ast = GoogleSqlAstParser::Parse(parsed.ast);
  ASSERT_TRUE(ast.HasValue()) << ast.GetStatus().GetMessage();
  auto visited = GoogleSqlAstVisitor::Visit(*ast.Value(), parsed.source_sql);
  ASSERT_TRUE(visited.HasValue()) << visited.GetStatus().GetMessage();
  const auto& select = dynamic_cast<const SelectStatement&>(*visited.Value());
  ASSERT_EQ(select.SelectList().size(), 2U);
  Schema schema("t", {Column("a", ValueType::kInt64)});

  const Value null_concat =
      select.SelectList()[0].expression->Evaluate(Row({Value()}), schema);
  const Value null_pipe =
      select.SelectList()[1].expression->Evaluate(Row({Value()}), schema);
  const Value true_concat = select.SelectList()[0].expression->Evaluate(
      Row({Value(int64_t{10})}), schema);
  const Value false_concat = select.SelectList()[0].expression->Evaluate(
      Row({Value(int64_t{3})}), schema);

  EXPECT_TRUE(null_concat.IsNull());
  EXPECT_TRUE(null_pipe.IsNull());
  EXPECT_EQ(true_concat, Value("true!"));
  EXPECT_EQ(false_concat, Value("false!"));
}

TEST(GoogleSqlAstTest, QuantifiedUnnestChecksProjectedAlias) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }

  auto visit_where_expr = [](const std::string& sql) -> Expression {
    GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(sql);
    EXPECT_TRUE(parsed.ok) << parsed.error;
    auto ast = GoogleSqlAstParser::Parse(parsed.ast);
    EXPECT_TRUE(ast.HasValue()) << ast.GetStatus().GetMessage();
    auto visited = GoogleSqlAstVisitor::Visit(*ast.Value(), parsed.source_sql);
    EXPECT_TRUE(visited.HasValue()) << visited.GetStatus().GetMessage();
    return dynamic_cast<const SelectStatement&>(*visited.Value())
        .WhereClause();
  };

  Expression alias_match = visit_where_expr(
      "SELECT a FROM t WHERE a > ANY (SELECT x FROM UNNEST(arr) AS x)");
  Expression const_proj = visit_where_expr(
      "SELECT a FROM t WHERE a > ANY (SELECT 1 FROM UNNEST(arr) AS x)");
  Expression outer_proj = visit_where_expr(
      "SELECT a FROM t WHERE a > ANY (SELECT b FROM UNNEST(arr) AS x)");

  ASSERT_NE(alias_match, nullptr);
  EXPECT_EQ(alias_match->Type(), TypeTag::kFunctionCallExp);
  EXPECT_EQ(alias_match->AsFunctionCallExpression().FuncName(),
            "__quantified__");
  ASSERT_NE(const_proj, nullptr);
  EXPECT_EQ(const_proj->Type(), TypeTag::kQueryExp);
  ASSERT_NE(outer_proj, nullptr);
  EXPECT_EQ(outer_proj->Type(), TypeTag::kQueryExp);
}

TEST(GoogleSqlAstTest, TableSampleIgnoresHashLineComments) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }

  GoogleSqlParseResult ok_parsed = GoogleSqlFrontend::Parse(
      "SELECT * FROM t TABLESAMPLE RESERVOIR (5 # PERCENT\n ROWS)");
  ASSERT_TRUE(ok_parsed.ok) << ok_parsed.error;
  auto ok_ast = GoogleSqlAstParser::Parse(ok_parsed.ast);
  ASSERT_TRUE(ok_ast.HasValue()) << ok_ast.GetStatus().GetMessage();
  GoogleSqlParseResult bad_parsed = GoogleSqlFrontend::Parse(
      "SELECT * FROM t TABLESAMPLE BERNOULLI (5 # PERCENT\n ROWS)");
  ASSERT_TRUE(bad_parsed.ok) << bad_parsed.error;
  auto bad_ast = GoogleSqlAstParser::Parse(bad_parsed.ast);
  ASSERT_TRUE(bad_ast.HasValue()) << bad_ast.GetStatus().GetMessage();

  auto ok_visited =
      GoogleSqlAstVisitor::Visit(*ok_ast.Value(), ok_parsed.source_sql);
  auto bad_visited =
      GoogleSqlAstVisitor::Visit(*bad_ast.Value(), bad_parsed.source_sql);

  ASSERT_TRUE(ok_visited.HasValue()) << ok_visited.GetStatus().GetMessage();
  const auto& select =
      dynamic_cast<const SelectStatement&>(*ok_visited.Value());
  ASSERT_EQ(select.Sources().size(), 1U);
  ASSERT_TRUE(select.Sources()[0].sample.has_value());
  EXPECT_EQ(select.Sources()[0].sample->unit, TableSampleUnit::kRows);
  EXPECT_FALSE(bad_visited.HasValue());
}

TEST(GoogleSqlAstTest, CreateIndexHeaderNonNestingBlockComment) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }

  GoogleSqlParseResult parsed = GoogleSqlFrontend::Parse(
      "CREATE /* /* */ INDEX IF NOT EXISTS idx ON t (a)");
  ASSERT_TRUE(parsed.ok) << parsed.error;
  auto ast = GoogleSqlAstParser::Parse(parsed.ast);
  ASSERT_TRUE(ast.HasValue()) << ast.GetStatus().GetMessage();

  auto visited = GoogleSqlAstVisitor::Visit(*ast.Value(), parsed.source_sql);

  ASSERT_TRUE(visited.HasValue()) << visited.GetStatus().GetMessage();
  const auto& stmt =
      dynamic_cast<const CreateIndexStatement&>(*visited.Value());
  EXPECT_EQ(stmt.Name(), "idx");
  EXPECT_TRUE(stmt.IfNotExists());
}

}  // namespace tinylamb
