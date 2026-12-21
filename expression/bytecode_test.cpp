/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/bytecode.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "common/constants.hpp"
#include "common/platform/process.hpp"
#include "common/platform/time_zone.hpp"
#include "common/test_util.hpp"
#include "common/value_type.hpp"
#include "expression/data_chunk.hpp"
#include "expression/expression.hpp"
#include "expression/jit.hpp"
#include "expression/parameter_slot.hpp"
#include "gtest/gtest.h"
#include "type/collation.hpp"
#include "type/date.hpp"
#include "type/interval.hpp"
#include "type/value.hpp"

namespace tinylamb {

TEST(BytecodeTest, JoinedSlotsUseSeparateRowsAndRejectMissingValues) {
  const Schema schema(
      "s", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const auto expr = BinaryExpressionExp(
      ColumnValueExp("a"), BinaryOperation::kEquals,
      BinaryExpressionExp(ColumnValueExp("b"), BinaryOperation::kAdd,
                          ConstantValueExp(Value(7))));
  const auto program = BytecodeCompiler::Compile(expr, schema);
  ASSERT_TRUE(program);
  const Row left({Value(9)});
  using Result = BytecodeProgram::FastEval;
  Value result;
  Status error;

  for (const Value& v : {Value(2), Value(3), Value()}) {
    const Row right({v});
    ASSERT_EQ(program->TryEvaluateRowFast(left, &result, &error, &right),
              Result::kDone);
    EXPECT_EQ(result, expr->Evaluate(left + right, schema));
  }
  for (const Row& right : {Row(), Row({Value(-1).WithUnsigned()})}) {
    EXPECT_EQ(program->TryEvaluateRowFast(left, &result, &error, &right),
              Result::kUnsupported);
  }
}

TEST(BytecodeTest, JoinedChunkPredicateFollowsSelectionsAndDefersOverflow) {
  const Schema a("a", {Column("x", ValueType::kInt64)});
  const Schema b("b", {Column("y", ValueType::kInt64),
                       Column("payload", ValueType::kVarChar)});
  const auto expr = BinaryExpressionExp(
      ColumnValueExp("a.x"), BinaryOperation::kEquals,
      BinaryExpressionExp(ColumnValueExp("b.y"), BinaryOperation::kAdd,
                          ConstantValueExp(Value(7))));
  auto program = BytecodeCompiler::Compile(expr, a + b,
                                           BytecodeCompiler::Context::kFilter);
  ASSERT_TRUE(program);
  DataChunk left(a), right(b);
  left.Append(Row({Value(1)}));
  left.Append(Row({Value(9)}));
  left.SetSelection(std::array<uint32_t, 2>{1, 0});
  for (const Value& v : {Value(2), Value(), Value(INT64_MAX)}) {
    right.Append(Row({v, Value(std::string(500, 'x'))}));
  }
  right.SetSelection(std::array<uint32_t, 4>{1, 0, 2, 0});

  EXPECT_EQ(program->TryMatchPair(left, 0, right, 0), false);
  EXPECT_EQ(program->TryMatchPair(left, 0, right, 1), true);
  EXPECT_EQ(program->TryMatchPair(left, 1, right, 1), false);
  EXPECT_FALSE(program->TryMatchPair(left, 0, right, 2).has_value());
  EXPECT_EQ(program->TryMatchPair(left, 0, right, 3), true);
  EXPECT_FALSE(program->TryMatchPair(left, 2, right, 0).has_value());
  EXPECT_FALSE(program->TryMatchPair(left, 0, right, 4).has_value());
}

TEST(BytecodeTest, LogicalSelectionMatchesAstForConstantAndRowFallback) {
  const Schema schema(
      "t", {Column("v", ValueType::kDouble), Column("c", ValueType::kDouble),
            Column("u", ValueType::kInt64)});
  std::vector<ColumnVector> cols(3);
  cols[0].Append(Value(2.5));
  cols[0].Append(Value());
  cols[0].Append(Value(3.5));
  cols[1].SetConstant(Value(10.0), 3);
  for (int x : {1, 2, 3}) cols[2].Append(Value(x).WithUnsigned());
  DataChunk src;
  src.AdoptColumns(std::move(cols), 3);
  src.SetSelection(std::array<uint32_t, 5>{2, 1, 2, 0, 2});

  for (const auto& expr :
       {BinaryExpressionExp(ColumnValueExp("v"), BinaryOperation::kAdd,
                            ColumnValueExp("c")),
        ColumnValueExp("u")}) {
    auto program = BytecodeCompiler::Compile(expr, schema);
    ASSERT_TRUE(program.has_value());

    auto result = program->TryEvaluateBatch(src);

    ASSERT_TRUE(result.HasValue());
    ASSERT_EQ(result.Value().Size(), src.Size());
    EXPECT_TRUE(src.ColumnAt(1).IsConstant());
    for (size_t i = 0; i < src.Size(); ++i) {
      auto expected = expr->TryEvaluate(src.RowAt(i), schema);
      ASSERT_TRUE(expected.HasValue());
      EXPECT_EQ(result.Value().ValueAt(i), expected.Value());
      EXPECT_EQ(result.Value().ValueAt(i).IsUnsigned(),
                expected.Value().IsUnsigned());
    }
  }
}

TEST(BytecodeTest, StringSetBoundsProbesAndArenaReads) {
  StringSetSpec set;
  set.arena = "ab";
  set.table.push_back({StringSetSpec::HashView("ab"), 0, 2});

  EXPECT_TRUE(set.Contains("ab"));
  EXPECT_FALSE(set.Contains("zz"));

  set.table[0].offset = 1;
  EXPECT_FALSE(set.Contains("ab"));
  set.table[0].offset = 12345;
  EXPECT_FALSE(set.Contains("ab"));
  set.mask = 7;
  EXPECT_FALSE(set.Contains("ab"));
}

TEST(BytecodeTest, IsTrueAndFalseRejectNonBooleanIntegerValues) {
  const Schema schema("input", {Column("x", ValueType::kInt64)});
  for (const auto op : {UnaryOperation::kIsTrue, UnaryOperation::kIsNotTrue,
                        UnaryOperation::kIsFalse, UnaryOperation::kIsNotFalse,
                        UnaryOperation::kNot}) {
    const auto expression = UnaryExpressionExp(ColumnValueExp("x"), op);
    const auto program = BytecodeCompiler::Compile(expression, schema);
    if (!program.has_value()) {
      ADD_FAILURE() << "expected optional value";
      return;
    }
    for (const Value& value :
         {Value(), Value(0), Value(1), Value(-1), Value(2)}) {
      const Row row({value});
      DataChunk input(schema);
      input.Append(row);
      const auto expected = expression->TryEvaluate(row, schema);
      const auto actual = program->TryEvaluateBatch(input);
      EXPECT_EQ(actual.GetStatus(), expected.GetStatus());
      if (expected.HasValue() && actual.HasValue()) {
        EXPECT_EQ(actual.Value().ValueAt(0), expected.Value());
      }
    }
  }
}

TEST(BytecodeTest, AuditBatchProjectionPreservesUnsignedValuesAfterNull) {
  Column column("u", ValueType::kInt64);
  column.SetUnsigned(true);
  const Schema schema("input", {column});
  DataChunk input(schema);
  input.Append(Row({Value()}));
  input.Append(Row({Value(-1).WithUnsigned()}));
  const auto expression = ColumnValueExp("u");
  const auto program = BytecodeCompiler::Compile(expression, schema);
  if (!program.has_value()) {
    ADD_FAILURE() << "expected optional value";
    return;
  }
  if (!program) {
    return;
  }
  const auto output = program->TryEvaluateBatch(input);
  ASSERT_TRUE(output.HasValue());
  EXPECT_TRUE(output.Value().ValueAt(0).IsNull());
  EXPECT_TRUE(output.Value().ValueAt(1).IsUnsigned());
  EXPECT_EQ(output.Value().ValueAt(1), Value(-1).WithUnsigned());

  // The columnar fast path must decline unsigned operands (P668): FastSlot
  // cannot carry the unsigned tag, so a regression that starts taking the
  // fast path here would silently hand back signed INT64 bits. Mirror the
  // batch above with a non-uniform column view (NULL followed by the
  // unsigned value) and pin that it reports kUnsupported with an untouched
  // sink instead of producing a lossy result.
  const std::vector<Value> values{Value(), Value(-1).WithUnsigned()};
  const BytecodeColumnView view{.type = ValueType::kInt64,
                                .is_unsigned = true,
                                .is_uniform = false,
                                .fallback = values.data()};
  const std::vector<BytecodeColumnView> cols{view};
  std::vector<int64_t> ints;
  BytecodeColumnSink sink;
  sink.ints = &ints;
  Status error;
  EXPECT_EQ(program->TryEvaluateColumnarBatch(cols, nullptr, values.size(),
                                              &sink, &error),
            BytecodeProgram::FastEval::kUnsupported);
  EXPECT_TRUE(ints.empty());
}

// T4800: FastSlot cannot carry Value's unsigned tag, so an unsigned input
// must never take the fast VM's signed semantics. The loader rejects
// unsigned values (kUnsupported -> canonical VM / AST) and the pure-
// projection fast path hands back the raw Value keeping the tag.
TEST(BytecodeTest, UnsignedInputsNeverTakeSignedFastMath) {
  const Schema schema("input", {Column("u", ValueType::kInt64)});
  const Row row({Value(-1).WithUnsigned()});
  const std::vector<std::pair<std::string, Expression>> cases{
      {"u", ColumnValueExp("u")},
      {"u + 0", BinaryExpressionExp(ColumnValueExp("u"), BinaryOperation::kAdd,
                                    ConstantValueExp(Value(int64_t{0})))},
      {"u > 1",
       BinaryExpressionExp(ColumnValueExp("u"), BinaryOperation::kGreaterThan,
                           ConstantValueExp(Value(int64_t{1})))},
      {"-u", UnaryExpressionExp(ColumnValueExp("u"), UnaryOperation::kMinus)},
  };
  for (const auto& [name, expression] : cases) {
    const auto program = BytecodeCompiler::Compile(expression, schema);
    if (!program.has_value()) {
      ADD_FAILURE() << name;
      return;
    }
    const auto expected = expression->TryEvaluate(row, schema);
    const auto actual = program->TryEvaluateRow(
        row);  // NOLINT(bugprone-unchecked-optional-access)
    ASSERT_EQ(actual.HasValue(), expected.HasValue()) << name;
    if (expected.HasValue()) {
      EXPECT_EQ(actual.Value().IsNull(), expected.Value().IsNull()) << name;
      EXPECT_EQ(actual.Value().IsUnsigned(), expected.Value().IsUnsigned())
          << name;
      EXPECT_EQ(actual.Value(), expected.Value()) << name;
    } else {
      EXPECT_EQ(actual.GetStatus(), expected.GetStatus()) << name;
    }
    Value fast_value;
    Status fast_error;
    const auto fast = program->TryEvaluateRowFast(
        row, &fast_value,
        &fast_error);  // NOLINT(bugprone-unchecked-optional-access)
    if (fast == BytecodeProgram::FastEval::kDone && expected.HasValue()) {
      // A kDone result over an unsigned operand must still be unsigned;
      // signed bits without the tag is exactly the T4800 divergence.
      EXPECT_TRUE(fast_value.IsUnsigned() || fast_value.IsNull()) << name;
    }
  }
}

TEST(BytecodeTest, ByteLengthMatchesAstForStringsAndDynamicDomains) {
  // GoogleSQL: BYTE_LENGTH/OCTET_LENGTH count raw bytes (kByteLength) while
  // LENGTH/CHAR_LENGTH/CHARACTER_LENGTH count Unicode code points
  // (kCharLength) -- LENGTH is a CHAR_LENGTH synonym, not a byte count. The
  // opcode pin below keeps the two families distinct; a multibyte value in
  // `values` (e.g. "é東京") makes them disagree, so both are exercised here.
  const Schema schema("input", {Column("v", ValueType::kVarChar)});
  const std::vector<Value> values{Value(),
                                  Value(""),
                                  Value("é東京"),
                                  Value(std::string("a\0b", 3)),
                                  Value("collated").WithCollation(2),
                                  Value(-123),
                                  Value(-1).WithUnsigned(),
                                  Value(1.25),
                                  Value::DateFromDays(-10),
                                  Value::Array({Value(1), Value()}, "INT64")};
  for (const std::string name :
       {"byte_length", "octet_length", "length", "char_length"}) {
    const auto expression = FunctionCallExp(name, {ColumnValueExp("v")});
    const auto program = BytecodeCompiler::Compile(expression, schema);
    ASSERT_TRUE(program);
    if (!program) {
      return;
    }
    const BytecodeOp expected_opcode = name == "length" || name == "char_length"
                                           ? BytecodeOp::kCharLength
                                           : BytecodeOp::kByteLength;
    ASSERT_EQ(program->Instructions().back().opcode, expected_opcode);
    ASSERT_TRUE(ScalarExpressionCacheKey({expression}, schema));
    DataChunk batch(schema);
    for (const auto& value : values) {
      const Row row({value});
      const auto expected = expression->TryEvaluate(row, schema);
      ASSERT_TRUE(expected.HasValue());
      const auto actual = program->TryEvaluateRow(row);
      const auto automatic = TryEvaluateRowAuto(*program, row);
      ASSERT_TRUE(actual.HasValue());
      ASSERT_TRUE(automatic.HasValue());
      EXPECT_EQ(actual.Value(), expected.Value());
      EXPECT_EQ(automatic.Value(), expected.Value());
      if (value.IsNull() || value.type == ValueType::kVarChar) {
        batch.Append(row);
      }
    }
    const auto result = program->TryEvaluateBatch(batch);
    ASSERT_TRUE(result.HasValue());
    for (size_t i = 0; i < batch.Size(); ++i) {
      const Row row = batch.RowAt(i);
      EXPECT_EQ(result.Value().ValueAt(i), expression->Evaluate(row, schema));
    }
    EXPECT_FALSE(BytecodeCompiler::Compile(FunctionCallExp(name, {}), schema));
  }
}

TEST(BytecodeTest, DirectColumnAndNullTestsKeepEveryValueDomain) {
  const std::vector<Value> values{
      Value(),
      Value(0),
      Value(1),
      Value(-1).WithUnsigned(),
      Value(-0.0),
      Value(std::numeric_limits<double>::quiet_NaN()),
      Value::DateFromDays(-10),
      Value("text").WithCollation(2),
      Value::Array({Value(1), Value()}, "INT64")};
  for (const auto& value : values) {
    // Derived rows can carry a different runtime domain from their schema.
    const Schema schema("input", {Column("v", ValueType::kInt64)});
    const Row row({value});
    const auto column = ColumnValueExp("v");
    const auto is_null = UnaryExpressionExp(column, UnaryOperation::kIsNull);
    const auto not_null =
        UnaryExpressionExp(column, UnaryOperation::kIsNotNull);
    for (const auto& expression :
         {column, is_null, not_null,
          UnaryExpressionExp(is_null, UnaryOperation::kNot)}) {
      auto program = BytecodeCompiler::Compile(expression, schema);
      ASSERT_TRUE(program);
      if (!program) {
        return;
      }
      auto expected = expression->TryEvaluate(row, schema);
      ASSERT_TRUE(expected.HasValue());
      Value actual;
      Status error;
      EXPECT_EQ(program->TryEvaluateRowFast(row, &actual, &error),
                BytecodeProgram::FastEval::kDone);
      EXPECT_EQ(actual.type, expected.Value().type);
      EXPECT_EQ(actual.IsUnsigned(), expected.Value().IsUnsigned());
      EXPECT_EQ(actual.Collation(), expected.Value().Collation());
      if (actual.type == ValueType::kDouble &&
          std::isnan(expected.Value().value.double_value)) {
        EXPECT_TRUE(std::isnan(actual.value.double_value));
      } else {
        EXPECT_EQ(actual, expected.Value());
      }
      EXPECT_EQ(program->TryEvaluateRowFast(Row(), &actual, &error),
                BytecodeProgram::FastEval::kUnsupported);
    }
    // Keep the explicit three-instruction spelling covered even when the
    // expression rewriter folds NOT(IS NULL) to IS NOT NULL.
    BytecodeProgram program;
    program.AddInstruction({.opcode = BytecodeOp::kLoadColumn, .operand = 0});
    program.AddInstruction(
        {.opcode = BytecodeOp::kUnaryInt64, .unary = UnaryOperation::kIsNull});
    program.AddInstruction(
        {.opcode = BytecodeOp::kUnaryInt64, .unary = UnaryOperation::kNot});
    program.SetFastInterpretable(true);
    Value actual;
    Status error;
    EXPECT_EQ(program.TryEvaluateRowFast(row, &actual, &error),
              BytecodeProgram::FastEval::kDone);
    EXPECT_EQ(actual, Value(static_cast<int64_t>(!value.IsNull())));
  }
}

TEST(BytecodeTest, CoalescePreservesShortCircuitAndDynamicValueTypes) {
  const Schema schema("coalesce", {Column("i", ValueType::kInt64),
                                   Column("d", ValueType::kDouble)});
  const auto throwing =
      BinaryExpressionExp(ConstantValueExp(Value(1)), BinaryOperation::kDivide,
                          ColumnValueExp("i"));
  const std::vector<Expression> expressions{
      FunctionCallExp("coalesce",
                      {ColumnValueExp("d"), ConstantValueExp(Value(0))}),
      FunctionCallExp("ifnull",
                      {ColumnValueExp("d"), ConstantValueExp(Value(0))}),
      FunctionCallExp("coalesce", {ColumnValueExp("d"), throwing}),
      FunctionCallExp("coalesce",
                      {ColumnValueExp("i"), ConstantValueExp(Value(7))})};
  for (const auto& expression : expressions) {
    const auto program = BytecodeCompiler::Compile(expression, schema);
    ASSERT_TRUE(program);
    if (!program) {
      return;
    }
    for (const auto& row :
         {Row({Value(0), Value(3.5)}), Row({Value(0), Value()}),
          Row({Value(2), Value()}), Row({Value(), Value()})}) {
      const auto expected = expression->TryEvaluate(row, schema);
      const auto canonical = program->TryEvaluateRow(row);
      const auto fast = TryEvaluateRowAuto(*program, row);
      ASSERT_EQ(canonical.HasValue(), expected.HasValue());
      ASSERT_EQ(fast.HasValue(), expected.HasValue());
      if (expected.HasValue()) {
        EXPECT_EQ(canonical.Value().type, expected.Value().type);
        EXPECT_EQ(fast.Value().type, expected.Value().type);
        EXPECT_EQ(canonical.Value(), expected.Value());
        EXPECT_EQ(fast.Value(), expected.Value());
      } else {
        EXPECT_EQ(canonical.GetStatus(), expected.GetStatus());
        EXPECT_EQ(fast.GetStatus(), expected.GetStatus());
      }
    }
  }
  EXPECT_TRUE(BytecodeCompiler::Compile(expressions.front(), schema));
  const auto uniform = BytecodeCompiler::Compile(expressions.back(), schema);
  ASSERT_TRUE(uniform);
  if (!uniform) {
    return;
  }
  DataChunk batch(schema);
  batch.Append(Row({Value(), Value()}));
  batch.Append(Row({Value(8), Value()}));
  const auto result = uniform->TryEvaluateBatch(batch);
  ASSERT_TRUE(result.HasValue());
  EXPECT_EQ(result.Value().ValueAt(0), Value(7));
  EXPECT_EQ(result.Value().ValueAt(1), Value(8));
}

TEST(BytecodeTest, CoalescePromotesOnlyTheSelectedValueInBatches) {
  const Schema schema(
      "t", {Column("i", ValueType::kInt64), Column("d", ValueType::kDouble)});
  const auto i = ColumnValueExp("i");
  const auto d = ColumnValueExp("d");
  const auto product = BinaryExpressionExp(d, BinaryOperation::kMultiply, i);
  const auto division = BinaryExpressionExp(ConstantValueExp(Value(1)),
                                            BinaryOperation::kDivide, i);
  DataChunk batch(schema);
  batch.Append(Row({Value(0), Value(3.5)}));
  batch.Append(Row({Value(2), Value()}));
  batch.Append(Row({Value(), Value(-2.0)}));
  batch.Append(Row({Value(), Value()}));
  batch.Append(Row({Value(3), Value(2.5)}));
  batch.SetSelection(std::array<uint32_t, 6>{4, 0, 1, 3, 2, 4});

  for (const auto& expr :
       {FunctionCallExp("coalesce", {product, ConstantValueExp(Value(0))}),
        FunctionCallExp("ifnull", {i, d}),
        FunctionCallExp("coalesce", {d, division}),
        FunctionCallExp("coalesce", {d, i, ConstantValueExp(Value(1))})}) {
    const auto program = BytecodeCompiler::Compile(expr, schema);
    ASSERT_TRUE(program);

    const auto result = program->TryEvaluateBatch(batch);

    ASSERT_TRUE(result.HasValue());
    ASSERT_EQ(result.Value().Size(), batch.Size());
    for (size_t r = 0; r < batch.Size(); ++r) {
      const auto expected = expr->TryEvaluate(batch.RowAt(r), schema);
      ASSERT_TRUE(expected.HasValue());
      const auto actual = result.Value().ValueAt(r);
      EXPECT_EQ(actual.type, expected.Value().type);
      EXPECT_EQ(actual, expected.Value());
    }
  }
}

TEST(BytecodeTest, CoalesceFloatPromotionPreservesUnsignedDomainAndSignedZero) {
  const Schema schema(
      "t", {Column("d", ValueType::kDouble), Column("u", ValueType::kInt64)});
  const auto expr =
      FunctionCallExp("coalesce", {ColumnValueExp("d"), ColumnValueExp("u")});
  const auto program = BytecodeCompiler::Compile(expr, schema);
  ASSERT_TRUE(program);
  DataChunk batch(schema);
  const Value large = Value(int64_t{-1}).WithUnsigned();
  batch.Append(Row({Value(), large}));
  batch.Append(Row({Value(-0.0), large}));
  batch.Append(Row({Value(std::numeric_limits<double>::infinity()), large}));
  batch.Append(Row({Value(std::numeric_limits<double>::quiet_NaN()), large}));

  const auto result = program->TryEvaluateBatch(batch);

  ASSERT_TRUE(result.HasValue());
  for (size_t i = 0; i < batch.Size(); ++i) {
    const auto expected = expr->TryEvaluate(batch.RowAt(i), schema);
    ASSERT_TRUE(expected.HasValue());
    const auto actual = result.Value().ValueAt(i);
    ASSERT_EQ(actual.type, ValueType::kDouble);
    EXPECT_EQ(std::bit_cast<uint64_t>(actual.value.double_value),
              std::bit_cast<uint64_t>(expected.Value().value.double_value));
  }
}

TEST(BytecodeTest, FastNullSafeComparisonKeepsTextAndDateDomains) {
  for (const auto op : {BinaryOperation::kIsDistinctFrom,
                        BinaryOperation::kIsNotDistinctFrom}) {
    for (const ValueType type : {ValueType::kVarChar, ValueType::kDate}) {
      const Schema schema("domains", {Column("a", type), Column("b", type)});
      const auto expression =
          BinaryExpressionExp(ColumnValueExp("a"), op, ColumnValueExp("b"));
      const auto program = BytecodeCompiler::Compile(expression, schema);
      ASSERT_TRUE(program);
      if (!program) {
        return;
      }
      const Value first =
          type == ValueType::kVarChar ? Value("alpha") : Value::DateFromDays(1);
      const Value second =
          type == ValueType::kVarChar ? Value("beta") : Value::DateFromDays(2);
      for (const Row& row :
           {Row({first, first}), Row({first, second}), Row({Value(), first}),
            Row({first, Value()}), Row({Value(), Value()})}) {
        const auto expected = expression->TryEvaluate(row, schema);
        const auto actual = TryEvaluateRowAuto(*program, row);
        ASSERT_TRUE(expected.HasValue());
        ASSERT_TRUE(actual.HasValue());
        EXPECT_EQ(actual.Value(), expected.Value());
      }
    }
    const Schema double_schema(
        "double_domains",
        {Column("a", ValueType::kDouble), Column("b", ValueType::kDouble)});
    const auto double_expr =
        BinaryExpressionExp(ColumnValueExp("a"), op, ColumnValueExp("b"));
    const auto double_program =
        BytecodeCompiler::Compile(double_expr, double_schema);
    ASSERT_TRUE(double_program);
    if (!double_program) {
      return;
    }
    const double nan = std::numeric_limits<double>::quiet_NaN();
    for (const Row& row :
         {Row({Value(nan), Value(nan)}), Row({Value(nan), Value(1.5)}),
          Row({Value(1.5), Value(nan)}), Row({Value(nan), Value()}),
          Row({Value(), Value(nan)}), Row({Value(-0.0), Value(0.0)}),
          Row({Value(1.5), Value(1.5)}), Row({Value(1.5), Value(2.5)}),
          Row({Value(), Value()})}) {
      const auto expected = double_expr->TryEvaluate(row, double_schema);
      const auto actual = TryEvaluateRowAuto(*double_program, row);
      ASSERT_TRUE(expected.HasValue());
      ASSERT_TRUE(actual.HasValue());
      EXPECT_EQ(actual.Value(), expected.Value());
    }
    const Schema schema("mixed", {Column("a", ValueType::kDate),
                                  Column("b", ValueType::kInt64)});
    const auto expression =
        BinaryExpressionExp(ColumnValueExp("a"), op, ColumnValueExp("b"));
    const auto program = BytecodeCompiler::Compile(expression, schema);
    ASSERT_TRUE(program);
    if (!program) {
      return;
    }
    const Row row({Value::DateFromDays(5), Value(5)});
    const auto expected = expression->TryEvaluate(row, schema);
    const auto actual = TryEvaluateRowAuto(*program, row);
    ASSERT_EQ(actual.HasValue(), expected.HasValue());
    if (expected.HasValue()) {
      EXPECT_EQ(actual.Value(), expected.Value());
    } else {
      EXPECT_EQ(actual.GetStatus(), expected.GetStatus());
    }
  }
}

TEST(BytecodeTest, ScalarCacheKeySnapshotsCurrentBindingsAndDeclinesFunctions) {
  const Schema schema("snapshot", {Column("k", ValueType::kInt64)});
  auto slot = std::make_shared<ParameterSlot>(0, Value(1));
  auto expression =
      BinaryExpressionExp(ColumnValueExp("k"), BinaryOperation::kEquals, slot);
  const auto first = ScalarExpressionCacheKey({expression}, schema);
  ASSERT_TRUE(first);
  const auto frozen = FreezeScalarBindings(expression);
  slot->Bind(Value(2));
  const auto second = ScalarExpressionCacheKey({expression}, schema);
  ASSERT_TRUE(second);
  EXPECT_NE(first, second);
  EXPECT_EQ(frozen->Evaluate(Row({Value(1)}), schema), Value(true));
  EXPECT_EQ(expression->Evaluate(Row({Value(1)}), schema), Value(false));
  EXPECT_FALSE(ScalarExpressionCacheKey({FunctionCallExp("rand", {})}, schema));
  const auto prepared =
      std::make_shared<const PreparedValues>(std::vector<Value>{Value(9)});
  const Expression deferred =
      std::make_shared<ParameterSlot>(0, ValueType::kInt64, prepared);
  EXPECT_FALSE(ScalarExpressionCacheKey({deferred}, schema));
}

TEST(BytecodeTest, OversizedSchemaNameFallsBackToUncachedCompilation) {
  constexpr size_t limit = std::numeric_limits<bin_size_t>::max();
  const Schema schema(std::string(limit + 1, 'a'),
                      {Column("k", ValueType::kInt64)});
  const auto expression = ColumnValueExp("k");
  EXPECT_FALSE(ScalarExpressionCacheKey({expression}, schema));
  const auto program = BytecodeCompiler::Compile(expression, schema);
  if (!program.has_value()) {
    ADD_FAILURE() << "expected optional value";
    return;
  }
  ASSERT_SUCCESS_AND_EQ(TryEvaluateRowAuto(*program, Row({Value(7)})),
                        Value(7));
}

TEST(BytecodeTest, CompilationKeepsBindingsSchemasAndDynamicCaseTypes) {
  const Schema schema("cache", {Column("i", ValueType::kInt64),
                                Column("d", ValueType::kDouble)});
  auto slot = std::make_shared<ParameterSlot>(0, Value(1));
  const auto predicate = BinaryExpressionExp(
      ColumnValueExp("i"), BinaryOperation::kGreaterThan, slot);
  for (int64_t bound : {1, 10, -3, 1}) {
    slot->Bind(Value(bound));
    for (auto context : {BytecodeCompiler::Context::kValue,
                         BytecodeCompiler::Context::kFilter}) {
      auto program = BytecodeCompiler::Compile(predicate, schema, context);
      ASSERT_TRUE(program);
      if (!program) {
        return;
      }
      auto value = program->TryEvaluateRow(Row({Value(5), Value(2.5)}));
      ASSERT_TRUE(value.HasValue());
      EXPECT_EQ(value.Value(), Value(5 > bound));
    }
  }
  slot->Bind(Value(1));
  const auto conditional = CaseExpressionExp({{predicate, ColumnValueExp("d")}},
                                             ConstantValueExp(Value(0)));
  EXPECT_TRUE(BytecodeCompiler::Compile(conditional, schema));
  for (int repetition = 0; repetition < 2; ++repetition) {
    auto program = BytecodeCompiler::Compile(conditional, schema);
    ASSERT_TRUE(program);
    if (!program) {
      return;
    }
    EXPECT_EQ(program->ResultType(), ValueType::kDouble);
    for (const Row& row :
         {Row({Value(5), Value(2.5)}), Row({Value(0), Value(7.5)}),
          Row({Value(), Value()})}) {
      auto expected = conditional->TryEvaluate(row, schema);
      auto actual = program->TryEvaluateRow(row);
      ASSERT_TRUE(expected.HasValue());
      ASSERT_TRUE(actual.HasValue());
      EXPECT_EQ(actual.Value().type, expected.Value().type);
      EXPECT_EQ(actual.Value(), expected.Value());
    }
  }
  const Schema reordered("cache", {Column("d", ValueType::kDouble),
                                   Column("i", ValueType::kInt64)});
  auto reordered_program = BytecodeCompiler::Compile(predicate, reordered);
  ASSERT_TRUE(reordered_program);
  if (!reordered_program) {
    return;
  }
  EXPECT_EQ(reordered_program->EvaluateRow(Row({Value(50.0), Value(0)})),
            Value(false));
  Value signed_value(int64_t{-1});
  for (const Value& constant :
       {signed_value, signed_value.WithUnsigned(), signed_value}) {
    auto program =
        BytecodeCompiler::Compile(ConstantValueExp(constant), schema);
    ASSERT_TRUE(program);
    if (!program) {
      return;
    }
    const auto actual = program->EvaluateRow(Row());
    EXPECT_EQ(actual.IsUnsigned(), constant.IsUnsigned());
    EXPECT_EQ(actual, constant);
  }
}

TEST(
    BytecodeTest,
    Compile_WithArithmeticAndPredicate_GeneratesTypedBytecodeAndEvaluatesBatch) {
  const Schema schema("input", {Column("id", ValueType::kInt64),
                                Column("price", ValueType::kDouble),
                                Column("date", ValueType::kDate)});
  DataChunk input(schema);
  input.Append(Row({Value(2), Value(1.5), Value::Date("1995-01-01")}));
  input.Append(Row({Value(5), Value(2.0), Value::Date("1996-01-01")}));
  input.Append(Row({Value(), Value(3.0), Value::Date("1997-01-01")}));
  Expression arithmetic = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("id"), BinaryOperation::kAdd,
                          ConstantValueExp(Value(2))),
      BinaryOperation::kMultiply, ConstantValueExp(Value(3)));
  Expression predicate = BinaryExpressionExp(
      arithmetic, BinaryOperation::kGreaterThan, ConstantValueExp(Value(10)));

  auto program = BytecodeCompiler::Compile(predicate, schema);
  if (!program.has_value()) {
    GTEST_FAIL() << "failed";
    return;
  }
  const BytecodeProgram& compiled = *program;
  const ColumnVector output = compiled.EvaluateBatch(input);

  EXPECT_TRUE(std::ranges::any_of(
      compiled.Instructions(), [](const BytecodeInstruction& instruction) {
        return instruction.opcode == BytecodeOp::kBinaryInt64;
      }));
  EXPECT_EQ(output.ValueAt(0), Value(true));
  EXPECT_EQ(output.ValueAt(1), Value(true));
  EXPECT_TRUE(output.ValueAt(2).IsNull());
}

TEST(BytecodeTest, Compile_WithConstantExpressions_FoldsToOneLoadInstruction) {
  const Schema schema;
  Expression constants =
      BinaryExpressionExp(ConstantValueExp(Value(2)), BinaryOperation::kAdd,
                          BinaryExpressionExp(ConstantValueExp(Value(3)),
                                              BinaryOperation::kMultiply,
                                              ConstantValueExp(Value(4))));

  auto program = BytecodeCompiler::Compile(constants, schema);
  if (!program.has_value()) {
    GTEST_FAIL() << "failed";
    return;
  }
  const BytecodeProgram& folded = *program;

  EXPECT_EQ(folded.Instructions().size(), 1U);
  EXPECT_EQ(folded.Constants(), std::vector<Value>{Value(14)});
}

TEST(BytecodeTest, Compile_WithDateComparison_UsesTypedDateOpcode) {
  const Schema schema("dates", {Column("date", ValueType::kDate)});
  DataChunk input(schema);
  input.Append(Row({Value::Date("1995-06-01")}));
  Expression predicate =
      BinaryExpressionExp(ColumnValueExp("date"), BinaryOperation::kLessThan,
                          ConstantValueExp(Value::Date("1996-01-01")));

  auto program = BytecodeCompiler::Compile(predicate, schema);
  if (!program.has_value()) {
    GTEST_FAIL() << "failed";
    return;
  }
  const BytecodeProgram& date_program = *program;
  const ColumnVector output = date_program.EvaluateBatch(input);

  ASSERT_EQ(date_program.Instructions().size(), 3U);
  EXPECT_EQ(date_program.Instructions().back().opcode, BytecodeOp::kBinaryDate);
  EXPECT_EQ(output.ValueAt(0), Value(true));
}

TEST(BytecodeTest,
     EvaluateBatch_WithInt64Comparisons_MatchesAstAndJitSemantics) {
  constexpr int64_t kConstant = 17;
  const Schema schema("input", {Column("x", ValueType::kInt64)});
  DataChunk chunk(schema);
  const std::vector<std::optional<int64_t>> samples{
      -2048, 0, 16, 17, 18, 1024, std::nullopt};
  for (const std::optional<int64_t>& sample : samples) {
    chunk.Append(Row({sample ? Value(*sample) : Value()}));
  }

  const std::vector<BinaryOperation> operations{
      BinaryOperation::kEquals,      BinaryOperation::kNotEquals,
      BinaryOperation::kLessThan,    BinaryOperation::kLessThanEquals,
      BinaryOperation::kGreaterThan, BinaryOperation::kGreaterThanEquals,
  };

  for (const BinaryOperation op : operations) {
    const Expression expression = BinaryExpressionExp(
        ColumnValueExp("x"), op, ConstantValueExp(Value(kConstant)));
    const auto program = BytecodeCompiler::Compile(expression, schema);
    if (!program.has_value()) {
      GTEST_FAIL() << "compilation failed: " << static_cast<int>(op);
      return;
    }
    const BytecodeProgram& op_program = *program;
    ASSERT_EQ(op_program.Instructions().size(), 3U);
    const ColumnVector bytecode_out = op_program.EvaluateBatch(chunk);

    using enum LambScalar::Kind;
    const LambScalar stage{{{kInput, 0}, {kFrameSlot, 0}, {kBinary, 0, 1, op}}};
    auto jit = JitInt64Kernels::CompileStage(stage);
    ASSERT_EQ(jit.has_value(), JitInt64Kernels::Available());
    std::vector<int64_t> values(chunk.Size());
    std::vector<uint64_t> nulls((chunk.Size() + 63U) / 64U);
    if (jit) {
      const auto& col = chunk.ColumnAt(0);
      const LambScalar::Input input{col.IntegerData().data(),
                                    col.NullBitmap().data()};
      ASSERT_EQ(jit->RunStage(&input, &kConstant, nullptr, chunk.Size(),
                              values.data(), nulls.data()),
                chunk.Size());
    }

    for (size_t row = 0; row < chunk.Size(); ++row) {
      const Value ast = expression->Evaluate(chunk.RowAt(row), schema);
      const Value bytecode = bytecode_out.ValueAt(row);
      EXPECT_EQ(ast, bytecode) << row << ' ' << static_cast<int>(op);
      if (jit) {
        EXPECT_EQ(((nulls[row >> 6] >> (row & 63U)) & 1U) != 0, ast.IsNull())
            << row;
        if (!ast.IsNull()) {
          EXPECT_EQ(values[row], ast.value.int_value)
              << row << ' ' << static_cast<int>(op);
        }
      }
    }
  }
}

TEST(BytecodeTest, D7_CompilesAndOrToShortCircuitJumps) {
  // D7 (docs/design.md): AND must emit JumpIfFalse and OR must emit
  // JumpIfTrue before the right operand, mirroring the AST evaluator.
  const Schema schema("input", {Column("i", ValueType::kInt64),
                                Column("j", ValueType::kInt64)});
  Expression lhs =
      BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kNotEquals,
                          ConstantValueExp(Value(0)));
  Expression rhs =
      BinaryExpressionExp(ColumnValueExp("j"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(1)));
  Expression conj = BinaryExpressionExp(lhs, BinaryOperation::kAnd, rhs);
  auto program = BytecodeCompiler::Compile(conj, schema);
  if (!program.has_value()) {
    FAIL();
    return;
  }
  EXPECT_TRUE(std::ranges::any_of(
      program->Instructions(), [](const BytecodeInstruction& instruction) {
        return instruction.opcode == BytecodeOp::kJumpIfFalse;
      }));

  Expression disj = BinaryExpressionExp(lhs, BinaryOperation::kOr, rhs);
  auto or_program = BytecodeCompiler::Compile(disj, schema);
  if (!or_program.has_value()) {
    FAIL();
    return;
  }
  EXPECT_TRUE(std::ranges::any_of(
      or_program->Instructions(), [](const BytecodeInstruction& instruction) {
        return instruction.opcode == BytecodeOp::kJumpIfTrue;
      }));
  // Every jump target must land inside the program (stack-depth invariant
  // guard from D7: no dangling labels).
  for (const BytecodeInstruction& instruction : or_program->Instructions()) {
    if (instruction.opcode == BytecodeOp::kJumpIfTrue ||
        instruction.opcode == BytecodeOp::kJumpIfFalse) {
      const long long target =
          static_cast<long long>(&instruction -
                                 or_program->Instructions().data()) +
          instruction.jump_target;
      EXPECT_GE(target, 0);
      EXPECT_LE(target,
                static_cast<long long>(or_program->Instructions().size()));
    }
  }
}

TEST(BytecodeTest, D7_RightHandSideErrorsAreSuppressedByShortCircuit) {
  // `i <> 0 AND 10 / j > 1`: rows where i = 0 must NOT evaluate 10 / j, so
  // j = 0 divides by zero ONLY on rows whose left side is TRUE or NULL
  // (identical to the AST semantics).
  const Schema schema("input", {Column("i", ValueType::kInt64),
                                Column("j", ValueType::kInt64)});
  Expression guard =
      BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kNotEquals,
                          ConstantValueExp(Value(0)));
  Expression division =
      BinaryExpressionExp(ConstantValueExp(Value(10)), BinaryOperation::kDivide,
                          ColumnValueExp("j"));
  Expression conj = BinaryExpressionExp(
      guard, BinaryOperation::kAnd,
      BinaryExpressionExp(division, BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(1))));
  auto program = BytecodeCompiler::Compile(conj, schema);
  if (!program.has_value()) {
    FAIL();
    return;
  }

  {
    DataChunk safe_rows(schema);
    safe_rows.Append(Row({Value(0), Value(0)}));  // FALSE AND (10/0) -> FALSE
    const ColumnVector output = program->EvaluateBatch(safe_rows);
    EXPECT_EQ(output.ValueAt(0), Value(false));
  }
  {
    DataChunk throwing_rows(schema);
    throwing_rows.Append(
        Row({Value(1), Value(0)}));  // TRUE AND (10/0) -> error
    EXPECT_THROW(static_cast<void>(program->EvaluateBatch(throwing_rows)),
                 std::exception);
  }
}

// sql_session/expression fuzz regressions (campaign R18, bugs 45-47):
// folds that erased the INT64<->DOUBLE promotion boundary let the
// bytecode VM raise integer overflow where the AST reference evaluated
// in IEEE double (or vice versa).
namespace {
void ExpectAstMatchesBytecode(const Expression& expression, const Row& row,
                              const Schema& schema) {
  std::optional<std::string> ast_error;
  std::optional<Value> ast_value;
  try {
    ast_value = expression->Evaluate(row, schema);
  } catch (const std::exception& error) {
    ast_error = error.what();
  }
  const std::optional<BytecodeProgram> program =
      BytecodeCompiler::Compile(expression, schema);
  if (!program.has_value()) {
    return;  // unsupported shape falls back to the AST evaluator
  }
  DataChunk chunk(schema);
  chunk.Append(row);
  if (ast_error.has_value()) {
    EXPECT_THROW(static_cast<void>(program->EvaluateBatch(chunk)),
                 std::exception);
    return;
  }
  const ColumnVector out = program->EvaluateBatch(chunk);
  EXPECT_EQ(out.ValueAt(0), *ast_value) << expression->ToString();
}
}  // namespace

TEST(BytecodeTest, MixedTypePromotion_FoldsMustNotEraseDoubleDomain) {
  const Schema schema("fuzz_schema", {Column("col_i", ValueType::kInt64),
                                      Column("col_d", ValueType::kDouble),
                                      Column("col_s", ValueType::kVarChar),
                                      Column("col_n", ValueType::kInt64)});
  const Expression one_d = ConstantValueExp(Value(1.0));
  const Expression one_i = ConstantValueExp(Value(int64_t{1}));
  const Expression null_c = ConstantValueExp(Value());
  const Expression ci = ColumnValueExp("col_i");
  // CASE takes the DOUBLE branch at runtime; the arithmetic chain is IEEE,
  // never a checked INT64 kernel (was: identity folds dropped the 1.0).
  Expression case_expr = CaseExpressionExp(
      {{ci, one_d}, {one_i, one_i}, {one_i, null_c}}, nullptr);
  Expression chain = BinaryExpressionExp(
      BinaryExpressionExp(
          BinaryExpressionExp(case_expr, BinaryOperation::kMultiply, ci),
          BinaryOperation::kAdd, ci),
      BinaryOperation::kAdd, ci);
  ExpectAstMatchesBytecode(chain,
                           Row({Value(std::numeric_limits<int64_t>::min()),
                                Value(0.0), Value(std::string("a")), Value()}),
                           schema);
}

TEST(BytecodeTest, UniformCaseResult_FoldKeepsBranchValueType) {
  const Schema schema("fuzz_schema", {Column("col_i", ValueType::kInt64),
                                      Column("col_d", ValueType::kDouble),
                                      Column("col_s", ValueType::kVarChar),
                                      Column("col_n", ValueType::kInt64)});
  const Expression ci = ColumnValueExp("col_i");
  // THEN 1.0 / ELSE 1 agree textually but not in type: the fold must not
  // substitute the ELSE's INT64 for the taken DOUBLE branch.
  Expression case_expr = CaseExpressionExp({{ci, ConstantValueExp(Value(1.0))}},
                                           ConstantValueExp(Value(int64_t{1})));
  Expression sum = BinaryExpressionExp(
      BinaryExpressionExp(
          BinaryExpressionExp(case_expr, BinaryOperation::kAdd,
                              UnaryExpressionExp(ci, UnaryOperation::kIsTrue)),
          BinaryOperation::kAdd, ci),
      BinaryOperation::kAdd, ci);
  ExpectAstMatchesBytecode(
      sum,
      Row({Value(std::numeric_limits<int64_t>::max()),
           Value(std::numeric_limits<double>::quiet_NaN()), Value(), Value()}),
      schema);
}

TEST(BytecodeTest, Int64PlusBool_UsesAstDoublePromotionNotIntKernel) {
  const Schema schema("fuzz_schema", {Column("col_i", ValueType::kInt64),
                                      Column("col_d", ValueType::kDouble),
                                      Column("col_s", ValueType::kVarChar),
                                      Column("col_n", ValueType::kInt64)});
  const Expression ci = ColumnValueExp("col_i");
  Expression sum = BinaryExpressionExp(
      ConstantValueExp(Value(int64_t{1})), BinaryOperation::kAdd,
      UnaryExpressionExp(ci, UnaryOperation::kIsTrue));
  ExpectAstMatchesBytecode(sum,
                           Row({Value(std::numeric_limits<int64_t>::max()),
                                Value(0.0), Value(), Value()}),
                           schema);
}

TEST(BytecodeTest, BatchInSetsPreserveNullsAndLogicalRowOrder) {
  const Schema schema(
      "t", {Column("s", ValueType::kVarChar), Column("k", ValueType::kInt64)});
  auto dict = std::make_shared<const std::vector<std::string>>(
      std::vector<std::string>{"missing", "match", "long dictionary value"});
  const uint8_t codes[] = {1, 0, 2, 1};
  const uint8_t nulls[] = {0, 0, 0, 1};
  std::vector<ColumnVector> columns(2);
  columns[0].AppendDictCodeBatch(dict, codes, nulls, 4);
  for (const auto& k : {Value(), Value(42), Value(17), Value(-1)})
    columns[1].Append(k);
  DataChunk input;
  input.AdoptColumns(std::move(columns), 4);
  input.SetSelection(std::array<uint32_t, 6>{3, 1, 0, 2, 1, 3});
  const auto strings = InExpressionExp(
      ColumnValueExp("s"), {ConstantValueExp(Value("match")),
                            ConstantValueExp(Value("long dictionary value")),
                            ConstantValueExp(Value())});
  const auto ints = InExpressionExp(
      ColumnValueExp("k"),
      {ConstantValueExp(Value(-1)), ConstantValueExp(Value(42)),
       ConstantValueExp(Value(300)), ConstantValueExp(Value(40000)),
       ConstantValueExp(Value())});

  for (const auto& expr :
       {strings, ints, BinaryExpressionExp(strings, BinaryOperation::kOr, ints),
        UnaryExpressionExp(strings, UnaryOperation::kNot)}) {
    const auto program = BytecodeCompiler::Compile(
        expr, schema, BytecodeCompiler::Context::kValue);
    ASSERT_TRUE(program);
    auto actual = program->TryEvaluateBatch(input);

    ASSERT_TRUE(actual.HasValue());
    ASSERT_EQ(actual.Value().Size(), input.Size());
    for (size_t r = 0; r < input.Size(); ++r) {
      auto expected = expr->TryEvaluate(input.RowAt(r), schema);
      ASSERT_TRUE(expected.HasValue());
      EXPECT_EQ(actual.Value().ValueAt(r), expected.Value());
    }
    EXPECT_TRUE(input.ColumnAt(0).HasDictCodes());
  }
}

TEST(BytecodeTest, BatchInListAndStringComparisonMatchAst) {
  const Schema schema(
      "t",
      {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
       Column("s", ValueType::kVarChar), Column("u", ValueType::kVarChar)});
  DataChunk input(schema);
  input.Append(Row({Value(1), Value(1), Value("5 miles"), Value("5 miles")}));
  input.Append(Row({Value(), Value(1), Value("5 miles"), Value("2 miles")}));
  input.Append(Row({Value(9), Value(), Value(), Value("5 miles")}));
  input.Append(Row({Value(4), Value(7), Value("2020-01-01 00:00:00+00"),
                    Value("2020-01-01T00:00:00Z")}));
  const auto member = InExpressionExp(
      ColumnValueExp("a"), {ColumnValueExp("b"), ConstantValueExp(Value(4))});
  const auto eq = BinaryExpressionExp(
      ColumnValueExp("s"), BinaryOperation::kEquals, ColumnValueExp("u"));
  const auto pred = BinaryExpressionExp(member, BinaryOperation::kAnd, eq);

  for (const auto& expr : {member, eq, pred}) {
    const auto program = BytecodeCompiler::Compile(
        expr, schema, BytecodeCompiler::Context::kValue);
    ASSERT_TRUE(program);
    for (const auto& selected : {std::array<uint32_t, 4>{0, 1, 2, 0},
                                 std::array<uint32_t, 4>{3, 1, 2, 0}}) {
      input.SetSelection(selected);
      const auto result = program->TryEvaluateBatch(input);

      ASSERT_TRUE(result.HasValue());
      for (size_t i = 0; i < input.Size(); ++i) {
        auto expected = expr->TryEvaluate(input.RowAt(i), schema);
        ASSERT_TRUE(expected.HasValue());
        EXPECT_EQ(result.Value().ValueAt(i), expected.Value());
      }
    }
  }
}

TEST(BytecodeTest, StringSetRespectsRuntimeCollation) {
  const Schema schema("input", {Column("s", ValueType::kVarChar)});
  const auto expression = InExpressionExp(
      ColumnValueExp("s"),
      {ConstantValueExp(Value("ABC")), ConstantValueExp(Value())});
  const auto program = BytecodeCompiler::Compile(expression, schema);
  if (!program.has_value()) {
    ADD_FAILURE() << "expected optional value";
    return;
  }
  ASSERT_TRUE(std::ranges::any_of(program->Instructions(), [](const auto& op) {
    return op.opcode == BytecodeOp::kInStringSet;
  }));
  for (const char* text : {"abc", "missing"}) {
    const Row row({Value(text).WithCollation(
        static_cast<uint8_t>(Collation::kCaseInsensitive))});
    const auto expected = expression->TryEvaluate(row, schema);
    const auto actual = program->TryEvaluateRow(row);
    ASSERT_TRUE(expected.HasValue());
    ASSERT_TRUE(actual.HasValue());
    EXPECT_EQ(actual.Value(), expected.Value());
  }
}

TEST(BytecodeTest, InList_EvaluatesChildOnceAndMatchesAst) {
  // `x IN (a, b, ...)` must evaluate the child once like TryMembership:
  // the lowering keeps the child on the stack (kDup) instead of emitting an
  // OR-of-equalities chain that re-evaluates it per candidate.
  const Schema schema("input", {Column("i", ValueType::kInt64),
                                Column("j", ValueType::kInt64)});
  Expression membership = InExpressionExp(
      BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kAdd,
                          ConstantValueExp(Value(int64_t{1}))),
      {ColumnValueExp("j"), ConstantValueExp(Value(int64_t{7})),
       ConstantValueExp(Value(int64_t{9}))});
  const auto program = BytecodeCompiler::Compile(membership, schema);
  if (!program.has_value()) {
    ADD_FAILURE() << "expected optional value";
    return;
  }
  const auto child_loads = static_cast<long>(std::ranges::count_if(
      // NOLINTNEXTLINE(bugprone-unchecked-optional-access)  // test/fuzzer
      // assumes success
      program->Instructions(),
      [&](const BytecodeInstruction&
              instruction) {  // NOLINT(bugprone-unchecked-optional-access)
        return instruction.opcode == BytecodeOp::kLoadColumn &&
               instruction.operand == schema.Offset(ColumnName("i"));
      }));
  EXPECT_EQ(child_loads, 1);
  // Counting only kLoadColumn(i) would stay green if the rest of the child
  // subtree (`+ 1`) were re-emitted once per candidate. Count the whole
  // three-instruction child pattern: its column load, its constant, and its
  // add must each appear exactly once in the whole instruction stream.
  const auto& constants = program->Constants();
  const auto child_adds = static_cast<long>(std::ranges::count_if(
      program->Instructions(), [](const BytecodeInstruction& instruction) {
        return instruction.opcode == BytecodeOp::kBinaryInt64 &&
               instruction.binary == BinaryOperation::kAdd;
      }));
  EXPECT_EQ(child_adds, 1);
  const auto child_constants = static_cast<long>(std::ranges::count_if(
      program->Instructions(), [&](const BytecodeInstruction& instruction) {
        return instruction.opcode == BytecodeOp::kLoadConstant &&
               instruction.operand < constants.size() &&
               constants[instruction.operand] == Value(int64_t{1});
      }));
  EXPECT_EQ(child_constants, 1);
  EXPECT_TRUE(std::ranges::any_of(
      // NOLINTNEXTLINE(bugprone-unchecked-optional-access)  // test/fuzzer
      // assumes success
      program->Instructions(),
      [](const BytecodeInstruction&
             instruction) {  // NOLINT(bugprone-unchecked-optional-access)
        return instruction.opcode == BytecodeOp::kDup;
      }));

  const std::vector<Row> rows{
      Row({Value(2), Value(3)}),  // i+1=3 hits j=3 -> TRUE
      Row({Value(2), Value(0)}),  // i+1=3 misses -> FALSE
      Row({Value(6), Value(0)}),  // i+1=7 hits constant -> TRUE
      Row({Value(8), Value(0)}),  // i+1=9 hits constant -> TRUE
      Row({Value(), Value(3)}),   // NULL child -> NULL
      Row({Value(5), Value()}),   // 6 misses, NULL candidate -> NULL
      Row({Value(4), Value()}),   // 5 misses j=NULL, misses 7 -> NULL
  };
  for (const Row& row : rows) {
    ExpectAstMatchesBytecode(membership, row, schema);
  }
}

TEST(BytecodeTest, InList_ShortCircuitsLaterCandidates) {
  // `i IN (1, 10 / j)`: a match on the first candidate must not evaluate the
  // division at all (the AST's early return), and a miss must surface its
  // error -- identical error-occurrence conditions on both paths.
  const Schema schema("input", {Column("i", ValueType::kInt64),
                                Column("j", ValueType::kInt64)});
  Expression membership = InExpressionExp(
      ColumnValueExp("i"),
      {ConstantValueExp(Value(int64_t{1})),
       BinaryExpressionExp(ConstantValueExp(Value(10)),
                           BinaryOperation::kDivide, ColumnValueExp("j"))});
  const auto program = BytecodeCompiler::Compile(membership, schema);
  if (!program.has_value()) {
    ADD_FAILURE() << "expected optional value";
    return;
  }

  {
    DataChunk hit(schema);
    hit.Append(Row({Value(1), Value(0)}));  // 1 matches; 10/0 never runs
    // NOLINTNEXTLINE(bugprone-unchecked-optional-access)  // test/fuzzer
    // assumes success
    const ColumnVector output = program->EvaluateBatch(
        hit);  // NOLINT(bugprone-unchecked-optional-access)
    EXPECT_EQ(output.ValueAt(0), Value(true));
  }
  {
    DataChunk miss(schema);
    miss.Append(Row({Value(2), Value(0)}));  // no match -> 10/0 raises
    // NOLINTNEXTLINE(bugprone-unchecked-optional-access)  // test/fuzzer
    // assumes success
    EXPECT_THROW(static_cast<void>(program->EvaluateBatch(
                     miss)),  // NOLINT(bugprone-unchecked-optional-access)
                 std::exception);
  }
  ExpectAstMatchesBytecode(membership, Row({Value(5), Value(2)}), schema);
  ExpectAstMatchesBytecode(membership, Row({Value(4), Value(2)}), schema);
  ExpectAstMatchesBytecode(membership, Row({Value(), Value(0)}), schema);
}

TEST(BytecodeTest, ExtractDatePart_LowersToDedicatedOpcodeAndMatchesAst) {
  const Schema schema(
      "dates", {Column("d", ValueType::kDate), Column("s", ValueType::kVarChar),
                Column("n", ValueType::kInt64)});
  DataChunk input(schema);
  input.Append(Row({Value::Date("1996-03-13"), Value("1997-12-01"), Value(5)}));
  input.Append(Row({Value(), Value("2000-01-31"), Value()}));
  // A malformed VARCHAR slice raises exactly like the AST evaluator; keep it
  // out of the batch chunk, whose wrapper turns errors into exceptions.
  DataChunk clean(schema);
  clean.Append(Row({Value::Date("1996-03-13"), Value("1997-12-01"), Value(5)}));
  clean.Append(Row({Value(), Value("2000-01-31"), Value()}));
  Row malformed({Value::Date("1996-03-13"), Value("short"), Value(7)});

  const std::vector<std::pair<const char*, int64_t>> parts{
      {"extract_year", 1996}, {"extract_month", 3}, {"extract_day", 13}};
  for (const auto& [name, expected] : parts) {
    const Expression expr = FunctionCallExp(name, {ColumnValueExp("d")});
    auto program = BytecodeCompiler::Compile(expr, schema);
    if (!program.has_value()) {
      ADD_FAILURE() << name;
      return;
    }
    // NOLINTNEXTLINE(bugprone-unchecked-optional-access)
    EXPECT_EQ(program->Instructions().back().opcode,
              BytecodeOp::kExtractDatePart)
        << name;
    // NOLINTNEXTLINE(bugprone-unchecked-optional-access)
    const ColumnVector output = program->EvaluateBatch(clean);
    EXPECT_EQ(output.ValueAt(0), Value(expected)) << name;
    EXPECT_TRUE(output.ValueAt(1).IsNull()) << name;
    // The row-based VM must agree with the batch VM and the AST.
    // NOLINTNEXTLINE(bugprone-unchecked-optional-access)
    auto row_result = program->TryEvaluateRow(input.RowAt(0));
    ASSERT_TRUE(row_result.HasValue()) << name;
    EXPECT_EQ(row_result.Value(), Value(expected)) << name;
  }
  // VARCHAR input slices the same fixed-width fields.
  const Expression varchar_year =
      FunctionCallExp("extract_year", {ColumnValueExp("s")});
  auto varchar_program = BytecodeCompiler::Compile(varchar_year, schema);
  if (!varchar_program.has_value()) {
    ADD_FAILURE() << "expected optional value";
    return;
  }
  // NOLINTNEXTLINE(bugprone-unchecked-optional-access)
  const ColumnVector varchar_output = varchar_program->EvaluateBatch(clean);
  EXPECT_EQ(varchar_output.ValueAt(0), Value(1997));
  EXPECT_EQ(varchar_output.ValueAt(1), Value(2000));
  // A malformed VARCHAR slice raises exactly like the AST evaluator.
  // NOLINTNEXTLINE(bugprone-unchecked-optional-access)
  EXPECT_FALSE(varchar_program->TryEvaluateRow(malformed).HasValue());
  // Non-date/non-string input raises on both paths.
  const Expression int_year =
      FunctionCallExp("extract_year", {ColumnValueExp("n")});
  auto int_program = BytecodeCompiler::Compile(int_year, schema);
  if (!int_program.has_value()) {
    ADD_FAILURE() << "expected optional value";
    return;
  }
  // NOLINTNEXTLINE(bugprone-unchecked-optional-access)
  auto int_result = int_program->TryEvaluateRow(input.RowAt(0));
  EXPECT_FALSE(int_result.HasValue());
  auto ast_result = int_year->TryEvaluate(input.RowAt(0), schema);
  EXPECT_FALSE(ast_result.HasValue());
}

TEST(BytecodeTest, BatchCaseSelectPreservesNullsPromotionAndSelection) {
  const Schema schema(
      "t", {Column("key", ValueType::kVarChar), Column("d", ValueType::kDouble),
            Column("i", ValueType::kInt64)});
  DataChunk input(schema);
  input.Append(Row({Value("a"), Value(-0.0), Value(5)}));
  input.Append(Row({Value("b"), Value(1.5), Value()}));
  input.Append(Row({Value(), Value(3.5), Value(9)}));
  input.Append(Row({Value("a"), Value(), Value(3)}));
  input.SetSelection(std::array<uint32_t, 5>{2, 0, 3, 1, 0});
  const auto cond =
      BinaryExpressionExp(ColumnValueExp("key"), BinaryOperation::kEquals,
                          ConstantValueExp(Value("a")));
  for (const auto& expr :
       {CaseExpressionExp({{cond, ColumnValueExp("d")}}, nullptr),
        CaseExpressionExp({{cond, ColumnValueExp("d")}}, ColumnValueExp("i")),
        CaseExpressionExp({{cond, ConstantValueExp(Value(1))}},
                          ColumnValueExp("i"))}) {
    auto program = BytecodeCompiler::Compile(expr, schema);
    ASSERT_TRUE(program.has_value());

    auto result = program->TryEvaluateBatch(input);

    ASSERT_TRUE(result.HasValue());
    for (size_t i = 0; i < input.Size(); ++i) {
      auto expected = expr->TryEvaluate(input.RowAt(i), schema);
      ASSERT_TRUE(expected.HasValue());
      auto value = result.Value().ValueAt(i);
      EXPECT_EQ(value.type, expected.Value().type);
      EXPECT_EQ(value, expected.Value());
      if (value.type == ValueType::kDouble) {
        EXPECT_EQ(std::signbit(value.value.double_value),
                  std::signbit(expected.Value().value.double_value));
      }
    }
  }
}

TEST(BytecodeTest, SearchedCase_LowersToConditionalJumpsAndMatchesAst) {
  const Schema schema(
      "cases", {Column("i", ValueType::kInt64), Column("d", ValueType::kDouble),
                Column("s", ValueType::kVarChar)});
  // Rows cover TRUE, FALSE, and NULL condition verdicts, including multi-WHEN
  // fall-through to a later WHEN and to ELSE (the no-ELSE NULL result is
  // exercised by case_no_else below).  Conditions mix column compares and IS
  // NOT NULL so both the TRUE and the fall-through legs get exercised,
  // including the multi-WHEN fall-through that must pop every skipped
  // condition.
  struct RowCase {
    Row row;
    std::string label;
  };
  const std::vector<RowCase> rows{
      {Row({Value(int64_t{5}), Value(1.5), Value(std::string("x"))}),
       "when1-true"},
      {Row({Value(int64_t{0}), Value(1.5), Value(std::string("x"))}),
       "when1-false-when2-true"},
      {Row({Value(int64_t{0}), Value(1.5), Value()}), "all-false-else"},
      {Row({Value(), Value(), Value()}), "all-null-else"},
  };
  // when_clauses: i > 1 -> d * 2; s IS NOT NULL -> 0.5; ELSE 99.0.  Branch
  // types must unify (ResultType contract), so every branch is DOUBLE.
  const Expression case_expr = CaseExpressionExp(
      {{BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kGreaterThan,
                            ConstantValueExp(Value(int64_t{1}))),
        BinaryExpressionExp(ColumnValueExp("d"), BinaryOperation::kMultiply,
                            ConstantValueExp(Value(2.0)))},
       {UnaryExpressionExp(ColumnValueExp("s"), UnaryOperation::kIsNotNull),
        ConstantValueExp(Value(0.5))}},
      ConstantValueExp(Value(99.0)));
  for (const RowCase& row_case : rows) {
    ExpectAstMatchesBytecode(case_expr, row_case.row, schema);
  }
  // No ELSE: the no-match path yields NULL exactly like TryPickBranch.
  const Expression case_no_else = CaseExpressionExp(
      {{BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kGreaterThan,
                            ConstantValueExp(Value(int64_t{100}))),
        ColumnValueExp("d")}},
      nullptr);
  ExpectAstMatchesBytecode(case_no_else,
                           Row({Value(int64_t{5}), Value(), Value()}), schema);
  ExpectAstMatchesBytecode(
      case_no_else, Row({Value(int64_t{200}), Value(2.5), Value()}), schema);
  ExpectAstMatchesBytecode(case_no_else, Row({Value(), Value(), Value()}),
                           schema);
  // A program containing the CASE lowering now runs on the fast
  // interpreter (conditional jumps are part of its opcode set) and every
  // shape above still matches the AST row for row.
  auto program = BytecodeCompiler::Compile(case_expr, schema);
  if (!program.has_value()) {
    ADD_FAILURE() << "expected optional value";
    return;
  }
  // NOLINTNEXTLINE(bugprone-unchecked-optional-access)
  EXPECT_TRUE(program->FastInterpretable());
}

// T1950: TryEvaluateRowFast bounds-checked the kLoadColumn operand on every
// use; the canonical interpreter indexed Row unchecked, so applying a
// program compiled for a wider schema to a narrower row (residual filters,
// projections) read an out-of-range Value.
TEST(BytecodeTest, CanonicalRowEvaluatorRejectsOutOfRangeLoadColumn) {
  Column column("a", ValueType::kInt64);
  const Schema schema("input", {column, Column("b", ValueType::kInt64)});
  const auto program = BytecodeCompiler::Compile(ColumnValueExp("b"), schema);
  if (!program.has_value()) {
    ADD_FAILURE() << "expected optional value";
    return;
  }
  if (!program) {
    return;
  }

  const Row narrow{std::vector<Value>{Value(5)}};
  const auto rejected = program->TryEvaluateRow(narrow);
  ASSERT_FALSE(rejected.HasValue());
  EXPECT_EQ(rejected.GetStatus().GetCode(), StatusCode::kInvalidArgument);

  const Row wide{std::vector<Value>{Value(5), Value(7)}};
  const auto ok = program->TryEvaluateRow(wide);
  ASSERT_TRUE(ok.HasValue());
  EXPECT_EQ(ok.Value(), Value(7));
}

// The INT64 3-instruction columnar fast loop must agree with the canonical
// row interpreter for results, selection vectors and overflow errors.
TEST(BytecodeTest, ColumnarInt64BinaryLoopMatchesRowInterpreter) {
  const Schema schema("input", {Column("a", ValueType::kInt64),
                                Column("b", ValueType::kInt64)});
  const std::vector<int64_t> a{1, -5, 7, 0, 123456789, -42, 9, 3};
  const std::vector<int64_t> b{2, 5, -7, 3, -987654321, -42, 0, 3};
  const std::vector<uint32_t> sel{6, 0, 3, 7, 2};
  const BytecodeColumnView av{.type = ValueType::kInt64, .ints = a.data()};
  const BytecodeColumnView bv{.type = ValueType::kInt64, .ints = b.data()};
  const std::vector<BytecodeColumnView> cols{av, bv};
  const std::vector<BinaryOperation> ops{BinaryOperation::kAdd,
                                         BinaryOperation::kSubtract,
                                         BinaryOperation::kMultiply,
                                         BinaryOperation::kEquals,
                                         BinaryOperation::kNotEquals,
                                         BinaryOperation::kLessThan,
                                         BinaryOperation::kLessThanEquals,
                                         BinaryOperation::kGreaterThan,
                                         BinaryOperation::kGreaterThanEquals};
  for (const BinaryOperation op : ops) {
    const std::vector<Expression> shapes{
        BinaryExpressionExp(ColumnValueExp("a"), op, ColumnValueExp("b")),
        BinaryExpressionExp(ColumnValueExp("a"), op,
                            ConstantValueExp(Value(int64_t{3}))),
        BinaryExpressionExp(ConstantValueExp(Value(int64_t{3})), op,
                            ColumnValueExp("b"))};
    for (const Expression& expression : shapes) {
      const auto program = BytecodeCompiler::Compile(expression, schema);
      if (!program.has_value()) {
        ADD_FAILURE() << "bytecode compilation failed";
        return;
      }
      ASSERT_EQ(program->Instructions().size(), 3U);
      for (const bool use_sel : {false, true}) {
        const size_t n = use_sel ? sel.size() : a.size();
        std::vector<int64_t> ints;
        BytecodeColumnSink sink;
        sink.ints = &ints;
        Status error;
        ASSERT_EQ(program->TryEvaluateColumnarBatch(
                      cols, use_sel ? sel.data() : nullptr, n, &sink, &error),
                  BytecodeProgram::FastEval::kDone);
        ASSERT_EQ(ints.size(), n);
        EXPECT_EQ(sink.type, ValueType::kInt64);
        for (size_t i = 0; i < n; ++i) {
          const size_t r = use_sel ? sel[i] : i;
          const auto expected =
              program->TryEvaluateRow(Row({Value(a[r]), Value(b[r])}));
          ASSERT_TRUE(expected.HasValue());
          EXPECT_EQ(Value(ints[i]), expected.Value()) << "row " << r;
        }
      }
    }
  }
  // Overflow is reported, and the sink is restored.
  const std::vector<int64_t> big{std::numeric_limits<int64_t>::max(), 1};
  const BytecodeColumnView bigv{.type = ValueType::kInt64, .ints = big.data()};
  const std::vector<BytecodeColumnView> big_cols{bigv, bigv};
  const auto add = BytecodeCompiler::Compile(
      BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kAdd,
                          ColumnValueExp("b")),
      schema);
  if (!add.has_value()) {
    ADD_FAILURE() << "bytecode compilation failed";
    return;
  }
  std::vector<int64_t> ints;
  BytecodeColumnSink sink;
  sink.ints = &ints;
  Status error;
  EXPECT_EQ(add->TryEvaluateColumnarBatch(big_cols, nullptr, 2, &sink, &error),
            BytecodeProgram::FastEval::kError);
  EXPECT_TRUE(ints.empty());

  // Division writes DOUBLE results, while modulo writes INT64 results.
  // Both columnar paths must agree with the row interpreter.
  const std::vector<int64_t> da{100, -100, 7, -7, 123456789};
  const std::vector<int64_t> db{3, 3, -2, -2, 42};
  const BytecodeColumnView dav{.type = ValueType::kInt64, .ints = da.data()};
  const BytecodeColumnView dbv{.type = ValueType::kInt64, .ints = db.data()};
  const std::vector<BytecodeColumnView> div_cols{dav, dbv};
  for (const BinaryOperation op :
       {BinaryOperation::kDivide, BinaryOperation::kModulo}) {
    const std::vector<Expression> shapes{
        BinaryExpressionExp(ColumnValueExp("a"), op, ColumnValueExp("b")),
        BinaryExpressionExp(ColumnValueExp("a"), op,
                            ConstantValueExp(Value(int64_t{3}))),
        BinaryExpressionExp(ConstantValueExp(Value(int64_t{100})), op,
                            ColumnValueExp("b"))};
    for (const Expression& expression : shapes) {
      const auto program = BytecodeCompiler::Compile(expression, schema);
      if (!program.has_value()) {
        ADD_FAILURE() << "expected optional value";
        return;
      }
      std::vector<int64_t> div_ints;
      std::vector<double> div_doubles;
      BytecodeColumnSink div_sink;
      div_sink.ints = &div_ints;
      div_sink.doubles = &div_doubles;
      Status div_error;
      ASSERT_EQ(program->TryEvaluateColumnarBatch(div_cols, nullptr, da.size(),
                                                  &div_sink, &div_error),
                BytecodeProgram::FastEval::kDone);
      const bool floating = op == BinaryOperation::kDivide;
      ASSERT_EQ(div_sink.type,
                floating ? ValueType::kDouble : ValueType::kInt64);
      ASSERT_EQ(floating ? div_doubles.size() : div_ints.size(), da.size());
      for (size_t i = 0; i < da.size(); ++i) {
        const auto expected =
            program->TryEvaluateRow(Row({Value(da[i]), Value(db[i])}));
        ASSERT_TRUE(expected.HasValue());
        const Value actual =
            floating ? Value(div_doubles[i]) : Value(div_ints[i]);
        EXPECT_EQ(actual, expected.Value()) << "row " << i;
      }
    }
  }

  const auto expect_columnar_error = [&](BinaryOperation op, int64_t left,
                                         int64_t right) {
    const auto expression =
        BinaryExpressionExp(ColumnValueExp("a"), op, ColumnValueExp("b"));
    const auto program = BytecodeCompiler::Compile(expression, schema);
    EXPECT_TRUE(program.has_value());
    if (!program) {
      return;
    }
    // Both paths must reject the same row.
    EXPECT_FALSE(
        program->TryEvaluateRow(Row({Value(left), Value(right)})).HasValue());
    const std::array<int64_t, 2> lefts{left, 5};
    const std::array<int64_t, 2> rights{right, 3};
    const BytecodeColumnView left_view{.type = ValueType::kInt64,
                                       .ints = lefts.data()};
    const BytecodeColumnView right_view{.type = ValueType::kInt64,
                                        .ints = rights.data()};
    const std::vector<BytecodeColumnView> error_cols{left_view, right_view};
    std::vector<int64_t> error_ints{11, 22};
    std::vector<double> error_doubles{11.0, 22.0};
    BytecodeColumnSink error_sink;
    error_sink.ints = &error_ints;
    error_sink.doubles = &error_doubles;
    Status error_status;
    EXPECT_EQ(program->TryEvaluateColumnarBatch(error_cols, nullptr, 2,
                                                &error_sink, &error_status),
              BytecodeProgram::FastEval::kError);
    // The batch aborts and the sink is restored to its pre-batch state.
    EXPECT_EQ(error_ints, (std::vector<int64_t>{11, 22}));
    EXPECT_EQ(error_doubles, (std::vector<double>{11.0, 22.0}));
  };
  expect_columnar_error(BinaryOperation::kDivide, 7, 0);
  expect_columnar_error(BinaryOperation::kModulo,
                        std::numeric_limits<int64_t>::min(), -1);
}

// P1952: when a columnar batch demotes its uniform sink to the fallback
// column, every fallback entry must own its VARCHAR payload: the row- and
// chunk-level consumers hand the Value onward after the source column views
// die (ColumnarColumn::EnsureFallbackValueOwned materializes owned_data).
// The demote trigger row and every post-demote row are pushed as
// FastValueFromSlot's borrowed view; Value's copy/move slow paths
// (InitCopySlow/InitMoveSlow) must materialize it. Guards the contract the
// earlier fallback rows relied on explicit CopyFromStringView for.
TEST(BytecodeTest, DemotedFallbackStringsOwnTheirPayload) {
  const Schema schema("input", {Column("v", ValueType::kInt64)});
  const auto program = BytecodeCompiler::Compile(ColumnValueExp("v"), schema);
  if (!program.has_value()) {
    ADD_FAILURE() << "expected optional value";
    return;
  }
  if (!program) {
    return;
  }

  // Non-uniform input column: row 0 pins the sink to INT64, row 1 triggers
  // the demote with a VARCHAR value, row 2 exercises the post-demote arm.
  const std::vector<Value> input{Value(int64_t{7}), Value("first"),
                                 Value("second")};
  const BytecodeColumnView view{.is_uniform = false, .fallback = input.data()};
  const std::vector<BytecodeColumnView> cols{view};

  std::vector<int64_t> ints;
  std::vector<std::string_view> strings;
  std::vector<Value> fallback;
  BytecodeColumnSink sink;
  sink.ints = &ints;
  sink.strings = &strings;
  sink.fallback = &fallback;
  Status error;
  ASSERT_EQ(program->TryEvaluateColumnarBatch(cols, nullptr, input.size(),
                                              &sink, &error),
            BytecodeProgram::FastEval::kDone);
  ASSERT_EQ(fallback.size(), 3U);
  EXPECT_EQ(fallback[0], Value(int64_t{7}));
  ASSERT_EQ(fallback[1].type, ValueType::kVarChar);
  EXPECT_EQ(fallback[1].value.varchar_value, "first");
  EXPECT_FALSE(fallback[1].owned_data.empty());
  ASSERT_EQ(fallback[2].type, ValueType::kVarChar);
  EXPECT_EQ(fallback[2].value.varchar_value, "second");
  EXPECT_FALSE(fallback[2].owned_data.empty());
}

TEST(BytecodeTest, SimdInRangeMatchesAstAndJitAcrossExtremes) {
  ScopedEnvVar guard("TINYLAMB_DISABLE_SIMD_IN_RANGE", nullptr);

  const Schema schema("t", {Column("x", ValueType::kInt64)});
  const int64_t kMin = std::numeric_limits<int64_t>::min();
  const int64_t kMax = std::numeric_limits<int64_t>::max();
  struct Case {
    int64_t lo;
    int64_t hi;
    bool strict_lo;
    bool strict_hi;
    bool expect_fused;
  };
  const std::vector<Case> cases = {
      {-5, 5, false, false, true},
      {kMin, kMax, false, false, true},
      {kMin, kMin, false, false, true},
      {kMax, kMax, false, false, true},
      {10, 20, true, true, true},
      {20, 10, false, false, false},  // lo > hi must not fuse
  };
  const std::vector<Value> test_vals = {
      Value(),   Value(kMin),     Value(kMin + 1), Value(-6), Value(-5),
      Value(0),  Value(5),        Value(10),       Value(11), Value(19),
      Value(20), Value(kMax - 1), Value(kMax)};

  for (const Case& c : cases) {
    Expression expr = BinaryExpressionExp(
        BinaryExpressionExp(ColumnValueExp("x"),
                            c.strict_lo ? BinaryOperation::kGreaterThan
                                        : BinaryOperation::kGreaterThanEquals,
                            ConstantValueExp(Value(c.lo))),
        BinaryOperation::kAnd,
        BinaryExpressionExp(ColumnValueExp("x"),
                            c.strict_hi ? BinaryOperation::kLessThan
                                        : BinaryOperation::kLessThanEquals,
                            ConstantValueExp(Value(c.hi))));
    auto prog = BytecodeCompiler::Compile(expr, schema,
                                          BytecodeCompiler::Context::kFilter);
    if (!prog.has_value()) {
      ADD_FAILURE() << "expected optional value";
      return;
    }
    bool has_range_op = false;
    for (const auto& inst : prog->Instructions()) {
      if (inst.opcode == BytecodeOp::kInt64InRange) {
        has_range_op = true;
      }
    }
    EXPECT_EQ(has_range_op, c.expect_fused);

    auto jit = JitBranchlessProgram::Compile(*prog, schema);
    for (const Value& v : test_vals) {
      Row row({v});
      auto ast_or = expr->TryEvaluate(row, schema);
      ASSERT_TRUE(ast_or.HasValue());
      if (c.lo > c.hi && !v.IsNull()) {
        EXPECT_EQ(ast_or.Value(), Value(false));
      }
      auto vm_or = prog->TryEvaluateRow(row);
      ASSERT_TRUE(vm_or.HasValue());
      Value fast_val;
      Status fast_err;
      ASSERT_EQ(prog->TryEvaluateRowFast(row, &fast_val, &fast_err),
                BytecodeProgram::FastEval::kDone);
      if (c.lo > c.hi && !v.IsNull()) {
        EXPECT_EQ(vm_or.Value(), Value(false));
        EXPECT_EQ(fast_val, Value(false));
      }
      EXPECT_EQ(vm_or.Value(), ast_or.Value());
      EXPECT_EQ(fast_val, ast_or.Value());
      if (jit.has_value()) {
        std::vector<int64_t> col_vals{v.IsNull() ? int64_t{0}
                                                 : v.value.int_value};
        std::vector<uint8_t> col_nulls{static_cast<uint8_t>(v.IsNull())};
        const JitColumnInput cin{.values = col_vals.data(),
                                 .nulls = col_nulls.data(),
                                 .has_nulls = v.IsNull(),
                                 .has_bounds = false,
                                 .min_value = 0,
                                 .max_value = 0};
        std::array<int64_t, 1> out_vals{};
        std::array<uint8_t, 1> out_nulls{};
        bool any_null = false;
        bool used_unchecked = false;
        ASSERT_TRUE(jit->Evaluate(std::span<const JitColumnInput>(&cin, 1), 1,
                                  out_vals.data(), out_nulls.data(), &any_null,
                                  &used_unchecked));
        EXPECT_TRUE(used_unchecked);
        if (ast_or.Value().IsNull()) {
          EXPECT_NE(out_nulls[0], 0U);
        } else {
          EXPECT_EQ(out_nulls[0], 0U);
          EXPECT_EQ(out_vals[0], ast_or.Value().value.int_value);
        }
      }
    }

    // Columnar tight loop on non-null INT64 inputs
    std::vector<int64_t> nonnull_inputs;
    for (const Value& v : test_vals) {
      if (!v.IsNull()) {
        nonnull_inputs.push_back(v.value.int_value);
      }
    }
    BytecodeColumnView col_view{.type = ValueType::kInt64,
                                .is_unsigned = false,
                                .is_uniform = true,
                                .has_null = false,
                                .ints = nonnull_inputs.data()};
    std::vector<int64_t> out_ints;
    BytecodeColumnSink sink;
    sink.type = ValueType::kInt64;
    sink.ints = &out_ints;
    Status err;
    ASSERT_EQ(prog->TryEvaluateColumnarBatch(
                  std::span<const BytecodeColumnView>(&col_view, 1), nullptr,
                  nonnull_inputs.size(), &sink, &err),
              BytecodeProgram::FastEval::kDone);
    ASSERT_EQ(out_ints.size(), nonnull_inputs.size());
    for (size_t i = 0; i < nonnull_inputs.size(); ++i) {
      auto ast_or = expr->TryEvaluate(Row({Value(nonnull_inputs[i])}), schema);
      ASSERT_TRUE(ast_or.HasValue());
      EXPECT_EQ(out_ints[i], ast_or.Value().value.int_value);
    }
  }
}

TEST(BytecodeTest, ReciprocalDivModMatchesAstAndJitAcrossExtremes) {
  ScopedEnvVar guard("TINYLAMB_DISABLE_RECIPROCAL_DIVMOD", nullptr);

  const Schema schema("t", {Column("x", ValueType::kInt64)});
  const int64_t kMin = std::numeric_limits<int64_t>::min();
  const int64_t kMax = std::numeric_limits<int64_t>::max();
  const std::vector<int64_t> divisors = {
      kMin, -1000000007LL, -7, -2, -1, 0, 1, 2, 3, 7, 1000000007LL, kMax};
  const std::vector<Value> xs = {Value(),      Value(kMin),     Value(kMin + 1),
                                 Value(-1000), Value(-7),       Value(-1),
                                 Value(0),     Value(1),        Value(7),
                                 Value(1000),  Value(kMax - 1), Value(kMax)};

  for (const int64_t d : divisors) {
    for (const bool is_div : {true, false}) {
      Expression expr =
          FunctionCallExp(is_div ? "div" : "mod",
                          {ColumnValueExp("x"), ConstantValueExp(Value(d))});
      auto prog = BytecodeCompiler::Compile(expr, schema,
                                            BytecodeCompiler::Context::kValue);
      const bool expect_recip = (d != 0 && d != 1 && d != -1);
      EXPECT_EQ(prog.has_value(), expect_recip)
          << "d=" << d << " div=" << is_div;
      if (!prog.has_value()) {
        continue;
      }
      bool has_recip = false;
      for (const auto& inst : prog->Instructions()) {
        if ((is_div && inst.opcode == BytecodeOp::kDivInt64Const) ||
            (!is_div && inst.opcode == BytecodeOp::kModInt64Const)) {
          has_recip = true;
        }
      }
      EXPECT_EQ(has_recip, expect_recip) << "d=" << d << " div=" << is_div;

      auto jit = JitBranchlessProgram::Compile(*prog, schema);
      for (const Value& x : xs) {
        Row row({x});
        auto ast_or = expr->TryEvaluate(row, schema);
        auto vm_or = prog->TryEvaluateRow(row);
        EXPECT_EQ(vm_or.HasValue(), ast_or.HasValue());
        if (ast_or.HasValue() && vm_or.HasValue()) {
          EXPECT_EQ(vm_or.Value(), ast_or.Value());
          Value fast_val;
          Status fast_err;
          ASSERT_EQ(prog->TryEvaluateRowFast(row, &fast_val, &fast_err),
                    BytecodeProgram::FastEval::kDone);
          EXPECT_EQ(fast_val, ast_or.Value());
          if (jit.has_value()) {
            std::vector<int64_t> col_vals{x.IsNull() ? int64_t{0}
                                                     : x.value.int_value};
            std::vector<uint8_t> col_nulls{static_cast<uint8_t>(x.IsNull())};
            const JitColumnInput cin{.values = col_vals.data(),
                                     .nulls = col_nulls.data(),
                                     .has_nulls = x.IsNull(),
                                     .has_bounds = false,
                                     .min_value = 0,
                                     .max_value = 0};
            std::array<int64_t, 1> out_vals{};
            std::array<uint8_t, 1> out_nulls{};
            bool any_null = false;
            bool used_unchecked = false;
            ASSERT_TRUE(jit->Evaluate(std::span<const JitColumnInput>(&cin, 1),
                                      1, out_vals.data(), out_nulls.data(),
                                      &any_null, &used_unchecked));
            EXPECT_TRUE(used_unchecked);
            if (ast_or.Value().IsNull()) {
              EXPECT_NE(out_nulls[0], 0U);
            } else {
              EXPECT_EQ(out_nulls[0], 0U);
              EXPECT_EQ(out_vals[0], ast_or.Value().value.int_value);
            }
          }
        }
      }
    }
  }
}

TEST(BytecodeTest, FilterEvalOrderReordersErrorFreeAndPreservesThrowingOrder) {
  ScopedEnvVar guard("TINYLAMB_DISABLE_FILTER_ORDER", nullptr);

  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("s", ValueType::kVarChar)});
  // Safe error-free predicate: `s LIKE '%foo%bar%' AND k = 5` should move
  // `k = 5` (load column 0) ahead of `s LIKE ...` (load column 1).
  Expression safe_pred = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("s"), BinaryOperation::kLike,
                          ConstantValueExp(Value("%foo%bar%"))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp("k"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{5}))));
  auto safe_prog = BytecodeCompiler::Compile(
      safe_pred, schema, BytecodeCompiler::Context::kFilter);
  if (!safe_prog.has_value()) {
    ADD_FAILURE() << "expected optional value";
    return;
  }
  ASSERT_FALSE(safe_prog->Instructions().empty());
  EXPECT_EQ(safe_prog->Instructions()[0].opcode, BytecodeOp::kLoadColumn);
  EXPECT_EQ(safe_prog->Instructions()[0].operand, 0U);
  for (const Row& r :
       {Row({Value(), Value("xfooybarz")}), Row({Value(int64_t{5}), Value()}),
        Row({Value(int64_t{5}), Value("xfooybarz")}),
        Row({Value(int64_t{7}), Value("xfooybarz")})}) {
    auto ast = safe_pred->TryEvaluate(r, schema);
    auto vm = safe_prog->TryEvaluateRow(r);
    ASSERT_TRUE(ast.HasValue());
    ASSERT_TRUE(vm.HasValue());
    EXPECT_EQ(vm.Value(), ast.Value());
  }

  // Fallible predicate: `k > 0 AND (10 % k) > 0` must NOT swap `(10 % k)`
  // ahead of `k > 0` when k = 0, preserving short-circuit FALSE without error!
  Expression throwing_pred = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("k"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{0}))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(
          BinaryExpressionExp(ConstantValueExp(Value(int64_t{10})),
                              BinaryOperation::kModulo, ColumnValueExp("k")),
          BinaryOperation::kGreaterThan, ConstantValueExp(Value(int64_t{0}))));
  auto throw_prog = BytecodeCompiler::Compile(
      throwing_pred, schema, BytecodeCompiler::Context::kFilter);
  if (!throw_prog.has_value()) {
    ADD_FAILURE() << "expected optional value";
    return;
  }
  const Row zero_row({Value(int64_t{0}), Value("x")});
  auto ast_zero = throwing_pred->TryEvaluate(zero_row, schema);
  auto vm_zero = throw_prog->TryEvaluateRow(zero_row);
  ASSERT_TRUE(ast_zero.HasValue());
  ASSERT_TRUE(vm_zero.HasValue());
  EXPECT_EQ(vm_zero.Value(), ast_zero.Value());
}

// An IN predicate whose child/candidate have conflicting explicit collations
// raises kInvalidArgument at evaluation (in_expression.cpp). It is therefore
// NOT error-free even though its static ValueTypes match; the filter-order
// pass must not move it ahead of a FALSE conjunct or it would surface an
// error the AST's left-to-right AND short-circuits away.
TEST(BytecodeTest, FilterOrderKeepsCollationConflictingInPredicate) {
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("s", ValueType::kVarChar)});
  // Constant Values carrying different collation tags: CollationOfExpression
  // sees no COLLATE() call, but HaveConflictingCollations at evaluation time
  // still rejects the pair. The static error-free analysis must therefore
  // report false so the filter-order pass never moves this predicate ahead
  // of a short-circuiting FALSE conjunct.
  Expression conflicting_in =
      InExpressionExp(ConstantValueExp(Value("abc").WithCollation(
                          static_cast<uint8_t>(Collation::kCaseInsensitive))),
                      {ConstantValueExp(Value("xyz").WithCollation(
                          static_cast<uint8_t>(Collation::kBinary)))});
  EXPECT_FALSE(AuditIsErrorFreePredicateForOrdering(conflicting_in, schema));

  // Untagged literals have a statically known collation. A VARCHAR column
  // can carry per-value collation tags absent from the schema.
  Expression plain_in =
      InExpressionExp(ColumnValueExp("s"), {ConstantValueExp(Value("xyz"))});
  EXPECT_FALSE(AuditIsErrorFreePredicateForOrdering(plain_in, schema));
  auto literal_in = InExpressionExp(ConstantValueExp(Value("abc")),
                                    {ConstantValueExp(Value("xyz"))});
  EXPECT_TRUE(AuditIsErrorFreePredicateForOrdering(literal_in, schema));

  // The conflict is still an error at evaluation time.
  const Row row({Value(int64_t{7}), Value("abc")});
  auto ast = conflicting_in->TryEvaluate(row, schema);
  ASSERT_FALSE(ast.HasValue());
  EXPECT_EQ(ast.GetStatus().GetCode(), StatusCode::kInvalidArgument);

  // Comparing an interval against a string raises an error, so ordering must
  // not hoist it ahead of a short-circuiting FALSE conjunct.
  Expression interval_in = InExpressionExp(
      ConstantValueExp(Value::Interval(IntervalValue::Parse("0-1 1 0:0:1"))),
      {ConstantValueExp(Value("nnnnn"))});
  EXPECT_FALSE(AuditIsErrorFreePredicateForOrdering(interval_in, schema));
  Expression interval_eq = BinaryExpressionExp(
      ConstantValueExp(Value::Interval(IntervalValue::Parse("0-1 1 0:0:1"))),
      BinaryOperation::kEquals, ConstantValueExp(Value("nnnnn")));
  EXPECT_FALSE(AuditIsErrorFreePredicateForOrdering(interval_eq, schema));
}

// The fast row interpreter guards every stack-consuming opcode: a program
// whose stack runs dry must surface kCorrupt, never read an empty vector.
// Compiler output is always balanced, but the flag is also settable by hand
// (SetFastInterpretable), so the contract has to hold for any marked program.
TEST(BytecodeTest, FastRowEvaluatorRejectsStackUnderflow) {
  const Row row;
  Value actual;
  Status error;

  {
    BytecodeProgram program;
    program.AddInstruction(
        {.opcode = BytecodeOp::kBinaryInt64, .binary = BinaryOperation::kAdd});
    program.SetFastInterpretable(true);
    EXPECT_EQ(program.TryEvaluateRowFast(row, &actual, &error),
              BytecodeProgram::FastEval::kError);
    EXPECT_EQ(error.GetCode(), StatusCode::kCorrupt);
  }
  {
    // One operand is still short for a binary op: right pops, left underflows.
    BytecodeProgram program;
    uint16_t constant = 0;
    ASSERT_TRUE(program.AddConstant(Value(int64_t{1}), &constant));
    program.AddInstruction(
        {.opcode = BytecodeOp::kLoadConstant, .operand = constant});
    program.AddInstruction(
        {.opcode = BytecodeOp::kBinaryInt64, .binary = BinaryOperation::kAdd});
    program.SetFastInterpretable(true);
    EXPECT_EQ(program.TryEvaluateRowFast(row, &actual, &error),
              BytecodeProgram::FastEval::kError);
    EXPECT_EQ(error.GetCode(), StatusCode::kCorrupt);
  }
  {
    BytecodeProgram program;
    program.AddInstruction(
        {.opcode = BytecodeOp::kUnaryInt64, .unary = UnaryOperation::kNot});
    program.SetFastInterpretable(true);
    EXPECT_EQ(program.TryEvaluateRowFast(row, &actual, &error),
              BytecodeProgram::FastEval::kError);
    EXPECT_EQ(error.GetCode(), StatusCode::kCorrupt);
  }
  {
    BytecodeProgram program;
    program.AddInstruction({.opcode = BytecodeOp::kSubstr, .operand = 2});
    program.SetFastInterpretable(true);
    EXPECT_EQ(program.TryEvaluateRowFast(row, &actual, &error),
              BytecodeProgram::FastEval::kError);
    EXPECT_EQ(error.GetCode(), StatusCode::kCorrupt);
  }
}

// AST Evaluate is the reference: SUBSTR accepts UINT64 start/length (the
// unsigned tag shares kInt64). The start keeps its raw bit pattern (so a
// UINT64 near 2^64 is an end-relative offset) and the length saturates.
// Bytecode used to reject both with a type error at execution time only.
TEST(BytecodeTest, SubstrAcceptsUnsignedArgumentsLikeAst) {
  const Schema schema("input", {});
  const Value str = Value(std::string("abcdef"));
  const Value u64_max = Value(int64_t{-1}).WithUnsigned();
  const Value u64_max_minus_1 = Value(int64_t{-2}).WithUnsigned();
  const std::vector<Expression> expressions{
      FunctionCallExp("substr",
                      {ConstantValueExp(str), ConstantValueExp(u64_max)}),
      FunctionCallExp("substr",
                      {ConstantValueExp(str), ConstantValueExp(u64_max_minus_1),
                       ConstantValueExp(Value(int64_t{2}))}),
      FunctionCallExp(
          "substr", {ConstantValueExp(str), ConstantValueExp(Value(int64_t{2})),
                     ConstantValueExp(u64_max)}),
      FunctionCallExp("substring",
                      {ConstantValueExp(str), ConstantValueExp(u64_max)}),
  };
  for (const Expression& expression : expressions) {
    const auto program = BytecodeCompiler::Compile(expression, schema);
    if (!program.has_value()) {
      ADD_FAILURE() << expression->ToString();
      return;
    }
    if (!program) {
      continue;
    }
    const Row row;
    const auto expected = expression->TryEvaluate(row, schema);
    const auto actual = program->TryEvaluateRow(row);
    const auto automatic = TryEvaluateRowAuto(*program, row);
    ASSERT_TRUE(expected.HasValue()) << expression->ToString();
    ASSERT_TRUE(actual.HasValue())
        << expression->ToString() << ": " << actual.GetStatus().GetMessage();
    ASSERT_TRUE(automatic.HasValue())
        << expression->ToString() << ": " << automatic.GetStatus().GetMessage();
    EXPECT_EQ(actual.Value(), expected.Value()) << expression->ToString();
    EXPECT_EQ(automatic.Value(), expected.Value()) << expression->ToString();
  }
}

// Lean proof: lean/TinylambOpt/JitSimd/RowInMask.lean (sound)
TEST(BytecodeTest, RowInMaskMatchesAstAcrossNullsWideTuplesAndMultiWord) {
  struct ScopedEnv {  // NOLINT(cppcoreguidelines-special-member-functions):
                      // scoped environment restore.
    const char* name;
    std::string prev;
    bool had_prev{false};
    ScopedEnv(const char* n, const char* val) : name(n) {
      if (const char* cur = ::tinylamb::platform::GetEnv(name)) {
        prev = cur;
        had_prev = true;
      }
      if (val != nullptr) {
        ::tinylamb::platform::SetEnv(name, val, 1);
      } else {
        ::tinylamb::platform::UnsetEnv(name);
      }
    }
    ~ScopedEnv() {
      if (had_prev) {
        ::tinylamb::platform::SetEnv(name, prev.c_str(), 1);
      } else {
        ::tinylamb::platform::UnsetEnv(name);
      }
    }
  };

  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const Expression struct_expr = FunctionCallExp(
      "__struct_json__",
      {ConstantValueExp(Value("f1")), ColumnValueExp("a"),
       ConstantValueExp(Value(0)), ConstantValueExp(Value("f2")),
       ColumnValueExp("b"), ConstantValueExp(Value(0))});

  std::vector<Expression> candidates;
  const int64_t kMin = std::numeric_limits<int64_t>::min();
  const int64_t kMax = std::numeric_limits<int64_t>::max();
  candidates.push_back(ConstantValueExp(
      Value::Struct({{"f1", Value(kMin)}, {"f2", Value(kMax)}})));
  // Add > 64 tuples (including a duplicate and a NULL-field tuple) to span
  // multiple 64-bit bitmap words.
  for (int64_t i = 0; i < 72; ++i) {
    candidates.push_back(ConstantValueExp(
        Value::Struct({{"f1", Value(i * 3)}, {"f2", Value((i * 5) + 1)}})));
  }
  // Duplicate tuple in word 1 + tuple with second component NULL.
  candidates.push_back(ConstantValueExp(
      Value::Struct({{"f1", Value(int64_t{3})}, {"f2", Value(int64_t{6})}})));
  candidates.push_back(ConstantValueExp(
      Value::Struct({{"f1", Value(int64_t{500})}, {"f2", Value()}})));

  const Expression expr = InExpressionExp(struct_expr, candidates);

  auto has_row_in_mask_op = [](const BytecodeProgram& prog) {
    return std::ranges::any_of(prog.Instructions(),
                               [](const BytecodeInstruction& inst) {
                                 return inst.opcode == BytecodeOp::kRowInMask;
                               });
  };

  std::optional<BytecodeProgram> prog_on;
  {
    ScopedEnv enable("TINYLAMB_DISABLE_ROW_IN_MASK", nullptr);
    prog_on = BytecodeCompiler::Compile(expr, schema);
  }
  if (!prog_on.has_value()) {
    ADD_FAILURE() << "expected optional value";
    return;
  }
  EXPECT_TRUE(has_row_in_mask_op(*prog_on));

  std::optional<BytecodeProgram> prog_off;
  {
    ScopedEnv disable("TINYLAMB_DISABLE_ROW_IN_MASK", "1");
    prog_off = BytecodeCompiler::Compile(expr, schema);
  }
  EXPECT_FALSE(prog_off.has_value());

  const std::vector<Row> probes{
      Row({Value(kMin), Value(kMax)}),  // hit in word 0 (extreme values)
      Row({Value(3),
           Value(6)}),  // hit in word 0 (index 2) and word 1 (duplicate at 73)
      Row({Value(210), Value(351)}),  // hit in word 1 (index 71)
      Row({Value(999), Value(888)}),  // clean miss (no ambiguous NULL)
      Row({Value(500),
           Value(123)}),  // partial match w/ ("f1":500,"f2":null) -> NULL
      Row({Value(500),
           Value()}),            // NULL matched vs ("f1":500,"f2":null) -> NULL
      Row({Value(), Value(6)}),  // LHS NULL matches f2=6 of (3,6) -> NULL
      Row({Value(), Value(7777)}),  // LHS NULL never matches any f2 -> FALSE
      Row({Value(), Value()}),      // both NULL -> NULL
  };

  DataChunk batch_in(schema);
  for (const Row& row : probes) {
    batch_in.Append(row);
    const auto expected = expr->TryEvaluate(row, schema);
    const auto got_on = prog_on->TryEvaluateRow(row);
    const auto got_auto = TryEvaluateRowAuto(*prog_on, row);
    ASSERT_TRUE(expected.HasValue()) << row.ToString();
    ASSERT_TRUE(got_on.HasValue()) << row.ToString();
    ASSERT_TRUE(got_auto.HasValue()) << row.ToString();
    EXPECT_EQ(got_on.Value(), expected.Value()) << row.ToString();
    EXPECT_EQ(got_auto.Value(), expected.Value()) << row.ToString();
  }

  const auto batch_out = prog_on->TryEvaluateBatch(batch_in);
  ASSERT_TRUE(batch_out.HasValue());
  ASSERT_EQ(batch_out.Value().Size(), probes.size());
  for (size_t i = 0; i < probes.size(); ++i) {
    const auto expected = expr->TryEvaluate(probes[i], schema);
    ASSERT_TRUE(expected.HasValue());
    EXPECT_EQ(batch_out.Value().ValueAt(i), expected.Value()) << "row " << i;
  }

  // Plain VARCHAR JSON literals must not compile into kRowInMask when the LHS
  // is a STRUCT, preserving TYPE-004's kStruct == kVarChar mismatch error.
  const Expression mismatched_expr = InExpressionExp(
      struct_expr,
      {ConstantValueExp(Value(std::string(R"({"f1":3,"f2":6})")))});
  {
    ScopedEnv enable("TINYLAMB_DISABLE_ROW_IN_MASK", nullptr);
    EXPECT_FALSE(
        BytecodeCompiler::Compile(mismatched_expr, schema).has_value());
  }
  EXPECT_EQ(mismatched_expr->TryEvaluate(probes[1], schema).GetStatus(),
            Status::kInvalidArgument);
}

TEST(BytecodeTest, CaseDoublePromotionFallsBackOnMixedTypeBranch) {
  const Schema schema("s", {Column("col_i", ValueType::kInt64),
                            Column("col_d", ValueType::kDouble),
                            Column("col_s", ValueType::kVarChar)});
  const Row row({Value(int64_t{1}), Value(0.0), Value("qqqq")});
  const Expression mixed_branch =
      CaseExpressionExp({{ColumnValueExp("col_i"), ColumnValueExp("col_s")},
                         {ColumnValueExp("col_i"), ColumnValueExp("col_i")}},
                        nullptr);
  const Expression outer =
      CaseExpressionExp({{ColumnValueExp("col_i"), mixed_branch},
                         {ColumnValueExp("col_i"), ColumnValueExp("col_d")}},
                        ColumnValueExp("col_i"));

  const auto compiled = BytecodeCompiler::Compile(outer, schema);

  EXPECT_FALSE(compiled.has_value());
  ASSIGN_OR_ASSERT_FAIL(Value, ast_val, outer->TryEvaluate(row, schema));
  EXPECT_EQ(ast_val, Value("qqqq"));
}

TEST(BytecodeTest, RejectsOutOfBoundsAndNonPositiveJumpTargets) {
  const Schema schema("s", {Column("x", ValueType::kInt64)});
  const Row row({Value(int64_t{1})});
  DataChunk batch(schema);
  batch.Append(row);

  for (const int32_t bad_offset : {int32_t{-1}, int32_t{0}, int32_t{100}}) {
    for (const BytecodeOp op :
         {BytecodeOp::kJump, BytecodeOp::kJumpIfTrue, BytecodeOp::kJumpIfFalse,
          BytecodeOp::kJumpIfNotNull}) {
      BytecodeProgram program;
      uint16_t const_idx = 0;
      if (op == BytecodeOp::kJumpIfFalse) {
        ASSERT_TRUE(program.AddConstant(Value(int64_t{0}), &const_idx));
        program.AddInstruction(
            {.opcode = BytecodeOp::kLoadConstant, .operand = const_idx});
      } else if (op != BytecodeOp::kJump) {
        ASSERT_TRUE(program.AddConstant(Value(int64_t{1}), &const_idx));
        program.AddInstruction(
            {.opcode = BytecodeOp::kLoadConstant, .operand = const_idx});
      }
      const size_t jump_idx = program.Size();
      program.AddInstruction({.opcode = op});
      ASSERT_TRUE(program.SetJumpTarget(jump_idx, bad_offset));
      uint16_t tail_idx = 0;
      ASSERT_TRUE(program.AddConstant(Value(int64_t{42}), &tail_idx));
      program.AddInstruction(
          {.opcode = BytecodeOp::kLoadConstant, .operand = tail_idx});

      const auto row_res = program.TryEvaluateRow(row);
      const auto batch_res = program.TryEvaluateBatch(batch);

      EXPECT_FALSE(row_res.HasValue())
          << "op=" << static_cast<int>(op) << " offset=" << bad_offset;
      EXPECT_EQ(row_res.GetStatus(), Status::kCorrupt);
      EXPECT_FALSE(batch_res.HasValue())
          << "op=" << static_cast<int>(op) << " offset=" << bad_offset;
      EXPECT_EQ(batch_res.GetStatus(), Status::kCorrupt);
    }
  }
}

TEST(BytecodeTest, FilterContextXorDoesNotIntroduceNotOnNonBoolInt64) {
  const Schema schema("s", {Column("col_i", ValueType::kInt64)});
  const Row row({Value(int64_t{2})});
  const Expression expr = BinaryExpressionExp(
      ColumnValueExp("col_i"), BinaryOperation::kXor, ColumnValueExp("col_i"));

  const auto compiled = BytecodeCompiler::Compile(
      expr, schema, BytecodeCompiler::Context::kFilter);

  if (!compiled.has_value()) {
    FAIL() << "expected compiled bytecode";
  }
  EXPECT_FALSE(expr->TryEvaluate(row, schema).HasValue());
  EXPECT_FALSE(compiled->TryEvaluateRow(row).HasValue());
}

TEST(BytecodeTest, FilterOrderingDoesNotReorderThrowingNotBehindFalse) {
  const Schema schema("s", {Column("col_i", ValueType::kInt64),
                            Column("col_d", ValueType::kDouble)});
  const Row row({Value(int64_t{0}), Value(1.5)});
  const Expression expr = BinaryExpressionExp(
      UnaryExpressionExp(ColumnValueExp("col_d"), UnaryOperation::kNot),
      BinaryOperation::kAnd, ColumnValueExp("col_i"));

  const auto compiled = BytecodeCompiler::Compile(
      expr, schema, BytecodeCompiler::Context::kFilter);

  if (!compiled.has_value()) {
    FAIL() << "expected compiled bytecode";
  }
  EXPECT_FALSE(expr->TryEvaluate(row, schema).HasValue());
  EXPECT_FALSE(compiled->TryEvaluateRow(row).HasValue());
}

TEST(BytecodeTest, CaseDoublePromotionFallsBackOnNestedMixedCaseBranch) {
  const Schema schema("s", {Column("col_i", ValueType::kInt64),
                            Column("col_d", ValueType::kDouble)});
  const Row row({Value(int64_t{1}), Value(1.5)});
  const Expression inner_mixed = CaseExpressionExp(
      {{ColumnValueExp("col_i"), ConstantValueExp(Value::DateFromDays(10))},
       {ColumnValueExp("col_i"), ConstantValueExp(Value(-1.0))}},
      ColumnValueExp("col_i"));
  const Expression mid = CaseExpressionExp(
      {{ColumnValueExp("col_i"), inner_mixed}}, ColumnValueExp("col_i"));
  const Expression outer = CaseExpressionExp({{ColumnValueExp("col_i"), mid}},
                                             ColumnValueExp("col_d"));

  const auto compiled = BytecodeCompiler::Compile(outer, schema);

  EXPECT_FALSE(compiled.has_value());
  ASSIGN_OR_ASSERT_FAIL(Value, ast_val, outer->TryEvaluate(row, schema));
  EXPECT_EQ(ast_val.type, ValueType::kDate);
}

TEST(BytecodeTest,
     ScalarExpressionCacheKeyTracksTimezoneAndRejectsCompoundCasts) {
  const Schema schema("s", {Column("x", ValueType::kVarChar)});
  const Expression date_cast = CastExpressionExp(ColumnValueExp("x"), "DATE");
  const std::string saved_tz(GetDefaultTimeZone());
  SetDefaultTimeZone("UTC");
  const auto key_utc = ScalarExpressionCacheKey({date_cast}, schema);
  SetDefaultTimeZone("Asia/Tokyo");
  const auto key_tokyo = ScalarExpressionCacheKey({date_cast}, schema);
  SetDefaultTimeZone(saved_tz);
  if (!key_utc.has_value() || !key_tokyo.has_value()) {
    FAIL() << "expected cache keys";
  }
  EXPECT_NE(*key_utc, *key_tokyo);

  const Expression compound_cast =
      CastExpressionExp(ColumnValueExp("x"), "STRUCT<a TIMESTAMP>");
  EXPECT_FALSE(ScalarExpressionCacheKey({compound_cast}, schema).has_value());
}

TEST(BytecodeTest, ColumnarFastBatchHandlesRollbackSelectionAndNullErrorPtr) {
  const Schema schema(
      "s", {Column("a", ValueType::kDouble), Column("b", ValueType::kDouble),
            Column("i", ValueType::kInt64)});
  const Expression div = BinaryExpressionExp(
      ColumnValueExp("a"), BinaryOperation::kDivide, ColumnValueExp("b"));
  const auto program = BytecodeCompiler::Compile(div, schema);
  if (!program.has_value()) {
    FAIL() << "expected compiled program";
  }

  std::vector<double> col_a = {10.0, 20.0};
  std::vector<double> col_b = {2.0, 0.0};
  std::vector<int64_t> col_i = {1, 2};
  std::array<BytecodeColumnView, 3> views{{
      BytecodeColumnView{.type = ValueType::kDouble,
                         .ints = reinterpret_cast<const int64_t*>(col_a.data()),
                         .doubles = col_a.data()},
      BytecodeColumnView{.type = ValueType::kDouble,
                         .ints = reinterpret_cast<const int64_t*>(col_b.data()),
                         .doubles = col_b.data()},
      BytecodeColumnView{.type = ValueType::kInt64, .ints = col_i.data()},
  }};
  BytecodeColumnSink sink;
  std::vector<double> out_d = {99.0};
  std::vector<uint8_t> out_n = {0};
  sink.type = ValueType::kDouble;
  sink.has_null = true;
  sink.nulls = &out_n;
  sink.doubles = &out_d;
  Status err;
  EXPECT_EQ(
      program->TryEvaluateColumnarBatch(views, nullptr, 2, &sink, nullptr),
      BytecodeProgram::FastEval::kError);
  EXPECT_EQ(out_d.size(), 1U);
  EXPECT_EQ(out_n.size(), 1U);

  const Expression mul = BinaryExpressionExp(
      ColumnValueExp("a"), BinaryOperation::kMultiply, ColumnValueExp("b"));
  const auto mul_prog = BytecodeCompiler::Compile(mul, schema);
  if (!mul_prog.has_value()) {
    FAIL() << "expected compiled mul program";
  }
  col_b[1] = 4.0;
  constexpr std::array<uint32_t, 1> sel{1};
  EXPECT_EQ(mul_prog->TryEvaluateColumnarBatch(views, sel.data(), sel.size(),
                                               &sink, &err),
            BytecodeProgram::FastEval::kDone);
  ASSERT_EQ(out_d.size(), 2U);
  EXPECT_DOUBLE_EQ(out_d[1], 80.0);

  Value fast_val;
  EXPECT_EQ(program->TryEvaluateRowFast(
                Row({Value(10.0), Value(0.0), Value(1)}), &fast_val, nullptr),
            BytecodeProgram::FastEval::kError);
}

TEST(BytecodeTest, SubstrUtf8StringSetRangeReciprocalAndNullTransitionBatch) {
  const Schema schema(
      "s", {Column("i", ValueType::kInt64), Column("s", ValueType::kVarChar),
            Column("d", ValueType::kDouble)});

  const Expression utf8_sub = FunctionCallExp(
      "substr", {ColumnValueExp("s"), ConstantValueExp(Value(int64_t{2})),
                 ConstantValueExp(Value(int64_t{2}))});
  const Expression neg_start = FunctionCallExp(
      "substr", {ColumnValueExp("s"), ConstantValueExp(Value(int64_t{-2}))});
  const Expression neg_len = FunctionCallExp(
      "substr", {ColumnValueExp("s"), ConstantValueExp(Value(int64_t{1})),
                 ConstantValueExp(Value(int64_t{-1}))});
  const auto sub_p = BytecodeCompiler::Compile(utf8_sub, schema);
  const auto neg_p = BytecodeCompiler::Compile(neg_start, schema);
  const auto bad_p = BytecodeCompiler::Compile(neg_len, schema);
  if (!sub_p.has_value() || !neg_p.has_value() || !bad_p.has_value()) {
    FAIL() << "expected compiled substr programs";
  }
  const Row r_utf8(
      {Value(int64_t{5}), Value("a\xc3\xa9\xe2\x82\xacz"), Value(1.5)});
  EXPECT_EQ(TryEvaluateRowAuto(*sub_p, r_utf8).MoveValue(),
            Value("\xc3\xa9\xe2\x82\xac"));
  EXPECT_EQ(TryEvaluateRowAuto(*neg_p, r_utf8).MoveValue(),
            Value("\xe2\x82\xacz"));
  EXPECT_FALSE(TryEvaluateRowAuto(*bad_p, r_utf8).HasValue());

  const Expression str_in = InExpressionExp(
      ColumnValueExp("s"),
      {ConstantValueExp(Value("alpha")), ConstantValueExp(Value("beta")),
       ConstantValueExp(Value("gamma")), ConstantValueExp(Value("delta"))});
  const Expression int_range = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("i"),
                          BinaryOperation::kGreaterThanEquals,
                          ConstantValueExp(Value(int64_t{1}))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kLessThanEquals,
                          ConstantValueExp(Value(int64_t{10}))));
  const Expression rec_div = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kDivide,
                          ConstantValueExp(Value(int64_t{3}))),
      BinaryOperation::kAdd,
      CastExpressionExp(
          BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kModulo,
                              ConstantValueExp(Value(int64_t{3}))),
          "DOUBLE"));
  for (const Expression& expr : {str_in, int_range, rec_div}) {
    const auto p = BytecodeCompiler::Compile(expr, schema);
    if (!p.has_value()) {
      FAIL() << "expected compiled expression";
    }
    EXPECT_EQ(TryEvaluateRowAuto(*p, r_utf8).MoveValue(),
              expr->Evaluate(r_utf8, schema));
  }

  const auto id_i = BytecodeCompiler::Compile(
      BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kAdd,
                          ConstantValueExp(Value(int64_t{1}))),
      schema);
  const auto id_d = BytecodeCompiler::Compile(
      BinaryExpressionExp(ColumnValueExp("d"), BinaryOperation::kAdd,
                          ConstantValueExp(Value(1.0))),
      schema);
  const auto id_s = BytecodeCompiler::Compile(ColumnValueExp("s"), schema);
  if (!id_i.has_value() || !id_d.has_value() || !id_s.has_value()) {
    FAIL() << "expected compiled identity programs";
  }

  DataChunk null_first(schema);
  null_first.Append(Row({Value(), Value(), Value()}));
  null_first.Append(Row({Value(int64_t{2}), Value("ok"), Value(2.5)}));
  null_first.Append(Row({Value(), Value(), Value()}));
  EXPECT_EQ(id_i->TryEvaluateBatch(null_first).MoveValue().Size(), 3U);
  EXPECT_EQ(id_d->TryEvaluateBatch(null_first).MoveValue().Size(), 3U);
  EXPECT_EQ(id_s->TryEvaluateBatch(null_first).MoveValue().Size(), 3U);

  const std::vector<int64_t> raw_i = {0, 2, 0};
  const std::vector<double> raw_d = {0.0, 2.5, 0.0};
  const std::vector<std::string_view> raw_s = {"", "ok", ""};
  const std::vector<uint8_t> raw_n = {1, 0, 1};
  const std::array<BytecodeColumnView, 3> views{{
      BytecodeColumnView{.type = ValueType::kInt64,
                         .has_null = true,
                         .nulls = raw_n.data(),
                         .ints = raw_i.data()},
      BytecodeColumnView{.type = ValueType::kVarChar,
                         .has_null = true,
                         .nulls = raw_n.data(),
                         .strings = raw_s.data()},
      BytecodeColumnView{.type = ValueType::kDouble,
                         .has_null = true,
                         .nulls = raw_n.data(),
                         .doubles = raw_d.data()},
  }};
  std::vector<int64_t> ivals;
  std::vector<double> dvals;
  std::vector<std::string_view> svals;
  std::vector<uint8_t> inulls, dnulls, snulls;
  BytecodeColumnSink sink_i{.type = ValueType::kNull,
                            .is_uniform = true,
                            .has_null = false,
                            .nulls = &inulls,
                            .ints = &ivals};
  BytecodeColumnSink sink_d{.type = ValueType::kNull,
                            .is_uniform = true,
                            .has_null = false,
                            .nulls = &dnulls,
                            .doubles = &dvals};
  BytecodeColumnSink sink_s{.type = ValueType::kNull,
                            .is_uniform = true,
                            .has_null = false,
                            .nulls = &snulls,
                            .strings = &svals};
  Status st;
  EXPECT_EQ(id_i->TryEvaluateColumnarBatch(views, nullptr, 3, &sink_i, &st),
            BytecodeProgram::FastEval::kDone);
  EXPECT_EQ(id_d->TryEvaluateColumnarBatch(views, nullptr, 3, &sink_d, &st),
            BytecodeProgram::FastEval::kDone);
  EXPECT_EQ(id_s->TryEvaluateColumnarBatch(views, nullptr, 3, &sink_s, &st),
            BytecodeProgram::FastEval::kDone);
  EXPECT_TRUE(sink_i.has_null);
  EXPECT_EQ(inulls, (std::vector<uint8_t>{1, 0, 1}));
  EXPECT_EQ(svals[1], "ok");
}

TEST(BytecodeTest,
     TryEvaluateRowFastCoversUnaryDoubleExtractCastAbsInSubstrAndRowMask) {
  const Schema schema(
      "t", {Column("i", ValueType::kInt64), Column("d", ValueType::kDouble),
            Column("s", ValueType::kVarChar), Column("dt", ValueType::kDate)});
  const Value dv = Value::DateFromDays(20527);
  const Row row({Value(int64_t{7}), Value(2.5), Value("hello"), dv});
  const Row null_row({Value(), Value(), Value(), Value()});
  const Row bad_row({Value(int64_t{5}), Value(-4.0), Value("beta"), dv});
  const Row min_row({Value(std::numeric_limits<int64_t>::min()),
                     Value(std::numeric_limits<double>::quiet_NaN()), Value(),
                     dv});

  const auto eval_fast = [&](const Expression& expr, const Row& r,
                             BytecodeProgram::FastEval* status, Value* out,
                             Status* err) {
    auto prog = BytecodeCompiler::Compile(expr, schema);
    if (!(prog.has_value())) {
      FAIL() << "Expected a value for prog" << expr->ToString();
    }
    *status = prog->TryEvaluateRowFast(r, out, err);
  };

  Value out;
  Status err;
  BytecodeProgram::FastEval st{};

  // kBinaryDouble across all operators + NaN + div-by-zero + double % double
  // error
  for (BinaryOperation op : {
           BinaryOperation::kEquals,
           BinaryOperation::kNotEquals,
           BinaryOperation::kLessThan,
           BinaryOperation::kLessThanEquals,
           BinaryOperation::kGreaterThan,
           BinaryOperation::kGreaterThanEquals,
           BinaryOperation::kAdd,
           BinaryOperation::kSubtract,
           BinaryOperation::kMultiply,
           BinaryOperation::kDivide,
       }) {
    const Expression expr = BinaryExpressionExp(ColumnValueExp("d"), op,
                                                ConstantValueExp(Value(1.5)));
    eval_fast(expr, row, &st, &out, &err);
    EXPECT_EQ(st, BytecodeProgram::FastEval::kDone);
    EXPECT_EQ(out, expr->Evaluate(row, schema));
    eval_fast(expr, min_row, &st, &out, &err);
    EXPECT_EQ(st, BytecodeProgram::FastEval::kDone);
  }
  eval_fast(BinaryExpressionExp(ColumnValueExp("d"), BinaryOperation::kDivide,
                                ConstantValueExp(Value(0.0))),
            row, &st, &out, &err);
  EXPECT_EQ(st, BytecodeProgram::FastEval::kError);
  eval_fast(BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kModulo,
                                ConstantValueExp(Value(2.5))),
            row, &st, &out, &err);
  EXPECT_EQ(st, BytecodeProgram::FastEval::kDone);

  // kUnaryInt64 / kUnaryDouble: IS TRUE/NOT TRUE/FALSE/NOT FALSE, NOT, MINUS,
  // BITWISE_NOT
  for (UnaryOperation uop :
       {UnaryOperation::kIsTrue, UnaryOperation::kIsNotTrue,
        UnaryOperation::kIsFalse, UnaryOperation::kIsNotFalse}) {
    const Expression cmp =
        BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{7})));
    const Expression expr = UnaryExpressionExp(cmp, uop);
    eval_fast(expr, row, &st, &out, &err);
    EXPECT_EQ(st, BytecodeProgram::FastEval::kDone);
    eval_fast(expr, null_row, &st, &out, &err);
    EXPECT_EQ(st, BytecodeProgram::FastEval::kDone);
    eval_fast(UnaryExpressionExp(ColumnValueExp("i"), uop), row, &st, &out,
              &err);
    EXPECT_EQ(st, BytecodeProgram::FastEval::kError);
  }
  eval_fast(
      UnaryExpressionExp(
          BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kEquals,
                              ConstantValueExp(Value(int64_t{7}))),
          UnaryOperation::kNot),
      row, &st, &out, &err);
  EXPECT_EQ(st, BytecodeProgram::FastEval::kDone);
  eval_fast(UnaryExpressionExp(ColumnValueExp("i"), UnaryOperation::kNot),
            null_row, &st, &out, &err);
  EXPECT_EQ(st, BytecodeProgram::FastEval::kDone);
  eval_fast(UnaryExpressionExp(ColumnValueExp("d"), UnaryOperation::kMinus),
            row, &st, &out, &err);
  EXPECT_EQ(st, BytecodeProgram::FastEval::kDone);
  eval_fast(UnaryExpressionExp(ColumnValueExp("i"), UnaryOperation::kMinus),
            row, &st, &out, &err);
  EXPECT_EQ(st, BytecodeProgram::FastEval::kDone);
  eval_fast(UnaryExpressionExp(ColumnValueExp("i"), UnaryOperation::kMinus),
            min_row, &st, &out, &err);
  EXPECT_EQ(st, BytecodeProgram::FastEval::kError);
  eval_fast(
      UnaryExpressionExp(ColumnValueExp("i"), UnaryOperation::kBitwiseNot), row,
      &st, &out, &err);
  EXPECT_EQ(st, BytecodeProgram::FastEval::kDone);
  eval_fast(
      UnaryExpressionExp(ColumnValueExp("i"), UnaryOperation::kBitwiseNot),
      null_row, &st, &out, &err);
  EXPECT_EQ(st, BytecodeProgram::FastEval::kDone);

  // kExtractDatePart, kAbs, kCast
  for (const char* part : {"extract_year", "extract_month", "extract_day"}) {
    const Expression ext = FunctionCallExp(part, {ColumnValueExp("dt")});
    eval_fast(ext, row, &st, &out, &err);
    EXPECT_EQ(st, BytecodeProgram::FastEval::kDone);
    eval_fast(ext, null_row, &st, &out, &err);
    EXPECT_EQ(st, BytecodeProgram::FastEval::kDone);
  }
  eval_fast(FunctionCallExp("abs", {ColumnValueExp("d")}), bad_row, &st, &out,
            &err);
  EXPECT_EQ(st, BytecodeProgram::FastEval::kDone);
  eval_fast(FunctionCallExp("abs", {ColumnValueExp("i")}), min_row, &st, &out,
            &err);
  EXPECT_EQ(st, BytecodeProgram::FastEval::kError);
  eval_fast(CastExpressionExp(ColumnValueExp("dt"), "DATE", false), row, &st,
            &out, &err);
  EXPECT_EQ(st, BytecodeProgram::FastEval::kDone);
  eval_fast(CastExpressionExp(ColumnValueExp("i"), "FLOAT64", false), row, &st,
            &out, &err);
  EXPECT_EQ(st, BytecodeProgram::FastEval::kDone);

  // kInStringSet, kInt64InRange, kSubstr, kDivInt64Const, kModInt64Const
  const Expression in_str =
      InExpressionExp(ColumnValueExp("s"), {ConstantValueExp(Value("hello")),
                                            ConstantValueExp(Value("world")),
                                            ConstantValueExp(Value())});
  eval_fast(in_str, row, &st, &out, &err);
  EXPECT_EQ(st, BytecodeProgram::FastEval::kDone);
  eval_fast(in_str, bad_row, &st, &out, &err);
  EXPECT_EQ(st, BytecodeProgram::FastEval::kDone);
  eval_fast(in_str, null_row, &st, &out, &err);
  EXPECT_EQ(st, BytecodeProgram::FastEval::kDone);

  eval_fast(InExpressionExp(ColumnValueExp("i"),
                            {ConstantValueExp(Value(int64_t{6})),
                             ConstantValueExp(Value(int64_t{7})),
                             ConstantValueExp(Value(int64_t{8})),
                             ConstantValueExp(Value(int64_t{9}))}),
            row, &st, &out, &err);
  EXPECT_EQ(st, BytecodeProgram::FastEval::kDone);

  eval_fast(FunctionCallExp("substr", {ColumnValueExp("s"),
                                       ConstantValueExp(Value(int64_t{2})),
                                       ConstantValueExp(Value(int64_t{3}))}),
            row, &st, &out, &err);
  EXPECT_EQ(st, BytecodeProgram::FastEval::kDone);
  eval_fast(FunctionCallExp("substr", {ColumnValueExp("s"),
                                       ConstantValueExp(Value(int64_t{2})),
                                       ConstantValueExp(Value(int64_t{-1}))}),
            row, &st, &out, &err);
  EXPECT_EQ(st, BytecodeProgram::FastEval::kError);

  eval_fast(BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kDivide,
                                ConstantValueExp(Value(int64_t{3}))),
            row, &st, &out, &err);
  EXPECT_EQ(st, BytecodeProgram::FastEval::kDone);
  eval_fast(BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kModulo,
                                ConstantValueExp(Value(int64_t{3}))),
            row, &st, &out, &err);
  EXPECT_EQ(st, BytecodeProgram::FastEval::kDone);

  // kRowInMask via (i, j) IN ((7, 3), (5, -4), (7, NULL))
  const Schema pair_schema(
      "p", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const Expression row_lhs = FunctionCallExp(
      "__struct_json__",
      {ConstantValueExp(Value("f1")), ColumnValueExp("a"),
       ConstantValueExp(Value(0)), ConstantValueExp(Value("f2")),
       ColumnValueExp("b"), ConstantValueExp(Value(0))});
  const Expression row_in = InExpressionExp(
      row_lhs, {ConstantValueExp(Value::Struct(
                    {{"f1", Value(int64_t{7})}, {"f2", Value(int64_t{3})}})),
                ConstantValueExp(Value::Struct(
                    {{"f1", Value(int64_t{5})}, {"f2", Value(int64_t{-4})}})),
                ConstantValueExp(Value::Struct(
                    {{"f1", Value(int64_t{7})}, {"f2", Value()}}))});
  if (auto pair_prog = BytecodeCompiler::Compile(row_in, pair_schema);
      pair_prog.has_value()) {
    const Row r_match({Value(int64_t{5}), Value(int64_t{-4})});
    const Row r_null({Value(int64_t{7}), Value(int64_t{99})});
    const Row r_miss({Value(int64_t{1}), Value(int64_t{2})});
    EXPECT_EQ(pair_prog->TryEvaluateRowFast(r_match, &out, &err),
              BytecodeProgram::FastEval::kDone);
    EXPECT_EQ(out, Value(int64_t{1}));
    EXPECT_EQ(pair_prog->TryEvaluateRowFast(r_null, &out, &err),
              BytecodeProgram::FastEval::kDone);
    EXPECT_TRUE(out.IsNull());
    EXPECT_EQ(pair_prog->TryEvaluateRowFast(r_miss, &out, &err),
              BytecodeProgram::FastEval::kDone);
    EXPECT_EQ(out, Value(int64_t{0}));
  }

  // Columnar batch double ops (Mul/Add/Sub/Div with and without selection,
  // plus divide-by-zero and overflow rollback)
  const Schema dbl_schema("dbl", {Column("x", ValueType::kDouble),
                                  Column("y", ValueType::kDouble)});
  const std::vector<double> vx = {2.0, 4.0, 1e308, 6.0};
  const std::vector<double> vy = {1.5, 2.0, 1e-10, 0.0};
  const std::array<BytecodeColumnView, 2> dbl_views{{
      BytecodeColumnView{
          .type = ValueType::kDouble, .has_null = false, .doubles = vx.data()},
      BytecodeColumnView{
          .type = ValueType::kDouble, .has_null = false, .doubles = vy.data()},
  }};
  const std::array<uint32_t, 2> sel_idx{{0, 1}};
  for (BinaryOperation bop :
       {BinaryOperation::kMultiply, BinaryOperation::kAdd,
        BinaryOperation::kSubtract, BinaryOperation::kDivide}) {
    const Expression expr =
        BinaryExpressionExp(ColumnValueExp("x"), bop, ColumnValueExp("y"));
    auto prog = BytecodeCompiler::Compile(expr, dbl_schema);
    if (!prog.has_value()) {
      FAIL() << "expected compiled program";
    }
    std::vector<double> dvals;
    std::vector<uint8_t> dnulls;
    BytecodeColumnSink dsink{.type = ValueType::kNull,
                             .is_uniform = true,
                             .has_null = false,
                             .nulls = &dnulls,
                             .doubles = &dvals};
    EXPECT_EQ(
        prog->TryEvaluateColumnarBatch(dbl_views, nullptr, 2, &dsink, &err),
        BytecodeProgram::FastEval::kDone);
    EXPECT_EQ(prog->TryEvaluateColumnarBatch(dbl_views, sel_idx.data(), 2,
                                             &dsink, &err),
              BytecodeProgram::FastEval::kDone);
  }
  const Expression div_expr = BinaryExpressionExp(
      ColumnValueExp("x"), BinaryOperation::kDivide, ColumnValueExp("y"));
  auto div_prog = BytecodeCompiler::Compile(div_expr, dbl_schema);
  if (!div_prog.has_value()) {
    FAIL() << "expected compiled div program";
  }
  const std::array<uint32_t, 2> sel_overflow{{0, 2}};
  const std::array<uint32_t, 2> sel_div0{{0, 3}};
  std::vector<double> dvals;
  std::vector<uint8_t> dnulls;
  BytecodeColumnSink dsink{.type = ValueType::kNull,
                           .is_uniform = true,
                           .has_null = false,
                           .nulls = &dnulls,
                           .doubles = &dvals};
  EXPECT_EQ(div_prog->TryEvaluateColumnarBatch(dbl_views, sel_overflow.data(),
                                               2, &dsink, &err),
            BytecodeProgram::FastEval::kError);
  EXPECT_EQ(div_prog->TryEvaluateColumnarBatch(dbl_views, sel_div0.data(), 2,
                                               &dsink, &err),
            BytecodeProgram::FastEval::kError);
}

TEST(BytecodeTest, ColumnarBatchFallbackCoversXorDistinctAndRowFastOps) {
  const Schema schema(
      "t", {Column("i", ValueType::kInt64), Column("d", ValueType::kDouble),
            Column("s", ValueType::kVarChar), Column("dt", ValueType::kDate)});
  const std::vector<int64_t> vi = {7, 0, std::numeric_limits<int64_t>::min()};
  const std::vector<double> vd = {2.5, 0.0,
                                  std::numeric_limits<double>::quiet_NaN()};
  const std::vector<std::string_view> vs = {"hello", "beta", ""};
  const std::vector<int64_t> vdt = {20527, 20528, 0};
  const std::vector<uint8_t> vn = {0, 1, 0};
  const std::array<BytecodeColumnView, 4> views{{
      BytecodeColumnView{.type = ValueType::kInt64,
                         .has_null = true,
                         .nulls = vn.data(),
                         .ints = vi.data()},
      BytecodeColumnView{.type = ValueType::kDouble,
                         .has_null = true,
                         .nulls = vn.data(),
                         .doubles = vd.data()},
      BytecodeColumnView{.type = ValueType::kVarChar,
                         .has_null = true,
                         .nulls = vn.data(),
                         .strings = vs.data()},
      BytecodeColumnView{.type = ValueType::kDate,
                         .has_null = true,
                         .nulls = vn.data(),
                         .ints = vdt.data()},
  }};

  const auto run_batch = [&](const Expression& expr, size_t n = 3) {
    auto prog = BytecodeCompiler::Compile(expr, schema);
    if (!prog.has_value()) {
      return BytecodeProgram::FastEval::kUnsupported;
    }
    std::vector<uint8_t> out_n;
    std::vector<int64_t> out_i;
    std::vector<double> out_d;
    std::vector<std::string_view> out_s;
    std::vector<Value> out_fb;
    BytecodeColumnSink sink{.type = ValueType::kNull,
                            .is_uniform = true,
                            .has_null = false,
                            .nulls = &out_n,
                            .ints = &out_i,
                            .doubles = &out_d,
                            .strings = &out_s,
                            .fallback = &out_fb};
    Status st;
    return prog->TryEvaluateColumnarBatch(views, nullptr, n, &sink, &st);
  };

  // Multi-op expressions exercise the per-row columnar interpreter loop.
  for (BinaryOperation bop :
       {BinaryOperation::kIsDistinctFrom, BinaryOperation::kIsNotDistinctFrom,
        BinaryOperation::kEquals, BinaryOperation::kLessThan,
        BinaryOperation::kModulo}) {
    const Expression lhs =
        BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kAdd,
                            ConstantValueExp(Value(int64_t{0})));
    EXPECT_NE(run_batch(BinaryExpressionExp(lhs, bop, ColumnValueExp("d")), 2),
              BytecodeProgram::FastEval::kError);
  }
  {
    const Expression lhs =
        BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{7})));
    const Expression rhs =
        BinaryExpressionExp(ColumnValueExp("d"), BinaryOperation::kEquals,
                            ConstantValueExp(Value(1.5)));
    EXPECT_NE(
        run_batch(BinaryExpressionExp(lhs, BinaryOperation::kXor, rhs), 2),
        BytecodeProgram::FastEval::kError);
  }
  for (UnaryOperation uop :
       {UnaryOperation::kIsTrue, UnaryOperation::kIsNotTrue,
        UnaryOperation::kIsFalse, UnaryOperation::kIsNotFalse,
        UnaryOperation::kBitwiseNot, UnaryOperation::kMinus}) {
    const Expression arg =
        (uop == UnaryOperation::kBitwiseNot || uop == UnaryOperation::kMinus)
            ? ColumnValueExp("i")
            : BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kEquals,
                                  ConstantValueExp(Value(int64_t{7})));
    EXPECT_EQ(run_batch(arg.get() ? UnaryExpressionExp(arg, uop) : arg, 2),
              BytecodeProgram::FastEval::kDone);
  }
  EXPECT_EQ(
      run_batch(UnaryExpressionExp(ColumnValueExp("i"), UnaryOperation::kMinus),
                3),
      BytecodeProgram::FastEval::kError);
  EXPECT_EQ(run_batch(FunctionCallExp("abs", {ColumnValueExp("d")}), 2),
            BytecodeProgram::FastEval::kDone);
  EXPECT_EQ(
      run_batch(FunctionCallExp("extract_year", {ColumnValueExp("dt")}), 2),
      BytecodeProgram::FastEval::kDone);
  EXPECT_EQ(
      run_batch(FunctionCallExp("extract_month", {ColumnValueExp("dt")}), 2),
      BytecodeProgram::FastEval::kDone);
  EXPECT_EQ(
      run_batch(FunctionCallExp("extract_day", {ColumnValueExp("dt")}), 2),
      BytecodeProgram::FastEval::kDone);
  EXPECT_EQ(run_batch(InExpressionExp(ColumnValueExp("s"),
                                      {ConstantValueExp(Value("hello")),
                                       ConstantValueExp(Value())}),
                      2),
            BytecodeProgram::FastEval::kDone);
  EXPECT_EQ(run_batch(FunctionCallExp("substr",
                                      {ColumnValueExp("s"),
                                       ConstantValueExp(Value(int64_t{2})),
                                       ConstantValueExp(Value(int64_t{2}))}),
                      2),
            BytecodeProgram::FastEval::kDone);
}

TEST(BytecodeTest, VectorizedTryEvaluateBatchParity) {
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
            Column("x", ValueType::kDouble), Column("y", ValueType::kDouble),
            Column("d1", ValueType::kDate), Column("d2", ValueType::kDate)});
  const double kNan = std::numeric_limits<double>::quiet_NaN();
  const std::vector<Row> rows{
      Row({Value(int64_t{10}), Value(int64_t{3}), Value(1.5), Value(2.5),
           Value::DateFromDays(100), Value::DateFromDays(200)}),
      Row({Value(int64_t{-5}), Value(int64_t{0}), Value(kNan), Value(2.5),
           Value::DateFromDays(200), Value::DateFromDays(200)}),
      Row({Value(), Value(int64_t{7}), Value(3.0), Value(), Value(),
           Value::DateFromDays(150)}),
      Row({Value(int64_t{0}), Value(std::numeric_limits<int64_t>::max()),
           Value(4.0), Value(kNan), Value::DateFromDays(300),
           Value::DateFromDays(100)}),
  };
  DataChunk chunk(schema);
  for (const Row& r : rows) {
    chunk.Append(r);
  }

  const auto check_expr = [&](const Expression& expr) {
    const auto prog = BytecodeCompiler::Compile(expr, schema);
    if (!(prog.has_value())) {
      FAIL() << "Expected a value for prog";
    }
    const auto batch = prog->TryEvaluateBatch(chunk);
    bool expected_err = false;
    std::vector<Value> expected;
    for (const Row& r : rows) {
      const auto v = expr->TryEvaluate(r, schema);
      if (!v.HasValue()) {
        expected_err = true;
        break;
      }
      expected.push_back(v.Value());
    }
    if (expected_err) {
      EXPECT_FALSE(batch.HasValue());
      return;
    }
    ASSERT_TRUE(batch.HasValue());
    ASSERT_EQ(batch.Value().Size(), rows.size());
    for (size_t i = 0; i < rows.size(); ++i) {
      const Value actual = batch.Value().ValueAt(i);
      if (expected[i].IsNull()) {
        EXPECT_TRUE(actual.IsNull()) << "row " << i;
      } else if (expected[i].type == ValueType::kDouble &&
                 std::isnan(expected[i].value.double_value)) {
        EXPECT_EQ(actual.type, ValueType::kDouble);
        EXPECT_TRUE(std::isnan(actual.value.double_value)) << "row " << i;
      } else {
        EXPECT_EQ(actual, expected[i]) << "row " << i;
      }
    }
  };

  // Arithmetic + comparison + logical AND/OR/NOT chains with NULLs and NaN.
  const Expression int_chain = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kAdd,
                          ConstantValueExp(Value(int64_t{2}))),
      BinaryOperation::kMultiply,
      BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kSubtract,
                          ConstantValueExp(Value(int64_t{1}))));
  check_expr(int_chain);

  const Expression dbl_cmp_chain = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kLessThan,
                          ColumnValueExp("y")),
      BinaryOperation::kOr,
      UnaryExpressionExp(
          BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kEquals,
                              ColumnValueExp("y")),
          UnaryOperation::kNot));
  check_expr(dbl_cmp_chain);

  const Expression date_and_chain = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("d1"),
                          BinaryOperation::kLessThanEquals,
                          ColumnValueExp("d2")),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp("d1"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value::DateFromDays(50))));
  check_expr(date_and_chain);

  // Short-circuit overflow suppression: row 3 has a == 0, so (a > 0) is FALSE
  // and (b + 1 > 0) MUST NOT raise integer overflow.
  const Expression short_circuit_ovf = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{0}))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(
          BinaryExpressionExp(ColumnValueExp("b"), BinaryOperation::kAdd,
                              ConstantValueExp(Value(int64_t{1}))),
          BinaryOperation::kGreaterThan, ConstantValueExp(Value(int64_t{0}))));
  check_expr(short_circuit_ovf);

  // Unprotected overflow on row 3 must still fail.
  check_expr(BinaryExpressionExp(ColumnValueExp("b"), BinaryOperation::kAdd,
                                 ConstantValueExp(Value(int64_t{1}))));
}

TEST(BytecodeTest, TryEvaluateColumnarBatchZeroCopyConstantForAndDict) {
  const Schema schema("t", {Column("c_int", ValueType::kInt64),
                            Column("f_int", ValueType::kInt64),
                            Column("d_int", ValueType::kInt64),
                            Column("d_str", ValueType::kVarChar)});

  constexpr size_t kRows = 24;
  std::vector<uint8_t> for_u8(kRows);
  for (size_t i = 0; i < kRows; ++i) {
    for_u8[i] = static_cast<uint8_t>(i * 3);
  }
  const std::vector<int64_t> dict_ints = {10, 20, 0};  // code 2 unused (div 0)
  std::vector<uint8_t> dict_u8(kRows);
  for (size_t i = 0; i < kRows; ++i) {
    dict_u8[i] = (i % 5 == 0) ? BytecodeColumnView::kNarrowNullCode
                              : static_cast<uint8_t>(i % 2);
  }
  const std::string flat_bytes = "alphabeta";
  const std::vector<uint64_t> flat_offsets = {0, 5, 9};
  std::vector<uint32_t> dict_u32(kRows);
  for (size_t i = 0; i < kRows; ++i) {
    dict_u32[i] = (i % 4 == 0) ? BytecodeColumnView::kNullDictCode
                               : static_cast<uint32_t>(i % 2);
  }

  BytecodeColumnView const_v{};
  const_v.type = ValueType::kInt64;
  const_v.encoding = BytecodeColumnView::Encoding::kConstant;
  const_v.const_is_null = false;
  const_v.const_int = 7;

  BytecodeColumnView for_v{};
  for_v.type = ValueType::kInt64;
  for_v.encoding = BytecodeColumnView::Encoding::kFrameOfReference;
  for_v.for_width = 1;
  for_v.for_base = 100;
  for_v.for_bytes = for_u8.data();

  BytecodeColumnView dict_int_v{};
  dict_int_v.type = ValueType::kInt64;
  dict_int_v.has_null = true;
  dict_int_v.encoding = BytecodeColumnView::Encoding::kDictionary;
  dict_int_v.dict_codes_u8 = dict_u8.data();
  dict_int_v.dict_code_count = dict_u8.size();
  dict_int_v.dict_entry_count = dict_ints.size();
  dict_int_v.dict_ints = dict_ints.data();

  BytecodeColumnView dict_str_v{};
  dict_str_v.type = ValueType::kVarChar;
  dict_str_v.has_null = true;
  dict_str_v.encoding = BytecodeColumnView::Encoding::kDictionary;
  dict_str_v.dict_codes_u32 = dict_u32.data();
  dict_str_v.dict_code_count = dict_u32.size();
  dict_str_v.dict_entry_count = 2;
  dict_str_v.dict_flat_str_offsets = flat_offsets.data();
  dict_str_v.dict_flat_str_bytes = flat_bytes.data();
  dict_str_v.dict_flat_str_bytes_size = flat_bytes.size();

  const std::array<BytecodeColumnView, 4> views{
      {const_v, for_v, dict_int_v, dict_str_v}};

  const auto eval_int = [&](const Expression& expr, const uint32_t* sel,
                            size_t n, std::vector<int64_t>* out_i,
                            std::vector<uint8_t>* out_n) {
    auto prog = BytecodeCompiler::Compile(expr, schema);
    EXPECT_TRUE(prog.has_value());
    out_i->clear();
    out_n->clear();
    std::vector<double> out_d;
    std::vector<std::string_view> out_s;
    std::vector<Value> out_fb;
    BytecodeColumnSink sink{.type = ValueType::kInt64,
                            .is_uniform = true,
                            .has_null = false,
                            .nulls = out_n,
                            .ints = out_i,
                            .doubles = &out_d,
                            .strings = &out_s,
                            .fallback = &out_fb};
    Status err;
    return prog->TryEvaluateColumnarBatch(views, sel, n, &sink, &err);
  };

  std::vector<int64_t> out_i;
  std::vector<uint8_t> out_n;
  const Expression const_expr =
      BinaryExpressionExp(ColumnValueExp("c_int"), BinaryOperation::kMultiply,
                          ConstantValueExp(Value(int64_t{6})));
  ASSERT_EQ(eval_int(const_expr, nullptr, kRows, &out_i, &out_n),
            BytecodeProgram::FastEval::kDone);
  ASSERT_EQ(out_i.size(), kRows);
  for (size_t i = 0; i < kRows; ++i) {
    EXPECT_EQ(out_i[i], 42);
  }

  const Expression for_expr = BinaryExpressionExp(
      ColumnValueExp("f_int"), BinaryOperation::kAdd, ColumnValueExp("c_int"));
  ASSERT_EQ(eval_int(for_expr, nullptr, kRows, &out_i, &out_n),
            BytecodeProgram::FastEval::kDone);
  ASSERT_EQ(out_i.size(), kRows);
  for (size_t i = 0; i < kRows; ++i) {
    EXPECT_EQ(out_i[i], 107 + static_cast<int64_t>(i * 3));
  }

  // Single-dict-column memoization: 115 % d_int must skip unused dict entry 0.
  const Expression dict_mod =
      BinaryExpressionExp(ConstantValueExp(Value(int64_t{115})),
                          BinaryOperation::kModulo, ColumnValueExp("d_int"));
  ASSERT_EQ(eval_int(dict_mod, nullptr, kRows, &out_i, &out_n),
            BytecodeProgram::FastEval::kDone);
  ASSERT_EQ(out_i.size(), kRows);
  ASSERT_EQ(out_n.size(), kRows);
  for (size_t i = 0; i < kRows; ++i) {
    if (i % 5 == 0) {
      EXPECT_EQ(out_n[i], 1U);
    } else {
      EXPECT_EQ(out_n[i], 0U);
      EXPECT_EQ(out_i[i], (i % 2 == 0) ? 5 : 15);
    }
  }

  // Flat-buffer VARCHAR dictionary + SUBSTR via single-dict memoized path.
  auto str_prog = BytecodeCompiler::Compile(
      FunctionCallExp("substr", {ColumnValueExp("d_str"),
                                 ConstantValueExp(Value(int64_t{2})),
                                 ConstantValueExp(Value(int64_t{3}))}),
      schema);
  if (!str_prog.has_value()) {
    FAIL() << "expected compiled string program";
  }
  std::vector<uint8_t> str_nulls;
  std::vector<std::string_view> str_out;
  std::vector<Value> str_fb;
  BytecodeColumnSink str_sink{.type = ValueType::kVarChar,
                              .is_uniform = true,
                              .has_null = false,
                              .nulls = &str_nulls,
                              .strings = &str_out,
                              .fallback = &str_fb};
  Status str_err;
  ASSERT_EQ(str_prog->TryEvaluateColumnarBatch(views, nullptr, kRows, &str_sink,
                                               &str_err),
            BytecodeProgram::FastEval::kDone);
  ASSERT_EQ(str_out.size(), kRows);
  ASSERT_EQ(str_nulls.size(), kRows);
  for (size_t i = 0; i < kRows; ++i) {
    if (i % 4 == 0) {
      EXPECT_EQ(str_nulls[i], 1U);
    } else {
      EXPECT_EQ(str_nulls[i], 0U);
      EXPECT_EQ(str_out[i], (i % 2 == 0) ? "lph" : "eta");
    }
  }
}

TEST(BytecodeTest, BytesLengthAndCharLengthMatchAst) {
  const Schema schema("t", {Column("b", ValueType::kBytes)});
  const std::vector<Row> rows{
      Row({Value::Bytes("abc")}),
      Row({Value::Bytes("\xe2\x82\xac")}),
      Row({Value()}),
  };
  DataChunk chunk(schema, rows.size());
  for (const Row& r : rows) {
    chunk.Append(r, RowPosition());
  }

  for (const char* fn :
       {"length", "char_length", "octet_length", "byte_length"}) {
    const Expression expr = FunctionCallExp(fn, {ColumnValueExp("b")});
    auto prog = BytecodeCompiler::Compile(expr, schema);
    if (!(prog.has_value())) {
      FAIL() << "Expected a value for prog" << fn;
    }

    const auto batch_or = prog->TryEvaluateBatch(chunk);
    ASSERT_TRUE(batch_or.HasValue()) << fn;
    const ColumnVector& batch_out = batch_or.Value();
    ASSERT_EQ(batch_out.Size(), rows.size());

    for (size_t i = 0; i < rows.size(); ++i) {
      const auto ast_or = expr->TryEvaluate(rows[i], schema);
      ASSERT_TRUE(ast_or.HasValue()) << fn;
      const auto row_or = prog->TryEvaluateRow(rows[i]);
      ASSERT_TRUE(row_or.HasValue()) << fn;

      EXPECT_EQ(row_or.Value(), ast_or.Value()) << fn << " row=" << i;
      EXPECT_EQ(batch_out.ValueAt(i), ast_or.Value()) << fn << " row=" << i;
    }
    EXPECT_EQ(batch_out.ValueAt(0), Value(int64_t{3})) << fn;
    EXPECT_EQ(batch_out.ValueAt(1), Value(int64_t{3})) << fn;
    EXPECT_TRUE(batch_out.ValueAt(2).IsNull()) << fn;
  }
}

TEST(BytecodeTest, LogicalBinaryOpsRejectNonBoolInBytecodeAndBatch) {
  const Schema schema("t", {Column("a", ValueType::kInt64)});
  DataChunk chunk(schema, 2);
  chunk.Append(Row({Value(int64_t{1})}), RowPosition());
  chunk.Append(Row({Value(int64_t{2})}), RowPosition());

  for (BinaryOperation op :
       {BinaryOperation::kAnd, BinaryOperation::kOr, BinaryOperation::kXor}) {
    const Expression expr = BinaryExpressionExp(ColumnValueExp("a"), op,
                                                ConstantValueExp(Value(true)));
    const auto prog = BytecodeCompiler::Compile(expr, schema);
    if (!(prog.has_value())) {
      FAIL() << "Expected a value for prog";
    }

    const auto ast_bad = expr->TryEvaluate(Row({Value(int64_t{2})}), schema);
    const auto vm_bad = prog->TryEvaluateRow(Row({Value(int64_t{2})}));
    const auto batch_bad = prog->TryEvaluateBatch(chunk);

    EXPECT_FALSE(ast_bad.HasValue());
    EXPECT_FALSE(vm_bad.HasValue());
    EXPECT_FALSE(batch_bad.HasValue());
  }
}

TEST(BytecodeTest, DoubleArithmeticFiniteOverflowMatchesAstInBytecode) {
  const Schema schema(
      "t", {Column("x", ValueType::kDouble), Column("y", ValueType::kDouble)});
  DataChunk chunk(schema, 2);
  chunk.Append(Row({Value(1.0), Value(2.0)}), RowPosition());
  chunk.Append(Row({Value(1e308), Value(1e308)}), RowPosition());

  const Expression add_expr = BinaryExpressionExp(
      ColumnValueExp("x"), BinaryOperation::kAdd, ColumnValueExp("y"));
  const auto prog = BytecodeCompiler::Compile(add_expr, schema);
  if (!(prog.has_value())) {
    FAIL() << "Expected a value for prog";
  }

  const auto ast_ovf =
      add_expr->TryEvaluate(Row({Value(1e308), Value(1e308)}), schema);
  const auto vm_ovf = prog->TryEvaluateRow(Row({Value(1e308), Value(1e308)}));
  const auto batch_ovf = prog->TryEvaluateBatch(chunk);

  ASSERT_FALSE(ast_ovf.HasValue());
  EXPECT_EQ(ast_ovf.GetStatus().GetCode(), StatusCode::kIsInfinity);
  ASSERT_FALSE(vm_ovf.HasValue());
  EXPECT_EQ(vm_ovf.GetStatus().GetCode(), StatusCode::kIsInfinity);
  ASSERT_FALSE(batch_ovf.HasValue());
  EXPECT_EQ(batch_ovf.GetStatus().GetCode(), StatusCode::kIsInfinity);
}

TEST(BytecodeTest, CaseDateVarcharCoercionMatchesAstInBytecode) {
  const Schema schema("t", {Column("flag", ValueType::kInt64)});
  const Value d1 = Value::DateFromDays(ParseDateDays("2024-01-01"));
  const Expression case_expr =
      CaseExpressionExp({{ColumnValueExp("flag"), ConstantValueExp(d1)}},
                        ConstantValueExp(Value("2024-06-01")));

  const auto compiled = BytecodeCompiler::Compile(case_expr, schema);

  EXPECT_FALSE(compiled.has_value());
}

TEST(BytecodeTest, LengthOnOutOfRangeDatePropagatesErrorLikeAst) {
  const Schema schema("t", {Column("d", ValueType::kDate)});
  const Value bad_date = Value::DateFromDays(-719528);
  const Row row({bad_date});
  DataChunk chunk(schema, 1);
  chunk.Append(row, RowPosition());

  for (const std::string fn : {"length", "char_length", "byte_length"}) {
    const Expression expr = FunctionCallExp(fn, {ColumnValueExp("d")});
    const auto ast_res = expr->TryEvaluate(row, schema);
    const auto prog = BytecodeCompiler::Compile(expr, schema);
    if (!(prog.has_value())) {
      FAIL() << "Expected a value for prog" << fn;
    }

    const auto vm_row = prog->TryEvaluateRow(row);
    const auto vm_batch = prog->TryEvaluateBatch(chunk);

    ASSERT_FALSE(ast_res.HasValue()) << fn;
    EXPECT_EQ(ast_res.GetStatus().GetCode(), StatusCode::kInvalidArgument);
    ASSERT_FALSE(vm_row.HasValue()) << fn;
    EXPECT_EQ(vm_row.GetStatus().GetCode(), StatusCode::kInvalidArgument);
    ASSERT_FALSE(vm_batch.HasValue()) << fn;
    EXPECT_EQ(vm_batch.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  }
}

TEST(BytecodeTest, StringSetInAllNullListMatchesAstForIntervalOperand) {
  const Schema varchar_schema("t", {Column("s", ValueType::kVarChar)});
  const Schema interval_schema("t", {Column("s", ValueType::kInterval)});
  // Include an optimizer-resident NULL ParameterSlot so rewriter keeps the
  // 2-element all-NULL IN list intact and bytecode lowers varchar_schema to
  // kInStringSet with an empty table and has_null == true.
  const Expression null_slot = std::make_shared<ParameterSlot>(0, Value());
  const Expression expr = InExpressionExp(
      ColumnValueExp("s"), {ConstantValueExp(Value()), null_slot});
  const Row row({Value::Interval(IntervalValue::Parse("0-0 1 0:0:0"))});

  const auto ast_varchar = expr->TryEvaluate(row, varchar_schema);
  const auto prog_varchar = BytecodeCompiler::Compile(expr, varchar_schema);
  if (!(prog_varchar.has_value())) {
    FAIL() << "Expected a value for prog_varchar";
  }
  ASSERT_TRUE(std::ranges::any_of(
      prog_varchar->Instructions(),
      [](const auto& op) { return op.opcode == BytecodeOp::kInStringSet; }));
  const auto vm_varchar = prog_varchar->TryEvaluateRow(row);

  const auto ast_interval = expr->TryEvaluate(row, interval_schema);
  const auto prog_interval = BytecodeCompiler::Compile(expr, interval_schema);

  ASSERT_TRUE(ast_varchar.HasValue());
  EXPECT_TRUE(ast_varchar.Value().IsNull());
  ASSERT_TRUE(vm_varchar.HasValue());
  EXPECT_TRUE(vm_varchar.Value().IsNull());
  ASSERT_TRUE(ast_interval.HasValue());
  EXPECT_TRUE(ast_interval.Value().IsNull());
  if (prog_interval.has_value()) {
    const auto vm_interval = prog_interval->TryEvaluateRow(row);
    ASSERT_TRUE(vm_interval.HasValue());
    EXPECT_TRUE(vm_interval.Value().IsNull());
  }
}

TEST(BytecodeTest, PreparedValuesParameterSlotLoadsBoundValueInBytecode) {
  const Schema schema("t", {Column("k", ValueType::kInt64)});
  auto prepared =
      std::make_shared<PreparedValues>(std::vector<Value>{Value(int64_t{9})});
  Expression slot =
      std::make_shared<ParameterSlot>(0, ValueType::kInt64, prepared);
  const Expression expr = BinaryExpressionExp(
      ColumnValueExp("k"), BinaryOperation::kGreaterThan, slot);
  const Row row({Value(int64_t{10})});

  const auto ast_res = expr->TryEvaluate(row, schema);
  const auto prog = BytecodeCompiler::Compile(expr, schema);
  if (!(prog.has_value())) {
    FAIL() << "Expected a value for prog";
  }
  const auto vm_res = prog->TryEvaluateRow(row);
  const Expression frozen = FreezeScalarBindings(expr);
  const auto frozen_res = frozen->TryEvaluate(row, schema);

  ASSERT_TRUE(ast_res.HasValue());
  EXPECT_EQ(ast_res.Value(), Value(true));
  ASSERT_TRUE(vm_res.HasValue());
  EXPECT_EQ(vm_res.Value(), Value(true));
  ASSERT_TRUE(frozen_res.HasValue());
  EXPECT_EQ(frozen_res.Value(), Value(true));
}

TEST(BytecodeTest, SubstrHandlesRuntimeBytesCellUnderStaticVarcharSchema) {
  const Schema schema("t", {Column("s", ValueType::kVarChar)});
  const Expression expr = FunctionCallExp(
      "substr", {ColumnValueExp("s"), ConstantValueExp(Value(int64_t{1})),
                 ConstantValueExp(Value(int64_t{2}))});
  const Row row({Value::Bytes("\xE2\x82\xACx")});

  const auto ast_res = expr->TryEvaluate(row, schema);
  const auto prog = BytecodeCompiler::Compile(expr, schema);
  if (!(prog.has_value())) {
    FAIL() << "Expected a value for prog";
  }
  const auto vm_res = prog->TryEvaluateRow(row);

  ASSERT_TRUE(ast_res.HasValue());
  EXPECT_EQ(ast_res.Value(), Value::Bytes("\xE2\x82"));
  ASSERT_TRUE(vm_res.HasValue());
  EXPECT_EQ(vm_res.Value(), ast_res.Value());
}

TEST(BytecodeTest, FastRowThreeOpArithmeticMatchesAstAndEdgeCases) {
  const auto expect_same_status_and_value =
      [](const StatusOr<Value>& expected, BytecodeProgram::FastEval status,
         const Value& actual, const Status& err, const std::string& label) {
        if (!expected.HasValue()) {
          ASSERT_EQ(status, BytecodeProgram::FastEval::kError) << label;
          EXPECT_EQ(err.GetCode(), expected.GetStatus().GetCode()) << label;
          if (label == "int col_col") {
            EXPECT_EQ(err.GetMessage(), expected.GetStatus().GetMessage())
                << label;
          } else {
            // BytecodeCompiler runs DefaultValueRules, which rewrites
            // `a + (-k)` into `a - k` while keeping the same status code.
            const bool both_int_overflow =
                err.GetMessage().starts_with("integer overflow on ") &&
                expected.GetStatus().GetMessage().starts_with(
                    "integer overflow on ");
            if (!both_int_overflow) {
              EXPECT_EQ(err.GetMessage(), expected.GetStatus().GetMessage())
                  << label;
            }
          }
          return;
        }
        ASSERT_EQ(status, BytecodeProgram::FastEval::kDone)
            << label << ": " << err.GetMessage();
        const Value& exp = expected.Value();
        EXPECT_EQ(actual.type, exp.type) << label;
        if (exp.IsNull()) {
          EXPECT_TRUE(actual.IsNull()) << label;
        } else if (exp.type == ValueType::kDouble &&
                   std::isnan(exp.value.double_value)) {
          EXPECT_TRUE(std::isnan(actual.value.double_value)) << label;
        } else if (exp.type == ValueType::kDouble) {
          EXPECT_EQ(actual.value.double_value, exp.value.double_value) << label;
          EXPECT_EQ(std::signbit(actual.value.double_value),
                    std::signbit(exp.value.double_value))
              << label;
        } else {
          EXPECT_EQ(actual, exp) << label;
        }
      };

  const std::vector<BinaryOperation> ops{
      BinaryOperation::kAdd,
      BinaryOperation::kSubtract,
      BinaryOperation::kMultiply,
      BinaryOperation::kDivide,
  };
  constexpr int64_t kMin = std::numeric_limits<int64_t>::min();
  constexpr int64_t kMax = std::numeric_limits<int64_t>::max();
  constexpr double kInf = std::numeric_limits<double>::infinity();
  constexpr double kNan = std::numeric_limits<double>::quiet_NaN();

  const Schema int_schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const std::vector<std::pair<Value, Value>> int_pairs{
      {Value(int64_t{7}), Value(int64_t{3})},
      {Value(int64_t{-7}), Value(int64_t{3})},
      {Value(int64_t{7}), Value(int64_t{0})},
      {Value(), Value(int64_t{3})},
      {Value(int64_t{7}), Value()},
      {Value(), Value()},
      {Value(kMax), Value(int64_t{1})},
      {Value(kMin), Value(int64_t{1})},
      {Value(kMax), Value(int64_t{2})},
      {Value(kMin), Value(int64_t{-1})},
  };
  for (const BinaryOperation op : ops) {
    const Expression col_col =
        BinaryExpressionExp(ColumnValueExp("a"), op, ColumnValueExp("b"));
    const auto prog_col_col = BytecodeCompiler::Compile(col_col, int_schema);
    if (!prog_col_col.has_value()) {
      FAIL() << "col_col failed to compile";
    }
    ASSERT_EQ(prog_col_col->Instructions().size(), 3U);

    for (const auto& [lhs, rhs] : int_pairs) {
      const Row row({lhs, rhs});
      const auto expected = col_col->TryEvaluate(row, int_schema);
      Value actual;
      Status err;

      const auto status = prog_col_col->TryEvaluateRowFast(row, &actual, &err);

      expect_same_status_and_value(expected, status, actual, err,
                                   "int col_col");

      const Expression col_const =
          BinaryExpressionExp(ColumnValueExp("a"), op, ConstantValueExp(rhs));
      const Expression const_col =
          BinaryExpressionExp(ConstantValueExp(lhs), op, ColumnValueExp("b"));
      const auto prog_cc = BytecodeCompiler::Compile(col_const, int_schema);
      const auto prog_kc = BytecodeCompiler::Compile(const_col, int_schema);
      if (prog_cc.has_value() && prog_cc->Instructions().size() == 3U) {
        Value v;
        Status e;
        const auto s = prog_cc->TryEvaluateRowFast(row, &v, &e);
        expect_same_status_and_value(col_const->TryEvaluate(row, int_schema), s,
                                     v, e, "int col_const");
      }
      if (prog_kc.has_value() && prog_kc->Instructions().size() == 3U) {
        Value v;
        Status e;
        const auto s = prog_kc->TryEvaluateRowFast(row, &v, &e);
        expect_same_status_and_value(const_col->TryEvaluate(row, int_schema), s,
                                     v, e, "int const_col");
      }
    }
  }

  const Schema dbl_schema(
      "t", {Column("a", ValueType::kDouble), Column("b", ValueType::kDouble)});
  const std::vector<std::pair<Value, Value>> dbl_pairs{
      {Value(2.5), Value(-1.5)},    {Value(-0.0), Value(1.0)},
      {Value(0.0), Value(-0.0)},    {Value(1.0), Value(-0.0)},
      {Value(1.0), Value(-kInf)},   {Value(kInf), Value(1.0)},
      {Value(kInf), Value(kInf)},   {Value(kInf), Value(0.0)},
      {Value(kNan), Value(1.0)},    {Value(kNan), Value(0.0)},
      {Value(1e308), Value(1e308)}, {Value(-1e308), Value(1e308)},
      {Value(1e308), Value(2.0)},   {Value(1e308), Value(1e-308)},
      {Value(), Value(2.0)},        {Value(2.0), Value()},
      {Value(), Value()},
  };
  for (const BinaryOperation op : ops) {
    const Expression col_col =
        BinaryExpressionExp(ColumnValueExp("a"), op, ColumnValueExp("b"));
    const auto prog = BytecodeCompiler::Compile(col_col, dbl_schema);
    if (!prog.has_value()) {
      FAIL() << "dbl col_col failed to compile";
    }
    ASSERT_EQ(prog->Instructions().size(), 3U);

    for (const auto& [lhs, rhs] : dbl_pairs) {
      const Row row({lhs, rhs});
      const auto expected = col_col->TryEvaluate(row, dbl_schema);
      Value actual;
      Status err;

      const auto status = prog->TryEvaluateRowFast(row, &actual, &err);

      expect_same_status_and_value(expected, status, actual, err,
                                   "dbl col_col");

      BytecodeProgram const_const;
      uint16_t k0 = 0;
      uint16_t k1 = 0;
      ASSERT_TRUE(const_const.AddConstant(lhs, &k0));
      ASSERT_TRUE(const_const.AddConstant(rhs, &k1));
      const_const.AddInstruction(
          {.opcode = BytecodeOp::kLoadConstant, .operand = k0});
      const_const.AddInstruction(
          {.opcode = BytecodeOp::kLoadConstant, .operand = k1});
      const_const.AddInstruction(
          {.opcode = BytecodeOp::kBinaryDouble, .binary = op});
      const_const.SetFastInterpretable(true);
      Value cc_val;
      Status cc_err;
      const auto cc_status =
          const_const.TryEvaluateRowFast(Row(), &cc_val, &cc_err);
      expect_same_status_and_value(expected, cc_status, cc_val, cc_err,
                                   "dbl const_const");
    }
  }

  const Schema mixed_schema(
      "t", {Column("i", ValueType::kInt64), Column("d", ValueType::kDouble)});
  for (const BinaryOperation op : ops) {
    const Expression expr =
        BinaryExpressionExp(ColumnValueExp("i"), op, ColumnValueExp("d"));
    const auto prog = BytecodeCompiler::Compile(expr, mixed_schema);
    if (!prog.has_value()) {
      FAIL() << "mixed expr failed to compile";
    }
    ASSERT_EQ(prog->Instructions().size(), 3U);
    for (const Row& row :
         {Row({Value(int64_t{5}), Value(2.0)}),
          Row({Value(int64_t{5}), Value(-0.0)}), Row({Value(), Value(2.0)}),
          Row({Value(int64_t{5}), Value()})}) {
      Value actual;
      Status err;

      const auto status = prog->TryEvaluateRowFast(row, &actual, &err);

      expect_same_status_and_value(expr->TryEvaluate(row, mixed_schema), status,
                                   actual, err, "mixed int_dbl");
    }
  }

  // Verify unsigned, runtime type mismatch, and out-of-bounds operands fall
  // back identically to the VM contract.
  BytecodeProgram dbl_add;
  dbl_add.AddInstruction({.opcode = BytecodeOp::kLoadColumn, .operand = 0});
  dbl_add.AddInstruction({.opcode = BytecodeOp::kLoadColumn, .operand = 1});
  dbl_add.AddInstruction(
      {.opcode = BytecodeOp::kBinaryDouble, .binary = BinaryOperation::kAdd});
  dbl_add.SetFastInterpretable(true);
  Value out;
  Status err;
  EXPECT_EQ(
      dbl_add.TryEvaluateRowFast(
          Row({Value(int64_t{-1}).WithUnsigned(), Value(1.0)}), &out, &err),
      BytecodeProgram::FastEval::kUnsupported);
  EXPECT_EQ(dbl_add.TryEvaluateRowFast(
                Row({Value(), Value(int64_t{-1}).WithUnsigned()}), &out, &err),
            BytecodeProgram::FastEval::kUnsupported);
  EXPECT_EQ(
      dbl_add.TryEvaluateRowFast(Row({Value(), Value("abc")}), &out, &err),
      BytecodeProgram::FastEval::kDone);
  EXPECT_TRUE(out.IsNull());
  EXPECT_EQ(dbl_add.TryEvaluateRowFast(
                Row({Value(), Value("abc").WithCollation(2)}), &out, &err),
            BytecodeProgram::FastEval::kUnsupported);
  EXPECT_EQ(dbl_add.TryEvaluateRowFast(Row({Value(1.0)}), &out, &err),
            BytecodeProgram::FastEval::kUnsupported);

  BytecodeProgram int_add;
  int_add.AddInstruction({.opcode = BytecodeOp::kLoadColumn, .operand = 0});
  int_add.AddInstruction({.opcode = BytecodeOp::kLoadColumn, .operand = 1});
  int_add.AddInstruction(
      {.opcode = BytecodeOp::kBinaryInt64, .binary = BinaryOperation::kAdd});
  int_add.SetFastInterpretable(true);
  EXPECT_EQ(int_add.TryEvaluateRowFast(Row({Value(), Value(1.5)}), &out, &err),
            BytecodeProgram::FastEval::kDone);
  EXPECT_TRUE(out.IsNull());
  EXPECT_EQ(int_add.TryEvaluateRowFast(Row({Value(int64_t{1}), Value(1.5)}),
                                       &out, &err),
            BytecodeProgram::FastEval::kUnsupported);

  BytecodeProgram bad_const;
  bad_const.AddInstruction({.opcode = BytecodeOp::kLoadConstant, .operand = 5});
  bad_const.AddInstruction({.opcode = BytecodeOp::kLoadColumn, .operand = 0});
  bad_const.AddInstruction(
      {.opcode = BytecodeOp::kBinaryInt64, .binary = BinaryOperation::kAdd});
  bad_const.SetFastInterpretable(true);
  EXPECT_EQ(bad_const.TryEvaluateRowFast(Row({Value(int64_t{1})}), &out, &err),
            BytecodeProgram::FastEval::kError);
  EXPECT_EQ(err.GetCode(), StatusCode::kCorrupt);
}

TEST(BytecodeTest, FastRowInlineAndVectorStackBoundary) {
  // Exactly 16 instructions: 8 loads + 7 adds + 1 unary minus (inline stack).
  const auto make_sum_program = [](size_t terms, bool trailing_negate,
                                   BytecodeProgram* out_prog) {
    uint16_t k = 0;
    ASSERT_TRUE(out_prog->AddConstant(Value(int64_t{1}), &k));
    for (size_t i = 0; i < terms; ++i) {
      out_prog->AddInstruction(
          {.opcode = BytecodeOp::kLoadConstant, .operand = k});
      if (i > 0) {
        out_prog->AddInstruction({.opcode = BytecodeOp::kBinaryInt64,
                                  .binary = BinaryOperation::kAdd});
      }
    }
    if (trailing_negate) {
      out_prog->AddInstruction(
          {.opcode = BytecodeOp::kUnaryInt64, .unary = UnaryOperation::kMinus});
    }
    out_prog->SetFastInterpretable(true);
  };

  BytecodeProgram prog_16;
  make_sum_program(8, true, &prog_16);
  ASSERT_EQ(prog_16.Instructions().size(), 16U);
  BytecodeProgram prog_17;
  make_sum_program(9, false, &prog_17);
  ASSERT_EQ(prog_17.Instructions().size(), 17U);

  Value v16;
  Status e16;
  const auto s16 = prog_16.TryEvaluateRowFast(Row(), &v16, &e16);
  Value v17;
  Status e17;
  const auto s17 = prog_17.TryEvaluateRowFast(Row(), &v17, &e17);

  ASSERT_EQ(s16, BytecodeProgram::FastEval::kDone);
  EXPECT_EQ(v16, Value(int64_t{-8}));
  ASSERT_EQ(s17, BytecodeProgram::FastEval::kDone);
  EXPECT_EQ(v17, Value(int64_t{9}));

  // Exactly 16 instructions reaching full stack depth 16 via kDup.
  BytecodeProgram full_depth;
  uint16_t one = 0;
  ASSERT_TRUE(full_depth.AddConstant(Value(int64_t{42}), &one));
  full_depth.AddInstruction(
      {.opcode = BytecodeOp::kLoadConstant, .operand = one});
  for (size_t i = 0; i < 15; ++i) {
    full_depth.AddInstruction({.opcode = BytecodeOp::kDup, .operand = 0});
  }
  ASSERT_EQ(full_depth.Instructions().size(), 16U);
  full_depth.SetFastInterpretable(true);
  Value full_val;
  Status full_err;

  const auto full_status =
      full_depth.TryEvaluateRowFast(Row(), &full_val, &full_err);

  EXPECT_EQ(full_status, BytecodeProgram::FastEval::kError);
  EXPECT_EQ(full_err.GetCode(), StatusCode::kRuntimeError);

  // Exercise kPop (erase_at) inside the inline stack path.
  BytecodeProgram pop_prog;
  uint16_t c10 = 0;
  uint16_t c20 = 0;
  uint16_t c30 = 0;
  ASSERT_TRUE(pop_prog.AddConstant(Value(int64_t{10}), &c10));
  ASSERT_TRUE(pop_prog.AddConstant(Value(int64_t{20}), &c20));
  ASSERT_TRUE(pop_prog.AddConstant(Value(int64_t{30}), &c30));
  pop_prog.AddInstruction(
      {.opcode = BytecodeOp::kLoadConstant, .operand = c10});
  pop_prog.AddInstruction(
      {.opcode = BytecodeOp::kLoadConstant, .operand = c20});
  pop_prog.AddInstruction(
      {.opcode = BytecodeOp::kLoadConstant, .operand = c30});
  pop_prog.AddInstruction({.opcode = BytecodeOp::kPop, .operand = 1});
  pop_prog.AddInstruction(
      {.opcode = BytecodeOp::kBinaryInt64, .binary = BinaryOperation::kAdd});
  pop_prog.SetFastInterpretable(true);
  Value pop_val;
  Status pop_err;

  const auto pop_status =
      pop_prog.TryEvaluateRowFast(Row(), &pop_val, &pop_err);

  ASSERT_EQ(pop_status, BytecodeProgram::FastEval::kDone);
  EXPECT_EQ(pop_val, Value(int64_t{40}));
}

TEST(BytecodeTest, RoundAndTruncDoubleAndInt64MatchAstBitForBit) {
  const auto expect_same = [](const StatusOr<Value>& expected,
                              const StatusOr<Value>& actual,
                              const std::string& label) {
    ASSERT_EQ(actual.HasValue(), expected.HasValue()) << label;
    if (!expected.HasValue()) {
      EXPECT_EQ(actual.GetStatus().GetCode(), expected.GetStatus().GetCode())
          << label;
      EXPECT_EQ(actual.GetStatus().GetMessage(),
                expected.GetStatus().GetMessage())
          << label;
      return;
    }
    const Value& exp = expected.Value();
    const Value& act = actual.Value();
    ASSERT_EQ(act.type, exp.type) << label;
    ASSERT_EQ(act.IsNull(), exp.IsNull()) << label;
    if (exp.IsNull()) {
      return;
    }
    EXPECT_EQ(act.IsUnsigned(), exp.IsUnsigned()) << label;
    if (exp.type == ValueType::kDouble) {
      EXPECT_EQ(std::bit_cast<uint64_t>(act.value.double_value),
                std::bit_cast<uint64_t>(exp.value.double_value))
          << label << " exp=" << exp.value.double_value
          << " act=" << act.value.double_value;
      return;
    }
    EXPECT_EQ(act, exp) << label;
  };
  const auto has_round_op = [](const BytecodeProgram& program) {
    return std::ranges::any_of(program.Instructions(), [](const auto& inst) {
      return inst.opcode == BytecodeOp::kRound;
    });
  };
  const auto check_all_modes = [&](const Expression& expr, const Schema& schema,
                                   const std::vector<Row>& rows,
                                   bool require_round_op,
                                   const std::string& label) {
    const auto program = BytecodeCompiler::Compile(expr, schema);
    ASSERT_TRUE(program.has_value()) << label;
    ASSERT_TRUE(program->FastInterpretable()) << label;
    if (require_round_op) {
      EXPECT_TRUE(has_round_op(*program)) << label;
    }
    for (size_t i = 0; i < rows.size(); ++i) {
      const std::string row_label = label + "[" + std::to_string(i) + "]";
      const StatusOr<Value> expected = expr->TryEvaluate(rows[i], schema);
      Value fast_val;
      Status fast_err;
      const auto fast_status =
          program->TryEvaluateRowFast(rows[i], &fast_val, &fast_err);
      const StatusOr<Value> fast_res =
          fast_status == BytecodeProgram::FastEval::kDone
              ? StatusOr<Value>(fast_val)
              : (fast_status == BytecodeProgram::FastEval::kError
                     ? StatusOr<Value>(fast_err)
                     : StatusOr<Value>(StatusError(StatusCode::kRuntimeError,
                                                   "unexpected kUnsupported")));
      expect_same(expected, fast_res, row_label + "/fast");
      expect_same(expected, program->TryEvaluateRow(rows[i]),
                  row_label + "/canonical");
      DataChunk chunk(schema);
      chunk.Append(rows[i]);
      const StatusOr<ColumnVector> batch = program->TryEvaluateBatch(chunk);
      if (!expected.HasValue()) {
        ASSERT_FALSE(batch.HasValue()) << row_label + "/batch";
        EXPECT_EQ(batch.GetStatus().GetCode(), expected.GetStatus().GetCode())
            << row_label + "/batch";
        EXPECT_EQ(batch.GetStatus().GetMessage(),
                  expected.GetStatus().GetMessage())
            << row_label + "/batch";
      } else {
        ASSERT_TRUE(batch.HasValue())
            << row_label + "/batch: " << batch.GetStatus();
        expect_same(expected, batch.Value().ValueAt(0), row_label + "/batch");
      }
    }
  };

  constexpr double kInf = std::numeric_limits<double>::infinity();
  constexpr double kNan = std::numeric_limits<double>::quiet_NaN();
  constexpr int64_t kIntMin = std::numeric_limits<int64_t>::min();
  constexpr int64_t kIntMax = std::numeric_limits<int64_t>::max();

  const Schema dbl_schema(
      "d", {Column("x", ValueType::kDouble), Column("y", ValueType::kDouble)});
  const std::vector<Row> dbl_rows{
      Row({Value(), Value(2.0)}),
      Row({Value(0.0), Value(1.0)}),
      Row({Value(-0.0), Value(1.0)}),
      Row({Value(-0.001), Value(1.0)}),
      Row({Value(kNan), Value(1.0)}),
      Row({Value(kInf), Value(1.0)}),
      Row({Value(-kInf), Value(1.0)}),
      Row({Value(1.005), Value(1.0)}),
      Row({Value(2.675), Value(1.0)}),
      Row({Value(-2.5), Value(1.0)}),
      Row({Value(2.5), Value(1.0)}),
      Row({Value(123.456), Value(3.0)}),
      Row({Value(-123.456), Value(3.0)}),
      Row({Value(1.3599999999999999), Value(1.0)}),
      Row({Value(5e-324), Value(1.0)}),
      Row({Value(1.7e308), Value(1.0)}),
      Row({Value(-1.7e308), Value(1.0)}),
  };

  for (const char* fn : {"round", "trunc", "truncate"}) {
    const std::string name(fn);
    check_all_modes(FunctionCallExp(name, {ColumnValueExp("x")}), dbl_schema,
                    dbl_rows, true, name + "(x)");
    for (const int64_t digits :
         {int64_t{0}, int64_t{2}, int64_t{-2}, int64_t{15}, int64_t{18},
          int64_t{323}, int64_t{324}, int64_t{325}, int64_t{-308},
          int64_t{-309}, kIntMin, kIntMax}) {
      check_all_modes(FunctionCallExp(name, {ColumnValueExp("x"),
                                             ConstantValueExp(Value(digits))}),
                      dbl_schema, dbl_rows, true,
                      name + "(x, " + std::to_string(digits) + ")");
    }
  }

  // TPC-DS q2 shape: ROUND(sun_sales1 / sun_sales2, 2) * 7.
  const Expression tpcds_q2 = BinaryExpressionExp(
      FunctionCallExp("round", {BinaryExpressionExp(ColumnValueExp("x"),
                                                    BinaryOperation::kDivide,
                                                    ColumnValueExp("y")),
                                ConstantValueExp(Value(int64_t{2}))}),
      BinaryOperation::kMultiply, ConstantValueExp(Value(int64_t{7})));
  check_all_modes(
      tpcds_q2, dbl_schema,
      {Row({Value(10.0), Value(3.0)}), Row({Value(1.005), Value(1.0)}),
       Row({Value(2.675), Value(1.0)}), Row({Value(), Value(3.0)}),
       Row({Value(10.0), Value()}), Row({Value(10.0), Value(0.0)})},
      true, "tpcds_q2");

  // NULL digits preserves errors in the first argument and yields NULL
  // otherwise.
  for (const char* fn : {"round", "trunc"}) {
    const Expression div_null_digits = FunctionCallExp(
        fn, {BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kDivide,
                                 ColumnValueExp("y")),
             ConstantValueExp(Value())});
    check_all_modes(div_null_digits, dbl_schema,
                    {Row({Value(10.0), Value(2.0)}), Row({Value(), Value(2.0)}),
                     Row({Value(10.0), Value(0.0)})},
                    false, std::string(fn) + "(x / y, NULL)");
  }

  // Signed INT64 arguments stay INT64 (no promotion to DOUBLE) and preserve
  // integer overflow status/message and INT64_MIN digits handling.
  const Schema int_schema("i", {Column("k", ValueType::kInt64)});
  const std::vector<Row> int_rows{
      Row({Value()}),
      Row({Value(int64_t{0})}),
      Row({Value(int64_t{5})}),
      Row({Value(int64_t{123})}),
      Row({Value(int64_t{125})}),
      Row({Value(int64_t{-125})}),
      Row({Value(int64_t{150})}),
      Row({Value(int64_t{-150})}),
      Row({Value(int64_t{4'999'999'999'999'999'999LL})}),
      Row({Value(int64_t{5'000'000'000'000'000'000LL})}),
      Row({Value(int64_t{-5'000'000'000'000'000'000LL})}),
      Row({Value(kIntMax)}),
      Row({Value(kIntMin)}),
  };
  for (const char* fn : {"round", "trunc", "truncate"}) {
    const std::string name(fn);
    check_all_modes(FunctionCallExp(name, {ColumnValueExp("k")}), int_schema,
                    int_rows, true, name + "(k)");
    for (const int64_t digits :
         {int64_t{0}, int64_t{2}, int64_t{-1}, int64_t{-2}, int64_t{-18},
          int64_t{-19}, int64_t{-20}, kIntMin, kIntMax}) {
      check_all_modes(FunctionCallExp(name, {ColumnValueExp("k"),
                                             ConstantValueExp(Value(digits))}),
                      int_schema, int_rows, true,
                      name + "(k, " + std::to_string(digits) + ")");
    }
  }

  // INT64 / INT64 promotes to DOUBLE before ROUND.
  const Expression int_div_round = FunctionCallExp(
      "round",
      {BinaryExpressionExp(ColumnValueExp("k"), BinaryOperation::kDivide,
                           ConstantValueExp(Value(int64_t{3}))),
       ConstantValueExp(Value(int64_t{2}))});
  check_all_modes(int_div_round, int_schema,
                  {Row({Value(int64_t{10})}), Row({Value(int64_t{-10})}),
                   Row({Value()}), Row({Value(int64_t{0})})},
                  true, "round(k / 3, 2)");

  // Scalar cache keys distinguish precision and function name.
  const Expression r2 = FunctionCallExp(
      "round", {ColumnValueExp("x"), ConstantValueExp(Value(int64_t{2}))});
  const Expression r3 = FunctionCallExp(
      "round", {ColumnValueExp("x"), ConstantValueExp(Value(int64_t{3}))});
  const Expression t2 = FunctionCallExp(
      "trunc", {ColumnValueExp("x"), ConstantValueExp(Value(int64_t{2}))});
  const auto k_r2 = ScalarExpressionCacheKey({r2}, dbl_schema);
  const auto k_r3 = ScalarExpressionCacheKey({r3}, dbl_schema);
  const auto k_t2 = ScalarExpressionCacheKey({t2}, dbl_schema);
  if (!k_r2.has_value() || !k_r3.has_value() || !k_t2.has_value()) {
    FAIL() << "cache key missing";
  }
  EXPECT_NE(*k_r2, *k_r3);
  EXPECT_NE(*k_r2, *k_t2);
  // Untyped NULL and heterogeneous COALESCE are evaluated through the
  // projection's ordinary fallback (ExecutorTest.DynamicProjectionMatchesAst).
  const auto untyped = FunctionCallExp(
      "round", {ConstantValueExp(Value()), ConstantValueExp(Value(2))});
  EXPECT_FALSE(BytecodeCompiler::Compile(untyped, dbl_schema));

  // Columnar fast path with selection vector and NULLs.
  const auto round2_prog = BytecodeCompiler::Compile(r2, dbl_schema);
  if (!round2_prog.has_value()) {
    FAIL() << "round2_prog failed to compile";
  }
  const std::vector<double> col_vals{1.005, 0.0, 2.675, -0.0, kNan};
  const std::vector<uint8_t> col_nulls{0, 1, 0, 0, 0};
  const std::vector<uint32_t> sel{4, 3, 2, 1, 0};
  const std::vector<BytecodeColumnView> views{
      BytecodeColumnView{.type = ValueType::kDouble,
                         .is_uniform = true,
                         .has_null = true,
                         .nulls = col_nulls.data(),
                         .doubles = col_vals.data()}};
  std::vector<double> out_doubles;
  std::vector<uint8_t> out_nulls;
  BytecodeColumnSink sink;
  sink.doubles = &out_doubles;
  sink.nulls = &out_nulls;
  Status col_err;
  ASSERT_EQ(round2_prog->TryEvaluateColumnarBatch(views, sel.data(), sel.size(),
                                                  &sink, &col_err),
            BytecodeProgram::FastEval::kDone);
  ASSERT_EQ(out_doubles.size(), sel.size());
  ASSERT_EQ(out_nulls.size(), sel.size());
  for (size_t i = 0; i < sel.size(); ++i) {
    const uint32_t r = sel[i];
    const Value cell = col_nulls[r] != 0 ? Value() : Value(col_vals[r]);
    const StatusOr<Value> exp =
        r2->TryEvaluate(Row({cell, Value(0.0)}), dbl_schema);
    ASSERT_TRUE(exp.HasValue());
    EXPECT_EQ(out_nulls[i] != 0, exp.Value().IsNull());
    if (!exp.Value().IsNull()) {
      EXPECT_EQ(std::bit_cast<uint64_t>(out_doubles[i]),
                std::bit_cast<uint64_t>(exp.Value().value.double_value));
    }
  }

  // Off-schema runtime values (unsigned / numeric / string / int64-in-double)
  // fall back cleanly on TryEvaluateRowFast and match AST on TryEvaluateRow.
  const auto num_val = Numeric128::Parse("12.345");
  ASSERT_TRUE(num_val.HasValue());
  for (const Value& weird :
       {Value(int64_t{-1}).WithUnsigned(), Value::Numeric(num_val.Value()),
        Value("not_a_number"), Value(int64_t{123})}) {
    const Row row({weird, Value(1.0)});
    const StatusOr<Value> expected = r2->TryEvaluate(row, dbl_schema);
    Value fast_val;
    Status fast_err;
    const auto fast_status =
        round2_prog->TryEvaluateRowFast(row, &fast_val, &fast_err);
    if (weird.type == ValueType::kInt64 && !weird.IsUnsigned()) {
      ASSERT_EQ(fast_status, BytecodeProgram::FastEval::kDone);
      expect_same(expected, fast_val, "off-schema/int64/fast");
    } else {
      EXPECT_EQ(fast_status, BytecodeProgram::FastEval::kUnsupported);
    }
    expect_same(expected, round2_prog->TryEvaluateRow(row),
                "off-schema/canonical");
  }

  // Compile-time fallback to AST on unsupported shapes.
  Column uint_col("u", ValueType::kInt64);
  uint_col.SetUnsigned(true);
  const Schema mixed_schema(
      "m", {Column("d", ValueType::kDouble), Column("i", ValueType::kInt64),
            Column("n", ValueType::kNumeric), uint_col,
            Column("s", ValueType::kVarChar), Column("dt", ValueType::kDate)});
  const std::vector<Expression> fallback_exprs{
      FunctionCallExp("round", {ColumnValueExp("n")}),
      FunctionCallExp("round",
                      {ColumnValueExp("n"), ConstantValueExp(Value(2))}),
      FunctionCallExp("trunc",
                      {ColumnValueExp("n"), ConstantValueExp(Value(2))}),
      FunctionCallExp("round", {ColumnValueExp("d"), ColumnValueExp("i")}),
      FunctionCallExp("trunc", {ColumnValueExp("d"), ColumnValueExp("i")}),
      FunctionCallExp("round",
                      {ColumnValueExp("d"), ConstantValueExp(Value(1.5))}),
      FunctionCallExp("round",
                      {ColumnValueExp("d"), ConstantValueExp(Value("bad"))}),
      FunctionCallExp("round", {ColumnValueExp("u")}),
      FunctionCallExp("round",
                      {ColumnValueExp("u"), ConstantValueExp(Value(-1))}),
      FunctionCallExp("trunc",
                      {ColumnValueExp("u"), ConstantValueExp(Value(-1))}),
      FunctionCallExp("round",
                      {CastExpressionExp(ColumnValueExp("i"), "UINT64", false),
                       ConstantValueExp(Value(-1))}),
      FunctionCallExp("round",
                      {ColumnValueExp("d"),
                       ConstantValueExp(Value(int64_t{2}).WithUnsigned())}),
      FunctionCallExp("round", {ColumnValueExp("s")}),
      FunctionCallExp("round", {ColumnValueExp("dt")}),
      FunctionCallExp("round", {}),
      FunctionCallExp("round", {ColumnValueExp("d"), ConstantValueExp(Value(2)),
                                ConstantValueExp(Value("ROUND_HALF_EVEN"))}),
  };
  for (const Expression& expr : fallback_exprs) {
    EXPECT_FALSE(BytecodeCompiler::Compile(expr, mixed_schema).has_value())
        << expr->ToString();
  }

  // Constant-unsigned ROUND folds via DefaultValueRules before CompileNode,
  // preserving unsignedness without emitting BytecodeOp::kRound.
  const Expression const_unsigned_round = FunctionCallExp(
      "round", {ConstantValueExp(Value(int64_t{123}).WithUnsigned()),
                ConstantValueExp(Value(-1))});
  const auto folded_prog =
      BytecodeCompiler::Compile(const_unsigned_round, mixed_schema);
  if (folded_prog.has_value()) {
    ASSERT_EQ(folded_prog->Instructions().size(), 1U);
    EXPECT_EQ(folded_prog->Instructions()[0].opcode, BytecodeOp::kLoadConstant);
    const auto out = folded_prog->TryEvaluateRow(Row());
    ASSERT_TRUE(out.HasValue());
    EXPECT_EQ(out.Value(), Value(int64_t{120}).WithUnsigned());
    EXPECT_TRUE(out.Value().IsUnsigned());
  }
}

TEST(BytecodeTest, NumericOperationsMatchAst) {
  const Schema schema(
      "t", {Column("a", ValueType::kNumeric), Column("b", ValueType::kNumeric),
            Column("i", ValueType::kInt64)});

  const Expression add_expr = BinaryExpressionExp(
      ColumnValueExp("a"), BinaryOperation::kAdd, ColumnValueExp("b"));
  const Expression cmp_expr = BinaryExpressionExp(
      ColumnValueExp("a"), BinaryOperation::kLessThan, ColumnValueExp("b"));
  const Expression neg_expr =
      UnaryExpressionExp(ColumnValueExp("a"), UnaryOperation::kMinus);
  const Expression abs_expr = FunctionCallExp("abs", {ColumnValueExp("a")});
  const Expression cast_expr =
      CastExpressionExp(ColumnValueExp("i"), "NUMERIC");
  const Expression case_expr = CaseExpressionExp(
      {{BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kGreaterThan,
                            ConstantValueExp(Value(int64_t{0}))),
        ColumnValueExp("i")}},
      ColumnValueExp("a"));
  const Expression coalesce_expr = FunctionCallExp(
      "coalesce",
      {ConstantValueExp(Value()), ColumnValueExp("i"), ColumnValueExp("a")});

  EXPECT_FALSE(BytecodeCompiler::Compile(coalesce_expr, schema));
  const std::vector<Expression> exprs{add_expr, cmp_expr,  neg_expr,
                                      abs_expr, cast_expr, case_expr};
  const std::vector<Row> rows{
      Row({Value::Numeric(Numeric128::FromInt64(125, 2)),
           Value::Numeric(Numeric128::FromInt64(-25, 2)), Value(int64_t{3})}),
      Row({Value::Numeric(Numeric128::FromInt64(-75, 1)),
           Value::Numeric(Numeric128::FromInt64(50, 1)), Value(int64_t{-2})}),
      Row({Value(), Value::Numeric(Numeric128::FromInt64(10, 0)), Value()}),
  };

  for (const Expression& expr : exprs) {
    const auto prog = BytecodeCompiler::Compile(expr, schema);
    if (!prog.has_value()) {
      FAIL() << expr->ToString();
    }
    for (const Row& row : rows) {
      const StatusOr<Value> expected = expr->TryEvaluate(row, schema);
      const StatusOr<Value> actual = TryEvaluateRowAuto(*prog, row);
      ASSERT_EQ(actual.HasValue(), expected.HasValue()) << expr->ToString();
      if (expected.HasValue()) {
        EXPECT_EQ(actual.Value(), expected.Value()) << expr->ToString();
      }
    }
  }
}

TEST(BytecodeTest, InInt64SetUsesDedicatedOpcodeAndFastPath) {
  const Schema schema("t", {Column("k", ValueType::kInt64)});

  const Expression dense_in = InExpressionExp(
      ColumnValueExp("k"),
      {ConstantValueExp(Value(int64_t{10})),
       ConstantValueExp(Value(int64_t{11})),
       ConstantValueExp(Value(int64_t{12})),
       ConstantValueExp(Value(int64_t{13})), ConstantValueExp(Value())});
  const Expression sparse_in = InExpressionExp(
      ColumnValueExp("k"),
      {ConstantValueExp(Value(int64_t{-1000000})),
       ConstantValueExp(Value(int64_t{0})),
       ConstantValueExp(Value(int64_t{42})),
       ConstantValueExp(Value(int64_t{999999999})), ConstantValueExp(Value())});

  for (const Expression& expr : {dense_in, sparse_in}) {
    const auto prog = BytecodeCompiler::Compile(
        expr, schema, BytecodeCompiler::Context::kFilter);
    if (!prog.has_value()) {
      FAIL() << "IN expr failed to compile";
    }
    EXPECT_TRUE(std::ranges::any_of(prog->Instructions(), [](const auto& ins) {
      return ins.opcode == BytecodeOp::kInInt64Set;
    }));
    EXPECT_TRUE(prog->FastInterpretable());

    for (const Value& probe :
         {Value(int64_t{11}), Value(int64_t{42}), Value(int64_t{7}), Value()}) {
      const Row row({probe});
      const Value expected = expr->TryEvaluate(row, schema).Value();
      const Value fast_out = TryEvaluateRowAuto(*prog, row).Value();
      const Value row_out = prog->TryEvaluateRow(row).Value();
      EXPECT_EQ(fast_out, expected);
      EXPECT_EQ(row_out, expected);
    }
  }
}

TEST(BytecodeTest, EnvDisabledAcceptsFalsyValuesAndStackClearsOnError) {
  platform::SetEnv("TINYLAMB_DISABLE_BYTECODE", "false");
  EXPECT_TRUE(BytecodeEnabled());

  platform::SetEnv("TINYLAMB_DISABLE_BYTECODE", "0");
  EXPECT_TRUE(BytecodeEnabled());

  platform::SetEnv("TINYLAMB_DISABLE_BYTECODE", "1");
  EXPECT_FALSE(BytecodeEnabled());

  platform::UnsetEnv("TINYLAMB_DISABLE_BYTECODE");
  EXPECT_TRUE(BytecodeEnabled());

  BytecodeProgram bad_then_good;
  uint16_t str_const = 0;
  ASSERT_TRUE(
      bad_then_good.AddConstant(Value(std::string(1024, 'x')), &str_const));
  bad_then_good.AddInstruction(
      {.opcode = BytecodeOp::kLoadConstant, .operand = str_const});
  bad_then_good.AddInstruction(
      {.opcode = BytecodeOp::kLoadColumn, .operand = 9});
  EXPECT_FALSE(
      bad_then_good.TryEvaluateRow(Row({Value(int64_t{1})})).HasValue());

  BytecodeProgram valid;
  valid.AddInstruction({.opcode = BytecodeOp::kLoadColumn, .operand = 0});
  const StatusOr<Value> ok = valid.TryEvaluateRow(Row({Value(int64_t{7})}));
  ASSERT_TRUE(ok.HasValue());
  EXPECT_EQ(ok.Value(), Value(int64_t{7}));
}

TEST(BytecodeTest, ExplicitCollationOverridesImplicitSchemaCollation) {
  Column ci_col("name", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema schema("users", {ci_col});
  const Expression expr =
      BinaryExpressionExp(ColumnValueExp("name"), BinaryOperation::kEquals,
                          ConstantValueExp(Value("Alice").WithCollation(
                              static_cast<uint8_t>(Collation::kBinary))));
  const std::optional<BytecodeProgram> compiled =
      BytecodeCompiler::Compile(expr, schema);
  if (!compiled.has_value()) {
    FAIL() << "collation expr failed to compile";
  }
  const Row alice_row({Value("Alice").WithCollation(2)});
  const Row upper_row({Value("ALICE").WithCollation(2)});
  const Row null_row({Value()});
  DataChunk chunk;
  chunk.Initialize(schema);
  chunk.Append(alice_row);
  chunk.Append(upper_row);
  chunk.Append(null_row);

  const StatusOr<Value> vm_alice = compiled->TryEvaluateRow(alice_row);
  const StatusOr<Value> vm_upper = compiled->TryEvaluateRow(upper_row);
  const StatusOr<Value> vm_null = compiled->TryEvaluateRow(null_row);
  const StatusOr<Value> auto_alice = TryEvaluateRowAuto(*compiled, alice_row);
  const StatusOr<Value> auto_upper = TryEvaluateRowAuto(*compiled, upper_row);
  const StatusOr<ColumnVector> batch = compiled->TryEvaluateBatch(chunk);

  ASSERT_TRUE(vm_alice.HasValue()) << vm_alice.GetStatus();
  EXPECT_EQ(vm_alice.Value(), Value(true));
  ASSERT_TRUE(vm_upper.HasValue()) << vm_upper.GetStatus();
  EXPECT_EQ(vm_upper.Value(), Value(false));
  ASSERT_TRUE(vm_null.HasValue()) << vm_null.GetStatus();
  EXPECT_TRUE(vm_null.Value().IsNull());
  ASSERT_TRUE(auto_alice.HasValue()) << auto_alice.GetStatus();
  EXPECT_EQ(auto_alice.Value(), Value(true));
  ASSERT_TRUE(auto_upper.HasValue()) << auto_upper.GetStatus();
  EXPECT_EQ(auto_upper.Value(), Value(false));
  ASSERT_TRUE(batch.HasValue()) << batch.GetStatus();
  ASSERT_EQ(batch.Value().Size(), 3U);
  EXPECT_EQ(batch.Value().ValueAt(0), Value(true));
  EXPECT_EQ(batch.Value().ValueAt(1), Value(false));
  EXPECT_TRUE(batch.Value().ValueAt(2).IsNull());
}

TEST(BytecodeTest, ExtractTimePartsAndTimestampTruncMatchAstAndBatch) {
  const Schema schema("t", {Column("ts", ValueType::kVarChar)});
  const std::vector<Expression> exprs{
      FunctionCallExp("extract_hour", {ColumnValueExp("ts")}),
      FunctionCallExp("extract_minute", {ColumnValueExp("ts")}),
      FunctionCallExp("extract_second", {ColumnValueExp("ts")}),
      FunctionCallExp("timestamp_trunc", {ColumnValueExp("ts"),
                                          ConstantValueExp(Value("SECOND"))}),
      FunctionCallExp("timestamp_trunc", {ColumnValueExp("ts"),
                                          ConstantValueExp(Value("MINUTE"))}),
      FunctionCallExp("timestamp_trunc",
                      {ColumnValueExp("ts"), ConstantValueExp(Value("HOUR"))}),
      FunctionCallExp("timestamp_trunc",
                      {ColumnValueExp("ts"), ConstantValueExp(Value("DAY"))}),
  };
  const std::vector<Row> rows{
      Row({Value("2013-07-15 12:34:56")}),
      Row({Value("2020-02-29T23:59:58")}),
      Row({Value("2013-07-15 00:00:00.123456+00")}),
      Row({Value()}),
      Row({Value("2019-02-29 12:00:00")}),
  };

  DataChunk valid_chunk;
  valid_chunk.Initialize(schema);
  valid_chunk.Append(rows[0]);
  valid_chunk.Append(rows[1]);
  valid_chunk.Append(rows[3]);

  for (const Expression& expr : exprs) {
    const auto prog = BytecodeCompiler::Compile(
        expr, schema, BytecodeCompiler::Context::kValue);
    ASSERT_TRUE(prog.has_value()) << expr->ToString();
    for (const Row& row : rows) {
      const StatusOr<Value> expected = expr->TryEvaluate(row, schema);
      const StatusOr<Value> actual = prog->TryEvaluateRow(row);
      ASSERT_EQ(actual.HasValue(), expected.HasValue()) << expr->ToString();
      if (expected.HasValue()) {
        EXPECT_EQ(actual.Value(), expected.Value()) << expr->ToString();
      }
    }
    const StatusOr<ColumnVector> batch = prog->TryEvaluateBatch(valid_chunk);
    ASSERT_TRUE(batch.HasValue())
        << expr->ToString() << ": " << batch.GetStatus();
    ASSERT_EQ(batch.Value().Size(), 3U);
    for (size_t i = 0; i < 3; ++i) {
      const Row& row = valid_chunk.RowAt(i);
      const StatusOr<Value> expected = expr->TryEvaluate(row, schema);
      ASSERT_TRUE(expected.HasValue());
      EXPECT_EQ(batch.Value().ValueAt(i), expected.Value())
          << expr->ToString() << " row=" << i;
    }
  }

  const std::string saved_tz(GetDefaultTimeZone());
  SetDefaultTimeZone("America/New_York");
  const auto trunc_prog = BytecodeCompiler::Compile(
      exprs[4], schema, BytecodeCompiler::Context::kValue);
  ASSERT_TRUE(trunc_prog.has_value());
  const StatusOr<Value> tz_expected = exprs[4]->TryEvaluate(rows[0], schema);
  const StatusOr<Value> tz_actual = trunc_prog->TryEvaluateRow(rows[0]);
  SetDefaultTimeZone(saved_tz);
  ASSERT_TRUE(tz_expected.HasValue());
  ASSERT_TRUE(tz_actual.HasValue());
  EXPECT_EQ(tz_actual.Value(), tz_expected.Value());
}

TEST(BytecodeTest, NativeTemporalBinaryExtractInCaseAndCacheKey) {
  const Schema schema(
      "t",
      {Column("ts", ValueType::kTimestamp), Column("dt", ValueType::kDatetime),
       Column("tm", ValueType::kTime), Column("iv", ValueType::kInterval),
       Column("flag", ValueType::kInt64)});
  const Value pre_ts = Value::Timestamp({.seconds = -1, .nanos = 500'000'000});
  const Value pre_dt = Value::Datetime({.seconds = -3661, .nanos = 0});
  const Value tm_val = Value::TimeFromNanos(((14 * 3600LL) + (5 * 60LL) + 9) *
                                            int64_t{kNanosPerSecond});
  const Value iv_val = Value::Interval(IntervalValue{.months = 1, .days = 2});
  const Row row({pre_ts, pre_dt, tm_val, iv_val, Value(int64_t{1})});

  const Expression ts_lt =
      BinaryExpressionExp(ColumnValueExp("ts"), BinaryOperation::kLessThan,
                          ConstantValueExp(Value::Timestamp({.seconds = 0})));
  const auto ts_lt_prog = BytecodeCompiler::Compile(ts_lt, schema);
  ASSERT_TRUE(ts_lt_prog.has_value());
  EXPECT_TRUE(std::any_of(ts_lt_prog->Instructions().begin(),
                          ts_lt_prog->Instructions().end(),
                          [](const BytecodeInstruction& ins) {
                            return ins.opcode == BytecodeOp::kBinaryTemporal;
                          }));
  Value fast_out;
  Status fast_err = Status::kSuccess;
  EXPECT_EQ(ts_lt_prog->TryEvaluateRowFast(row, &fast_out, &fast_err),
            BytecodeProgram::FastEval::kUnsupported);

  const std::vector<Expression> exprs{
      ts_lt,
      BinaryExpressionExp(ColumnValueExp("ts"), BinaryOperation::kEquals,
                          ConstantValueExp(Value("1969-12-31T23:59:59.5Z"))),
      BinaryExpressionExp(ColumnValueExp("dt"), BinaryOperation::kEquals,
                          ConstantValueExp(Value("1969-12-31 22:58:59"))),
      BinaryExpressionExp(ColumnValueExp("tm"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value("14:00:00"))),
      BinaryExpressionExp(
          ColumnValueExp("iv"), BinaryOperation::kAdd,
          ConstantValueExp(Value::Interval(IntervalValue{.days = 5}))),
      BinaryExpressionExp(ColumnValueExp("iv"), BinaryOperation::kMultiply,
                          ConstantValueExp(Value(int64_t{3}))),
      FunctionCallExp("extract_year", {ColumnValueExp("ts")}),
      FunctionCallExp("extract_month", {ColumnValueExp("ts")}),
      FunctionCallExp("extract_day", {ColumnValueExp("ts")}),
      FunctionCallExp("extract_hour", {ColumnValueExp("ts")}),
      FunctionCallExp("extract_minute", {ColumnValueExp("dt")}),
      FunctionCallExp("extract_second", {ColumnValueExp("dt")}),
      FunctionCallExp("extract_hour", {ColumnValueExp("tm")}),
      FunctionCallExp("extract_minute", {ColumnValueExp("tm")}),
      FunctionCallExp("extract_second", {ColumnValueExp("tm")}),
      FunctionCallExp("extract_year", {ColumnValueExp("tm")}),
      InExpressionExp(ColumnValueExp("ts"),
                      {ConstantValueExp(Value::Timestamp({.seconds = 0})),
                       ConstantValueExp(pre_ts)}),
      InExpressionExp(ColumnValueExp("dt"),
                      {ConstantValueExp(pre_dt),
                       ConstantValueExp(Value::Datetime({.seconds = 0}))}),
      InExpressionExp(ColumnValueExp("tm"),
                      {ConstantValueExp(Value::TimeFromNanos(0)),
                       ConstantValueExp(tm_val)}),
      InExpressionExp(ColumnValueExp("iv"),
                      {ConstantValueExp(iv_val),
                       ConstantValueExp(Value::Interval(IntervalValue{}))}),
  };
  for (const Expression& expr : exprs) {
    const auto prog = BytecodeCompiler::Compile(
        expr, schema, BytecodeCompiler::Context::kValue);
    ASSERT_TRUE(prog.has_value()) << expr->ToString();
    const StatusOr<Value> expected = expr->TryEvaluate(row, schema);
    const StatusOr<Value> actual = prog->TryEvaluateRow(row);
    ASSERT_EQ(actual.HasValue(), expected.HasValue()) << expr->ToString();
    if (expected.HasValue()) {
      EXPECT_EQ(actual.Value(), expected.Value()) << expr->ToString();
    }
  }

  const Expression mixed_case =
      CaseExpressionExp({{ColumnValueExp("flag"), ColumnValueExp("ts")}},
                        ConstantValueExp(Value("1970-01-01 00:00:00+00")));
  EXPECT_FALSE(BytecodeCompiler::Compile(mixed_case, schema).has_value());

  const Expression cast_ts_date = CastExpressionExp(
      ConstantValueExp(Value::Timestamp({.seconds = 0})), "DATE");
  const Expression const_ts_vs_str = BinaryExpressionExp(
      ConstantValueExp(Value::Timestamp({.seconds = 0})),
      BinaryOperation::kEquals, ConstantValueExp(Value("1970-01-01 00:00:00")));
  const Expression const_ts_df_str =
      BinaryExpressionExp(ConstantValueExp(Value::Timestamp({.seconds = 0})),
                          BinaryOperation::kIsDistinctFrom,
                          ConstantValueExp(Value("1970-01-01 00:00:00")));
  EXPECT_FALSE(ScalarExpressionCacheKey({const_ts_df_str}, schema).has_value());
  EXPECT_FALSE(ScalarExpressionCacheKey({cast_ts_date}, schema).has_value());
  EXPECT_FALSE(ScalarExpressionCacheKey({const_ts_vs_str}, schema).has_value());
}

TEST(BytecodeTest, NativeTimestampTruncAndIntervalLiteral) {
  struct RestoreZone {  // NOLINT(cppcoreguidelines-special-member-functions)
    std::string previous = GetDefaultTimeZone();
    ~RestoreZone() { SetDefaultTimeZone(previous); }
  } restore;
  SetDefaultTimeZone("UTC");

  const Schema schema("t", {Column("ts", ValueType::kTimestamp),
                            Column("iv", ValueType::kInterval)});
  const Value ts_pos =
      Value::Timestamp({.seconds = 1704164645, .nanos = 123'456'000});
  const Value ts_pre = Value::Timestamp({.seconds = -1, .nanos = 500'000'000});
  const Value iv_1d = Value::Interval(IntervalValue{.days = 1});

  DataChunk chunk;
  chunk.Initialize(schema);
  chunk.Append(Row({ts_pos, iv_1d}));
  chunk.Append(Row({ts_pre, iv_1d}));
  chunk.Append(Row({Value(), Value()}));

  for (const char* unit : {"SECOND", "MINUTE", "HOUR", "DAY"}) {
    const Expression expr =
        FunctionCallExp("timestamp_trunc",
                        {ColumnValueExp("ts"), ConstantValueExp(Value(unit))});
    const auto prog = BytecodeCompiler::Compile(
        expr, schema, BytecodeCompiler::Context::kValue);
    ASSERT_TRUE(prog.has_value()) << unit;
    const StatusOr<ColumnVector> batch = prog->TryEvaluateBatch(chunk);
    ASSERT_TRUE(batch.HasValue()) << unit << ": " << batch.GetStatus();
    EXPECT_EQ(batch.Value().Type(), ValueType::kTimestamp) << unit;
    for (size_t i = 0; i < chunk.Size(); ++i) {
      const StatusOr<Value> expected =
          expr->TryEvaluate(chunk.RowAt(i), schema);
      ASSERT_TRUE(expected.HasValue()) << unit;
      EXPECT_EQ(batch.Value().ValueAt(i), expected.Value())
          << unit << " row=" << i;
    }
  }

  SetDefaultTimeZone("America/New_York");
  const Expression day_trunc =
      FunctionCallExp("timestamp_trunc",
                      {ColumnValueExp("ts"), ConstantValueExp(Value("DAY"))});
  const auto tz_prog = BytecodeCompiler::Compile(
      day_trunc, schema, BytecodeCompiler::Context::kValue);
  ASSERT_TRUE(tz_prog.has_value());
  const StatusOr<Value> tz_expected =
      day_trunc->TryEvaluate(chunk.RowAt(0), schema);
  const StatusOr<Value> tz_actual = tz_prog->TryEvaluateRow(chunk.RowAt(0));
  ASSERT_TRUE(tz_expected.HasValue());
  ASSERT_TRUE(tz_actual.HasValue());
  EXPECT_EQ(tz_actual.Value(), tz_expected.Value());

  const Expression iv_expr =
      BinaryExpressionExp(ColumnValueExp("iv"), BinaryOperation::kAdd,
                          IntervalExpressionExp(3, "day"));
  const auto iv_prog = BytecodeCompiler::Compile(
      iv_expr, schema, BytecodeCompiler::Context::kValue);
  ASSERT_TRUE(iv_prog.has_value());
  const StatusOr<Value> iv_res = iv_prog->TryEvaluateRow(chunk.RowAt(0));
  ASSERT_TRUE(iv_res.HasValue()) << iv_res.GetStatus();
  EXPECT_EQ(iv_res.Value(), Value::Interval(IntervalValue{.days = 4}));
}

}  // namespace tinylamb
