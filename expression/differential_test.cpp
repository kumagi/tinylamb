/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

// Differential test for the expression evaluation engines.
// The canonical semantics are the AST evaluators; every fast path
// must agree per docs/expression_evaluation.md:
//   (a) AST      : Expression::Evaluate(Row, Schema)
//   (b) Stage    : LambProjectionStage (Tier C0 + LLVM JIT)
//   (c) JIT      : LambScalar selection and projection stages with NULLs
// relational_detail::Evaluate (scan-filter fallback) is additionally observed
// where it is expected to agree.  Its former divergences (three-valued logic,
// numeric edge cases) were resolved by forwarding its Binary/Unary dispatch to
// the canonical evaluators, and conformance tests at the bottom of this file
// pin that agreement so it cannot drift back.
//
// Matrix: {arithmetic, comparison, logical, LIKE, concat, CASE, IN,
// date_add/date_sub, extract} x {int64, double, varchar, date, bool-as-int64}
// x {non-NULL, left NULL, right NULL, both NULL} plus exception cells
// (division by zero, INT64_MIN/-1, int64 overflow, type mismatch).
#include <array>
#include <bit>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <iostream>
#include <limits>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/platform/process.hpp"
#include "common/value_type.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/batch_expression.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/high_program.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "expression/data_chunk.hpp"
#include "expression/expression.hpp"
#include "expression/jit.hpp"
#include "expression/jit_runtime.hpp"
#include "expression/rewrite.hpp"
#include "expression/scalar_utils.hpp"
#include "expression/stage_opt.hpp"
#include "expression/tile_view.hpp"
#include "gtest/gtest.h"
#include "type/column_name.hpp"
#include "type/date.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/vector.hpp"

namespace tinylamb {
namespace {

constexpr int64_t kInt64Min = std::numeric_limits<int64_t>::min();
constexpr int64_t kInt64Max = std::numeric_limits<int64_t>::max();

Value TextValue(std::string_view text) { return Value(std::string(text)); }

DataChunk MakeSingleRowChunk(const Schema& schema, const Row& row) {
  Row padded(row);
  while (padded.values_.size() < schema.ColumnCount()) {
    padded.values_.emplace_back();
  }
  DataChunk chunk(schema);
  chunk.Append(padded);
  return chunk;
}

std::string DescribeValue(const Value& value) {
  return value.IsNull() ? "NULL" : value.AsString();
}

std::string DescribeRow(const Schema& schema, const Row& row) {
  std::string description;
  for (size_t i = 0; i < schema.ColumnCount() && i < row.Count(); ++i) {
    if (!description.empty()) {
      description += ", ";
    }
    description +=
        schema.GetColumn(i).Name().name + "=" + DescribeValue(row[i]);
  }
  return description;
}

// One evaluation outcome on one path.
struct Attempt {
  enum class Kind { kValue, kThrow, kUnsupported };
  Kind kind = Kind::kUnsupported;
  std::string note;  // throw message or unsupported reason
  std::string exception;
  std::optional<StatusCode> status_code;
  Value value;
};

Attempt Unsupported(std::string reason) {
  Attempt attempt;
  attempt.note = std::move(reason);
  return attempt;
}

Attempt Failed(const Status& status) {
  Attempt attempt;
  attempt.kind = Attempt::Kind::kThrow;
  attempt.exception = "runtime_error";
  attempt.status_code = status.GetCode();
  attempt.note = status.GetMessage();
  return attempt;
}

Attempt Thrown(const std::exception& error) {
  Attempt attempt;
  attempt.kind = Attempt::Kind::kThrow;
  attempt.exception = dynamic_cast<const std::logic_error*>(&error) != nullptr
                          ? "logic_error"
                          : "runtime_error";
  attempt.note = error.what();
  return attempt;
}

Attempt Evaluated(Value value) {
  Attempt attempt;
  attempt.kind = Attempt::Kind::kValue;
  attempt.value = std::move(value);
  return attempt;
}

Attempt EvaluateAst(const Expression& expression, const Row& row,
                    const Schema& schema) {
  try {
    StatusOr<Value> result = expression->TryEvaluate(row, schema);
    if (!result.HasValue()) {
      return Failed(result.GetStatus());
    }
    return Evaluated(result.MoveValue());
  } catch (const std::exception& error) {
    return Thrown(error);
  }
}

bool SameValue(const Value& left, const Value& right);
std::string Describe(const Attempt& attempt);

struct CompiledDiffStage {
  LambProjectionStage::Bound tier_c0;
  std::optional<LambProjectionStage::Bound> jit;
};

std::optional<CompiledDiffStage> CompileStageForDiff(const Expression& expr,
                                                     const Schema& schema) {
  LambProjectionStage::Bound bound{};
  auto item = LambProjectionStage::Match(0, expr, schema, &bound.literals);
  if (!item.has_value()) {
    return std::nullopt;
  }
  bound.stage = std::move(*item);
  std::optional<LambProjectionStage::Bound> jit_bound;
  if (JitInt64Kernels::Available()) {
    if (auto k = JitInt64Kernels::CompileStage(bound.stage.program);
        k.has_value()) {
      jit_bound.emplace(bound.stage, bound.literals, std::move(k),
                        std::vector<LambScalar::DecimalInput>{},
                        std::make_shared<LambDecimalKernelCache>());
    }
  }
  return CompiledDiffStage{std::move(bound), std::move(jit_bound)};
}

Attempt EvaluateStage(const std::optional<CompiledDiffStage>& stage,
                      const Schema& schema, const Row& row) {
  if (!stage.has_value()) {
    return Unsupported("stage match declined");
  }
  const DataChunk chunk = MakeSingleRowChunk(schema, row);
  TileArena tile_arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView tile;
  if (const Status s = TileViewFromDataChunk(chunk, tile_arena, &tile);
      !s.ok()) {
    return Failed(s);
  }
  auto run_once = [&](const LambProjectionStage::Bound& bound) -> Attempt {
    try {
      bool attempted = false;
      StatusOr<ColumnVector> batch = bound.Evaluate(tile, schema, &attempted);
      if (!batch.HasValue()) {
        return Failed(batch.GetStatus());
      }
      return Evaluated(batch.Value().ValueAt(0));
    } catch (const std::exception& error) {
      return Thrown(error);
    }
  };
  Attempt c0 = run_once(stage->tier_c0);
  if (stage->jit.has_value()) {
    Attempt jit = run_once(*stage->jit);
    const bool same =
        c0.kind == jit.kind &&
        (c0.kind == Attempt::Kind::kValue
             ? SameValue(c0.value, jit.value)
             : (c0.exception == jit.exception &&
                c0.status_code == jit.status_code && c0.note == jit.note));
    if (!same) {
      Attempt diverged = Unsupported("placeholder");
      diverged.kind = Attempt::Kind::kThrow;
      diverged.exception.clear();
      diverged.note = "tier-c0/jit divergence: jit=" + Describe(jit) +
                      " c0=" + Describe(c0);
      return diverged;
    }
  }
  return c0;
}

Attempt EvaluateDetailPath(const Expression& expression, const Row& row,
                           const Schema& schema) {
  TransactionContext context(Transaction{}, nullptr);
  const relational_detail::Scope scope{
      .row = &row, .schema = &schema, .outer = nullptr};
  const relational_detail::CteMap ctes;
  try {
    StatusOr<Value> result = relational_detail::TryEvaluate(
        expression, scope, nullptr, context, ctes);
    if (!result.HasValue()) {
      return Failed(result.GetStatus());
    }
    return Evaluated(result.MoveValue());
  } catch (const std::exception& error) {
    return Thrown(error);
  }
}

bool SameValue(const Value& left, const Value& right) {
  if (left.IsNull() || right.IsNull()) {
    return left.IsNull() && right.IsNull();
  }
  if (left.type != right.type) {
    return false;
  }
  if (left.type == ValueType::kDouble) {
    // Both paths run identical FP expressions: compare with == (so +0.0 and
    // -0.0 are equal) and treat every NaN as equal, so inf/NaN cells compare
    // deterministically. This is value equality, not bit identity.
    const bool left_nan = std::isnan(left.value.double_value);
    if (left_nan != std::isnan(right.value.double_value)) {
      return false;
    }
    return left_nan || left.value.double_value == right.value.double_value;
  }
  return left == right;
}

std::string Describe(const Attempt& attempt) {
  switch (attempt.kind) {
    case Attempt::Kind::kValue:
      return "value=" + DescribeValue(attempt.value);
    case Attempt::Kind::kThrow:
      return attempt.exception +
             (attempt.status_code.has_value()
                  ? "[" + std::string(ToString(*attempt.status_code)) + "]"
                  : "") +
             "(" + attempt.note + ")";
    case Attempt::Kind::kUnsupported:
      return "unsupported(" + attempt.note + ")";
  }
  return "?";
}

// Compares every available path for one matrix cell.  Cells with fewer than
// two available paths are counted as skipped (and printed); a mismatch is a
// test failure carrying the cell name and the concrete input row.
class DifferentialTally {
 public:
  void Compare(const std::string& cell, const std::string& input,
               const std::vector<std::pair<std::string, Attempt>>& paths,
               const std::optional<Value>& oracle = std::nullopt) {
    std::vector<std::pair<const std::string*, const Attempt*>> available;
    available.reserve(paths.size());
    for (const auto& path : paths) {
      if (path.second.kind == Attempt::Kind::kUnsupported) {
        std::cout << "[differential][skip] " << cell << " path=" << path.first
                  << ": " << path.second.note << '\n';
        continue;
      }
      available.emplace_back(&path.first, &path.second);
    }
    skipped_ += static_cast<int>(paths.size() - available.size());
    // The oracle names the expected VALUE: every available path must
    // produce it. Checking only when the first path already returned a value
    // let a regression that turns every path into a throw pass silently.
    if (oracle.has_value()) {
      for (const auto& path : available) {
        CheckOracle(cell + " path=" + *path.first, input, *path.second,
                    *oracle);
      }
    }
    if (available.size() < 2) {
      return;
    }
    ++compared_;
    for (size_t i = 1; i < available.size(); ++i) {
      ComparePair(cell, input, *available[i - 1].second, *available[i].second);
    }
  }

  void Summarize(const std::string& suite) const {
    EXPECT_GT(compared_, 0) << suite << " had no comparable evaluation paths";
    std::cout << "[differential] " << suite << ": " << compared_
              << " cells compared, " << skipped_ << " path-skips" << '\n';
  }

 private:
  static void CheckOracle(const std::string& cell, const std::string& input,
                          const Attempt& attempt, const Value& oracle) {
    EXPECT_EQ(attempt.kind, Attempt::Kind::kValue)
        << cell << " [" << input << "] expected a value";
    if (attempt.kind == Attempt::Kind::kValue) {
      EXPECT_TRUE(SameValue(attempt.value, oracle))
          << cell << " [" << input << "] oracle mismatch: got "
          << Describe(attempt);
    }
  }

  static void ComparePair(const std::string& cell, const std::string& input,
                          const Attempt& baseline, const Attempt& other) {
    const bool both_values = baseline.kind == Attempt::Kind::kValue &&
                             other.kind == Attempt::Kind::kValue;
    const bool both_throws = baseline.kind == Attempt::Kind::kThrow &&
                             other.kind == Attempt::Kind::kThrow;
    if (both_values) {
      EXPECT_TRUE(SameValue(baseline.value, other.value))
          << cell << " input[" << input << "] baseline=" << Describe(baseline)
          << " other=" << Describe(other);
      return;
    }
    if (both_throws) {
      EXPECT_EQ(baseline.exception, other.exception)
          << cell << " input[" << input << "] exception type differs";
      EXPECT_EQ(baseline.status_code, other.status_code)
          << cell << " input[" << input
          << "] status code differs: baseline=" << Describe(baseline)
          << " other=" << Describe(other);
      EXPECT_EQ(baseline.note, other.note)
          << cell << " input[" << input << "] exception message differs";
      return;
    }
    ADD_FAILURE() << cell << " input[" << input
                  << "] one path threw, another returned: baseline="
                  << Describe(baseline) << " other=" << Describe(other);
  }

  int compared_ = 0;
  int skipped_ = 0;
};

Expression GtZero(std::string_view column) {
  return BinaryExpressionExp(ColumnValueExp(column),
                             BinaryOperation::kGreaterThan,
                             ConstantValueExp(Value(int64_t{0})));
}

const Schema& IntSchema() {
  static const Schema schema(
      "ints", {Column("i", ValueType::kInt64), Column("j", ValueType::kInt64)});
  return schema;
}

const Schema& DoubleSchema() {
  static const Schema schema("reals", {Column("x", ValueType::kDouble),
                                       Column("y", ValueType::kDouble)});
  return schema;
}

const Schema& StringSchema() {
  static const Schema schema("strs", {Column("s", ValueType::kVarChar),
                                      Column("t", ValueType::kVarChar)});
  return schema;
}

const Schema& DateSchema() {
  static const Schema schema(
      "dates", {Column("d", ValueType::kDate), Column("e", ValueType::kDate)});
  return schema;
}

struct CaseCell {
  std::string name;
  Expression expression;
  std::vector<std::optional<Value>> oracles;
};

struct InCell {
  std::string name;
  Expression expression;
  std::vector<std::optional<Value>> oracles;
};

std::vector<CaseCell> BuildCaseCells() {
  std::vector<CaseCell> cells;
  cells.push_back({
      "case/hit-miss-null-cond",
      CaseExpressionExp(
          {{BinaryExpressionExp(ColumnValueExp("i"),
                                BinaryOperation::kGreaterThan,
                                ConstantValueExp(Value(int64_t{3}))),
            ConstantValueExp(Value(int64_t{10}))}},
          ConstantValueExp(Value(int64_t{20}))),
      {Value(int64_t{10}), Value(int64_t{20}), Value(int64_t{20})},
  });
  cells.push_back({
      "case/no-else",
      CaseExpressionExp(
          {{BinaryExpressionExp(ColumnValueExp("i"),
                                BinaryOperation::kGreaterThan,
                                ConstantValueExp(Value(int64_t{3}))),
            ConstantValueExp(Value(int64_t{10}))}},
          nullptr),
      {Value(int64_t{10}), Value(), Value()},
  });
  cells.push_back({
      "case/constant-true",
      CaseExpressionExp(
          {{ConstantValueExp(Value(1)), ConstantValueExp(Value(int64_t{1}))}},
          ConstantValueExp(Value(int64_t{2}))),
      {Value(int64_t{1}), Value(int64_t{1}), Value(int64_t{1})},
  });
  cells.push_back({
      "case/constant-false",
      CaseExpressionExp(
          {{ConstantValueExp(Value(0)), ConstantValueExp(Value(int64_t{1}))}},
          ConstantValueExp(Value(int64_t{2}))),
      {Value(int64_t{2}), Value(int64_t{2}), Value(int64_t{2})},
  });
  return cells;
}

std::vector<InCell> BuildInCells() {
  std::vector<InCell> cells;
  cells.push_back({
      "in/multi",
      InExpressionExp(ColumnValueExp("i"),
                      {ConstantValueExp(Value(int64_t{1})),
                       ConstantValueExp(Value(int64_t{7}))}),
      {Value(0), Value(0), Value()},
  });
  cells.push_back({
      "in/null-in-list",
      InExpressionExp(
          ColumnValueExp("i"),
          {ConstantValueExp(Value(int64_t{1})), ConstantValueExp(Value()),
           ConstantValueExp(Value(int64_t{2}))}),
      {Value(), Value(1), Value()},
  });
  cells.push_back({
      "in/single-element",
      InExpressionExp(ColumnValueExp("i"),
                      {ConstantValueExp(Value(int64_t{7}))}),
      {Value(0), Value(0), Value()},
  });
  cells.push_back({
      "in/all-constants",
      InExpressionExp(ConstantValueExp(Value(int64_t{7})),
                      {ConstantValueExp(Value(int64_t{1})),
                       ConstantValueExp(Value(int64_t{7}))}),
      {Value(1), Value(1), Value(1)},
  });
  return cells;
}

// Exercise the same bound predicate with one row, split rows and two
// independently selected chunks. A missing verdict would request AST replay.
void CheckPredicateConsumers(const Expression& expr, const Schema& schema,
                             const std::vector<Row>& rows) {
  BatchExpression filter(expr, schema);
  ASSERT_TRUE(filter.UsesStage());
  auto worker = filter.CloneForWorker();
  ASSERT_TRUE(worker.UsesStage());
  BatchExpression::RowEvaluator eval(&worker);
  ASSERT_GE(schema.ColumnCount(), 2U);
  std::vector<Column> tail;
  for (size_t i = 1; i < schema.ColumnCount(); ++i)
    tail.push_back(schema.GetColumn(i));
  DataChunk left(Schema("left", {schema.GetColumn(0)}));
  DataChunk right(Schema("right", std::move(tail)));
  std::vector<uint32_t> reversed;
  for (size_t i = 0; i < rows.size(); ++i) {
    left.Append(Row({rows[i][0]}));
    const auto& source = rows[rows.size() - 1 - i];
    std::vector<Value> rest;
    for (size_t j = 1; j < schema.ColumnCount(); ++j) rest.push_back(source[j]);
    right.Append(Row(std::move(rest)));
    reversed.push_back(static_cast<uint32_t>(rows.size() - 1 - i));
  }
  left.SetSelection(reversed);
  reversed.push_back(0);
  right.SetSelection(reversed);
  TileArena tile_arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView left_tile, right_tile;
  ASSERT_EQ(TileViewFromDataChunk(left, tile_arena, &left_tile),
            Status::kSuccess);
  ASSERT_EQ(TileViewFromDataChunk(right, tile_arena, &right_tile),
            Status::kSuccess);

  for (size_t i = 0; i < rows.size(); ++i) {
    SCOPED_TRACE(DescribeRow(schema, rows[i]));
    const auto expected = expr->TryEvaluate(rows[i], schema);
    auto check = [&](const StatusOr<std::optional<bool>>& actual) {
      if (!expected.HasValue()) {
        ASSERT_FALSE(actual.HasValue());
        EXPECT_EQ(actual.GetStatus(), expected.GetStatus());
        EXPECT_EQ(actual.GetStatus().GetMessage(),
                  expected.GetStatus().GetMessage());
        return;
      }
      ASSERT_TRUE(actual.HasValue()) << actual.GetStatus();
      ASSERT_TRUE(actual.Value().has_value());
      EXPECT_EQ(*actual.Value(), expected.Value().Truthy());
    };
    const auto l = rows.size() - 1 - i;
    const auto r = i + 1 == rows.size() ? rows.size() : i;
    check(eval.Match(rows[i]));
    check(eval.Match(left.RowAt(l), right.RowAt(r)));
    check(eval.Match(left_tile, l, right_tile, r));
  }
}

// Keep the stage mandatory for migrated families. A VM fallback would
// otherwise conceal a lost binding, especially in non-LLVM builds.
void CheckScalarStage(const Expression& expr, const Schema& schema,
                      const std::vector<Row>& rows) {
  const bool use_batch = StageEvalEnabled();
  LambProjectionStage::Bound bound{};
  auto item = LambProjectionStage::Match(0, expr, schema, &bound.literals);
  ASSERT_TRUE(item);
  bound.stage = std::move(*item);
  if (bound.stage.program.IsPredicate()) {
    LambLiteralFrame literals;
    auto filter = LambFilterStage::Match(expr, schema, &literals);
    ASSERT_TRUE(filter && filter->predicate);
    EXPECT_EQ(*filter->predicate, bound.stage);
    EXPECT_EQ(literals, bound.literals);
    if (use_batch) CheckPredicateConsumers(expr, schema, rows);
  }
  DataChunk input(schema);
  for (const auto& row : rows) input.Append(row);
  std::vector<uint32_t> selected;
  std::vector<uint32_t> failing;
  for (size_t i = rows.size(); i-- > 0;) {
    auto value = expr->TryEvaluate(rows[i], schema);
    (value.HasValue() ? selected : failing).push_back(i);
  }
  if (!selected.empty()) selected.push_back(selected.front());

  BatchExpression batch(expr, schema, 0);
  if (use_batch) {
    ASSERT_TRUE(batch.UsesStage());
  }
  for (bool jit : {false, true}) {
    if (jit && !JitInt64Kernels::Available()) continue;
    SCOPED_TRACE(jit ? "LLVM" : "LambScalar");
    auto worker = batch.CloneForWorker();
    if (use_batch) {
      ASSERT_TRUE(worker.UsesStage());
    }
    if (jit && !use_batch) {
      bound.kernel = JitInt64Kernels::CompileStage(bound.stage.program);
      ASSERT_TRUE(bound.kernel);
    }
    auto evaluate = [&]() -> StatusOr<ColumnVector> {
      if (!use_batch) {
        bool attempted = false;
        TileArena ta(nullptr, TileArenaBilling::kExternallyAccounted);
        TileView tv;
        if (const Status s = TileViewFromDataChunk(input, ta, &tv); !s.ok()) {
          return s;
        }
        auto result = bound.Evaluate(tv, schema, &attempted);
        EXPECT_EQ(attempted, jit);
        return result;
      }
      size_t calls = 0;
      auto result =
          worker.Evaluate(input, schema, jit ? 0 : SIZE_MAX, SIZE_MAX, calls);
      EXPECT_EQ(calls, jit ? 1U : 0U);
      return result;
    };
    if (!selected.empty()) {
      input.SetSelection(selected);
      auto actual = evaluate();
      ASSERT_TRUE(actual.HasValue()) << actual.GetStatus();
      ASSERT_EQ(actual.Value().Size(), selected.size());
      for (size_t i = 0; i < selected.size(); ++i) {
        auto expected = expr->TryEvaluate(rows[selected[i]], schema);
        ASSERT_TRUE(expected.HasValue());
        EXPECT_TRUE(SameValue(actual.Value().ValueAt(i), expected.Value()))
            << DescribeRow(schema, rows[selected[i]]);
      }
    }
    for (auto row : failing) {
      auto order = selected;
      order.push_back(row);
      order.push_back(failing.front());
      input.SetSelection(order);
      auto expected = expr->TryEvaluate(rows[row], schema);
      auto actual = evaluate();
      EXPECT_EQ(actual.GetStatus(), expected.GetStatus());
      EXPECT_EQ(actual.GetStatus().GetMessage(),
                expected.GetStatus().GetMessage());
    }
  }
}

}  // namespace

TEST(DifferentialTest, BoundShiftsMatchAstWithSelectionAndCheckedReplay) {
  using Op = BinaryOperation;
  const auto& schema = IntSchema();
  const std::vector<Row> rows{
      Row({Value(-1), Value(1)}),         Row({Value(3), Value(-1)}),
      Row({Value(kInt64Min), Value(63)}), Row({Value(), Value(-1)}),
      Row({Value(1), Value()}),           Row({Value(-7), Value(kInt64Max)}),
      Row({Value(17), Value(64)})};
  for (auto op : {Op::kShiftLeft, Op::kShiftRight}) {
    auto expr =
        BinaryExpressionExp(ColumnValueExp("i"), op, ColumnValueExp("j"));
    auto stage = LambProjectionStage::Match(0, expr, schema);
    ASSERT_TRUE(stage);
    ASSERT_FALSE(LambProjectionStage::Match(
        0,
        BinaryExpressionExp(ColumnValueExp("i"), op,
                            ConstantValueExp(Value(-1).WithUnsigned())),
        schema));
    LambProjectionStage::Bound bound{*stage, {}, {}};
    DataChunk input(schema);
    for (const auto& row : rows) input.Append(row);
    for (bool compile : {false, true}) {
      if (compile)
        bound.kernel = JitInt64Kernels::CompileStage(bound.stage.program);
      const std::array<uint32_t, 7> selected{6, 2, 3, 0, 4, 5, 2};
      input.SetSelection(selected);
      TileArena ta(nullptr, TileArenaBilling::kExternallyAccounted);
      TileView tv;
      ASSERT_EQ(TileViewFromDataChunk(input, ta, &tv), Status::kSuccess);
      bool attempted = false;

      auto result = bound.Evaluate(tv, schema, &attempted);

      ASSERT_TRUE(result.HasValue());
      EXPECT_EQ(attempted, compile && JitInt64Kernels::Available());
      ASSERT_EQ(result.Value().Size(), selected.size());
      for (size_t i = 0; i < selected.size(); ++i) {
        auto expected = expr->TryEvaluate(rows[selected[i]], schema);
        ASSERT_TRUE(expected.HasValue());
        const auto value = result.Value().ValueAt(i);
        if (expected.Value().IsNull())
          EXPECT_TRUE(value.IsNull());
        else
          EXPECT_EQ(value, expected.Value());
      }
      input.SetSelection(std::array<uint32_t, 3>{0, 1, 3});
      ASSERT_EQ(TileViewFromDataChunk(input, ta, &tv), Status::kSuccess);
      auto error = bound.Evaluate(tv, schema, &attempted);
      auto expected = expr->TryEvaluate(rows[1], schema);
      ASSERT_EQ(expected.GetStatus(), Status::kInvalidArgument);
      EXPECT_EQ(error.GetStatus(), expected.GetStatus());
      EXPECT_EQ(error.GetStatus().GetMessage(),
                expected.GetStatus().GetMessage());
      EXPECT_EQ(attempted, compile && JitInt64Kernels::Available());
    }
  }
}

TEST(DifferentialTest, Evaluate_ArithmeticMatrix_MatchesAcrossPaths) {
  const std::vector<std::pair<std::string, BinaryOperation>> operations{
      {"add", BinaryOperation::kAdd},
      {"sub", BinaryOperation::kSubtract},
      {"mul", BinaryOperation::kMultiply},
      {"div", BinaryOperation::kDivide},
      {"mod", BinaryOperation::kModulo},
      {"shl", BinaryOperation::kShiftLeft},
      {"shr", BinaryOperation::kShiftRight},
      {"xor", BinaryOperation::kXor},
  };
  const std::vector<Row> int_rows{
      Row({Value(int64_t{7}), Value(int64_t{3})}),
      Row({Value(), Value(int64_t{3})}),
      Row({Value(int64_t{7}), Value()}),
      Row({Value(), Value()}),
      Row({Value(int64_t{5}), Value(int64_t{0})}),
      Row({Value(kInt64Min), Value(int64_t{-1})}),
      Row({Value(kInt64Max), Value(int64_t{1})}),
  };
  const std::vector<Row> double_rows{
      Row({Value(2.5), Value(0.5)}), Row({Value(), Value(0.5)}),
      Row({Value(2.5), Value()}),    Row({Value(), Value()}),
      Row({Value(1.0), Value(0.0)}),
  };
  DifferentialTally tally;
  for (const auto& [op_name, op] : operations) {
    Expression int_expr =
        BinaryExpressionExp(ColumnValueExp("i"), op, ColumnValueExp("j"));
    SCOPED_TRACE(op_name);
    CheckScalarStage(int_expr, IntSchema(), int_rows);
    auto int_program = CompileStageForDiff(int_expr, IntSchema());
    for (size_t r = 0; r < int_rows.size(); ++r) {
      tally.Compare(
          "int64/" + op_name + "/row" + std::to_string(r),
          DescribeRow(IntSchema(), int_rows[r]),
          {{"ast", EvaluateAst(int_expr, int_rows[r], IntSchema())},
           {"stage", EvaluateStage(int_program, IntSchema(), int_rows[r])}});
    }
    Expression double_expr =
        BinaryExpressionExp(ColumnValueExp("x"), op, ColumnValueExp("y"));
    if (op == BinaryOperation::kAdd || op == BinaryOperation::kSubtract ||
        op == BinaryOperation::kMultiply || op == BinaryOperation::kDivide)
      CheckScalarStage(double_expr, DoubleSchema(), double_rows);
    auto double_program = CompileStageForDiff(double_expr, DoubleSchema());
    for (size_t r = 0; r < double_rows.size(); ++r) {
      tally.Compare(
          "double/" + op_name + "/row" + std::to_string(r),
          DescribeRow(DoubleSchema(), double_rows[r]),
          {{"ast", EvaluateAst(double_expr, double_rows[r], DoubleSchema())},
           {"stage",
            EvaluateStage(double_program, DoubleSchema(), double_rows[r])}});
    }
  }
  tally.Summarize("arithmetic");
}

TEST(DifferentialTest, Evaluate_ComparisonMatrix_MatchesAcrossPaths) {
  const std::vector<std::pair<std::string, BinaryOperation>> operations{
      {"eq", BinaryOperation::kEquals},
      {"ne", BinaryOperation::kNotEquals},
      {"lt", BinaryOperation::kLessThan},
      {"le", BinaryOperation::kLessThanEquals},
      {"gt", BinaryOperation::kGreaterThan},
      {"ge", BinaryOperation::kGreaterThanEquals},
      {"is_distinct_from", BinaryOperation::kIsDistinctFrom},
      {"is_not_distinct_from", BinaryOperation::kIsNotDistinctFrom},
  };
  struct Family {
    const char* type{};
    const Schema* schema{};
    std::vector<Row> rows{};
  };
  const std::vector<Family> families{
      {"int64",
       &IntSchema(),
       {Row({Value(int64_t{7}), Value(int64_t{3})}),
        Row({Value(int64_t{3}), Value(int64_t{7})}),
        Row({Value(int64_t{7}), Value(int64_t{7})}),
        Row({Value(), Value(int64_t{7})}), Row({Value(int64_t{7}), Value()}),
        Row({Value(), Value()})}},
      {"double",
       &DoubleSchema(),
       {Row({Value(2.5), Value(0.5)}), Row({Value(0.5), Value(2.5)}),
        Row({Value(2.5), Value(2.5)}), Row({Value(-0.0), Value(0.0)}),
        Row({Value(), Value(2.5)}), Row({Value(2.5), Value()}),
        Row({Value(), Value()})}},
      {"double_nan",
       &DoubleSchema(),
       {Row({Value(std::numeric_limits<double>::quiet_NaN()), Value(2.5)}),
        Row({Value(2.5), Value(std::numeric_limits<double>::quiet_NaN())}),
        Row({Value(std::numeric_limits<double>::quiet_NaN()),
             Value(std::numeric_limits<double>::quiet_NaN())}),
        Row({Value(std::numeric_limits<double>::quiet_NaN()),
             Value(std::bit_cast<double>(uint64_t{0xfff8000000000002ULL}))}),
        Row({Value(std::numeric_limits<double>::quiet_NaN()), Value()}),
        Row({Value(), Value(std::numeric_limits<double>::quiet_NaN())}),
        Row({Value(std::numeric_limits<double>::infinity()),
             Value(std::numeric_limits<double>::quiet_NaN())})}},
      {"varchar",
       &StringSchema(),
       {Row({TextValue("abc"), TextValue("abc")}),
        Row({TextValue("abc"), TextValue("abd")}),
        Row({TextValue("abd"), TextValue("abc")}),
        Row({TextValue(""), TextValue("abc")}),
        Row({Value(), TextValue("abc")}), Row({TextValue("abc"), Value()}),
        Row({Value(), Value()})}},
      {"date",
       &DateSchema(),
       {Row({Value::Date("1994-01-01"), Value::Date("1994-01-01")}),
        Row({Value::Date("1994-01-01"), Value::Date("1996-04-05")}),
        Row({Value::Date("1997-11-30"), Value::Date("1996-04-05")}),
        Row({Value(), Value::Date("1996-04-05")}),
        Row({Value::Date("1996-04-05"), Value()}), Row({Value(), Value()})}},
  };
  DifferentialTally tally;
  for (const Family& family : families) {
    for (const auto& [op_name, op] : operations) {
      const Expression predicate = BinaryExpressionExp(
          ColumnValueExp(family.schema->GetColumn(0).Name().name), op,
          ColumnValueExp(family.schema->GetColumn(1).Name().name));
      auto program = CompileStageForDiff(predicate, *family.schema);
      for (size_t r = 0; r < family.rows.size(); ++r) {
        tally.Compare(
            std::string(family.type) + "/" + op_name + "/row" +
                std::to_string(r),
            DescribeRow(*family.schema, family.rows[r]),
            {{"ast", EvaluateAst(predicate, family.rows[r], *family.schema)},
             {"stage",
              EvaluateStage(program, *family.schema, family.rows[r])}});
      }
      SCOPED_TRACE(std::string(family.type) + "/" + op_name);
      CheckScalarStage(predicate, *family.schema, family.rows);
      // NOT-wrapped predicates pin the not_comparison rewrite end to end:
      // production evaluates the REWRITTEN tree (the optimizer folds
      // NOT(x >= y) into x < y before either engine runs; the fold is only
      // refused for statically-double operands, and column operands are
      // untyped at rewrite time so it fires).  Both engines must therefore
      // agree on the folded tree, including IEEE NaN inputs.
      const Expression negated =
          UnaryExpressionExp(predicate, UnaryOperation::kNot);

      CheckScalarStage(negated, *family.schema, family.rows);
      auto negated_program = CompileStageForDiff(negated, *family.schema);
      for (size_t r = 0; r < family.rows.size(); ++r) {
        tally.Compare(
            std::string(family.type) + "/" + op_name + "/not/row" +
                std::to_string(r),
            DescribeRow(*family.schema, family.rows[r]),
            {{"ast", EvaluateAst(negated, family.rows[r], *family.schema)},
             {"stage",
              EvaluateStage(negated_program, *family.schema, family.rows[r])}});
      }
    }
  }
  tally.Summarize("comparison");
}

TEST(DifferentialTest, Evaluate_LogicalThreeValuedLogic_MatchesAcrossPaths) {
  const std::vector<Row> rows{
      Row({Value(int64_t{1}), Value(int64_t{1})}),  // T T
      Row({Value(int64_t{1}), Value(int64_t{0})}),  // T F
      Row({Value(int64_t{0}), Value(int64_t{1})}),  // F T
      Row({Value(int64_t{0}), Value(int64_t{0})}),  // F F
      Row({Value(int64_t{1}), Value()}),            // T N
      Row({Value(), Value(int64_t{1})}),            // N T
      Row({Value(int64_t{0}), Value()}),            // F N
      Row({Value(), Value(int64_t{0})}),            // N F
      Row({Value(), Value()}),                      // N N
  };
  const std::vector<std::pair<std::string, BinaryOperation>> operations{
      {"and", BinaryOperation::kAnd}, {"or", BinaryOperation::kOr}};
  DifferentialTally tally;
  for (const auto& [op_name, op] : operations) {
    Expression expr = BinaryExpressionExp(GtZero("i"), op, GtZero("j"));
    CheckScalarStage(expr, IntSchema(), rows);
    auto program = CompileStageForDiff(expr, IntSchema());
    for (size_t r = 0; r < rows.size(); ++r) {
      tally.Compare("logic/" + op_name + "/row" + std::to_string(r),
                    DescribeRow(IntSchema(), rows[r]),
                    {{"ast", EvaluateAst(expr, rows[r], IntSchema())},
                     {"stage", EvaluateStage(program, IntSchema(), rows[r])}});
    }
  }
  // Constant truth table: exercises stage folding / constant evaluation.
  const std::vector<Value> booleans{Value(1), Value(0), Value()};
  for (const auto& [op_name, op] : operations) {
    for (const Value& left : booleans) {
      for (const Value& right : booleans) {
        const Expression expr = BinaryExpressionExp(ConstantValueExp(left), op,
                                                    ConstantValueExp(right));
        auto program = CompileStageForDiff(expr, IntSchema());
        tally.Compare(
            "logic-const/" + op_name,
            "lhs=" + DescribeValue(left) + ",rhs=" + DescribeValue(right),
            {{"ast", EvaluateAst(expr, Row(), IntSchema())},
             {"stage", EvaluateStage(program, IntSchema(), Row())}});
      }
    }
  }
  for (const Value& child : booleans) {
    const Expression expr =
        UnaryExpressionExp(ConstantValueExp(child), UnaryOperation::kNot);
    auto program = CompileStageForDiff(expr, IntSchema());
    tally.Compare("logic/not", "child=" + DescribeValue(child),
                  {{"ast", EvaluateAst(expr, Row(), IntSchema())},
                   {"stage", EvaluateStage(program, IntSchema(), Row())}});
  }
  const std::vector<std::pair<std::string, UnaryOperation>> unary_predicates{
      {"is_null", UnaryOperation::kIsNull},
      {"is_not_null", UnaryOperation::kIsNotNull},
      {"is_true", UnaryOperation::kIsTrue},
      {"is_not_true", UnaryOperation::kIsNotTrue},
      {"is_false", UnaryOperation::kIsFalse},
      {"is_not_false", UnaryOperation::kIsNotFalse}};
  for (const auto& [name, op] : unary_predicates) {
    for (const Value& child : booleans) {
      const Expression expr = UnaryExpressionExp(ConstantValueExp(child), op);
      auto program = CompileStageForDiff(expr, IntSchema());
      tally.Compare("logic/" + name, "child=" + DescribeValue(child),
                    {{"ast", EvaluateAst(expr, Row(), IntSchema())},
                     {"stage", EvaluateStage(program, IntSchema(), Row())}});
    }
  }
  tally.Summarize("logical");
}

// D7 (docs/design.md) acceptance 1 + 2: stage evaluation must short-circuit
// AND/OR exactly like the AST, so an error on the right-hand side (division
// by zero) is raised ONLY for the rows where the left operand does not
// already decide the result.  A FALSE AND-guard must suppress the RHS error
// and a TRUE OR-guard must suppress the RHS error.
TEST(DifferentialTest, BooleanCastsPreserveUnknownAndFirstFailure) {
  using enum BinaryOperation;
  const auto s = ColumnValueExp("s"), t = ColumnValueExp("t");
  const auto strict = CastExpressionExp(s, "BOOL");
  const auto safe = CastExpressionExp(s, "BOOLEAN", true);
  const auto other = CastExpressionExp(t, "BOOLEAN");
  const std::vector<Row> rows{
      Row({TextValue(" false "), TextValue("and-skipped")}),
      Row({TextValue("T"), TextValue("or-skipped")}),
      Row({Value(), TextValue("unknown")}),
      Row({TextValue("2"), TextValue("second")}),
      Row({TextValue("bad"), Value()}),
      Row({TextValue("1"), TextValue("0")}),
      Row({TextValue("f"), Value()}),
      Row({Value(), Value()})};

  for (auto type : {"INT64", "FLOAT64", "NUMERIC(4,2)"}) {
    SCOPED_TRACE(type);
    CheckScalarStage(CastExpressionExp(strict, type, true), StringSchema(),
                     rows);
    CheckScalarStage(CastExpressionExp(safe, type), StringSchema(), rows);
  }
  for (const auto& expr :
       {strict, safe, BinaryExpressionExp(strict, kAnd, other),
        BinaryExpressionExp(strict, kOr, other),
        BinaryExpressionExp(safe, kAnd, other),
        FunctionCallExp("iferror", {strict, other}),
        FunctionCallExp("coalesce", {safe, other})})
    CheckScalarStage(expr, StringSchema(), rows);
}

TEST(DifferentialTest, Evaluate_LogicalShortCircuitErrors_MatchAcrossPaths) {
  const Expression ne0 =
      BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kNotEquals,
                          ConstantValueExp(Value(int64_t{0})));
  const Expression divj =
      BinaryExpressionExp(ConstantValueExp(Value(int64_t{10})),
                          BinaryOperation::kDivide, ColumnValueExp("j"));
  const Expression rhs = BinaryExpressionExp(
      divj, BinaryOperation::kGreaterThan, ConstantValueExp(Value(int64_t{1})));
  const std::vector<Expression> guards{
      BinaryExpressionExp(ne0, BinaryOperation::kAnd, rhs),
      BinaryExpressionExp(ne0, BinaryOperation::kOr, rhs),
  };
  // i=0 decides AND (skip rhs), i≠0 decides OR (skip rhs); j=0 is the
  // throwing RHS cell; NULL i / NULL j exercise the three-valued rows.
  const std::vector<Row> rows{
      Row({Value(int64_t{0}), Value(int64_t{0})}),  // AND skips the throw
      Row({Value(int64_t{5}), Value(int64_t{0})}),  // OR skips the throw
      Row({Value(int64_t{5}), Value(int64_t{2})}),
      Row({Value(int64_t{0}), Value(int64_t{2})}),
      Row({Value(), Value(int64_t{0})}),  // NULL lhs: rhs runs
      Row({Value(), Value(int64_t{2})}),
      Row({Value(int64_t{5}), Value()}),  // rhs NULL compares NULL
      Row({Value(), Value()}),
  };
  DifferentialTally tally;
  for (const Expression& expr : guards) {
    CheckScalarStage(expr, IntSchema(), rows);
    auto program = CompileStageForDiff(expr, IntSchema());
    for (size_t r = 0; r < rows.size(); ++r) {
      tally.Compare("shortcircuit/row" + std::to_string(r),
                    DescribeRow(IntSchema(), rows[r]),
                    {{"ast", EvaluateAst(expr, rows[r], IntSchema())},
                     {"stage", EvaluateStage(program, IntSchema(), rows[r])}});
    }
  }
  tally.Summarize("logical short-circuit");
}

TEST(DifferentialTest, Evaluate_LikePatterns_MatchesAcrossPaths) {
  const std::vector<const char*> patterns{"abc", "a%", "%c",  "a%c",
                                          "_bc", "%",  "ab_", "a_c"};
  const std::vector<Value> values{TextValue("abc"), TextValue("abd"),
                                  TextValue(""), Value()};
  std::vector<Row> rows;
  for (const Value& value : values)
    rows.push_back(Row({value, TextValue("unused")}));
  DifferentialTally tally;
  size_t cell = 0;
  for (const char* pattern : patterns) {
    const Expression expr =
        BinaryExpressionExp(ColumnValueExp("s"), BinaryOperation::kLike,
                            ConstantValueExp(TextValue(pattern)));
    auto program = CompileStageForDiff(expr, StringSchema());
    CheckScalarStage(expr, StringSchema(), rows);
    for (const Row& row : rows) {
      tally.Compare("like/cell" + std::to_string(cell++),
                    "s=" + DescribeValue(row[0]) + ",pattern=" + pattern,
                    {{"ast", EvaluateAst(expr, row, StringSchema())},
                     {"stage", EvaluateStage(program, StringSchema(), row)}});
    }
  }
  const std::vector<const char*> not_like_patterns{"abc", "a%", "%c"};
  for (const char* pattern : not_like_patterns) {
    const Expression expr =
        BinaryExpressionExp(ColumnValueExp("s"), BinaryOperation::kNotLike,
                            ConstantValueExp(TextValue(pattern)));
    auto program = CompileStageForDiff(expr, StringSchema());
    CheckScalarStage(expr, StringSchema(), rows);
    for (const Row& row : rows) {
      tally.Compare("not-like/cell" + std::to_string(cell++),
                    "s=" + DescribeValue(row[0]) + ",pattern=" + pattern,
                    {{"ast", EvaluateAst(expr, row, StringSchema())},
                     {"stage", EvaluateStage(program, StringSchema(), row)}});
    }
  }
  const std::vector<Row> pair_rows{
      Row({TextValue("abc"), TextValue("abc")}),
      Row({TextValue("abc"), Value()}),
      Row({Value(), TextValue("%")}),
      Row({Value(), Value()}),
  };
  const Expression like_column = BinaryExpressionExp(
      ColumnValueExp("s"), BinaryOperation::kLike, ColumnValueExp("t"));
  CheckScalarStage(like_column, StringSchema(), pair_rows);
  auto like_program = CompileStageForDiff(like_column, StringSchema());
  for (size_t r = 0; r < pair_rows.size(); ++r) {
    tally.Compare(
        "like/columns/row" + std::to_string(r),
        DescribeRow(StringSchema(), pair_rows[r]),
        {{"ast", EvaluateAst(like_column, pair_rows[r], StringSchema())},
         {"stage", EvaluateStage(like_program, StringSchema(), pair_rows[r])}});
  }
  // Non-string operand: both paths must raise the unified message.
  const Row bad_row({Value(int64_t{5}), Value()});
  const Expression like_int =
      BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kLike,
                          ConstantValueExp(TextValue("a%")));
  auto bad_program = CompileStageForDiff(like_int, IntSchema());
  tally.Compare(
      "like/non-string", "i=5,pattern=a%",
      {{"ast", EvaluateAst(like_int, bad_row, IntSchema())},
       {"stage", EvaluateStage(bad_program, IntSchema(), bad_row)},
       {"executor", EvaluateDetailPath(like_int, bad_row, IntSchema())}});
  tally.Summarize("like");
}

TEST(DifferentialTest, RegexReplacementMasksInvalidRewritesAndPatterns) {
  const auto s = ColumnValueExp("s"), pattern = ColumnValueExp("t");
  const auto replace = FunctionCallExp(
      "regexp_replace", {s, pattern, ConstantValueExp(TextValue(R"(<\1>)"))});
  const auto skip = BinaryExpressionExp(s, BinaryOperation::kEquals,
                                        ConstantValueExp(TextValue("skip")));
  const std::vector<Row> rows{Row({TextValue("a12b"), TextValue("([0-9]+)")}),
                              Row({TextValue("猫猫"), TextValue("(猫)")}),
                              Row({TextValue("none"), TextValue("(z)")}),
                              Row({TextValue("skip"), TextValue("[")}),
                              Row({TextValue("skip"), TextValue("s")}),
                              Row({TextValue("bad"), TextValue("b")}),
                              Row({Value(), TextValue("[")}),
                              Row({TextValue("abc"), Value()})};

  for (const auto& expr : {replace, FunctionCallExp("iferror", {replace, s}),
                           FunctionCallExp("if", {skip, s, replace}),
                           FunctionCallExp("iserror", {replace})}) {
    SCOPED_TRACE(expr->ToString());
    CheckScalarStage(expr, StringSchema(), rows);
  }
}

TEST(DifferentialTest, RegexStagesRespectNullsGuardsAndRecovery) {
  using enum BinaryOperation;
  const auto s = ColumnValueExp("s"), pattern = ColumnValueExp("t");
  const auto skip = ConstantValueExp(TextValue("skip"));
  const auto position = ConstantValueExp(Value(2));
  const auto extracted =
      FunctionCallExp("regexp_extract", {s, pattern, position});
  const std::vector<Row> rows{Row({TextValue("a12b"), TextValue("([0-9]+)")}),
                              Row({TextValue("猫42"), TextValue("[0-9]+")}),
                              Row({TextValue("x"), TextValue("(a)?x")}),
                              Row({TextValue("ab"), TextValue("(a)(b)")}),
                              Row({TextValue("none"), TextValue("^z")}),
                              Row({TextValue(""), TextValue("^$")}),
                              Row({TextValue("skip"), TextValue("[")}),
                              Row({TextValue("fail"), TextValue("(")}),
                              Row({Value(), TextValue("[")}),
                              Row({TextValue("a"), Value()}),
                              Row({Value(), Value()})};

  for (const auto* name : {"regexp_contains", "regexp_match"}) {
    SCOPED_TRACE(name);
    const auto test = FunctionCallExp(name, {s, pattern});
    CheckScalarStage(test, StringSchema(), rows);
    CheckScalarStage(BinaryExpressionExp(
                         BinaryExpressionExp(s, kNotEquals, skip), kAnd, test),
                     StringSchema(), rows);
    CheckScalarStage(
        BinaryExpressionExp(BinaryExpressionExp(s, kEquals, skip), kOr, test),
        StringSchema(), rows);
  }
  for (const auto& expr :
       {FunctionCallExp("regexp_instr", {s, pattern}),
        FunctionCallExp("regexp_extract", {s, pattern}),
        FunctionCallExp("regexp_substr", {s, pattern}), extracted,
        FunctionCallExp("regexp_instr", {s, pattern, position})}) {
    SCOPED_TRACE(expr->ToString());
    CheckScalarStage(expr, StringSchema(), rows);
    CheckScalarStage(FunctionCallExp("iserror", {expr}), StringSchema(), rows);
  }
  CheckScalarStage(FunctionCallExp("iferror", {extracted, s}), StringSchema(),
                   rows);
}

TEST(DifferentialTest, Evaluate_StringConcatenation_MatchesAcrossPaths) {
  const std::vector<Row> rows{
      Row({TextValue("foo"), TextValue("bar")}),
      Row({Value(), TextValue("bar")}),
      Row({TextValue("foo"), Value()}),
      Row({Value(), Value()}),
      Row({TextValue(""), TextValue("x")}),
  };
  DifferentialTally tally;
  const Expression concat = BinaryExpressionExp(
      ColumnValueExp("s"), BinaryOperation::kAdd, ColumnValueExp("t"));
  auto program = CompileStageForDiff(concat, StringSchema());
  for (size_t r = 0; r < rows.size(); ++r) {
    tally.Compare(
        "concat/row" + std::to_string(r), DescribeRow(StringSchema(), rows[r]),
        {{"ast", EvaluateAst(concat, rows[r], StringSchema())},
         {"executor", EvaluateDetailPath(concat, rows[r], StringSchema())},
         {"stage", EvaluateStage(program, StringSchema(), rows[r])}});
  }
  const Schema mixed_schema("mixed", {Column("i", ValueType::kInt64),
                                      Column("s", ValueType::kVarChar)});
  const Row mixed({Value(int64_t{5}), TextValue("x")});
  const Expression mixed_expr = BinaryExpressionExp(
      ColumnValueExp("i"), BinaryOperation::kAdd, ColumnValueExp("s"));
  auto mixed_program = CompileStageForDiff(mixed_expr, mixed_schema);
  tally.Compare(
      "concat/mixed-type", DescribeRow(mixed_schema, mixed),
      {{"ast", EvaluateAst(mixed_expr, mixed, mixed_schema)},
       {"executor", EvaluateDetailPath(mixed_expr, mixed, mixed_schema)},
       {"stage", EvaluateStage(mixed_program, mixed_schema, mixed)}});
  tally.Summarize("concat");
}

TEST(DifferentialTest,
     AuditInCollationConflictsSurviveRewritesAndStageFallback) {
  const Schema schema("t", {Column("s", ValueType::kVarChar)});
  const Row row({Value("a").WithCollation(1)});
  const Expression conflict = InExpressionExp(
      ColumnValueExp("s"), {ConstantValueExp(Value("A").WithCollation(2))});
  EXPECT_FALSE(conflict->TryEvaluate(row, schema).HasValue());
  const auto rewritten =
      ExpressionRewriter(ExpressionRuleSet::Default()).Rewrite(conflict);
  EXPECT_FALSE(rewritten->TryEvaluate(row, schema).HasValue());
  if (const auto stage = CompileStageForDiff(conflict, schema);
      stage.has_value()) {
    EXPECT_EQ(EvaluateStage(stage, schema, row).kind, Attempt::Kind::kThrow);
  }
  const Expression short_circuit = InExpressionExp(
      ColumnValueExp("s"), {ConstantValueExp(Value("a").WithCollation(1)),
                            ConstantValueExp(Value("A").WithCollation(2))});
  EXPECT_EQ(short_circuit->TryEvaluate(row, schema).MoveValue(), Value(true));
}

TEST(DifferentialTest, FloatingPointIdentitiesPreservePromotedValues) {
  const Schema schema("t", {Column("x", ValueType::kDouble)});
  const Expression x = ColumnValueExp("x");
  const Expression one = ConstantValueExp(Value(int64_t{1}));
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  rewriter.set_schema(&schema);
  for (const Expression& expr :
       {BinaryExpressionExp(x, BinaryOperation::kDivide, one),
        FunctionCallExp("pow", {x, one})}) {
    const Expression rewritten = rewriter.Rewrite(expr);
    ASSERT_NE(rewritten->Type(), expr->Type());
    for (const auto& value :
         {Value(), Value(-0.0),
          Value(std::numeric_limits<double>::denorm_min()),
          Value(std::numeric_limits<double>::max()),
          Value(-std::numeric_limits<double>::infinity()),
          Value(std::numeric_limits<double>::quiet_NaN())}) {
      const Row row({value});
      for (const Expression& form : {expr, rewritten}) {
        auto result = form->TryEvaluate(row, schema);
        ASSERT_TRUE(result.HasValue());
        EXPECT_TRUE(SameValue(result.Value(), value));
        if (!value.IsNull() && value.value.double_value == 0.0) {
          EXPECT_TRUE(std::signbit(result.Value().value.double_value));
        }
      }
    }
  }
}

TEST(DifferentialTest, EmptyInPreservesProbeErrorsAndReturnsFalseForNull) {
  const Schema& schema = IntSchema();
  const Expression probe =
      BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kAdd,
                          ConstantValueExp(Value(int64_t{1})));
  const Expression expr = InExpressionExp(probe, {});
  const auto program = CompileStageForDiff(expr, schema);
  DifferentialTally tally;
  for (const Value& v : {Value(), Value(1), Value(kInt64Max)}) {
    const Row row({v, Value(0)});
    const auto ast = EvaluateAst(expr, row, schema);
    const bool overflow = !v.IsNull() && v.value.int_value == kInt64Max;
    if (overflow) {
      EXPECT_EQ(ast.kind, Attempt::Kind::kThrow);
    }
    tally.Compare("empty IN", DescribeRow(schema, row),
                  {{"ast", ast},
                   {"stage", EvaluateStage(program, schema, row)},
                   {"executor", EvaluateDetailPath(expr, row, schema)}},
                  overflow ? std::nullopt : std::optional(Value(false)));
  }
  tally.Summarize("empty IN");
}

TEST(DifferentialTest, Evaluate_CaseAndIn_MatchesAcrossPaths) {
  const Schema& schema = IntSchema();
  const std::vector<Row> rows{
      Row({Value(int64_t{9}), Value(int64_t{0})}),
      Row({Value(int64_t{2}), Value(int64_t{0})}),
      Row({Value(), Value(int64_t{0})}),
  };
  DifferentialTally tally;
  for (const CaseCell& cell : BuildCaseCells()) {
    SCOPED_TRACE(cell.name);
    CheckScalarStage(cell.expression, schema, rows);
    auto program = CompileStageForDiff(cell.expression, schema);
    for (size_t r = 0; r < rows.size(); ++r) {
      tally.Compare(cell.name + "/row" + std::to_string(r),
                    DescribeRow(schema, rows[r]),
                    {{"ast", EvaluateAst(cell.expression, rows[r], schema)},
                     {"stage", EvaluateStage(program, schema, rows[r])}},
                    cell.oracles[r]);
    }
  }
  tally.Summarize("case");
  for (const InCell& cell : BuildInCells()) {
    SCOPED_TRACE(cell.name);
    CheckScalarStage(cell.expression, schema, rows);
    auto program = CompileStageForDiff(cell.expression, schema);
    for (size_t r = 0; r < rows.size(); ++r) {
      tally.Compare(cell.name + "/row" + std::to_string(r),
                    DescribeRow(schema, rows[r]),
                    {{"ast", EvaluateAst(cell.expression, rows[r], schema)},
                     {"stage", EvaluateStage(program, schema, rows[r])}},
                    cell.oracles[r]);
    }
  }
  tally.Summarize("case-in");
}

TEST(DifferentialTest, DateArithmeticComposesWithCastsAndCheckedReplay) {
  using enum BinaryOperation;
  const Schema schema(
      "t", {Column("d", ValueType::kDate), Column("n", ValueType::kInt64),
            Column("s", ValueType::kVarChar)});
  const auto d = ColumnValueExp("d"), n = ColumnValueExp("n");
  const auto parsed = CastExpressionExp(ColumnValueExp("s"), "DATE");
  const auto delta = BinaryExpressionExp(d, kSubtract, parsed);
  const auto offset = BinaryExpressionExp(d, kAdd, n);
  const auto first = Value::Date("0001-01-01");
  const auto leap = Value::Date("2024-02-29");
  const std::vector<Row> rows{
      Row({leap, Value(1), TextValue("2024-02-28")}),
      Row({first, Value(-1), TextValue("0001-01-01")}),
      Row({Value(), Value(INT64_MIN), TextValue("2023-02-29")}),
      Row({leap, Value(), Value()}),
      Row({Value::DateFromDays(kDateMaxDays), Value(1), TextValue("invalid")}),
      Row({Value::DateFromDays(kDateMinDays), Value(-1),
           TextValue("1970-01-01")}),
      Row({leap, Value(INT64_MAX), TextValue("2000-01-01")})};

  for (const auto& expr :
       {delta, offset, BinaryExpressionExp(d, kSubtract, n),
        BinaryExpressionExp(n, kAdd, d),
        BinaryExpressionExp(delta, kGreaterThan, n),
        CastExpressionExp(offset, "INT64", true),
        CastExpressionExp(CastExpressionExp(offset, "INT64"), "DATE", true),
        FunctionCallExp("iferror", {offset, parsed})})
    CheckScalarStage(expr, schema, rows);
}

TEST(DifferentialTest, Evaluate_DateFunctions_MatchesAcrossPaths) {
  DifferentialTally tally;
  const Row empty_row;

  // Literal arguments: the bytecode compiler constant-folds these, so the
  // folded result must still match the AST evaluator.
  const std::vector<std::pair<std::string, Expression>> folded{
      {"date_add/literal-year",
       FunctionCallExp("date_add", {ConstantValueExp(TextValue("1994-01-01")),
                                    IntervalExpressionExp(1, "year")})},
      {"date_sub/literal-day",
       FunctionCallExp("date_sub", {ConstantValueExp(TextValue("1998-12-01")),
                                    IntervalExpressionExp(74, "day")})},
      {"date_add/literal-null-date",
       FunctionCallExp("date_add", {ConstantValueExp(Value()),
                                    IntervalExpressionExp(1, "day")})},
      {"extract_year/literal",
       FunctionCallExp("extract_year",
                       {ConstantValueExp(TextValue("1996-07-15"))})},
      {"extract_month/literal",
       FunctionCallExp("extract_month",
                       {ConstantValueExp(TextValue("1996-07-15"))})},
      {"extract_day/literal",
       FunctionCallExp("extract_day",
                       {ConstantValueExp(TextValue("1996-07-15"))})},
      {"extract_year/null-literal",
       FunctionCallExp("extract_year", {ConstantValueExp(Value())})},
  };
  const std::vector<std::optional<Value>> oracles{
      TextValue("1995-01-01"),
      TextValue("1998-09-18"),
      Value(),
      Value(int64_t{1996}),
      Value(int64_t{7}),
      Value(int64_t{15}),
      Value(),
  };
  for (size_t c = 0; c < folded.size(); ++c) {
    auto program = CompileStageForDiff(folded[c].second, DateSchema());
    tally.Compare(
        folded[c].first, "literal",
        {{"ast", EvaluateAst(folded[c].second, empty_row, DateSchema())},
         {"stage", EvaluateStage(program, DateSchema(), empty_row)},
         {"executor",
          EvaluateDetailPath(folded[c].second, empty_row, DateSchema())}},
        oracles[c]);
  }

  // Column argument: stage evaluation + relational fallback vs AST.
  const std::vector<Row> date_rows{
      Row({Value::Date("1994-01-01"), Value::Date("1996-04-05")}),
      Row({Value(), Value::Date("1996-04-05")}),
  };
  const std::vector<std::pair<std::string, Expression>> column_forms{
      {"date_add/column-year",
       FunctionCallExp("date_add", {ColumnValueExp("d"),
                                    IntervalExpressionExp(1, "year")})},
      {"date_sub/column-month",
       FunctionCallExp("date_sub", {ColumnValueExp("d"),
                                    IntervalExpressionExp(2, "month")})},
      {"extract_year/column",
       FunctionCallExp("extract_year", {ColumnValueExp("e")})},
      {"extract_day/null-column",
       FunctionCallExp("extract_day", {ColumnValueExp("d")})},
  };
  const std::vector<std::vector<std::optional<Value>>> column_oracles{
      {Value::Date("1995-01-01"), Value()},
      {Value::Date("1993-11-01"), Value()},
      {Value(int64_t{1996}), Value(int64_t{1996})},
      {Value(int64_t{1}), Value()},
  };
  for (size_t c = 0; c < column_forms.size(); ++c) {
    auto program = CompileStageForDiff(column_forms[c].second, DateSchema());
    for (size_t r = 0; r < date_rows.size(); ++r) {
      tally.Compare(
          column_forms[c].first + "/row" + std::to_string(r),
          DescribeRow(DateSchema(), date_rows[r]),
          {{"ast",
            EvaluateAst(column_forms[c].second, date_rows[r], DateSchema())},
           {"stage", EvaluateStage(program, DateSchema(), date_rows[r])},
           {"executor", EvaluateDetailPath(column_forms[c].second, date_rows[r],
                                           DateSchema())}},
          column_oracles[c][r]);
    }
  }

  // extract over a non-date literal raises on the only supported path.
  const Expression bad_extract =
      FunctionCallExp("extract_year", {ConstantValueExp(Value(int64_t{5}))});
  const Attempt thrown = EvaluateAst(bad_extract, empty_row, DateSchema());
  EXPECT_EQ(thrown.kind, Attempt::Kind::kThrow);
  EXPECT_NE(thrown.note.find("EXTRACT"), std::string::npos);
  tally.Summarize("date-functions");
}

TEST(DifferentialTest, UnaryStagesMatchAstValuesNullsAndErrors) {
  using enum LambScalar::Kind;
  using U = UnaryOperation;
  using ValueType::kInt64, ValueType::kDouble;
  const std::vector<Value> integers{
      Value(kInt64Min), Value(-1),        Value(0), Value(1),
      Value(2),         Value(kInt64Max), Value()};
  const std::vector<Value> doubles{
      Value(-0.0),
      Value(0.0),
      Value(2.75),
      Value(-std::numeric_limits<double>::infinity()),
      Value(std::numeric_limits<double>::quiet_NaN()),
      Value()};

  for (const auto type : {kInt64, kDouble}) {
    const Schema schema("t", {Column("x", type)});
    for (const auto op :
         {U::kMinus, U::kBitwiseNot, U::kIsNull, U::kIsNotNull, U::kNot,
          U::kIsTrue, U::kIsNotTrue, U::kIsFalse, U::kIsNotFalse}) {
      SCOPED_TRACE(static_cast<int>(type));
      SCOPED_TRACE(static_cast<int>(op));
      const auto result = op == U::kMinus ? type : kInt64;
      const LambScalar stage{
          {{kInput, 0, 0, {}, type}, {kUnary, 0, 0, {}, result, op}}};
      if (type == kDouble && op != U::kMinus && op != U::kIsNull &&
          op != U::kIsNotNull) {
        EXPECT_FALSE(stage.Valid());
        EXPECT_FALSE(JitInt64Kernels::CompileStage(stage));
        continue;
      }
      ASSERT_TRUE(stage.Valid());
      const bool predicate = op != U::kMinus && op != U::kBitwiseNot;
      ASSERT_EQ(stage.IsPredicate(), predicate);
      const auto expr = UnaryExpressionExp(ColumnValueExp("x"), op);
      auto project = JitInt64Kernels::CompileStage(stage);
      auto select = JitInt64Kernels::CompileSelection(stage);
      ASSERT_EQ(project.has_value(), JitInt64Kernels::Available());
      ASSERT_EQ(select.has_value(), predicate && JitInt64Kernels::Available());
      if (!project) continue;
      for (const Value& sample : type == kDouble ? doubles : integers) {
        SCOPED_TRACE(DescribeValue(sample));
        const auto ast = expr->TryEvaluate(Row({sample}), schema);
        // NULL deliberately hides an invalid BOOL and an overflowing negation.
        const uint64_t missing = sample.IsNull();
        const int64_t integer =
            !missing && type == kInt64 ? sample.value.int_value : kInt64Min;
        const double real =
            !missing && type == kDouble ? sample.value.double_value : 0.;
        const LambScalar::Input input{
            type == kInt64 ? static_cast<const void*>(&integer) : &real,
            &missing};
        int64_t bits = 0;
        uint64_t null = 2;
        uint32_t logical = UINT32_MAX;

        const auto count =
            project->RunStage(&input, nullptr, nullptr, 1, &bits, &null);

        if (!ast.HasValue()) {
          EXPECT_EQ(count, UINT64_MAX);
          if (select) {
            EXPECT_EQ(
                select->RunSelection(&input, nullptr, nullptr, 1, &logical),
                UINT64_MAX);
          }
          continue;
        }
        ASSERT_EQ(count, 1U);
        const auto& expected = ast.Value();
        EXPECT_EQ(null, expected.IsNull());
        if (!expected.IsNull()) {
          ASSERT_EQ(expected.type, result);
          if (result == kDouble) {
            EXPECT_EQ(bits,
                      std::bit_cast<int64_t>(expected.value.double_value));
          } else {
            EXPECT_EQ(bits, expected.value.int_value);
          }
        }
        if (select) {
          const auto kept =
              select->RunSelection(&input, nullptr, nullptr, 1, &logical);
          EXPECT_EQ(kept, !expected.IsNull() && expected.Truthy());
          if (kept == 1) {
            EXPECT_EQ(logical, 0U);
          }
        }
      }
    }
  }
}

TEST(DifferentialTest,
     CompileSelection_SupportedOperations_MatchesAstAndStage) {
  const std::vector<std::pair<std::string, BinaryOperation>> operations{
      {"eq", BinaryOperation::kEquals},
      {"ne", BinaryOperation::kNotEquals},
      {"lt", BinaryOperation::kLessThan},
      {"le", BinaryOperation::kLessThanEquals},
      {"gt", BinaryOperation::kGreaterThan},
      {"ge", BinaryOperation::kGreaterThanEquals},
  };
  constexpr int64_t kConstant = 17;
  const std::vector<std::optional<int64_t>> samples{
      -2048, -17, 0, 17, 18, 1024, std::nullopt};
  const Schema filter_schema("filter", {Column("i", ValueType::kInt64)});
  for (const auto& [op_name, op] : operations) {
    using enum LambScalar::Kind;
    const LambScalar stage{{{kInput, 0}, {kFrameSlot, 0}, {kBinary, 0, 1, op}}};
    const auto jit = JitInt64Kernels::CompileSelection(stage);
    ASSERT_EQ(jit.has_value(), JitInt64Kernels::Available());
    const Expression expr = BinaryExpressionExp(
        ColumnValueExp("i"), op, ConstantValueExp(Value(kConstant)));
    const auto program = CompileStageForDiff(expr, filter_schema);
    ASSERT_TRUE(program.has_value()) << op_name;
    for (const std::optional<int64_t>& sample : samples) {
      const Row row({sample ? Value(*sample) : Value()});
      const Value ast = expr->Evaluate(row, filter_schema);
      const Attempt stage_res = EvaluateStage(program, filter_schema, row);
      ASSERT_EQ(stage_res.kind, Attempt::Kind::kValue) << op_name;
      EXPECT_EQ(ast, stage_res.value) << op_name;
      if (!jit) continue;
      const int64_t value = sample.value_or(kConstant);
      const uint64_t missing = !sample.has_value();
      const LambScalar::Input input{&value, &missing};
      uint32_t logical = UINT32_MAX;

      const auto count =
          jit->RunSelection(&input, &kConstant, nullptr, 1, &logical);

      EXPECT_EQ(count, !ast.IsNull() && ast.Truthy()) << op_name;
      if (count == 1) {
        EXPECT_EQ(logical, 0U);
      }
    }
  }
}

TEST(DifferentialTest, CompileStage_LinearTransformation_MatchesAstAndStage) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP() << "LLVM JIT unavailable";
  using enum LambScalar::Kind;
  const LambScalar stage{{{kInput, 0},
                          {kFrameSlot, 0},
                          {kBinary, 0, 1, BinaryOperation::kMultiply},
                          {kFrameSlot, 1},
                          {kBinary, 2, 3, BinaryOperation::kAdd}}};
  const auto jit = JitInt64Kernels::CompileStage(stage);
  ASSERT_TRUE(jit);
  constexpr int64_t kMultiplier = 3;
  constexpr int64_t kAddend = 2;
  const Schema projection_schema("projection",
                                 {Column("i", ValueType::kInt64)});
  const Expression expr = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kMultiply,
                          ConstantValueExp(Value(kMultiplier))),
      BinaryOperation::kAdd, ConstantValueExp(Value(kAddend)));
  const auto program = CompileStageForDiff(expr, projection_schema);
  ASSERT_TRUE(program.has_value());
  for (const int64_t sample :
       {int64_t{0}, int64_t{1}, int64_t{-3}, int64_t{9999999}}) {
    const Row row({Value(sample)});
    const Value ast = expr->Evaluate(row, projection_schema);
    const Attempt stage_res = EvaluateStage(program, projection_schema, row);
    ASSERT_EQ(stage_res.kind, Attempt::Kind::kValue)
        << "jit-projection i=" << sample;
    EXPECT_EQ(ast, stage_res.value) << "jit-projection i=" << sample;
    int64_t jit_out = 0;
    const LambScalar::Input column{&sample, nullptr};
    const int64_t literals[] = {kMultiplier, kAddend};
    uint64_t missing = 1;
    ASSERT_EQ(jit->RunStage(&column, literals, nullptr, 1, &jit_out, &missing),
              1);
    EXPECT_EQ(missing, 0);
    EXPECT_EQ(ast, Value(jit_out)) << "jit-projection i=" << sample;
  }
}

// The scan-filter fallback (relational_detail) was aligned with the canonical
// messages/semantics wherever the intent was identical (LIKE message, modulo
// by zero message, unary-minus overflow guard).  These cells assert the newly
// unified behaviour so it cannot drift back.
TEST(DifferentialTest,
     EvaluateDetailPath_CommonExpressions_AgreesWithCanonicalEvaluator) {
  const Schema& schema = IntSchema();
  const Row zero_division({Value(int64_t{5}), Value(int64_t{0})});
  const Expression modulo_zero = BinaryExpressionExp(
      ColumnValueExp("i"), BinaryOperation::kModulo, ColumnValueExp("j"));
  const Attempt ast_mod = EvaluateAst(modulo_zero, zero_division, schema);
  const Attempt detail_mod =
      EvaluateDetailPath(modulo_zero, zero_division, schema);
  EXPECT_EQ(ast_mod.kind, Attempt::Kind::kThrow);
  EXPECT_EQ(detail_mod.exception, ast_mod.exception);
  EXPECT_EQ(detail_mod.note, ast_mod.note);

  const Row min_row({Value(kInt64Min), Value()});
  const Expression negated =
      UnaryExpressionExp(ColumnValueExp("i"), UnaryOperation::kMinus);
  const Attempt ast_neg = EvaluateAst(negated, min_row, schema);
  const Attempt detail_neg = EvaluateDetailPath(negated, min_row, schema);
  EXPECT_EQ(ast_neg.kind, Attempt::Kind::kThrow);
  EXPECT_EQ(detail_neg.exception, ast_neg.exception);
  EXPECT_EQ(detail_neg.note, ast_neg.note);

  // CASE and date functions agree between the AST evaluator and the
  // relational_detail interpreter.
  const Row case_row({Value(int64_t{9}), Value(int64_t{0})});
  const Expression selected = CaseExpressionExp(
      {{BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kGreaterThan,
                            ConstantValueExp(Value(int64_t{3}))),
        ConstantValueExp(Value(int64_t{10}))}},
      ConstantValueExp(Value(int64_t{20})));
  EXPECT_TRUE(SameValue(EvaluateDetailPath(selected, case_row, schema).value,
                        Value(int64_t{10})));

  const Schema& dates = DateSchema();
  const Row date_row({Value::Date("1994-01-01"), Value::Date("1996-04-05")});
  const Expression add_year = FunctionCallExp(
      "date_add", {ColumnValueExp("d"), IntervalExpressionExp(1, "year")});
  const Attempt detail_date = EvaluateDetailPath(add_year, date_row, dates);
  ASSERT_EQ(detail_date.kind, Attempt::Kind::kValue);
  EXPECT_TRUE(SameValue(detail_date.value, Value::Date("1995-01-01")));

  const Expression extract =
      FunctionCallExp("extract_year", {ColumnValueExp("e")});
  const Attempt detail_extract = EvaluateDetailPath(extract, date_row, dates);
  ASSERT_EQ(detail_extract.kind, Attempt::Kind::kValue);
  EXPECT_TRUE(SameValue(detail_extract.value, Value(int64_t{1996})));
}

TEST(DifferentialTest, GenerateArrayIntegerBoundariesAgreeAcrossEngines) {
  for (const std::vector<Value>& arguments :
       {std::vector<Value>{Value(INT64_MAX - 2), Value(INT64_MAX)},
        std::vector<Value>{Value(INT64_MIN), Value(INT64_MIN + 2)},
        std::vector<Value>{Value(-3).WithUnsigned(), Value(-1).WithUnsigned()},
        std::vector<Value>{Value(5), Value(1)}}) {
    std::vector<Expression> expressions;
    expressions.reserve(arguments.size());
    for (const Value& value : arguments) {
      expressions.push_back(ConstantValueExp(value));
    }
    const auto expression = FunctionCallExp("generate_array", expressions);
    const Schema schema;
    const Row row;
    const Attempt ast = EvaluateAst(expression, row, schema);
    const Attempt detail = EvaluateDetailPath(expression, row, schema);
    ASSERT_EQ(ast.kind, Attempt::Kind::kValue) << ast.note;
    ASSERT_EQ(detail.kind, Attempt::Kind::kValue) << detail.note;
    EXPECT_EQ(detail.value.ArrayElementSqlType(),
              ast.value.ArrayElementSqlType());
    EXPECT_EQ(detail.value.ArrayElements(), ast.value.ArrayElements());
    const auto stage = CompileStageForDiff(expression, schema);
    if (stage.has_value()) {
      const Attempt stage_res = EvaluateStage(stage, schema, row);
      ASSERT_EQ(stage_res.kind, Attempt::Kind::kValue) << stage_res.note;
      EXPECT_EQ(stage_res.value.ArrayElements(), ast.value.ArrayElements());
    }
  }
}

// Former XFAIL (a former limitation), now resolved: the relational_detail
// interpreter used to collapse SQL three-valued logic to two-valued logic in
// three places (AND with a NULL left operand returned FALSE, OR with a NULL
// left operand ignored a TRUE right operand, NOT NULL returned TRUE).  Its
// Binary()/unary dispatch now forwards to the canonical AST evaluators, so
// the full AND/OR/NOT truth table including UNKNOWN must agree between the
// detail path and the canonical evaluator.
TEST(DifferentialTest, EvaluateDetailPath_ThreeValuedLogic_MatchesCanonical) {
  const Schema& schema = IntSchema();
  const std::vector<Row> rows{
      Row({Value(int64_t{1}), Value(int64_t{1})}),  // T T
      Row({Value(int64_t{1}), Value(int64_t{0})}),  // T F
      Row({Value(int64_t{0}), Value(int64_t{1})}),  // F T
      Row({Value(int64_t{0}), Value(int64_t{0})}),  // F F
      Row({Value(int64_t{1}), Value()}),            // T N
      Row({Value(), Value(int64_t{1})}),            // N T
      Row({Value(int64_t{0}), Value()}),            // F N
      Row({Value(), Value(int64_t{0})}),            // N F
      Row({Value(), Value()}),                      // N N
  };
  const Expression conjunction = BinaryExpressionExp(
      ColumnValueExp("i"), BinaryOperation::kAnd, ColumnValueExp("j"));
  const Expression disjunction = BinaryExpressionExp(
      ColumnValueExp("i"), BinaryOperation::kOr, ColumnValueExp("j"));
  const Expression negation =
      UnaryExpressionExp(ColumnValueExp("i"), UnaryOperation::kNot);
  for (const auto& row : rows) {
    const std::string input = DescribeRow(schema, row);
    for (const auto& [name, expr] :
         {std::pair{"and", conjunction}, {"or", disjunction}}) {
      const Attempt ast = EvaluateAst(expr, row, schema);
      const Attempt detail = EvaluateDetailPath(expr, row, schema);
      EXPECT_EQ(detail.kind, ast.kind)
          << "[differential][MISMATCH] " << name << " [" << input << "]";
      if (detail.kind == ast.kind && ast.kind == Attempt::Kind::kValue) {
        EXPECT_TRUE(SameValue(detail.value, ast.value))
            << "[differential][MISMATCH] " << name << " [" << input
            << "] canonical=" << Describe(ast)
            << " detail=" << Describe(detail);
      }
    }
    const Attempt ast_not = EvaluateAst(negation, row, schema);
    const Attempt detail_not = EvaluateDetailPath(negation, row, schema);
    EXPECT_EQ(detail_not.kind, ast_not.kind)
        << "[differential][MISMATCH] not [" << input << "]";
    if (detail_not.kind == ast_not.kind &&
        ast_not.kind == Attempt::Kind::kValue) {
      EXPECT_TRUE(SameValue(detail_not.value, ast_not.value))
          << "[differential][MISMATCH] not [" << input
          << "] canonical=" << Describe(ast_not)
          << " detail=" << Describe(detail_not);
    }
  }
}

// The detail-path numeric core is forwarded to the canonical EvaluateBinary,
// so int/int division promotes to DOUBLE and add/sub/mul overflow plus
// INT64_MIN % -1 raise the canonical errors -- exactly like the AST
// evaluator.
TEST(DifferentialTest, EvaluateDetailPath_NumericEdgeCases_MatchesCanonical) {
  const Schema& schema = IntSchema();
  const Row seven_three({Value(int64_t{7}), Value(int64_t{3})});
  const Expression division = BinaryExpressionExp(
      ColumnValueExp("i"), BinaryOperation::kDivide, ColumnValueExp("j"));
  const Attempt detail_div = EvaluateDetailPath(division, seven_three, schema);
  const Attempt ast_div = EvaluateAst(division, seven_three, schema);
  EXPECT_EQ(detail_div.kind, Attempt::Kind::kValue);
  EXPECT_EQ(ast_div.kind, Attempt::Kind::kValue);
  EXPECT_EQ(detail_div.value.type, ValueType::kDouble);
  EXPECT_TRUE(SameValue(detail_div.value, ast_div.value));

  const Row max_one({Value(kInt64Max), Value(int64_t{1})});
  const Expression overflow_add = BinaryExpressionExp(
      ColumnValueExp("i"), BinaryOperation::kAdd, ColumnValueExp("j"));
  const Attempt detail_add = EvaluateDetailPath(overflow_add, max_one, schema);
  const Attempt ast_add = EvaluateAst(overflow_add, max_one, schema);
  EXPECT_EQ(detail_add.kind, Attempt::Kind::kThrow);
  EXPECT_EQ(ast_add.kind, Attempt::Kind::kThrow);
  EXPECT_EQ(detail_add.exception, ast_add.exception);
  EXPECT_EQ(detail_add.note, ast_add.note);

  const Row min_minus_one({Value(kInt64Min), Value(int64_t{-1})});
  const Expression extreme_modulo = BinaryExpressionExp(
      ColumnValueExp("i"), BinaryOperation::kModulo, ColumnValueExp("j"));
  const Attempt detail_extreme =
      EvaluateDetailPath(extreme_modulo, min_minus_one, schema);
  const Attempt ast_extreme =
      EvaluateAst(extreme_modulo, min_minus_one, schema);
  EXPECT_EQ(detail_extreme.kind, Attempt::Kind::kThrow);
  EXPECT_EQ(ast_extreme.kind, Attempt::Kind::kThrow);
  EXPECT_EQ(detail_extreme.exception, ast_extreme.exception);
  EXPECT_EQ(detail_extreme.note, ast_extreme.note);
}

TEST(DifferentialTest, CheckedJitKernels_OverflowMatchesAstThrow) {
  if (!JitInt64Kernels::Available()) GTEST_SKIP() << "LLVM JIT unavailable";
  using enum LambScalar::Kind;
  const LambScalar stage{{{kInput, 0},
                          {kFrameSlot, 0},
                          {kBinary, 0, 1, BinaryOperation::kMultiply}}};
  const auto proj = JitInt64Kernels::CompileStage(stage);
  ASSERT_TRUE(proj);
  const int64_t input = std::numeric_limits<int64_t>::max();
  const int64_t factor = 2;
  const auto expr =
      BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kMultiply,
                          ConstantValueExp(Value(factor)));
  const Schema schema("projection", {Column("i", ValueType::kInt64)});
  const LambScalar::Input column{&input, nullptr};
  int64_t output = 0;
  uint64_t missing = 0;

  EXPECT_FALSE(expr->TryEvaluate(Row({Value(input)}), schema).HasValue());
  EXPECT_EQ(proj->RunStage(&column, &factor, nullptr, 1, &output, &missing),
            UINT64_MAX);
}

TEST(DifferentialTest, EvaluateDetailPath_ConcatNull_MatchesCanonical) {
  const Schema schema("strings", {Column("s", ValueType::kVarChar)});
  const Row row({Value()});
  const Expression concat = FunctionCallExp(
      "concat", {ConstantValueExp(Value("a")), ColumnValueExp("s"),
                 ConstantValueExp(Value("b"))});
  const Attempt ast = EvaluateAst(concat, row, schema);
  const Attempt detail = EvaluateDetailPath(concat, row, schema);
  ASSERT_EQ(ast.kind, Attempt::Kind::kValue);
  ASSERT_EQ(detail.kind, Attempt::Kind::kValue);
  EXPECT_TRUE(ast.value.IsNull());
  EXPECT_TRUE(detail.value.IsNull());
}

TEST(DifferentialTest, AuditMixedUnsignedDivisionAndModulo) {
  DifferentialTally tally;
  // For integer division/modulo (DIV, MOD, and binary %; binary / promotes to
  // DOUBLE per GoogleSQL), a negative dividend over a UINT64 divisor keeps the
  // mathematical sign, and a UINT64 dividend over a negative divisor is an
  // error on every evaluation path (AST, stage, relational; project
  // decision, 2026-11-20).  nullopt marks "must raise".
  for (const auto& [row, quotient, remainder] :
       std::vector<std::tuple<Row, std::optional<Value>, std::optional<Value>>>{
           {Row({Value(-5), Value(2).WithUnsigned()}), Value(-2), Value(-1)},
           {Row({Value(5).WithUnsigned(), Value(-2)}), std::nullopt,
            std::nullopt},
           {Row({Value(int64_t{-1}).WithUnsigned(), Value(-2)}), std::nullopt,
            std::nullopt}}) {
    Column ci("i", ValueType::kInt64);
    ci.SetUnsigned(row[0].IsUnsigned());
    Column cj("j", ValueType::kInt64);
    cj.SetUnsigned(row[1].IsUnsigned());
    const Schema row_schema("numbers", {ci, cj});
    const auto check = [&](const std::string& name,
                           const Expression& expression,
                           const std::optional<Value>& expected) {
      const auto program = CompileStageForDiff(expression, row_schema);
      const Attempt ast = EvaluateAst(expression, row, row_schema);
      if (!expected.has_value()) {
        EXPECT_EQ(ast.kind, Attempt::Kind::kThrow)
            << name << " [" << row.ToString() << "] must raise";
      }
      tally.Compare(
          name, row.ToString(),
          {{"ast", ast},
           {"stage", EvaluateStage(program, row_schema, row)},
           {"relational", EvaluateDetailPath(expression, row, row_schema)}},
          expected);
    };
    for (const auto& [name, expected] :
         std::vector<std::pair<std::string, std::optional<Value>>>{
             {"div", quotient}, {"mod", remainder}}) {
      check(name,
            FunctionCallExp(name, {ColumnValueExp("i"), ColumnValueExp("j")}),
            expected);
    }
    check("modulo",
          BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kModulo,
                              ColumnValueExp("j")),
          remainder);
  }
  tally.Summarize("audit mixed unsigned arithmetic");
}

TEST(DifferentialTest, AuditDateExtractKeepsSignedAndWideYears) {
  const Schema schema("dates", {Column("d", ValueType::kDate)});
  DifferentialTally tally;
  for (const int year : {-1000, 10000, 2000}) {
    const std::chrono::year_month_day date{
        std::chrono::year{year}, std::chrono::month{3}, std::chrono::day{14}};
    const Row row({Value::DateFromDays(
        std::chrono::sys_days{date}.time_since_epoch().count())});
    for (const auto& [function, expected] :
         std::vector<std::pair<std::string, int64_t>>{{"extract_year", year},
                                                      {"extract_month", 3},
                                                      {"extract_day", 14}}) {
      const auto expression = FunctionCallExp(function, {ColumnValueExp("d")});
      const auto program = CompileStageForDiff(expression, schema);
      ASSERT_TRUE(program.has_value());
      tally.Compare(
          function, std::to_string(year),
          {{"ast", EvaluateAst(expression, row, schema)},
           {"stage", EvaluateStage(program, schema, row)},
           {"relational", EvaluateDetailPath(expression, row, schema)}},
          Value(expected));
    }
  }
  tally.Summarize("audit wide dates");
}

TEST(DifferentialTest, AuditRowInMaskMultiWordAndThreeValuedParity) {
  const Schema schema(
      "nums", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const Expression struct_expr = FunctionCallExp(
      "__struct_json__",
      {ConstantValueExp(Value("f1")), ColumnValueExp("a"),
       ConstantValueExp(Value(0)), ConstantValueExp(Value("f2")),
       ColumnValueExp("b"), ConstantValueExp(Value(0))});
  std::vector<Expression> candidates;
  for (int64_t i = -5; i < 75; ++i) {
    candidates.push_back(ConstantValueExp(
        Value::Struct({{"f1", Value(i * 2)}, {"f2", Value(i * 7)}})));
  }
  candidates.push_back(ConstantValueExp(
      Value::Struct({{"f1", Value()}, {"f2", Value(int64_t{14})}})));
  const Expression in_expr = InExpressionExp(struct_expr, candidates);
  const Expression not_in_expr =
      UnaryExpressionExp(in_expr, UnaryOperation::kNot);
  const auto in_stage = CompileStageForDiff(in_expr, schema);
  const auto not_in_stage = CompileStageForDiff(not_in_expr, schema);

  struct ProbeCase {
    Row row;
    Value expected_in;
  };
  const std::vector<ProbeCase> probes{
      {Row({Value(-10), Value(-35)}), Value(true)},
      {Row({Value(140), Value(490)}), Value(true)},
      {Row({Value(140), Value(999)}), Value(false)},
      {Row({Value(4), Value(14)}), Value(true)},
      {Row({Value(999), Value(14)}), Value()},
      {Row({Value(), Value(14)}), Value()},
      {Row({Value(), Value(7777)}), Value(false)},
      {Row({Value(4), Value()}), Value()},
  };
  DifferentialTally tally;
  for (const ProbeCase& probe : probes) {
    const Row& row = probe.row;
    const Value expected_not_in = probe.expected_in.IsNull()
                                      ? Value()
                                      : Value(!probe.expected_in.Truthy());
    tally.Compare("row_in_mask", row.ToString(),
                  {{"ast", EvaluateAst(in_expr, row, schema)},
                   {"stage", EvaluateStage(in_stage, schema, row)},
                   {"relational", EvaluateDetailPath(in_expr, row, schema)}},
                  probe.expected_in);

    tally.Compare(
        "row_not_in_mask", row.ToString(),
        {{"ast", EvaluateAst(not_in_expr, row, schema)},
         {"stage", EvaluateStage(not_in_stage, schema, row)},
         {"relational", EvaluateDetailPath(not_in_expr, row, schema)}},
        expected_not_in);
  }
  tally.Summarize("audit RowInMask multi-word and 3VL");
}

namespace {

ValueType StaticValueTypeOf(const Expression& expr, const Schema& schema) {
  try {
    switch (expr->ResultType(schema).GetType()) {
      case TypeTag::kInteger:
      case TypeTag::kBigInt:
        return ValueType::kInt64;
      case TypeTag::kDouble:
        return ValueType::kDouble;
      case TypeTag::kNumeric:
        return ValueType::kNumeric;
      case TypeTag::kVarChar:
        return ValueType::kVarChar;
      case TypeTag::kBytes:
        return ValueType::kBytes;
      case TypeTag::kDate:
        return ValueType::kDate;
      case TypeTag::kTimestamp:
        return ValueType::kTimestamp;
      case TypeTag::kDatetime:
        return ValueType::kDatetime;
      case TypeTag::kTime:
        return ValueType::kTime;
      case TypeTag::kInterval:
        return ValueType::kInterval;
      case TypeTag::kArray:
        return ValueType::kArray;
      default:
        return ValueType::kNull;
    }
  } catch (const std::exception&) {
    return ValueType::kNull;
  }
}

void ExpectDeclaredTypeMatchesValue(const Expression& expr,
                                    const Schema& schema, const Value& value,
                                    std::string_view label) {
  if (value.IsNull()) {
    return;
  }
  const ValueType declared = StaticValueTypeOf(expr, schema);
  if (declared != ValueType::kNull) {
    EXPECT_EQ(declared, value.type)
        << "[differential][declared-type] " << label
        << " declared=" << ValueTypeToString(declared)
        << " runtime=" << ValueTypeToString(value.type);
  }
}

Value MustNumeric(std::string_view text) {
  auto parsed = Numeric128::Parse(text);
  EXPECT_TRUE(parsed.HasValue()) << "bad numeric literal: " << text;
  return parsed.HasValue() ? Value::Numeric(parsed.MoveValue()) : Value();
}

}  // namespace

TEST(DifferentialTest, NumericArithmeticComparisonCastAndBoundaries) {
  const Schema schema(
      "nums",
      {Column("a", ValueType::kNumeric), Column("b", ValueType::kNumeric),
       Column("i", ValueType::kInt64), Column("d", ValueType::kDouble)});

  const std::vector<Row> rows{
      Row({MustNumeric("12.34"), MustNumeric("2.50"), Value(int64_t{3}),
           Value(1.5)}),
      Row({MustNumeric("-7.125"), MustNumeric("0.25"), Value(int64_t{-4}),
           Value(-2.25)}),
      Row({MustNumeric("10.00"), MustNumeric("0"), Value(int64_t{0}),
           Value(0.0)}),
      Row({MustNumeric("99999999999999999999999999999.999999999"),
           MustNumeric("1"), Value(int64_t{1}), Value(1.0)}),
      Row({MustNumeric("-99999999999999999999999999999.999999999"),
           MustNumeric("-1"), Value(int64_t{-1}), Value(-1.0)}),
      Row({Value(), MustNumeric("2.50"), Value(int64_t{3}), Value(1.5)}),
      Row({MustNumeric("12.34"), Value(), Value(), Value()}),
      Row({Value(), Value(), Value(), Value()}),
  };

  const std::vector<std::pair<std::string, Expression>> cases{
      {"num/add",
       BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kAdd,
                           ColumnValueExp("b"))},
      {"num/sub",
       BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kSubtract,
                           ColumnValueExp("b"))},
      {"num/mul",
       BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kMultiply,
                           ColumnValueExp("b"))},
      {"num/div",
       BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kDivide,
                           ColumnValueExp("b"))},
      {"num/mod",
       BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kModulo,
                           ColumnValueExp("b"))},
      {"num/neg",
       UnaryExpressionExp(ColumnValueExp("a"), UnaryOperation::kMinus)},
      {"num+int",
       BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kAdd,
                           ColumnValueExp("i"))},
      {"int/num",
       BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kDivide,
                           ColumnValueExp("a"))},
      {"num+dbl",
       BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kAdd,
                           ColumnValueExp("d"))},
      {"dbl/num",
       BinaryExpressionExp(ColumnValueExp("d"), BinaryOperation::kDivide,
                           ColumnValueExp("a"))},
      {"num/eq",
       BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kEquals,
                           ColumnValueExp("b"))},
      {"num/ne",
       BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kNotEquals,
                           ColumnValueExp("b"))},
      {"num/lt",
       BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kLessThan,
                           ColumnValueExp("b"))},
      {"num/le", BinaryExpressionExp(ColumnValueExp("a"),
                                     BinaryOperation::kLessThanEquals,
                                     ColumnValueExp("b"))},
      {"num/gt",
       BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kGreaterThan,
                           ColumnValueExp("b"))},
      {"num/ge", BinaryExpressionExp(ColumnValueExp("a"),
                                     BinaryOperation::kGreaterThanEquals,
                                     ColumnValueExp("b"))},
      {"num/lt-int",
       BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kLessThan,
                           ColumnValueExp("i"))},
      {"num/gt-dbl",
       BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kGreaterThan,
                           ColumnValueExp("d"))},
      {"cast/num-to-num", CastExpressionExp(ColumnValueExp("a"), "NUMERIC")},
      {"cast/int-to-num", CastExpressionExp(ColumnValueExp("i"), "NUMERIC")},
      {"cast/dbl-to-num", CastExpressionExp(ColumnValueExp("d"), "NUMERIC")},
      {"cast/num-to-dbl", CastExpressionExp(ColumnValueExp("a"), "FLOAT64")},
      {"cast/num-to-str", CastExpressionExp(ColumnValueExp("a"), "STRING")},
      {"safe-cast/bad-str-to-num",
       CastExpressionExp(ConstantValueExp(TextValue("not_a_number")), "NUMERIC",
                         /*return_null_on_error=*/true)},
      {"case/num-num",
       CaseExpressionExp(
           {{BinaryExpressionExp(ColumnValueExp("a"),
                                 BinaryOperation::kGreaterThan,
                                 ConstantValueExp(Value(int64_t{0}))),
             ColumnValueExp("a")}},
           ColumnValueExp("b"))},
      {"case/num-int",
       CaseExpressionExp(
           {{BinaryExpressionExp(ColumnValueExp("i"),
                                 BinaryOperation::kGreaterThan,
                                 ConstantValueExp(Value(int64_t{0}))),
             ColumnValueExp("a")}},
           ColumnValueExp("i"))},
      {"case/num-dbl",
       CaseExpressionExp(
           {{BinaryExpressionExp(ColumnValueExp("i"),
                                 BinaryOperation::kGreaterThan,
                                 ConstantValueExp(Value(int64_t{0}))),
             ColumnValueExp("a")}},
           ColumnValueExp("d"))},
      {"coalesce/num-num",
       FunctionCallExp("coalesce", {ColumnValueExp("a"), ColumnValueExp("b")})},
      {"coalesce/num-int",
       FunctionCallExp("coalesce", {ColumnValueExp("a"), ColumnValueExp("i")})},
      {"if/num-num",
       FunctionCallExp(
           "if", {BinaryExpressionExp(ColumnValueExp("i"),
                                      BinaryOperation::kGreaterThan,
                                      ConstantValueExp(Value(int64_t{0}))),
                  ColumnValueExp("a"), ColumnValueExp("b")})},
      {"if/num-int",
       FunctionCallExp(
           "if", {BinaryExpressionExp(ColumnValueExp("i"),
                                      BinaryOperation::kGreaterThan,
                                      ConstantValueExp(Value(int64_t{0}))),
                  ColumnValueExp("a"), ColumnValueExp("i")})},
      {"if/num-dbl",
       FunctionCallExp(
           "if", {BinaryExpressionExp(ColumnValueExp("i"),
                                      BinaryOperation::kGreaterThan,
                                      ConstantValueExp(Value(int64_t{0}))),
                  ColumnValueExp("a"), ColumnValueExp("d")})},
      {"if/same-branch-num",
       FunctionCallExp(
           "if", {BinaryExpressionExp(ColumnValueExp("i"),
                                      BinaryOperation::kGreaterThan,
                                      ConstantValueExp(Value(int64_t{0}))),
                  ColumnValueExp("a"), ColumnValueExp("a")})},
      {"if/const-true-div0",
       FunctionCallExp(
           "if", {ConstantValueExp(Value(true)), ColumnValueExp("i"),
                  BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                                      BinaryOperation::kDivide,
                                      ConstantValueExp(Value(int64_t{0})))})},
      {"if/const-false-div0",
       FunctionCallExp(
           "if", {ConstantValueExp(Value(false)),
                  BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                                      BinaryOperation::kDivide,
                                      ConstantValueExp(Value(int64_t{0}))),
                  ColumnValueExp("i")})},
      {"if/const-null-div0",
       FunctionCallExp(
           "if", {ConstantValueExp(Value()),
                  BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                                      BinaryOperation::kDivide,
                                      ConstantValueExp(Value(int64_t{0}))),
                  ColumnValueExp("i")})},
      {"div/num-int",
       FunctionCallExp("div", {ColumnValueExp("a"), ColumnValueExp("i")})},
      {"div/int-num",
       FunctionCallExp("div", {ColumnValueExp("i"), ColumnValueExp("a")})},
      {"safe_divide/num-num",
       FunctionCallExp("safe_divide",
                       {ColumnValueExp("a"), ColumnValueExp("b")})},
      {"mod/num-num",
       FunctionCallExp("mod", {ColumnValueExp("a"), ColumnValueExp("b")})},
      {"mod/num-int",
       FunctionCallExp("mod", {ColumnValueExp("a"), ColumnValueExp("i")})},
      {"abs/num", FunctionCallExp("abs", {ColumnValueExp("a")})},
      {"round/num", FunctionCallExp("round", {ColumnValueExp("a"),
                                              ConstantValueExp(Value(2))})},
  };

  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  rewriter.set_schema(&schema);
  DifferentialTally tally;
  for (const auto& [name, expr] : cases) {
    SCOPED_TRACE(name);
    if (expr->Type() == TypeTag::kFunctionCallExp)
      CheckScalarStage(expr, schema, rows);
    const Expression rewritten = rewriter.Rewrite(expr);
    const auto stage = CompileStageForDiff(expr, schema);
    for (const Row& row : rows) {
      const std::string input = DescribeRow(schema, row);
      const Attempt ast = EvaluateAst(expr, row, schema);
      const Attempt rewritten_ast = EvaluateAst(rewritten, row, schema);
      const Attempt detail = EvaluateDetailPath(expr, row, schema);
      const Attempt stage_res = EvaluateStage(stage, schema, row);

      if (ast.kind == Attempt::Kind::kValue) {
        ExpectDeclaredTypeMatchesValue(expr, schema, ast.value, name);
      }
      if (rewritten_ast.kind == Attempt::Kind::kValue) {
        ExpectDeclaredTypeMatchesValue(rewritten, schema, rewritten_ast.value,
                                       name + "/rewritten");
      }

      tally.Compare(name, input,
                    {{"ast", ast},
                     {"rewritten_ast", rewritten_ast},
                     {"stage", stage_res},
                     {"relational", detail}});
    }
  }
  tally.Summarize("numeric arithmetic/comparison/cast/boundaries");
}

TEST(DifferentialTest, StructComparisonOrderingAndHashParity) {
  const Schema schema("structs", {Column("s1", ValueType::kStruct),
                                  Column("s2", ValueType::kStruct),
                                  Column("flag", ValueType::kInt64)});

  const Value s_1a_2b =
      Value::Struct({{"a", Value(int64_t{1})}, {"b", Value(int64_t{2})}});
  const Value s_1x_2y =
      Value::Struct({{"x", Value(int64_t{1})}, {"y", Value(int64_t{2})}});
  const Value s_1a_3b =
      Value::Struct({{"a", Value(int64_t{1})}, {"b", Value(int64_t{3})}});
  const Value s_1a_null =
      Value::Struct({{"a", Value(int64_t{1})}, {"b", Value()}});
  const Value s_2a_null =
      Value::Struct({{"a", Value(int64_t{2})}, {"b", Value()}});
  const Value s_null_2b =
      Value::Struct({{"a", Value()}, {"b", Value(int64_t{2})}});
  const Value s_nested_1 = Value::Struct(
      {{"outer", Value::Array({Value(int64_t{1}), Value(int64_t{2})}, "INT64")},
       {"tag", TextValue("ok")}});
  const Value s_nested_1_renamed = Value::Struct(
      {{"arr", Value::Array({Value(int64_t{1}), Value(int64_t{2})}, "INT64")},
       {"label", TextValue("ok")}});
  const Value s_nested_2 = Value::Struct(
      {{"outer", Value::Array({Value(int64_t{1}), Value(int64_t{3})}, "INT64")},
       {"tag", TextValue("ok")}});

  // Name-blind Value equality and std::hash<Value> parity.
  EXPECT_EQ(s_1a_2b, s_1x_2y);
  EXPECT_EQ(std::hash<Value>{}(s_1a_2b), std::hash<Value>{}(s_1x_2y));
  EXPECT_EQ(s_nested_1, s_nested_1_renamed);
  EXPECT_EQ(std::hash<Value>{}(s_nested_1),
            std::hash<Value>{}(s_nested_1_renamed));
  EXPECT_NE(s_1a_2b, s_1a_3b);
  EXPECT_NE(s_nested_1, s_nested_2);

  const std::vector<Row> rows{
      Row({s_1a_2b, s_1x_2y, Value(int64_t{1})}),
      Row({s_1a_2b, s_1a_3b, Value(int64_t{0})}),
      Row({s_1a_3b, s_1a_2b, Value(int64_t{1})}),
      Row({s_1a_null, s_1a_null, Value(int64_t{1})}),
      Row({s_1a_null, s_1a_2b, Value(int64_t{0})}),
      Row({s_1a_null, s_2a_null, Value(int64_t{1})}),
      Row({s_null_2b, s_1a_2b, Value(int64_t{0})}),
      Row({s_nested_1, s_nested_1_renamed, Value(int64_t{1})}),
      Row({s_nested_1, s_nested_2, Value(int64_t{0})}),
      Row({Value(), s_1a_2b, Value(int64_t{1})}),
      Row({s_1a_2b, Value(), Value(int64_t{0})}),
      Row({Value(), Value(), Value(int64_t{1})}),
  };

  const std::vector<std::pair<std::string, Expression>> cases{
      {"struct/eq",
       BinaryExpressionExp(ColumnValueExp("s1"), BinaryOperation::kEquals,
                           ColumnValueExp("s2"))},
      {"struct/ne",
       BinaryExpressionExp(ColumnValueExp("s1"), BinaryOperation::kNotEquals,
                           ColumnValueExp("s2"))},
      {"struct/lt",
       BinaryExpressionExp(ColumnValueExp("s1"), BinaryOperation::kLessThan,
                           ColumnValueExp("s2"))},
      {"struct/le", BinaryExpressionExp(ColumnValueExp("s1"),
                                        BinaryOperation::kLessThanEquals,
                                        ColumnValueExp("s2"))},
      {"struct/gt",
       BinaryExpressionExp(ColumnValueExp("s1"), BinaryOperation::kGreaterThan,
                           ColumnValueExp("s2"))},
      {"struct/ge", BinaryExpressionExp(ColumnValueExp("s1"),
                                        BinaryOperation::kGreaterThanEquals,
                                        ColumnValueExp("s2"))},
      {"struct/in",
       InExpressionExp(ColumnValueExp("s1"),
                       {ConstantValueExp(s_1x_2y), ConstantValueExp(s_1a_null),
                        ConstantValueExp(s_nested_1_renamed)})},
      {"struct/case",
       CaseExpressionExp({{BinaryExpressionExp(
                               ColumnValueExp("flag"), BinaryOperation::kEquals,
                               ConstantValueExp(Value(int64_t{1}))),
                           ColumnValueExp("s1")}},
                         ColumnValueExp("s2"))},
      {"struct/coalesce", FunctionCallExp("coalesce", {ColumnValueExp("s1"),
                                                       ColumnValueExp("s2")})},
  };

  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  rewriter.set_schema(&schema);
  DifferentialTally tally;
  for (const auto& [name, expr] : cases) {
    const Expression rewritten = rewriter.Rewrite(expr);
    const auto stage = CompileStageForDiff(expr, schema);
    for (const Row& row : rows) {
      const std::string input = DescribeRow(schema, row);
      const Attempt ast = EvaluateAst(expr, row, schema);
      const Attempt rewritten_ast = EvaluateAst(rewritten, row, schema);
      const Attempt detail = EvaluateDetailPath(expr, row, schema);
      const Attempt stage_res = EvaluateStage(stage, schema, row);

      tally.Compare(name, input,
                    {{"ast", ast},
                     {"rewritten_ast", rewritten_ast},
                     {"stage", stage_res},
                     {"relational", detail}});
    }
  }
  tally.Summarize("struct comparison/ordering/in/case/coalesce parity");
}

TEST(DifferentialTest, ArrayComparisonThreeValuedAndDistinctParity) {
  const Schema schema("arrays", {Column("a1", ValueType::kArray),
                                 Column("a2", ValueType::kArray)});
  const Value a_1_null = Value::Array({Value(int64_t{1}), Value()}, "INT64");
  const Value a_null_1 = Value::Array({Value(), Value(int64_t{1})}, "INT64");
  const Value a_2_3 =
      Value::Array({Value(int64_t{2}), Value(int64_t{3})}, "INT64");
  const Value a_2_null = Value::Array({Value(int64_t{2}), Value()}, "INT64");
  const Value a_1_2 =
      Value::Array({Value(int64_t{1}), Value(int64_t{2})}, "INT64");
  const Value a_1 = Value::Array({Value(int64_t{1})}, "INT64");
  const Value a_1_2_3 = Value::Array(
      {Value(int64_t{1}), Value(int64_t{2}), Value(int64_t{3})}, "INT64");
  const Value a_nan =
      Value::Array({Value(std::numeric_limits<double>::quiet_NaN())}, "DOUBLE");
  const Value a_nan_1 = Value::Array(
      {Value(std::numeric_limits<double>::quiet_NaN()), Value(1.0)}, "DOUBLE");
  const Value a_nan_2 = Value::Array(
      {Value(std::numeric_limits<double>::quiet_NaN()), Value(2.0)}, "DOUBLE");
  const Value a_d1 = Value::Array({Value(1.0)}, "DOUBLE");
  const Value a_empty_i64 = Value::Array({}, "INT64");
  const Value a_empty_str = Value::Array({}, "STRING");

  auto eval_bin = [](BinaryOperation op, const Value& l, const Value& r) {
    const StatusOr<Value> res = TryEvaluateBinary(op, l, r);
    EXPECT_TRUE(res.HasValue()) << res.GetStatus();
    return res.Value();
  };

  EXPECT_TRUE(eval_bin(BinaryOperation::kEquals, a_1_null, a_1_null).IsNull());
  EXPECT_TRUE(
      eval_bin(BinaryOperation::kNotEquals, a_1_null, a_1_null).IsNull());
  EXPECT_EQ(eval_bin(BinaryOperation::kEquals, a_1_null, a_2_null),
            Value(false));
  EXPECT_EQ(eval_bin(BinaryOperation::kNotEquals, a_1_null, a_2_null),
            Value(true));
  EXPECT_EQ(eval_bin(BinaryOperation::kEquals, a_null_1, a_2_3), Value(false));
  EXPECT_EQ(eval_bin(BinaryOperation::kNotEquals, a_null_1, a_2_3),
            Value(true));
  EXPECT_EQ(eval_bin(BinaryOperation::kEquals, a_1_null, a_1), Value(false));
  EXPECT_EQ(eval_bin(BinaryOperation::kNotEquals, a_1_null, a_1), Value(true));
  EXPECT_EQ(eval_bin(BinaryOperation::kIsNotDistinctFrom, a_1_null, a_1_null),
            Value(true));
  EXPECT_EQ(eval_bin(BinaryOperation::kIsDistinctFrom, a_1_null, a_1_null),
            Value(false));
  EXPECT_EQ(eval_bin(BinaryOperation::kLessThan, a_1_null, a_2_null),
            Value(true));
  EXPECT_TRUE(eval_bin(BinaryOperation::kLessThan, a_1_null, a_1_2).IsNull());
  EXPECT_EQ(eval_bin(BinaryOperation::kLessThan, a_1_2, a_1_2_3), Value(true));
  EXPECT_EQ(eval_bin(BinaryOperation::kEquals, a_nan, a_nan), Value(false));
  EXPECT_EQ(eval_bin(BinaryOperation::kNotEquals, a_nan, a_nan), Value(true));
  EXPECT_EQ(eval_bin(BinaryOperation::kLessThanEquals, a_nan, a_d1),
            Value(false));
  EXPECT_EQ(eval_bin(BinaryOperation::kLessThan, a_nan_1, a_nan_2),
            Value(false));
  EXPECT_EQ(eval_bin(BinaryOperation::kIsNotDistinctFrom, a_nan, a_nan),
            Value(true));
  EXPECT_EQ(eval_bin(BinaryOperation::kEquals, a_empty_i64, a_empty_str),
            Value(false));
  EXPECT_EQ(eval_bin(BinaryOperation::kNotEquals, a_empty_i64, a_empty_str),
            Value(true));

  const std::vector<Row> rows{
      Row({a_1_null, a_1_null}), Row({a_1_null, a_2_null}),
      Row({a_1_null, a_1_2}),    Row({a_1_null, a_1}),
      Row({a_1_2, a_1_2_3}),     Row({a_nan, a_nan}),
      Row({a_nan, a_d1}),        Row({a_empty_i64, a_empty_str}),
      Row({Value(), a_1_null}),  Row({Value(), Value()}),
  };
  const std::vector<std::pair<std::string, Expression>> cases{
      {"array/eq",
       BinaryExpressionExp(ColumnValueExp("a1"), BinaryOperation::kEquals,
                           ColumnValueExp("a2"))},
      {"array/ne",
       BinaryExpressionExp(ColumnValueExp("a1"), BinaryOperation::kNotEquals,
                           ColumnValueExp("a2"))},
      {"array/lt",
       BinaryExpressionExp(ColumnValueExp("a1"), BinaryOperation::kLessThan,
                           ColumnValueExp("a2"))},
      {"array/le", BinaryExpressionExp(ColumnValueExp("a1"),
                                       BinaryOperation::kLessThanEquals,
                                       ColumnValueExp("a2"))},
      {"array/gt",
       BinaryExpressionExp(ColumnValueExp("a1"), BinaryOperation::kGreaterThan,
                           ColumnValueExp("a2"))},
      {"array/ge", BinaryExpressionExp(ColumnValueExp("a1"),
                                       BinaryOperation::kGreaterThanEquals,
                                       ColumnValueExp("a2"))},
      {"array/is_not_distinct",
       BinaryExpressionExp(ColumnValueExp("a1"),
                           BinaryOperation::kIsNotDistinctFrom,
                           ColumnValueExp("a2"))},
  };
  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  rewriter.set_schema(&schema);
  DifferentialTally tally;
  for (const auto& [name, expr] : cases) {
    const Expression rewritten = rewriter.Rewrite(expr);
    const auto stage = CompileStageForDiff(expr, schema);
    for (const Row& row : rows) {
      const std::string input = DescribeRow(schema, row);
      tally.Compare(name, input,
                    {{"ast", EvaluateAst(expr, row, schema)},
                     {"rewritten_ast", EvaluateAst(rewritten, row, schema)},
                     {"stage", EvaluateStage(stage, schema, row)},
                     {"relational", EvaluateDetailPath(expr, row, schema)}});
    }
  }
  tally.Summarize("array 3vl/distinct comparison parity");
}

TEST(DifferentialTest, VectorCosineDistanceAndCastParity) {
  auto make_vec = [](std::initializer_list<float> elems) {
    std::string payload;
    EXPECT_EQ(EncodeVectorPayload(elems, &payload), Status::kSuccess);
    return Value::VectorFromPayload(payload);
  };

  const Schema schema("vectors", {Column("v1", ValueType::kBytes),
                                  Column("v2", ValueType::kBytes),
                                  Column("s", ValueType::kVarChar)});

  const Value v_x = make_vec({1.0F, 0.0F, 0.0F, 0.0F});
  const Value v_y = make_vec({0.0F, 1.0F, 0.0F, 0.0F});
  const Value v_neg_x = make_vec({-1.0F, 0.0F, 0.0F, 0.0F});
  const Value v_diag = make_vec({1.0F, 2.0F, 3.0F, 4.0F});
  const Value v_zero = make_vec({0.0F, 0.0F, 0.0F, 0.0F});
  const Value v_dim2 = make_vec({1.0F, 2.0F});

  const std::vector<Row> rows{
      Row({v_x, v_x, TextValue("[1,0,0,0]")}),
      Row({v_x, v_y, TextValue("[0.5,-0.5,1.25,0]")}),
      Row({v_x, v_neg_x, TextValue("[0,0,0,0]")}),
      Row({v_diag, v_diag, TextValue("[1,2]")}),
      Row({v_zero, v_x, TextValue("not-a-vector")}),
      Row({v_x, v_zero, TextValue("[NaN,0,0,0]")}),
      Row({v_x, v_dim2, Value()}),
      Row({Value(), v_x, TextValue("[1,2,3,4]")}),
      Row({v_x, Value(), TextValue("[1,2,3,4]")}),
      Row({Value(), Value(), Value()}),
  };

  const std::vector<std::pair<std::string, Expression>> cases = {
      {"vector/cosine_distance",
       FunctionCallExp("cosine_distance",
                       {ColumnValueExp("v1"), ColumnValueExp("v2")})},
      {"vector/cosine_distance_with_cast",
       FunctionCallExp(
           "cosine_distance",
           {ColumnValueExp("v1"),
            FunctionCallExp("__cast_vector",
                            {ConstantValueExp(TextValue("[1,0,0,0]")),
                             ConstantValueExp(Value(int64_t{4}))})})},
      {"vector/cast_vector_col",
       FunctionCallExp("__cast_vector", {ColumnValueExp("s"),
                                         ConstantValueExp(Value(int64_t{4}))})},
      {"vector/safe_cast_vector_col",
       FunctionCallExp(
           "__safe_cast_vector",
           {ColumnValueExp("s"), ConstantValueExp(Value(int64_t{4}))})},
      {"vector/cast_vector_to_string",
       CastExpressionExp(ColumnValueExp("v1"), "STRING")},
      {"vector/safe_cast_vector_to_string",
       CastExpressionExp(ColumnValueExp("v1"), "STRING",
                         /*return_null_on_error=*/true)},
      {"vector/to_json_string",
       FunctionCallExp("to_json_string", {ColumnValueExp("v1")})},
      {"vector/eq",
       BinaryExpressionExp(ColumnValueExp("v1"), BinaryOperation::kEquals,
                           ColumnValueExp("v2"))},
  };

  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  rewriter.set_schema(&schema);
  DifferentialTally tally;
  for (const auto& [name, expr] : cases) {
    const Expression rewritten = rewriter.Rewrite(expr);
    const auto stage = CompileStageForDiff(expr, schema);
    for (const Row& row : rows) {
      const std::string input = DescribeRow(schema, row);
      const Attempt ast = EvaluateAst(expr, row, schema);
      const Attempt rewritten_ast = EvaluateAst(rewritten, row, schema);
      const Attempt detail = EvaluateDetailPath(expr, row, schema);
      const Attempt stage_res = EvaluateStage(stage, schema, row);

      tally.Compare(name, input,
                    {{"ast", ast},
                     {"rewritten_ast", rewritten_ast},
                     {"stage", stage_res},
                     {"relational", detail}});
    }
  }
  tally.Summarize("vector cosine_distance/cast/json parity");
}

TEST(DifferentialTest, SubstrAsciiUtf8AndEdgeCaseParity) {
  const Schema schema("substr_t", {Column("s", ValueType::kVarChar),
                                   Column("pos", ValueType::kInt64),
                                   Column("len", ValueType::kInt64)});

  const std::vector<Value> strings{
      TextValue(""),
      TextValue("a"),
      TextValue("abcdef"),
      TextValue("日本語テスト"),
      TextValue("caf\xC3\xA9\xF0\x9F\x9A\x80"
                "end"),
      Value(std::string("a\0b\0c", 5)),
      Value(std::string("\x80\x81"
                        "ab",
                        4)),
      Value(),
  };
  const std::vector<Value> positions{
      Value(int64_t{0}),
      Value(int64_t{1}),
      Value(int64_t{2}),
      Value(int64_t{-1}),
      Value(int64_t{-3}),
      Value(int64_t{-100}),
      Value(int64_t{100}),
      Value(std::numeric_limits<int64_t>::min()),
      Value(std::numeric_limits<int64_t>::max()),
      Value(),
  };
  const std::vector<Value> lengths{
      Value(int64_t{0}),
      Value(int64_t{2}),
      Value(int64_t{10}),
      Value(int64_t{-1}),
      Value(std::numeric_limits<int64_t>::min()),
      Value(std::numeric_limits<int64_t>::max()),
      Value(),
  };

  std::vector<Row> rows;
  for (size_t i = 0; i < strings.size(); ++i) {
    for (size_t j = 0; j < positions.size(); ++j) {
      const Value& len = lengths[(i + j) % lengths.size()];
      rows.emplace_back(std::vector<Value>{strings[i], positions[j], len});
    }
  }

  const std::vector<std::pair<std::string, Expression>> cases = {
      {"substr/2arg_col",
       FunctionCallExp("substr", {ColumnValueExp("s"), ColumnValueExp("pos")})},
      {"substr/3arg_col",
       FunctionCallExp("substr", {ColumnValueExp("s"), ColumnValueExp("pos"),
                                  ColumnValueExp("len")})},
      {"substring/3arg_col",
       FunctionCallExp("substring", {ColumnValueExp("s"), ColumnValueExp("pos"),
                                     ColumnValueExp("len")})},
      {"substr/const_pos2_len3",
       FunctionCallExp(
           "substr", {ColumnValueExp("s"), ConstantValueExp(Value(int64_t{2})),
                      ConstantValueExp(Value(int64_t{3}))})},
      {"substr/const_neg_pos",
       FunctionCallExp(
           "substr", {ColumnValueExp("s"), ConstantValueExp(Value(int64_t{-2})),
                      ConstantValueExp(Value(int64_t{3}))})},
      {"substr/const_zero_pos",
       FunctionCallExp(
           "substr", {ColumnValueExp("s"), ConstantValueExp(Value(int64_t{0})),
                      ConstantValueExp(Value(int64_t{2}))})},
      {"substr/const_int64_min_pos",
       FunctionCallExp("substr", {ColumnValueExp("s"),
                                  ConstantValueExp(Value(
                                      std::numeric_limits<int64_t>::min())),
                                  ConstantValueExp(Value(int64_t{2}))})},
      {"substr/const_neg_len",
       FunctionCallExp(
           "substr", {ColumnValueExp("s"), ConstantValueExp(Value(int64_t{1})),
                      ConstantValueExp(Value(int64_t{-1}))})},
  };

  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  rewriter.set_schema(&schema);
  DifferentialTally tally;
  for (const auto& [name, expr] : cases) {
    const Expression rewritten = rewriter.Rewrite(expr);
    const auto stage = CompileStageForDiff(expr, schema);
    for (const Row& row : rows) {
      const std::string input = DescribeRow(schema, row);
      const Attempt ast = EvaluateAst(expr, row, schema);
      const Attempt rewritten_ast = EvaluateAst(rewritten, row, schema);
      const Attempt detail = EvaluateDetailPath(expr, row, schema);
      const Attempt stage_res = EvaluateStage(stage, schema, row);

      tally.Compare(name, input,
                    {{"ast", ast},
                     {"rewritten_ast", rewritten_ast},
                     {"stage", stage_res},
                     {"relational", detail}});
    }
  }
  tally.Summarize("substr ascii/utf8/nul/orphan/edge-case parity");
}

TEST(DifferentialTest, CastInt64ToDateBoundaryAndSignedZeroAndShortCircuit) {
  const Schema schema(
      "t", {Column("i", ValueType::kInt64), Column("j", ValueType::kInt64),
            Column("d", ValueType::kDouble)});
  const std::vector<Row> rows = {
      Row({Value(int64_t{-719163}), Value(int64_t{2}), Value(-0.0)}),
      Row({Value(int64_t{-719162}), Value(int64_t{0}), Value(0.0)}),
      Row({Value(int64_t{0}), Value(int64_t{2}),
           Value(std::numeric_limits<double>::quiet_NaN())}),
      Row({Value(int64_t{1}), Value(int64_t{2}), Value(-1.0)}),
      Row({Value(int64_t{2932896}), Value(int64_t{-1}),
           Value(std::numeric_limits<double>::infinity())}),
      Row({Value(int64_t{2932897}), Value(int64_t{1}),
           Value(-std::numeric_limits<double>::infinity())}),
      Row({Value(std::numeric_limits<int64_t>::min()), Value(int64_t{-1}),
           Value(-0.0)}),
      Row({Value(), Value(int64_t{2}), Value()}),
  };
  const std::vector<std::pair<std::string, Expression>> cases = {
      {"cast_i64_date", CastExpressionExp(ColumnValueExp("i"), "DATE",
                                          /*return_null_on_error=*/false)},
      {"safe_cast_i64_date", CastExpressionExp(ColumnValueExp("i"), "DATE",
                                               /*return_null_on_error=*/true)},
      {"abs_double", FunctionCallExp("abs", {ColumnValueExp("d")})},
      {"and_short_circuit",
       BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kAnd,
                           ColumnValueExp("j"))},
      {"or_short_circuit",
       BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kOr,
                           ColumnValueExp("j"))},
      {"div_i64",
       FunctionCallExp("div", {ColumnValueExp("i"), ColumnValueExp("j")})},
      {"mod_i64",
       BinaryExpressionExp(ColumnValueExp("i"), BinaryOperation::kModulo,
                           ColumnValueExp("j"))},
  };

  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  rewriter.set_schema(&schema);
  DifferentialTally tally;
  for (const auto& [name, expr] : cases) {
    const Expression rewritten = rewriter.Rewrite(expr);
    const auto stage = CompileStageForDiff(expr, schema);
    for (const Row& row : rows) {
      const std::string input = DescribeRow(schema, row);
      tally.Compare(name, input,
                    {{"ast", EvaluateAst(expr, row, schema)},
                     {"rewritten_ast", EvaluateAst(rewritten, row, schema)},
                     {"stage", EvaluateStage(stage, schema, row)},
                     {"relational", EvaluateDetailPath(expr, row, schema)}});
    }
  }
  tally.Summarize("date cast boundary, signed zero, and short-circuit parity");

  if (!JitInt64Kernels::Available()) return;
  using enum LambScalar::Kind;
  const LambScalar cast_prog{{{kInput, 0, 0, {}, ValueType::kInt64},
                              {kCast, 0, 0, {}, ValueType::kDate}}};
  const auto cast_jit = JitInt64Kernels::CompileStage(cast_prog);
  ASSERT_TRUE(cast_jit);
  const Expression cast_expr = CastExpressionExp(
      ColumnValueExp("i"), "DATE", /*return_null_on_error=*/false);
  for (const int64_t day :
       {int64_t{-719163}, int64_t{-719162}, int64_t{0}, int64_t{2932896},
        int64_t{2932897}, kDateMaxDays, kDateMaxDays + 1}) {
    const auto ast = cast_expr->TryEvaluate(
        Row({Value(day), Value(int64_t{0}), Value(0.0)}), schema);
    const LambScalar::Input in{&day, nullptr};
    int64_t out = 0;
    uint64_t nf = ~0ULL;
    const uint64_t rc = cast_jit->RunStage(&in, nullptr, nullptr, 1, &out, &nf);
    EXPECT_EQ(rc == 1U, ast.HasValue()) << "day=" << day;
    if (ast.HasValue()) {
      EXPECT_EQ(out, ast.Value().value.int_value) << "day=" << day;
      EXPECT_EQ(nf, 0ULL) << "day=" << day;
    }
  }
}

// E16: an expression shared by every CASE arm (or by the two sides of an OR) is
// evaluated once in the enclosing mask. AST, Tier C0, Tier D (which compiles
// the unlowered IR), and the optimized tier must still agree on values, NULLs,
// and the first error of each row.
TEST(DifferentialTest, E16SharedArmExpressionParityAcrossTiers) {
  using enum BinaryOperation;
  const auto col = [](const char* name) { return ColumnValueExp(name); };
  const auto lit = [](int64_t v) { return ConstantValueExp(Value(v)); };
  const auto bin = [](const Expression& l, BinaryOperation op,
                      const Expression& r) {
    return BinaryExpressionExp(l, op, r);
  };
  const auto scaled = [&] { return bin(col("i"), kMultiply, lit(3)); };
  const std::vector<std::pair<std::string, Expression>> cells = {
      {"covered-case",
       CaseExpressionExp({{GtZero("j"), bin(scaled(), kAdd, lit(1))},
                          {GtZero("i"), bin(scaled(), kSubtract, lit(1))}},
                         scaled())},
      {"partial-case",
       CaseExpressionExp({{GtZero("j"), scaled()}, {GtZero("i"), scaled()}},
                         lit(0))},
      {"fallible-condition",
       CaseExpressionExp(
           {{bin(bin(col("j"), kAdd, lit(1)), kGreaterThan, lit(0)), scaled()}},
           bin(scaled(), kAdd, col("j")))},
      {"or-arms",
       bin(bin(GtZero("j"), kAnd, bin(col("i"), kLessThan, col("j"))), kOr,
           bin(bin(col("j"), kLessThan, lit(-5)), kAnd,
               bin(col("i"), kLessThan, col("j"))))},
  };
  std::vector<Value> domain = {Value(),           Value(int64_t{0}),
                               Value(int64_t{7}), Value(int64_t{-9}),
                               Value(kInt64Max),  Value(kInt64Min)};
  const Schema& schema = IntSchema();
  DifferentialTally tally;
  size_t hoisted = 0;

  for (const auto& [name, expr] : cells) {
    const auto stage = CompileStageForDiff(expr, schema);
    ASSERT_TRUE(stage.has_value()) << name;
    const jit_detail::ScopedJitCompileTierForTest tier_d(
        jit_detail::JitCompileTier::kTierD);
    const auto reference = CompileStageForDiff(expr, schema);
    LambScalar lowered = stage->tier_c0.stage.program;
    hoisted += LowerLambScalarForExec(lowered).masks_hoisted;
    for (const Value& i : domain) {
      for (const Value& j : domain) {
        const Row row({i, j});
        tally.Compare("e16/" + name, DescribeRow(schema, row),
                      {{"ast", EvaluateAst(expr, row, schema)},
                       {"optimized", EvaluateStage(stage, schema, row)},
                       {"tier-d", EvaluateStage(reference, schema, row)}});
      }
    }
  }

  EXPECT_GE(hoisted, 5U);
  tally.Summarize("e16 shared arms");
}

TEST(DifferentialTest, FlattenedNestedConcatMatchesAstAndStage) {
  const Schema schema(
      "t", {Column("a", ValueType::kVarChar), Column("b", ValueType::kVarChar),
            Column("c", ValueType::kVarChar)});
  const auto a = ColumnValueExp("t.a");
  const auto b = ColumnValueExp("t.b");
  const auto c = ColumnValueExp("t.c");
  const auto dash = ConstantValueExp(TextValue("-"));
  const auto colon = ConstantValueExp(TextValue(":"));
  const auto nested3 =
      FunctionCallExp("concat", {FunctionCallExp("concat", {a, dash}), b});
  const auto nested5 = FunctionCallExp(
      "concat", {FunctionCallExp("concat", {nested3, colon}), c});

  ExpressionRewriter rewriter(ExpressionRuleSet::Default());
  rewriter.set_schema(&schema);
  const std::vector<std::pair<std::string, Expression>> cases{
      {"concat3-flat", rewriter.Rewrite(nested3)},
      {"concat5-flat", rewriter.Rewrite(nested5)},
  };
  const std::vector<Row> rows{
      Row({TextValue("alpha"), TextValue("beta"), TextValue("gamma")}),
      Row({TextValue(""), TextValue(""), TextValue("")}),
      Row({TextValue("x"), Value(), TextValue("z")}),
      Row({TextValue(std::string(32, 'm')), TextValue(""),
           TextValue(std::string(32, 'n'))}),
  };
  DifferentialTally tally;

  for (const auto& [name, expr] : cases) {
    const auto stage = CompileStageForDiff(expr, schema);
    ASSERT_TRUE(stage.has_value()) << name;
    for (const Row& row : rows) {
      tally.Compare(name, DescribeRow(schema, row),
                    {{"ast", EvaluateAst(expr, row, schema)},
                     {"stage", EvaluateStage(stage, schema, row)}});
    }
  }

  tally.Summarize("flattened variadic concat");
}

}  // namespace tinylamb
