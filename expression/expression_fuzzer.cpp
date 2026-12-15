/**
 * Copyright 2026 KUMAZAKI Hiroki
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

#include "expression/expression_fuzzer.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <limits>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/platform/process.hpp"
#include "common/value_type.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/expression_eval.hpp"
#include "expression/binary_expression.hpp"
#include "expression/bytecode.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/data_chunk.hpp"
#include "expression/expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "type/column.hpp"
#include "type/interval.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

// T4267: the AST-is-ground-truth oracles below must fire in release fuzz
// builds too; a plain assert vanishes under -DNDEBUG and green-lights real
// AST-vs-bytecode/detail splits.  Issue #33: violations are now *recorded*
// by ExpressionFuzzRun (FUZZ_REQUIRE below) instead of aborting inside the
// differential body, so the same code path serves libFuzzer (which aborts
// on the returned violation and collects a self-contained `.test` repro)
// and the committed ctest replay regression (expression_fuzzer_test).

struct FuzzStream {
  const uint8_t* data{};
  size_t size{};
  size_t offset{0};

  uint8_t NextU8() { return offset < size ? data[offset++] : 0; }

  int64_t NextI64() {
    uint64_t val = 0;
    for (size_t i = 0; i < sizeof(uint64_t); ++i) {
      val = (val << 8) | NextU8();
    }
    return static_cast<int64_t>(val);
  }

  double NextDouble() { return std::bit_cast<double>(NextI64()); }
  bool NextBool() { return (NextU8() % 2) != 0; }
  [[nodiscard]] bool Exhausted() const { return offset >= size; }
};

constexpr std::array<int64_t, 5> kSpecialInts = {
    0, 1, -1, std::numeric_limits<int64_t>::max(),
    std::numeric_limits<int64_t>::min()};

Value GenerateIntValue(FuzzStream& stream) {
  static constexpr std::array<int64_t, 4> kVals = {
      0, -1, std::numeric_limits<int64_t>::min(),
      std::numeric_limits<int64_t>::max()};
  const uint8_t s = stream.NextU8() % 6;
  if (s == 0) {
    return {};
  }
  return Value(s <= 4 ? kVals[s - 1] : stream.NextI64());
}

Value GenerateDoubleValue(FuzzStream& stream) {
  static constexpr double kInf = std::numeric_limits<double>::infinity();
  static constexpr std::array<double, 5> kVals = {
      0.0, -0.0, kInf, -kInf, std::numeric_limits<double>::quiet_NaN()};
  const uint8_t s = stream.NextU8() % 9;
  if (s == 0) {
    return {};
  }
  return Value(s <= 5 ? kVals[s - 1] : stream.NextDouble());
}

Value GenerateStringValue(FuzzStream& stream) {
  if (stream.NextU8() % 8 == 0) {
    return {};
  }
  const uint8_t len = stream.NextU8() % 8;
  std::string s;
  for (size_t i = 0; i < len; ++i) {
    const uint8_t pick = stream.NextU8() % 16;
    s.push_back(pick == 0   ? '%'
                : pick == 1 ? '_'
                            : static_cast<char>('a' + (stream.NextU8() % 26)));
  }
  return Value(std::move(s));
}

Value GenerateDateValue(FuzzStream& stream) {
  return stream.NextU8() % 8 == 0
             ? Value{}
             : Value::DateFromDays(stream.NextI64() % 1700000);
}

Value GenerateValue(FuzzStream& stream) {
  switch (stream.NextU8() % 9) {
    case 0:
      return {};
    case 1: {
      const uint8_t s = stream.NextU8() % 6;
      return Value(s < 5 ? kSpecialInts[s] : stream.NextI64());
    }
    case 2: {
      static constexpr std::array<double, 5> kDbls = {
          0.0, 1.0, -1.0, std::numeric_limits<double>::infinity(),
          std::numeric_limits<double>::quiet_NaN()};
      const uint8_t s = stream.NextU8() % 6;
      return Value(s < 5 ? kDbls[s] : stream.NextDouble());
    }
    case 3:
      return Value(stream.NextBool());
    case 4: {
      const uint8_t len = stream.NextU8() % 8;
      std::string s;
      for (size_t i = 0; i < len; ++i) {
        s.push_back(static_cast<char>('a' + (stream.NextU8() % 26)));
      }
      return Value(std::move(s));
    }
    case 5: {
      const uint8_t s = stream.NextU8() % 6;
      const int64_t raw = stream.NextI64();
      return Value(s < 5 ? kSpecialInts[s] : raw).WithUnsigned();
    }
    case 6:
      return GenerateDateValue(stream);
    case 7: {
      const uint8_t mag = stream.NextU8() % 4;
      const int64_t base = mag == 0   ? 0
                           : mag == 1 ? 1
                           : mag == 2 ? -1
                                      : stream.NextI64() % 1000;
      IntervalValue iv;
      iv.months = base;
      iv.days = (stream.NextU8() % 2) == 0 ? 0 : base;
      iv.nanos = (stream.NextU8() % 2) == 0 ? 0 : base * 1000000000LL;
      StatusOr<std::string> text = iv.TryToString();
      return text.HasValue() ? Value(std::move(text.Value())).WithInterval()
                             : Value{};
    }
    case 8: {
      static constexpr std::array<const char*, 3> kNames = {"INT64", "DOUBLE",
                                                            "STRING"};
      const uint8_t elem = stream.NextU8() % 3;
      const size_t len = stream.NextU8() % 4;
      std::vector<Value> elements;
      elements.reserve(len);
      for (size_t i = 0; i < len; ++i) {
        elements.push_back(elem == 0   ? GenerateIntValue(stream)
                           : elem == 1 ? GenerateDoubleValue(stream)
                                       : GenerateStringValue(stream));
      }
      return Value::Array(std::move(elements), kNames[elem]);
    }
    default:
      return {};
  }
}

Expression GenerateExpression(FuzzStream& stream, int depth) {
  if (depth <= 0 || stream.Exhausted()) {
    if (stream.NextBool()) {
      Value v = GenerateValue(stream);
      if (::tinylamb::platform::GetEnv("TINYLAMB_EXPR_FUZZ_VERBOSE") !=
          nullptr) {
        (void)fprintf(stderr, "  leaf const type=%d val=%s\n",
                      static_cast<int>(v.type), v.AsString().c_str());
      }
      return ConstantValueExp(v);
    }
    static constexpr std::array<const char*, 4> kCols = {"col_i", "col_d",
                                                         "col_s", "col_t"};
    return ColumnValueExp(kCols[stream.NextU8() % 4]);
  }

  const uint8_t kind = stream.NextU8() % 7;
  switch (kind) {
    case 0:
    case 1:
    case 2: {
      // Binary expression
      static constexpr auto ops = std::to_array<BinaryOperation>({
          BinaryOperation::kAdd,
          BinaryOperation::kSubtract,
          BinaryOperation::kMultiply,
          BinaryOperation::kDivide,
          BinaryOperation::kModulo,
          BinaryOperation::kShiftLeft,
          BinaryOperation::kShiftRight,
          BinaryOperation::kEquals,
          BinaryOperation::kNotEquals,
          BinaryOperation::kLessThan,
          BinaryOperation::kLessThanEquals,
          BinaryOperation::kGreaterThan,
          BinaryOperation::kGreaterThanEquals,
          BinaryOperation::kIsDistinctFrom,
          BinaryOperation::kIsNotDistinctFrom,
          BinaryOperation::kAnd,
          BinaryOperation::kOr,
          BinaryOperation::kXor,
          BinaryOperation::kLike,
          BinaryOperation::kNotLike,
      });
      BinaryOperation op = ops[stream.NextU8() % ops.size()];
      Expression left = GenerateExpression(stream, depth - 1);
      Expression right = GenerateExpression(stream, depth - 1);
      return BinaryExpressionExp(std::move(left), op, std::move(right));
    }
    case 3: {
      // Unary expression
      static constexpr auto un_ops = std::to_array<UnaryOperation>({
          UnaryOperation::kMinus,
          UnaryOperation::kNot,
          UnaryOperation::kIsNull,
          UnaryOperation::kIsNotNull,
          UnaryOperation::kIsTrue,
          UnaryOperation::kIsNotTrue,
          UnaryOperation::kIsFalse,
          UnaryOperation::kIsNotFalse,
      });
      UnaryOperation op = un_ops[stream.NextU8() % un_ops.size()];
      Expression child = GenerateExpression(stream, depth - 1);
      return UnaryExpressionExp(std::move(child), op);
    }
    case 4: {
      // Case expression
      const size_t when_count = 1 + (stream.NextU8() % 3);
      std::vector<std::pair<Expression, Expression>> whens;
      whens.reserve(when_count);
      for (size_t i = 0; i < when_count; ++i) {
        Expression cond = GenerateExpression(stream, depth - 1);
        Expression then_expr = GenerateExpression(stream, depth - 1);
        whens.emplace_back(std::move(cond), std::move(then_expr));
      }
      Expression else_clause =
          stream.NextBool() ? GenerateExpression(stream, depth - 1) : nullptr;
      return CaseExpressionExp(std::move(whens), std::move(else_clause));
    }
    case 5: {
      // In expression
      const size_t list_count = 1 + (stream.NextU8() % 3);
      Expression target = GenerateExpression(stream, depth - 1);
      std::vector<Expression> list;
      list.reserve(list_count);
      for (size_t i = 0; i < list_count; ++i) {
        list.push_back(GenerateExpression(stream, depth - 1));
      }
      return InExpressionExp(std::move(target), std::move(list));
    }
    case 6: {
      // CAST to one of the scalar SQL types (a rich differential seam:
      // int<->double promotion, string parsing, date encoding, failures).
      Expression child = GenerateExpression(stream, depth - 1);
      static constexpr auto k_types = std::to_array<const char*>(
          {"INT64", "DOUBLE", "STRING", "DATE", "BOOL"});
      const char* type = k_types[stream.NextU8() % k_types.size()];
      return CastExpressionExp(std::move(child), type);
    }
    default:
      break;
  }
  return ConstantValueExp(GenerateValue(stream));
}

bool ValuesMatch(const Value& a, const Value& b) {
  if (a.IsNull() || b.IsNull()) {
    return a.IsNull() && b.IsNull();
  }
  if (a.type != b.type) {
    return false;
  }
  if (a.type == ValueType::kDouble) {
    const double x = a.value.double_value;
    const double y = b.value.double_value;
    if (std::isnan(x) && std::isnan(y)) {
      return true;
    }
    if (std::isinf(x) && std::isinf(y)) {
      return (x > 0) == (y > 0);
    }
    return x == y;
  }
  return a == b;
}

bool IsNumericTag(TypeTag t) {
  return t == TypeTag::kInteger || t == TypeTag::kBigInt ||
         t == TypeTag::kDouble;
}

bool IsNullConst(const Expression& e) {
  return e && e->Type() == TypeTag::kConstantValue &&
         e->AsConstantValue().GetValue().IsNull();
}

TypeTag SafeResultTag(const Expression& e, const Schema& schema) {
  try {
    return e->ResultType(schema).GetType();
  } catch (...) {
    return TypeTag::kInvalid;
  }
}

bool TypesComparable(const Expression& left, const Expression& right,
                     const Schema& schema) {
  const TypeTag l = SafeResultTag(left, schema);
  const TypeTag r = SafeResultTag(right, schema);
  if (l == TypeTag::kInvalid || r == TypeTag::kInvalid) {
    return IsNullConst(left) || IsNullConst(right);
  }
  return l == r || (IsNumericTag(l) && IsNumericTag(r));
}

const ExpressionRuleSet& BytecodeMirrorValueRules() {
  static const ExpressionRuleSet rules = [] {
    ExpressionRuleSet r = ExpressionRuleSet::Default();
    r.Remove("inner_join_not_null_inference");
    for (const char* name :
         {"boolean_identity", "double_negation", "de_morgan",
          "xor_boolean_identity", "xor_to_or_and_not", "and_idempotent",
          "or_idempotent", "absorption_and", "absorption_or",
          "absorption_and_reversed", "absorption_or_reversed",
          "factor_or_common_and", "boolean_filter_pullup", "identity_add_zero",
          "identity_subtract_zero", "identity_multiply_one",
          "identity_divide_one"}) {
      r.Remove(name);
    }
    return r;
  }();
  return rules;
}

Expression RewriteForBytecodeOracle(const Expression& exp,
                                    const Schema& schema) {
  ExpressionRewriter rewriter(BytecodeMirrorValueRules());
  rewriter.set_schema(&schema);
  StatusOr<Expression> folded_or = rewriter.TryRewrite(exp);
  if (!folded_or.HasValue() || !folded_or.Value()) {
    return exp;
  }
  return folded_or.MoveValue();
}

std::optional<bool> EvalTruthiness(const Expression& exp, const Row& row,
                                   const Schema& schema, bool* threw) {
  *threw = false;
  try {
    const Value v = exp->Evaluate(row, schema);
    if (v.IsNull()) {
      return std::nullopt;
    }
    if (v.type == ValueType::kInt64) {
      return v.value.int_value != 0;
    }
    if (v.type == ValueType::kDouble) {
      return v.value.double_value != 0.0;
    }
    return std::nullopt;
  } catch (...) {
    *threw = true;
    return std::nullopt;
  }
}

template <typename VisitFn>
bool WalkEvaluated(const Expression& exp, const Row& row, const Schema& schema,
                   VisitFn&& visit, bool is_case_cond = false) {
  if (!exp) {
    return false;
  }
  if (visit(exp, is_case_cond)) {
    return true;
  }
  if (exp->Type() == TypeTag::kCaseExp) {
    const auto& c = exp->AsCaseExpression();
    for (const auto& [cond, res] : c.when_clauses_) {
      if (!cond) {
        continue;
      }
      if (WalkEvaluated(cond, row, schema, visit, /*is_case_cond=*/true)) {
        return true;
      }
      bool threw = false;
      const std::optional<bool> truth =
          EvalTruthiness(cond, row, schema, &threw);
      if (threw) {
        return false;
      }
      if (truth.value_or(false)) {
        return WalkEvaluated(res, row, schema, visit);
      }
    }
    return WalkEvaluated(c.else_clause_, row, schema, visit);
  }
  if (exp->Type() == TypeTag::kBinaryExp) {
    const auto& bin = exp->AsBinaryExpression();
    if (bin.Op() == BinaryOperation::kAnd || bin.Op() == BinaryOperation::kOr) {
      if (WalkEvaluated(bin.Left(), row, schema, visit)) {
        return true;
      }
      bool threw = false;
      const std::optional<bool> truth =
          EvalTruthiness(bin.Left(), row, schema, &threw);
      const bool absorbing = bin.Op() == BinaryOperation::kOr;
      if (threw || (truth.has_value() && *truth == absorbing)) {
        return false;
      }
      return WalkEvaluated(bin.Right(), row, schema, visit);
    }
  }
  return std::ranges::any_of(ExpressionChildren(exp),
                             [&](const Expression& ch) {
                               return WalkEvaluated(ch, row, schema, visit);
                             });
}

bool ContainsEvaluatedStaticallyMismatchedComparison(const Expression& exp,
                                                     const Row& row,
                                                     const Schema& schema) {
  return WalkEvaluated(
      exp, row, schema, [&](const Expression& n, bool is_cond) {
        if (is_cond && !IsNumericTag(SafeResultTag(n, schema))) {
          return true;
        }
        if (n->Type() == TypeTag::kInExp) {
          const auto& in = n->AsInExpression();
          return std::ranges::any_of(in.list_, [&](const Expression& item) {
            return item && !IsNullConst(item) &&
                   !TypesComparable(in.child_, item, schema);
          });
        }
        if (n->Type() == TypeTag::kBinaryExp) {
          const auto& bin = n->AsBinaryExpression();
          switch (bin.Op()) {
            case BinaryOperation::kEquals:
            case BinaryOperation::kNotEquals:
            case BinaryOperation::kLessThan:
            case BinaryOperation::kLessThanEquals:
            case BinaryOperation::kGreaterThan:
            case BinaryOperation::kGreaterThanEquals:
            case BinaryOperation::kIsDistinctFrom:
            case BinaryOperation::kIsNotDistinctFrom:
            case BinaryOperation::kLike:
            case BinaryOperation::kNotLike:
              return !TypesComparable(bin.Left(), bin.Right(), schema);
            default:
              break;
          }
        }
        return false;
      });
}

size_t CountEvaluatedNeutralArithmetic(const Expression& exp, const Row& row,
                                       const Schema& schema) {
  auto neutral = [](const Expression& e) {
    if (!e) {
      return false;
    }
    try {
      const Value v = e->Evaluate(Row(), Schema());
      if (v.IsNull()) {
        return false;
      }
      if (v.type == ValueType::kInt64) {
        return v.value.int_value == 0 || v.value.int_value == 1;
      }
      return v.type == ValueType::kDouble &&
             (v.value.double_value == 0.0 || v.value.double_value == 1.0);
    } catch (...) {
      return false;
    }
  };
  size_t count = 0;
  WalkEvaluated(exp, row, schema, [&](const Expression& n, bool) {
    if (n->Type() == TypeTag::kBinaryExp) {
      const auto& bin = n->AsBinaryExpression();
      const BinaryOperation op = bin.Op();
      if ((op == BinaryOperation::kAdd || op == BinaryOperation::kSubtract ||
           op == BinaryOperation::kMultiply ||
           op == BinaryOperation::kDivide) &&
          (neutral(bin.Left()) || neutral(bin.Right()))) {
        ++count;
      }
    }
    return false;
  });
  return count;
}

bool NeutralArithmeticFolded(const Expression& exp, const Expression& folded,
                             const Row& row, const Schema& schema) {
  if (!folded || folded->ToString() == exp->ToString()) {
    return false;
  }
  return CountEvaluatedNeutralArithmetic(exp, row, schema) >
         CountEvaluatedNeutralArithmetic(folded, row, schema);
}

bool PinnedIdentityPromotion(const Expression& exp, const Expression& folded,
                             const Row& row, const Schema& schema,
                             const Value& a, const Value& b) {
  if (a.IsNull() || b.IsNull() || a.type == b.type) {
    return false;
  }
  auto numeric = [](const Value& v) {
    return v.type == ValueType::kInt64 || v.type == ValueType::kDouble;
  };
  if (!numeric(a) || !numeric(b)) {
    return false;
  }
  if (!NeutralArithmeticFolded(exp, folded, row, schema)) {
    return false;
  }
  auto toDouble = [](const Value& v) {
    return v.type == ValueType::kInt64 ? static_cast<double>(v.value.int_value)
                                       : v.value.double_value;
  };
  // A promoted double path keeps full IEEE precision above 2^53 while the
  // folded int path rounds; compare with ~4-ulp slack instead of ==.
  const double av = toDouble(a);
  const double bv = toDouble(b);
  const double scale = std::max({1.0, std::abs(av), std::abs(bv)});
  return std::abs(av - bv) <= scale * (1.0 / 281474976710656.0);  // 2^-48
}

void MaybeDumpRewritePasses(const Expression& exp, const Row& row,
                            const Schema& schema, bool log_stop) {
  if (::tinylamb::platform::GetEnv("TINYLAMB_EXPR_FUZZ_PASSES") == nullptr) {
    return;
  }
  const ExpressionRewriter pr(ExpressionRuleSet::Default());
  Expression cur = exp;
  for (int pass = 0; pass < 6 && cur; ++pass) {
    StatusOr<Expression> nx = pr.TryRewriteOnce(cur, 0);
    if (!nx.HasValue() || !nx.Value()) {
      if (log_stop) {
        (void)fprintf(
            stderr, "pass%d stop: %s\n", pass,
            nx.HasValue() ? "<null>" : ToString(nx.GetStatus()).c_str());
      }
      break;
    }
    std::string vv;
    try {
      vv = nx.Value()->Evaluate(row, schema).AsString();
    } catch (const std::exception& e) {
      vv = std::string("THREW:") + e.what();
    }
    (void)fprintf(stderr, "pass%d val=%s :: %s\n", pass, vv.c_str(),
                  nx.Value()->ToString().c_str());
    if (nx.Value()->ToString() == cur->ToString()) {
      break;
    }
    cur = nx.Value();
  }
}

std::string FormatFolded(const Expression& folded, const Row& row,
                         const Schema& schema) {
  if (!folded) {
    return "<none>";
  }
  std::string out = folded->ToString();
  try {
    const Value fv = folded->Evaluate(row, schema);
    out += " => (" + std::to_string(static_cast<int>(fv.type)) + ")" +
           fv.AsString();
  } catch (...) {
    out += " => THREW";
  }
  return out;
}

}  // namespace

// Records the first oracle violation instead of aborting; the libFuzzer
// entry point turns that into an abort + `.test` artifact, the ctest replay
// test turns it into a EXPECT failure (issue #33).
#define FUZZ_REQUIRE(cond)                                            \
  do {                                                                \
    if (!(cond)) {                                                    \
      violation = std::string("oracle violation: ") + #cond +         \
                  " (" __FILE__ ":" + std::to_string(__LINE__) + ")"; \
      result.ok = false;                                              \
      return result;                                                  \
    }                                                                 \
  } while (0)

ExpressionFuzzResult ExpressionFuzzRun(const uint8_t* data, size_t size) {
  ExpressionFuzzResult result;
  std::string& violation = result.violation;
  if (size < 4 || size > 4096) {
    result.ignored = true;
    return result;
  }

  FuzzStream stream{.data = data, .size = size};

  Schema schema("fuzz_schema", {
                                   Column("col_i", ValueType::kInt64),
                                   Column("col_d", ValueType::kDouble),
                                   Column("col_s", ValueType::kVarChar),
                                   Column("col_t", ValueType::kDate),
                               });

  Row row({
      GenerateIntValue(stream),
      GenerateDoubleValue(stream),
      GenerateStringValue(stream),
      GenerateDateValue(stream),
  });

  Expression exp = GenerateExpression(stream, 4);
  if (!exp) {
    result.ignored = true;
    return result;
  }

  if (::tinylamb::platform::GetEnv("TINYLAMB_EXPR_FUZZ_VERBOSE") != nullptr) {
    (void)fprintf(stderr, "expr=%s row=%s\n", exp->ToString().c_str(),
                  row.ToString().c_str());
  }

  // (1) AST Ground Truth evaluation
  bool ast_threw = false;
  Value ast_result;
  std::string ast_throw_reason;
  try {
    ast_result = exp->Evaluate(row, schema);
  } catch (const std::exception& error) {
    ast_threw = true;
    ast_throw_reason = error.what();
  } catch (...) {
    ast_threw = true;
    ast_throw_reason = "<non-standard>";
  }

  // (2) Bytecode VM differential check
  std::optional<BytecodeProgram> program =
      BytecodeCompiler::Compile(exp, schema);
  if (program.has_value()) {
    bool bc_threw = false;
    Value bc_result;
    try {
      DataChunk chunk(schema);
      chunk.Append(row);
      ColumnVector out = program->EvaluateBatch(chunk);
      FUZZ_REQUIRE(out.Size() == 1);
      bc_result = out.ValueAt(0);
    } catch (const std::exception& e) {
      bc_threw = true;
      if (::tinylamb::platform::GetEnv("TINYLAMB_EXPR_FUZZ_VERBOSE") !=
          nullptr) {
        (void)fprintf(stderr, "bc throw reason: %s\n", e.what());
      }
    } catch (...) {
      bc_threw = true;
    }
    // Narrow fold tolerance: only tolerate a throw mismatch when the bytecode
    // compiler's rewrite actually changed the expression, evaluating the
    // rewritten AST agrees with `bc_threw` (so a bytecode VM bug is never
    // masked), and an actually-evaluated statically mismatched comparison or
    // folded neutral arithmetic node explains the divergence.
    Expression bc_folded;
    bool fold_tolerated = false;
    if (ast_threw != bc_threw) {
      bc_folded = RewriteForBytecodeOracle(exp, schema);
      if (bc_folded && bc_folded->ToString() != exp->ToString()) {
        bool folded_threw = false;
        try {
          (void)bc_folded->Evaluate(row, schema);
        } catch (...) {
          folded_threw = true;
        }
        if (folded_threw == bc_threw) {
          const bool mismatched_cmp =
              ast_threw ? ContainsEvaluatedStaticallyMismatchedComparison(
                              exp, row, schema)
                        : ContainsEvaluatedStaticallyMismatchedComparison(
                              bc_folded, row, schema);
          const bool neutral_folded =
              NeutralArithmeticFolded(exp, bc_folded, row, schema);
          fold_tolerated = mismatched_cmp || neutral_folded;
        }
      }
    }
    if (ast_threw != bc_threw && !fold_tolerated) {
      MaybeDumpRewritePasses(exp, row, schema, /*log_stop=*/true);
      const std::string fold_dump = FormatFolded(bc_folded, row, schema);
      (void)fprintf(
          stderr,
          "threw mismatch ast=%d(%s) bc=%d tol=%d neutral=%d exp=%s "
          "folded=%s\n",
          static_cast<int>(ast_threw), ast_throw_reason.c_str(),
          static_cast<int>(bc_threw),
          static_cast<int>(ContainsEvaluatedStaticallyMismatchedComparison(
              exp, row, schema)),
          static_cast<int>(
              NeutralArithmeticFolded(exp, bc_folded, row, schema)),
          exp->ToString().c_str(), fold_dump.c_str());
    }
    // NOLINTBEGIN(readability-simplify-boolean-expr): retain macro's positive
    // condition.
    FUZZ_REQUIRE(ast_threw == bc_threw || fold_tolerated);
    // NOLINTEND(readability-simplify-boolean-expr)
    if (!ast_threw && !bc_threw) {
      const bool matched = ValuesMatch(ast_result, bc_result);
      bool pinned_promotion = false;
      if (!matched) {
        if (!bc_folded) {
          bc_folded = RewriteForBytecodeOracle(exp, schema);
        }
        pinned_promotion = PinnedIdentityPromotion(exp, bc_folded, row, schema,
                                                   ast_result, bc_result);
        if (!pinned_promotion) {
          MaybeDumpRewritePasses(exp, row, schema, /*log_stop=*/false);
          const std::string folded_text = FormatFolded(bc_folded, row, schema);
          (void)fprintf(
              stderr,
              "value mismatch ast=(%d)%s bc=(%d)%s exp=%s folded=%s row=%s\n",
              static_cast<int>(ast_result.type), ast_result.AsString().c_str(),
              static_cast<int>(bc_result.type), bc_result.AsString().c_str(),
              exp->ToString().c_str(), folded_text.c_str(),
              row.ToString().c_str());
        }
      }
      FUZZ_REQUIRE(matched || pinned_promotion);
    }
  }

  // (3) relational_detail::Evaluate fallback differential check
  bool detail_threw = false;
  Value detail_result;
  try {
    TransactionContext context(Transaction{}, nullptr);
    const relational_detail::Scope scope{
        .row = &row, .schema = &schema, .outer = nullptr};
    const relational_detail::CteMap ctes;
    detail_result =
        relational_detail::Evaluate(exp, scope, nullptr, context, ctes);
  } catch (...) {
    detail_threw = true;
  }
  if (ast_threw != detail_threw) {
    (void)fprintf(stderr, "threw mismatch ast=%d detail=%d exp=%s row=%s\n",
                  static_cast<int>(ast_threw), static_cast<int>(detail_threw),
                  exp->ToString().c_str(), row.ToString().c_str());
  }
  FUZZ_REQUIRE(ast_threw == detail_threw);
  if (!ast_threw && !ValuesMatch(ast_result, detail_result)) {
    (void)fprintf(stderr, "value mismatch ast=%s detail=%s exp=%s row=%s\n",
                  ast_result.AsString().c_str(),
                  detail_result.AsString().c_str(), exp->ToString().c_str(),
                  row.ToString().c_str());
  }
  if (!ast_threw) {
    FUZZ_REQUIRE(ValuesMatch(ast_result, detail_result));
  }

  return result;
}

namespace {

// Format helpers for the self-contained repro file: '#' comment header
// lines + the raw input as lowercase hex (whitespace-insensitive).
constexpr std::string_view kHexDigits = "0123456789abcdef";

std::string Fnv1aHex(const uint8_t* data, size_t size) {
  uint64_t hash = 14695981039346656037ULL;
  for (size_t i = 0; i < size; ++i) {
    hash ^= data[i];
    hash *= 1099511628211ULL;
  }
  std::string out(16, '0');
  for (size_t i = 0; i < 16; ++i) {
    out[i] = kHexDigits[(hash >> (60 - 4 * i)) & 0xF];
  }
  return out;
}

int HexDigitValue(char c) {
  if (c >= '0' && c <= '9') {
    return c - '0';
  }
  if (c >= 'a' && c <= 'f') {
    return c - 'a' + 10;
  }
  if (c >= 'A' && c <= 'F') {
    return c - 'A' + 10;
  }
  return -1;
}

}  // namespace

std::string ExpressionFuzzReproText(const uint8_t* data, size_t size) {
  std::string out =
      "# tinylamb expression_fuzzer differential repro (issue #33).\n"
      "# Self-contained: raw libFuzzer input as lowercase hex below.\n"
      "# Replay: expression_fuzzer_test over "
      "TINYLAMB_EXPR_FUZZ_REGRESSION_DIR\n";
  for (size_t i = 0; i < size; ++i) {
    out.push_back(kHexDigits[data[i] >> 4]);
    out.push_back(kHexDigits[data[i] & 0xF]);
    if (i % 32 == 31) {
      out.push_back('\n');
    }
  }
  out.push_back('\n');
  return out;
}

StatusOr<std::vector<uint8_t>> DecodeExpressionFuzzRepro(
    std::string_view text) {
  std::vector<uint8_t> bytes;
  bytes.reserve(text.size() / 2);
  int pending = -1;
  bool in_comment = false;
  for (const char c : text) {
    if (c == '\n') {
      in_comment = false;
      continue;
    }
    if (in_comment) {
      continue;
    }
    if (c == '#') {
      in_comment = true;
      continue;
    }
    if (c == ' ' || c == '\t' || c == '\r') {
      continue;
    }
    const int digit = HexDigitValue(c);
    if (digit < 0) {
      return Status::kInvalidArgument;
    }
    if (pending < 0) {
      pending = digit;
    } else {
      bytes.push_back(static_cast<uint8_t>((pending << 4) | digit));
      pending = -1;
    }
  }
  if (pending >= 0) {
    return Status::kInvalidArgument;
  }
  return bytes;
}

bool WriteExpressionFuzzRepro(const uint8_t* data, size_t size,
                              std::string path) {
  if (path.empty()) {
    path = "expression_fuzzer_fuzz-repro-" + Fnv1aHex(data, size) + ".test";
  }
  const std::string text = ExpressionFuzzReproText(data, size);
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory): closed below.
  std::FILE* file = std::fopen(path.c_str(), "wb");
  if (file == nullptr) {
    (void)std::fprintf(stderr, "cannot open repro: %s\n", path.c_str());
    return false;
  }
  const size_t written = std::fwrite(text.data(), 1, text.size(), file);
  const int error =
      std::fclose(file);  // NOLINT(cppcoreguidelines-owning-memory)
  if (written != text.size() || error != 0) {
    (void)std::fprintf(stderr, "repro write failed: %s\n", path.c_str());
    return false;
  }
  (void)std::fprintf(stderr, "repro written: %s\n", path.c_str());
  return true;
}

}  // namespace tinylamb

extern "C" [[maybe_unused]] int LLVMFuzzerTestOneInput(const uint8_t* data,
                                                       size_t size) {
  const tinylamb::ExpressionFuzzResult result =
      tinylamb::ExpressionFuzzRun(data, size);
  if (!result.ok) {
    (void)std::fprintf(stderr, "%s\n", result.violation.c_str());
    (void)std::fflush(stderr);
    tinylamb::WriteExpressionFuzzRepro(data, size);
    std::abort();
  }
  return 0;
}
