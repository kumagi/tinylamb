/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/expr_simplify_fuzzer_oracle.hpp"

#include <algorithm>
#include <array>
#include <cctype>
#include <charconv>
#include <cmath>
#include <cstdint>
#include <exception>
#include <functional>
#include <initializer_list>
#include <limits>
#include <optional>
#include <random>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/platform/random.hpp"
#include "common/value_type.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "type/collation.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

constexpr int64_t kInt64Min = std::numeric_limits<int64_t>::min();
constexpr int64_t kInt64Max = std::numeric_limits<int64_t>::max();

// Static generator type. NULL leaves are untyped Values; the SQL serializer
// recovers the intended type from this tag.
enum class GenType : uint8_t { kInt, kFloat, kBool, kString };

struct TypedExpr {
  TypedExpr() = default;
  TypedExpr(Expression e, GenType t) : expr(std::move(e)), type(t) {}
  Expression expr;
  GenType type = GenType::kInt;
};

class Gen {
 public:
  explicit Gen(std::mt19937& rng) : rng_(rng) {}
  int Pick(int lo, int hi) { return platform::UniformInt<int>(rng_, lo, hi); }
  bool Chance(int percent) { return Pick(1, 100) <= percent; }
  GenType NumType() { return Chance(50) ? GenType::kInt : GenType::kFloat; }
  template <typename T, size_t N>
  const T& PickFrom(const std::array<T, N>& arr) {
    return arr[static_cast<size_t>(Pick(0, static_cast<int>(N) - 1))];
  }

 private:
  std::mt19937& rng_;
};

Expression IntConst(int64_t v) { return ConstantValueExp(Value(v)); }

// Extended mode adds unsigned-tagged INT64s (avoiding -1/INT64_MIN) without
// perturbing the default RNG stream for pinned seeds.
Value MakeIntLeaf(Gen& g, bool extended) {
  if (extended && g.Chance(20)) {
    static constexpr std::array<int64_t, 3> kBits = {0, 1, kInt64Max};
    return Value(g.PickFrom(kBits)).WithUnsigned();
  }
  static constexpr std::array<int64_t, 5> kFixed = {0, 1, -1, kInt64Max,
                                                    kInt64Min};
  const int c = g.Pick(0, 9);
  if (c < 5) {
    return Value(kFixed[static_cast<size_t>(c)]);
  }
  if (c == 5) {
    return Value(static_cast<int64_t>(g.Pick(-5, 5)));
  }
  const auto hi = static_cast<int64_t>(g.Pick(0, 1000000));
  const auto lo = static_cast<int64_t>(g.Pick(0, 1000000));
  const int64_t v = (hi << 32) | lo;
  return Value(g.Chance(50) ? v : -v);
}

Value MakeFloatLeaf(Gen& g, bool extended) {
  static constexpr double kInf = std::numeric_limits<double>::infinity();
  static constexpr std::array<double, 7> kFixed = {
      1.0,
      -1.0,
      2.5,
      -1.5,
      kInf,
      -kInf,
      std::numeric_limits<double>::quiet_NaN()};
  const int c = g.Pick(0, 9);
  if (c == 0) {
    return Value(extended && g.Chance(50) ? -0.0 : 0.0);
  }
  if (c <= 7) {
    return Value(kFixed[static_cast<size_t>(c - 1)]);
  }
  return Value(g.Pick(-50, 50) / 10.0);
}

std::string MakeStringLeaf(Gen& g, bool extended) {
  static constexpr std::string_view kAlphabet = "ab%_ '\\\t\n";
  const int len = g.Pick(0, 3);
  const int max_idx = extended ? static_cast<int>(kAlphabet.size()) - 1 : 6;
  std::string s;
  for (int i = 0; i < len; ++i) {
    s.push_back(kAlphabet[static_cast<size_t>(g.Pick(0, max_idx))]);
  }
  return s;
}

TypedExpr GenLeaf(Gen& g, GenType type, const ExprGenConfig& cfg) {
  if (g.Chance(cfg.null_percent)) {
    return {ConstantValueExp(Value()), type};
  }
  switch (type) {
    case GenType::kInt:
      return {ConstantValueExp(MakeIntLeaf(g, cfg.extended_ops)), type};
    case GenType::kFloat:
      return {ConstantValueExp(MakeFloatLeaf(g, cfg.extended_ops)), type};
    case GenType::kBool:
      return {ConstantValueExp(Value(g.Chance(50))), type};
    case GenType::kString:
      return {ConstantValueExp(Value(MakeStringLeaf(g, cfg.extended_ops))),
              type};
  }
  return {IntConst(0), GenType::kInt};
}

GenType RandomType(Gen& g) { return static_cast<GenType>(g.Pick(0, 3)); }

TypedExpr GenTyped(Gen& g, GenType want, int depth, const ExprGenConfig& cfg);

std::vector<Expression> GenList(Gen& g, GenType elem, int count, int depth,
                                const ExprGenConfig& cfg) {
  std::vector<Expression> args;
  args.reserve(static_cast<size_t>(count));
  for (int i = 0; i < count; ++i) {
    args.push_back(GenTyped(g, elem, depth, cfg).expr);
  }
  return args;
}

TypedExpr GenNullIf(Gen& g, GenType elem, int depth, const ExprGenConfig& cfg) {
  Expression a = GenTyped(g, elem, depth, cfg).expr;
  Expression b = GenTyped(g, elem, depth, cfg).expr;
  return {FunctionCallExp("nullif", {std::move(a), std::move(b)}), elem};
}

TypedExpr GenCase(Gen& g, GenType elem, int depth, const ExprGenConfig& cfg) {
  const int branches = g.Pick(1, 2);
  std::vector<std::pair<Expression, Expression>> whens;
  whens.reserve(static_cast<size_t>(branches));
  for (int i = 0; i < branches; ++i) {
    Expression w = GenTyped(g, GenType::kBool, depth, cfg).expr;
    Expression t = GenTyped(g, elem, depth, cfg).expr;
    whens.emplace_back(std::move(w), std::move(t));
  }
  Expression other =
      g.Chance(70) ? GenTyped(g, elem, depth, cfg).expr : nullptr;
  return {CaseExpressionExp(std::move(whens), std::move(other)), elem};
}

std::pair<TypedExpr, TypedExpr> GenNumPair40(Gen& g, int depth,
                                             const ExprGenConfig& cfg) {
  TypedExpr l = GenTyped(g, GenType::kInt, depth, cfg);
  TypedExpr r = GenTyped(g, GenType::kInt, depth, cfg);
  if (g.Chance(40)) {
    l = GenTyped(g, GenType::kFloat, depth, cfg);
  }
  if (g.Chance(40)) {
    r = GenTyped(g, GenType::kFloat, depth, cfg);
  }
  return {std::move(l), std::move(r)};
}

Expression GenCoercedInt(Gen& g, int depth, const ExprGenConfig& cfg) {
  TypedExpr e = GenTyped(g, GenType::kInt, depth, cfg);
  return e.type == GenType::kInt
             ? std::move(e.expr)
             : CastExpressionExp(std::move(e.expr), "INT64");
}

TypedExpr GenNumCast(Gen& g, int depth, const ExprGenConfig& cfg) {
  const GenType from = g.NumType();
  TypedExpr child = GenTyped(g, from, depth, cfg);
  const GenType to = from == GenType::kInt ? GenType::kFloat : GenType::kInt;
  return {CastExpressionExp(std::move(child.expr),
                            to == GenType::kInt ? "INT64" : "FLOAT64"),
          to};
}

TypedExpr GenNumeric(Gen& g, int depth, const ExprGenConfig& cfg) {
  const int d = depth - 1;
  auto num_child = [&] { return GenTyped(g, g.NumType(), d, cfg); };
  auto binary = [&](BinaryOperation op) -> TypedExpr {
    auto [l, r] = GenNumPair40(g, d, cfg);
    const GenType res =
        (l.type == GenType::kFloat || r.type == GenType::kFloat ||
         op == BinaryOperation::kDivide)
            ? GenType::kFloat
            : GenType::kInt;
    return {BinaryExpressionExp(std::move(l.expr), op, std::move(r.expr)), res};
  };
  static constexpr std::array<BinaryOperation, 4> kArith = {
      BinaryOperation::kAdd, BinaryOperation::kSubtract,
      BinaryOperation::kMultiply, BinaryOperation::kDivide};
  const int choice = g.Pick(0, cfg.extended_ops ? 19 : 9);
  if (choice < 4) {
    return binary(kArith[static_cast<size_t>(choice)]);
  }
  switch (choice) {
    case 4: {
      Expression l = GenTyped(g, GenType::kInt, d, cfg).expr;
      Expression r = GenTyped(g, GenType::kInt, d, cfg).expr;
      return {BinaryExpressionExp(std::move(l), BinaryOperation::kModulo,
                                  std::move(r)),
              GenType::kInt};
    }
    case 5: {
      TypedExpr c = num_child();
      return {FunctionCallExp("abs", {std::move(c.expr)}), c.type};
    }
    case 6: {
      std::vector<Expression> args;
      GenType res = GenType::kInt;
      if (!cfg.extended_ops) {
        res = g.NumType();
        args = GenList(g, res, g.Pick(2, 3), d, cfg);
      } else {
        const int count = g.Pick(2, 3);
        args.reserve(static_cast<size_t>(count));
        for (int i = 0; i < count; ++i) {
          const GenType t = g.NumType();
          if (t == GenType::kFloat) {
            res = GenType::kFloat;
          }
          args.push_back(GenTyped(g, t, d, cfg).expr);
        }
      }
      return {
          FunctionCallExp(g.Chance(50) ? "greatest" : "least", std::move(args)),
          res};
    }
    case 7: {
      TypedExpr c = num_child();
      return {UnaryExpressionExp(std::move(c.expr), UnaryOperation::kMinus),
              c.type};
    }
    case 8: {
      if (!cfg.extended_ops) {
        const GenType elem = g.NumType();
        if (g.Chance(50)) {
          return {FunctionCallExp("coalesce",
                                  GenList(g, elem, g.Pick(2, 3), d, cfg)),
                  elem};
        }
        return GenNullIf(g, elem, d, cfg);
      }
      if (g.Chance(50)) {
        const GenType elem = g.NumType();
        return {
            FunctionCallExp("coalesce", GenList(g, elem, g.Pick(2, 3), d, cfg)),
            elem};
      }
      TypedExpr l = num_child();
      TypedExpr r = num_child();
      return {FunctionCallExp("nullif", {std::move(l.expr), std::move(r.expr)}),
              l.type};
    }
    case 9: {
      if (!cfg.extended_ops) {
        return GenNumCast(g, d, cfg);
      }
      static constexpr std::array<const char*, 3> kBit = {
          "__bit_and", "__bit_or", "__bit_xor"};
      const char* fn = g.PickFrom(kBit);
      Expression l = GenCoercedInt(g, d, cfg);
      Expression r = GenCoercedInt(g, d, cfg);
      return {FunctionCallExp(fn, {std::move(l), std::move(r)}), GenType::kInt};
    }
    case 10: {
      const char* fn = g.Chance(50) ? "__shift_left" : "__shift_right";
      Expression l = GenCoercedInt(g, d, cfg);
      Expression r = IntConst(g.Pick(-2, 70));
      return {FunctionCallExp(fn, {std::move(l), std::move(r)}), GenType::kInt};
    }
    case 11:
      return {FunctionCallExp("length",
                              {GenTyped(g, GenType::kString, d, cfg).expr}),
              GenType::kInt};
    case 12: {
      static constexpr std::array<const char*, 3> kSafe = {
          "safe_add", "safe_subtract", "safe_multiply"};
      const char* fn = g.PickFrom(kSafe);
      TypedExpr l = num_child();
      TypedExpr r = num_child();
      const GenType res =
          (l.type == GenType::kFloat || r.type == GenType::kFloat)
              ? GenType::kFloat
              : GenType::kInt;
      return {FunctionCallExp(fn, {std::move(l.expr), std::move(r.expr)}), res};
    }
    case 13: {
      static constexpr std::array<const char*, 4> kRound = {"ceil", "floor",
                                                            "round", "trunc"};
      const char* fn = g.PickFrom(kRound);
      TypedExpr c = num_child();
      if (std::string_view(fn) == "round" && g.Chance(50)) {
        return {
            FunctionCallExp(fn, {std::move(c.expr), IntConst(g.Pick(-2, 4))}),
            c.type};
      }
      return {FunctionCallExp(fn, {std::move(c.expr)}), c.type};
    }
    case 14: {
      TypedExpr c = num_child();
      return {FunctionCallExp("sign", {std::move(c.expr)}), c.type};
    }
    case 15: {
      static constexpr std::array<const char*, 8> kMath = {
          "sqrt", "cbrt", "exp", "ln", "cos", "sin", "tan", "pow"};
      const char* fn = g.PickFrom(kMath);
      if (std::string_view(fn) == "pow") {
        TypedExpr l = num_child();
        TypedExpr r = num_child();
        return {FunctionCallExp(fn, {std::move(l.expr), std::move(r.expr)}),
                GenType::kFloat};
      }
      return {FunctionCallExp(fn, {num_child().expr}), GenType::kFloat};
    }
    case 16: {
      if (g.Chance(33)) {
        Expression l = GenTyped(g, GenType::kInt, d, cfg).expr;
        Expression r = GenTyped(g, GenType::kInt, d, cfg).expr;
        return {FunctionCallExp("div", {std::move(l), std::move(r)}),
                GenType::kInt};
      }
      const char* fn = g.Chance(50) ? "safe_divide" : "ieee_divide";
      TypedExpr l = num_child();
      TypedExpr r = num_child();
      return {FunctionCallExp(fn, {std::move(l.expr), std::move(r.expr)}),
              GenType::kFloat};
    }
    case 17: {
      static constexpr std::array<const char*, 4> kStrInt = {
          "length", "char_length", "ascii", "unicode"};
      const char* fn = g.PickFrom(kStrInt);
      return {FunctionCallExp(fn, {GenTyped(g, GenType::kString, d, cfg).expr}),
              GenType::kInt};
    }
    case 18:
      return GenNumCast(g, d, cfg);
    default:
      return {UnaryExpressionExp(GenTyped(g, GenType::kInt, d, cfg).expr,
                                 UnaryOperation::kBitwiseNot),
              GenType::kInt};
  }
}

TypedExpr GenBool(Gen& g, int depth, const ExprGenConfig& cfg) {
  const int d = depth - 1;
  const int choice = g.Pick(0, cfg.extended_ops ? 12 : 11);
  switch (choice) {
    case 0:
    case 1: {
      static constexpr std::array<BinaryOperation, 8> kCmp{
          BinaryOperation::kEquals,
          BinaryOperation::kNotEquals,
          BinaryOperation::kLessThan,
          BinaryOperation::kLessThanEquals,
          BinaryOperation::kGreaterThan,
          BinaryOperation::kGreaterThanEquals,
          BinaryOperation::kIsDistinctFrom,
          BinaryOperation::kIsNotDistinctFrom};
      const BinaryOperation op =
          kCmp[static_cast<size_t>(g.Pick(0, cfg.extended_ops ? 7 : 5))];
      auto [l, r] = GenNumPair40(g, d, cfg);
      return {BinaryExpressionExp(std::move(l.expr), op, std::move(r.expr)),
              GenType::kBool};
    }
    case 2:
    case 3: {
      static constexpr std::array<BinaryOperation, 3> kLogic{
          BinaryOperation::kAnd, BinaryOperation::kOr, BinaryOperation::kXor};
      const BinaryOperation op = g.PickFrom(kLogic);
      // Sequenced for deterministic RNG consumption across compilers.
      TypedExpr l = GenTyped(g, GenType::kBool, d, cfg);
      TypedExpr r = GenTyped(g, GenType::kBool, d, cfg);
      if (cfg.extended_ops) {
        if (g.Chance(15)) {
          r = l;
        } else if (g.Chance(15)) {
          const BinaryOperation inner = op == BinaryOperation::kAnd
                                            ? BinaryOperation::kOr
                                            : BinaryOperation::kAnd;
          TypedExpr y = GenTyped(g, GenType::kBool, d, cfg);
          r = {BinaryExpressionExp(l.expr, inner, std::move(y.expr)),
               GenType::kBool};
        } else if (g.Chance(15)) {
          const GenType t = g.NumType();
          l = GenTyped(g, t, d, cfg);
          r = g.Chance(30) ? l : GenTyped(g, t, d, cfg);
        }
      }
      return {BinaryExpressionExp(std::move(l.expr), op, std::move(r.expr)),
              GenType::kBool};
    }
    case 4: {
      TypedExpr c = GenTyped(g, GenType::kBool, d, cfg);
      if (cfg.extended_ops) {
        if (g.Chance(20)) {
          c = {UnaryExpressionExp(std::move(c.expr), UnaryOperation::kNot),
               GenType::kBool};
        } else if (g.Chance(15)) {
          c = GenTyped(g, g.NumType(), d, cfg);
        }
      }
      return {UnaryExpressionExp(std::move(c.expr), UnaryOperation::kNot),
              GenType::kBool};
    }
    case 5: {
      Expression target = GenTyped(g, GenType::kString, d, cfg).expr;
      Expression pat = GenLeaf(g, GenType::kString, cfg).expr;
      const BinaryOperation op =
          g.Chance(70) ? BinaryOperation::kLike : BinaryOperation::kNotLike;
      return {BinaryExpressionExp(std::move(target), op, std::move(pat)),
              GenType::kBool};
    }
    case 6: {
      static constexpr std::array<UnaryOperation, 6> kPred{
          UnaryOperation::kIsNull,  UnaryOperation::kIsNotNull,
          UnaryOperation::kIsTrue,  UnaryOperation::kIsNotTrue,
          UnaryOperation::kIsFalse, UnaryOperation::kIsNotFalse};
      const UnaryOperation op = g.PickFrom(kPred);
      GenType ct = RandomType(g);
      if (op != UnaryOperation::kIsNull && op != UnaryOperation::kIsNotNull) {
        ct = GenType::kBool;
      }
      return {UnaryExpressionExp(GenTyped(g, ct, d, cfg).expr, op),
              GenType::kBool};
    }
    case 7: {
      GenType elem = RandomType(g);
      if (elem == GenType::kString) {
        elem = GenType::kInt;
      }
      Expression target = GenTyped(g, elem, d, cfg).expr;
      const int count = g.Pick(1, 4);
      std::vector<Expression> list;
      list.reserve(static_cast<size_t>(count));
      for (int i = 0; i < count; ++i) {
        list.push_back(g.Chance(60) ? GenTyped(g, elem, d, cfg).expr
                                    : GenLeaf(g, elem, cfg).expr);
      }
      return {InExpressionExp(std::move(target), std::move(list)),
              GenType::kBool};
    }
    case 8:
      return {FunctionCallExp("coalesce",
                              GenList(g, GenType::kBool, g.Pick(2, 3), d, cfg)),
              GenType::kBool};
    case 9:
      return GenNullIf(g, GenType::kBool, d, cfg);
    case 10:
      return GenCase(g, GenType::kBool, d, cfg);
    case 11:
    case 12: {
      if (!cfg.extended_ops) {
        return GenLeaf(g, GenType::kBool, cfg);
      }
      Expression l = GenTyped(g, GenType::kString, d, cfg).expr;
      Expression r = GenTyped(g, GenType::kString, d, cfg).expr;
      if (choice == 11) {
        const char* fn = g.Chance(50) ? "starts_with" : "ends_with";
        return {FunctionCallExp(fn, {std::move(l), std::move(r)}),
                GenType::kBool};
      }
      const BinaryOperation op =
          g.Chance(50) ? BinaryOperation::kEquals : BinaryOperation::kNotEquals;
      return {BinaryExpressionExp(std::move(l), op, std::move(r)),
              GenType::kBool};
    }
    default:
      return GenLeaf(g, GenType::kBool, cfg);
  }
}

TypedExpr GenString(Gen& g, int depth, const ExprGenConfig& cfg) {
  if (!cfg.extended_ops || depth <= 0 || g.Chance(30)) {
    return GenLeaf(g, GenType::kString, cfg);
  }
  const int d = depth - 1;
  auto unary = [&](const char* fn) -> TypedExpr {
    return {FunctionCallExp(fn, {GenTyped(g, GenType::kString, d, cfg).expr}),
            GenType::kString};
  };
  switch (g.Pick(0, 13)) {
    case 0:
      return unary("upper");
    case 1:
      return unary("lower");
    case 2:
      return unary("trim");
    case 3:
      return {FunctionCallExp(
                  "concat", GenList(g, GenType::kString, g.Pick(2, 3), d, cfg)),
              GenType::kString};
    case 4: {
      Expression s = GenTyped(g, GenType::kString, d, cfg).expr;
      Expression pos = IntConst(g.Pick(-3, 4));
      if (g.Chance(50)) {
        Expression len = IntConst(g.Pick(0, 4));
        return {FunctionCallExp("substr",
                                {std::move(s), std::move(pos), std::move(len)}),
                GenType::kString};
      }
      return {FunctionCallExp("substr", {std::move(s), std::move(pos)}),
              GenType::kString};
    }
    case 5: {
      Expression s = GenTyped(g, GenType::kString, d, cfg).expr;
      Expression from = GenLeaf(g, GenType::kString, cfg).expr;
      Expression to = GenLeaf(g, GenType::kString, cfg).expr;
      return {FunctionCallExp("replace",
                              {std::move(s), std::move(from), std::move(to)}),
              GenType::kString};
    }
    case 6:
      if (g.Chance(50)) {
        return {FunctionCallExp("coalesce", GenList(g, GenType::kString,
                                                    g.Pick(2, 3), d, cfg)),
                GenType::kString};
      }
      return GenNullIf(g, GenType::kString, d, cfg);
    case 7:
      return unary("reverse");
    case 8: {
      Expression c = GenTyped(g, GenType::kString, d, cfg).expr;
      Expression n = IntConst(g.Pick(0, 3));
      return {FunctionCallExp("repeat", {std::move(c), std::move(n)}),
              GenType::kString};
    }
    case 9:
      return unary("initcap");
    case 10: {
      Expression c = GenTyped(g, GenType::kString, d, cfg).expr;
      Expression len = IntConst(g.Pick(0, 6));
      Expression pad = ConstantValueExp(Value(std::string("*")));
      const char* fn = g.Chance(50) ? "lpad" : "rpad";
      return {
          FunctionCallExp(fn, {std::move(c), std::move(len), std::move(pad)}),
          GenType::kString};
    }
    case 11: {
      const char* fn = g.Chance(50) ? "left" : "right";
      Expression c = GenTyped(g, GenType::kString, d, cfg).expr;
      Expression len = IntConst(g.Pick(0, 4));
      return {FunctionCallExp(fn, {std::move(c), std::move(len)}),
              GenType::kString};
    }
    case 12:
      return {FunctionCallExp("chr", {IntConst(g.Pick(65, 90))}),
              GenType::kString};
    default:
      return GenCase(g, GenType::kString, d, cfg);
  }
}

TypedExpr GenTyped(Gen& g, GenType want, int depth, const ExprGenConfig& cfg) {
  if (depth <= 0 || g.Chance(30)) {
    return GenLeaf(g, want, cfg);
  }
  if (want == GenType::kBool) {
    return GenBool(g, depth, cfg);
  }
  if (want == GenType::kString) {
    return GenString(g, depth, cfg);
  }
  if (g.Chance(20)) {
    const GenType branch = g.NumType();
    const int branches = g.Pick(1, 2);
    std::vector<std::pair<Expression, Expression>> whens;
    GenType res = GenType::kInt;
    auto take_val = [&] {
      TypedExpr v = GenTyped(g, branch, depth - 1, cfg);
      if (v.type == GenType::kFloat) {
        res = GenType::kFloat;
      }
      return std::move(v.expr);
    };
    for (int i = 0; i < branches; ++i) {
      Expression val = take_val();
      whens.emplace_back(GenTyped(g, GenType::kBool, depth - 1, cfg).expr,
                         std::move(val));
    }
    Expression other = g.Chance(70) ? take_val() : nullptr;
    return {CaseExpressionExp(std::move(whens), std::move(other)), res};
  }
  TypedExpr num = GenNumeric(g, depth, cfg);
  if (num.type != want) {
    return {CastExpressionExp(std::move(num.expr),
                              want == GenType::kInt ? "INT64" : "FLOAT64"),
            want};
  }
  return num;
}

std::string QuoteString(std::string_view s, bool sql_escape = false) {
  std::string out = "'";
  out.reserve(s.size() + 2);
  for (char c : s) {
    if (sql_escape ? (c == '\\' || c == '\'') : (c == '\'')) {
      out += sql_escape ? '\\' : '\'';
    }
    out += c;
  }
  out += '\'';
  return out;
}

std::string FormatDouble(double d) {
  std::array<char, 64> buf{};
  auto [ptr, ec] = std::to_chars(buf.data(), buf.data() + buf.size(), d);
  (void)ec;
  return std::string{buf.data(), static_cast<size_t>(ptr - buf.data())};
}

std::string FormatDoubleToken(double d) {
  if (std::isnan(d)) {
    return "nan";
  }
  if (std::isinf(d)) {
    return d > 0 ? "inf" : "-inf";
  }
  return FormatDouble(d);
}

const char* NullSql(GenType type) {
  static constexpr std::array<const char*, 4> kNulls = {
      "CAST(NULL AS INT64)", "CAST(NULL AS FLOAT64)", "CAST(NULL AS BOOL)",
      "CAST(NULL AS STRING)"};
  const auto i = static_cast<size_t>(type);
  return i < kNulls.size() ? kNulls[i] : kNulls[0];
}

bool InSet(std::string_view s, std::initializer_list<std::string_view> list) {
  return std::ranges::find(list, s) != list.end();
}

}  // namespace

std::string FormatSimplifyValue(const Value& value) {
  if (value.IsNull()) {
    return "NULL";
  }
  switch (value.type) {
    case ValueType::kInt64:
      return value.IsUnsigned()
                 ? std::to_string(static_cast<uint64_t>(value.value.int_value))
                 : std::to_string(value.value.int_value);
    case ValueType::kDouble:
      return FormatDoubleToken(value.value.double_value);
    case ValueType::kVarChar:
      return QuoteString(value.value.varchar_value);
    default:
      return value.AsString();
  }
}

bool SimplifyValuesEqual(const Value& a, const Value& b) {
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
    // Preserve +0.0 vs -0.0 distinction for rewrite equivalence.
    return x == y && (x != 0.0 || std::signbit(x) == std::signbit(y));
  }
  return a == b;
}

namespace {

bool IsAllUntypedNull(const Expression& expr) {
  if (!expr) {
    return true;
  }
  switch (expr->Type()) {
    case TypeTag::kConstantValue:
      return expr->AsConstantValue().GetValue().IsNull();
    case TypeTag::kCaseExp: {
      const auto& c = expr->AsCaseExpression();
      return std::ranges::all_of(
                 c.when_clauses_,
                 [](const auto& w) { return IsAllUntypedNull(w.second); }) &&
             IsAllUntypedNull(c.else_clause_);
    }
    case TypeTag::kFunctionCallExp: {
      const auto& call = expr->AsFunctionCallExpression();
      return InSet(call.FuncName(), {"coalesce", "ifnull", "nullif"}) &&
             std::ranges::all_of(call.Args(), IsAllUntypedNull);
    }
    default:
      return false;
  }
}

struct BinaryOpInfo {
  constexpr BinaryOpInfo(BinaryOperation o, const char* sq, const char* sx,
                         bool b)
      : op(o), sql(sq), sexpr(sx), is_bool(b) {}
  BinaryOperation op;
  const char* sql;
  const char* sexpr;
  bool is_bool;
};

constexpr std::array<BinaryOpInfo, 20> kBinaryOps{{
    {BinaryOperation::kAdd, "+", "add", false},
    {BinaryOperation::kSubtract, "-", "sub", false},
    {BinaryOperation::kMultiply, "*", "mul", false},
    {BinaryOperation::kDivide, "/", "div", false},
    {BinaryOperation::kModulo, "+", "mod", false},
    {BinaryOperation::kEquals, "=", "eq", true},
    {BinaryOperation::kNotEquals, "!=", "ne", true},
    {BinaryOperation::kLessThan, "<", "lt", true},
    {BinaryOperation::kLessThanEquals, "<=", "le", true},
    {BinaryOperation::kGreaterThan, ">", "gt", true},
    {BinaryOperation::kGreaterThanEquals, ">=", "ge", true},
    {BinaryOperation::kLike, "LIKE", "like", true},
    {BinaryOperation::kNotLike, "NOT LIKE", "nlike", true},
    {BinaryOperation::kAnd, "AND", "and", true},
    {BinaryOperation::kOr, "OR", "or", true},
    {BinaryOperation::kXor, "XOR", "xor", true},
    {BinaryOperation::kShiftLeft, "<<", "shl", false},
    {BinaryOperation::kShiftRight, ">>", "shr", false},
    {BinaryOperation::kIsDistinctFrom, "IS DISTINCT FROM", "distinct", true},
    {BinaryOperation::kIsNotDistinctFrom, "IS NOT DISTINCT FROM", "notdistinct",
     true},
}};

const BinaryOpInfo& LookupBinaryOp(BinaryOperation op) {
  for (const auto& info : kBinaryOps) {
    if (info.op == op) {
      return info;
    }
  }
  return kBinaryOps[0];
}

struct UnaryOpInfo {
  constexpr UnaryOpInfo(UnaryOperation o, const char* pre, const char* suf,
                        const char* sx)
      : op(o), prefix(pre), suffix(suf), sexpr(sx) {}
  UnaryOperation op;
  const char* prefix;
  const char* suffix;
  const char* sexpr;
};

constexpr std::array<UnaryOpInfo, 9> kUnaryOps{{
    {UnaryOperation::kNot, "(NOT ", ")", "not"},
    {UnaryOperation::kMinus, "(-", ")", "neg"},
    {UnaryOperation::kBitwiseNot, "(~", ")", "bitnot"},
    {UnaryOperation::kIsNull, "(", " IS NULL)", "isnull"},
    {UnaryOperation::kIsNotNull, "(", " IS NOT NULL)", "isnotnull"},
    {UnaryOperation::kIsTrue, "(", " IS TRUE)", "istrue"},
    {UnaryOperation::kIsNotTrue, "(", " IS NOT TRUE)", "isnottrue"},
    {UnaryOperation::kIsFalse, "(", " IS FALSE)", "isfalse"},
    {UnaryOperation::kIsNotFalse, "(", " IS NOT FALSE)", "isnotfalse"},
}};

const UnaryOpInfo* LookupUnaryOp(UnaryOperation op) {
  for (const auto& info : kUnaryOps) {
    if (info.op == op) {
      return &info;
    }
  }
  return nullptr;
}

bool IsLogicOp(BinaryOperation op) {
  return op == BinaryOperation::kAnd || op == BinaryOperation::kOr ||
         op == BinaryOperation::kXor;
}

bool IsLikeOp(BinaryOperation op) {
  return op == BinaryOperation::kLike || op == BinaryOperation::kNotLike;
}

bool IsIntOnlyBinOp(BinaryOperation op) {
  return op == BinaryOperation::kModulo || op == BinaryOperation::kShiftLeft ||
         op == BinaryOperation::kShiftRight;
}

bool IsRoundFn(std::string_view n) {
  return InSet(n, {"round", "trunc", "truncate"});
}

bool IsCommonStringArgFn(std::string_view n) {
  return InSet(n, {"length", "char_length", "character_length", "byte_length",
                   "starts_with", "ends_with", "upper", "lower", "trim",
                   "ltrim", "rtrim", "reverse", "replace", "concat"});
}

constexpr std::array<std::pair<std::string_view, std::string_view>, 5>
    kBitInfix{{{"__bit_and", " & "},
               {"__bit_or", " | "},
               {"__bit_xor", " ^ "},
               {"__shift_left", " << "},
               {"__shift_right", " >> "}}};

// Re-derives the generator static type bottom-up for untyped NULLs.
GenType InferType(const Expression& expr) {
  if (!expr) {
    return GenType::kInt;
  }
  switch (expr->Type()) {
    case TypeTag::kConstantValue: {
      const Value& v = expr->AsConstantValue().GetValue();
      if (v.IsNull()) {
        return GenType::kInt;
      }
      return v.type == ValueType::kDouble    ? GenType::kFloat
             : v.type == ValueType::kVarChar ? GenType::kString
                                             : GenType::kInt;
    }
    case TypeTag::kBinaryExp: {
      const auto& bin = expr->AsBinaryExpression();
      if (LookupBinaryOp(bin.Op()).is_bool) {
        return GenType::kBool;
      }
      if (IsIntOnlyBinOp(bin.Op())) {
        return GenType::kInt;
      }
      if (bin.Op() == BinaryOperation::kDivide) {
        return GenType::kFloat;
      }
      return (InferType(bin.Left()) == GenType::kFloat ||
              InferType(bin.Right()) == GenType::kFloat)
                 ? GenType::kFloat
                 : GenType::kInt;
    }
    case TypeTag::kUnaryExp: {
      const auto& u = expr->AsUnaryExpression();
      // Bitwise NOT can only yield integers. A dead arm may contain
      // an invalid floating operand. Propagating its type would cast a
      // sibling NULL to FLOAT64 and change the enclosing CASE result.
      if (u.Op() == UnaryOperation::kBitwiseNot) return GenType::kInt;
      return u.Op() == UnaryOperation::kMinus ? InferType(u.Child())
                                              : GenType::kBool;
    }
    case TypeTag::kCaseExp: {
      const auto& c = expr->AsCaseExpression();
      std::optional<GenType> res;
      auto consider = [&](const Expression& b) {
        if (!b || IsAllUntypedNull(b)) {
          return;
        }
        const GenType t = InferType(b);
        if (!res.has_value()) {
          res = t;
        } else if (t == GenType::kFloat || *res == GenType::kFloat) {
          res = GenType::kFloat;
        } else if (t == GenType::kBool || *res == GenType::kBool) {
          res = GenType::kBool;
        }
      };
      for (const auto& w : c.when_clauses_) {
        consider(w.second);
      }
      consider(c.else_clause_);
      return res.value_or(GenType::kInt);
    }
    case TypeTag::kInExp:
      return GenType::kBool;
    case TypeTag::kFunctionCallExp: {
      const auto& call = expr->AsFunctionCallExpression();
      const std::string_view name = call.FuncName();
      const auto& args = call.Args();
      if (InSet(name,
                {"upper",   "lower", "concat",    "substr",  "substring",
                 "trim",    "ltrim", "rtrim",     "replace", "repeat",
                 "reverse", "chr",   "initcap",   "lpad",    "rpad",
                 "left",    "right", "translate", "soundex", "normalize"})) {
        return GenType::kString;
      }
      if (name == "starts_with" || name == "ends_with") {
        return GenType::kBool;
      }
      if (InSet(name,
                {"pow",     "power",       "sqrt",        "cbrt", "ln",
                 "log",     "log10",       "exp",         "cos",  "sin",
                 "tan",     "acos",        "asin",        "atan", "atan2",
                 "cosh",    "sinh",        "tanh",        "pi",   "radians",
                 "degrees", "ieee_divide", "safe_divide", "csc",  "sec",
                 "cot",     "sech",        "csch",        "coth"})) {
        return GenType::kFloat;
      }
      auto any_float = [&] {
        return std::ranges::any_of(args, [](const Expression& a) {
          return InferType(a) == GenType::kFloat;
        });
      };
      if (name == "greatest" || name == "least") {
        return any_float()    ? GenType::kFloat
               : args.empty() ? GenType::kInt
                              : InferType(args.front());
      }
      if (InSet(name, {"safe_add", "safe_subtract", "safe_multiply", "mod"})) {
        return any_float() ? GenType::kFloat : GenType::kInt;
      }
      if (InSet(name, {"abs", "round", "trunc", "truncate", "ceil", "ceiling",
                       "floor", "sign"})) {
        return args.empty() ? GenType::kInt : InferType(args.front());
      }
      if (name == "nullif") {
        for (size_t i = 0; i < std::min<size_t>(2, args.size()); ++i) {
          if (!IsAllUntypedNull(args[i])) {
            return InferType(args[i]);
          }
        }
        return GenType::kInt;
      }
      if (name == "ifnull" || name == "coalesce") {
        std::optional<GenType> first;
        for (const auto& arg : args) {
          if (!arg || IsAllUntypedNull(arg)) {
            continue;
          }
          const GenType t = InferType(arg);
          if (t == GenType::kFloat) {
            return GenType::kFloat;
          }
          if (!first.has_value()) {
            first = t;
          }
        }
        return first.value_or(GenType::kInt);
      }
      return GenType::kInt;
    }
    case TypeTag::kCastExp: {
      const std::string_view t = expr->AsCastExpression().TargetTypeName();
      if (InSet(t, {"FLOAT64", "DOUBLE", "FLOAT"})) {
        return GenType::kFloat;
      }
      if (t == "BOOL" || t == "BOOLEAN") {
        return GenType::kBool;
      }
      if (InSet(t, {"STRING", "VARCHAR", "TEXT"})) {
        return GenType::kString;
      }
      return GenType::kInt;
    }
    default:
      return GenType::kInt;
  }
}

GenType UnaryChildType(const UnaryExpression& u) {
  switch (u.Op()) {
    case UnaryOperation::kMinus:
    case UnaryOperation::kBitwiseNot:
    case UnaryOperation::kIsNull:
    case UnaryOperation::kIsNotNull:
      return InferType(u.Child());
    default:
      return GenType::kBool;
  }
}

std::string ConstantSql(const Value& v, GenType type) {
  if (v.IsNull()) {
    return NullSql(type);
  }
  if (type == GenType::kBool && v.type == ValueType::kInt64 &&
      !v.IsUnsigned() && (v.value.int_value == 0 || v.value.int_value == 1)) {
    return v.value.int_value != 0 ? "TRUE" : "FALSE";
  }
  if (v.type == ValueType::kInt64) {
    if (v.IsUnsigned()) {
      return "CAST(" +
             std::to_string(static_cast<uint64_t>(v.value.int_value)) +
             " AS UINT64)";
    }
    return v.value.int_value == kInt64Min ? "(-9223372036854775807 - 1)"
                                          : std::to_string(v.value.int_value);
  }
  if (v.type == ValueType::kDouble) {
    const double d = v.value.double_value;
    if (std::isnan(d)) {
      return "CAST('NaN' AS FLOAT64)";
    }
    if (std::isinf(d)) {
      return d > 0 ? "CAST('Infinity' AS FLOAT64)"
                   : "-CAST('Infinity' AS FLOAT64)";
    }
    std::string text = FormatDouble(d);
    if (text.find_first_of(".eEnN") == std::string::npos) {
      text += ".0";
    }
    return text;
  }
  if (v.type == ValueType::kVarChar) {
    std::string text = QuoteString(v.value.varchar_value, /*sql_escape=*/true);
    const std::string_view col = CollationName(CollationOf(v));
    return col.empty() ? text
                       : "COLLATE(" + text + ", '" + std::string(col) + "')";
  }
  return std::to_string(v.value.int_value);
}

std::string Upper(std::string s) {
  for (char& c : s) {
    c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
  }
  return s;
}

std::string SerializeSql(const Expression& expr, GenType type) {
  if (!expr) {
    return NullSql(type);
  }
  auto join_args = [](std::string_view head,
                      const std::vector<Expression>& args, auto type_of) {
    std::string out(head);
    out += '(';
    for (size_t i = 0; i < args.size(); ++i) {
      if (i != 0) {
        out += ", ";
      }
      out += SerializeSql(args[i], type_of(i));
    }
    return out + ')';
  };
  switch (expr->Type()) {
    case TypeTag::kConstantValue:
      return ConstantSql(expr->AsConstantValue().GetValue(), type);
    case TypeTag::kBinaryExp: {
      const auto& bin = expr->AsBinaryExpression();
      const BinaryOperation op = bin.Op();
      if (op == BinaryOperation::kModulo) {
        return "MOD(" + SerializeSql(bin.Left(), GenType::kInt) + ", " +
               SerializeSql(bin.Right(), GenType::kInt) + ")";
      }
      GenType lt = GenType::kInt;
      GenType rt = GenType::kInt;
      if (op == BinaryOperation::kIsDistinctFrom ||
          op == BinaryOperation::kIsNotDistinctFrom) {
        lt = InferType(bin.Left());
        rt = InferType(bin.Right());
      } else if (!IsIntOnlyBinOp(op)) {
        GenType elem = GenType::kInt;
        if (IsLogicOp(op)) {
          elem = GenType::kBool;
        } else if (IsLikeOp(op)) {
          elem = GenType::kString;
        } else if (LookupBinaryOp(op).is_bool) {
          const GenType il = InferType(bin.Left());
          elem = il != GenType::kInt ? il : InferType(bin.Right());
        } else {
          elem = InferType(expr);
        }
        lt = rt = elem;
      }
      return "(" + SerializeSql(bin.Left(), lt) + " " + LookupBinaryOp(op).sql +
             " " + SerializeSql(bin.Right(), rt) + ")";
    }
    case TypeTag::kUnaryExp: {
      const auto& u = expr->AsUnaryExpression();
      const std::string cs = SerializeSql(u.Child(), UnaryChildType(u));
      const UnaryOpInfo* info = LookupUnaryOp(u.Op());
      return info != nullptr ? std::string(info->prefix) + cs + info->suffix
                             : cs;
    }
    case TypeTag::kCaseExp: {
      const auto& c = expr->AsCaseExpression();
      const GenType branch =
          (IsAllUntypedNull(expr) && type == GenType::kString)
              ? type
              : InferType(expr);
      std::string out = "(CASE";
      for (const auto& [cond, value] : c.when_clauses_) {
        out += " WHEN " + SerializeSql(cond, GenType::kBool) + " THEN " +
               SerializeSql(value, branch);
      }
      if (c.else_clause_) {
        out += " ELSE " + SerializeSql(c.else_clause_, branch);
      }
      return out + " END)";
    }
    case TypeTag::kInExp: {
      const auto& in = expr->AsInExpression();
      const GenType elem = InferType(in.child_);
      return "(" + SerializeSql(in.child_, elem) + " " +
             join_args("IN ", in.list_, [elem](size_t) { return elem; }) + ")";
    }
    case TypeTag::kFunctionCallExp: {
      const auto& call = expr->AsFunctionCallExpression();
      const std::string& fname = call.FuncName();
      const auto& args = call.Args();
      if (args.size() == 2) {
        for (const auto& [fn, sym] : kBitInfix) {
          if (fname == fn) {
            return "(" + SerializeSql(args[0], GenType::kInt) +
                   std::string(sym) + SerializeSql(args[1], GenType::kInt) +
                   ")";
          }
        }
      }
      if ((fname == "substr" || fname == "substring") && args.size() >= 2) {
        return join_args("SUBSTR", args, [](size_t i) {
          return i == 0 ? GenType::kString : GenType::kInt;
        });
      }
      if (IsCommonStringArgFn(fname) ||
          InSet(fname, {"ascii", "unicode", "strpos", "instr"})) {
        return join_args(Upper(fname), args,
                         [](size_t) { return GenType::kString; });
      }
      const GenType elem = (IsAllUntypedNull(expr) && type == GenType::kString)
                               ? type
                               : InferType(expr);
      return join_args(Upper(fname), args, [&](size_t i) {
        return (fname == "chr" || (IsRoundFn(fname) && i == 1)) ? GenType::kInt
                                                                : elem;
      });
    }
    case TypeTag::kCastExp: {
      const auto& cast = expr->AsCastExpression();
      const std::string& target = cast.TargetTypeName();
      const GenType child = (target == "FLOAT64" || target == "INT64")
                                ? InferType(cast.Child())
                                : GenType::kInt;
      return "(CAST(" + SerializeSql(cast.Child(), child) + " AS " + target +
             "))";
    }
    default:
      return NullSql(type);
  }
}

std::string ConstantSExpr(const Value& v, GenType type) {
  if (v.IsNull()) {
    static constexpr std::array<const char*, 4> kNulls = {
        "(n int)", "(n float)", "(n bool)", "(n string)"};
    const auto i = static_cast<size_t>(type);
    return i < kNulls.size() ? kNulls[i] : kNulls[0];
  }
  if (v.type == ValueType::kInt64) {
    if (type == GenType::kBool) {
      return v.value.int_value != 0 ? "(b true)" : "(b false)";
    }
    return "(i " + std::to_string(v.value.int_value) + ")";
  }
  if (v.type == ValueType::kDouble) {
    return "(f " + FormatDoubleToken(v.value.double_value) + ")";
  }
  if (v.type == ValueType::kVarChar) {
    return "(s " + QuoteString(v.value.varchar_value) + ")";
  }
  return "(n int)";
}

std::string SerializeSExpr(const Expression& expr, GenType type) {
  if (!expr) {
    return "(n int)";
  }
  switch (expr->Type()) {
    case TypeTag::kConstantValue:
      return ConstantSExpr(expr->AsConstantValue().GetValue(), type);
    case TypeTag::kBinaryExp: {
      const auto& bin = expr->AsBinaryExpression();
      const BinaryOperation op = bin.Op();
      GenType lt = InferType(bin.Left());
      GenType rt = InferType(bin.Right());
      if (IsLogicOp(op)) {
        lt = rt = GenType::kBool;
      } else if (IsLikeOp(op)) {
        lt = rt = GenType::kString;
      } else if (IsIntOnlyBinOp(op)) {
        lt = rt = GenType::kInt;
      }
      return std::string("(") + LookupBinaryOp(op).sexpr + " " +
             SerializeSExpr(bin.Left(), lt) + " " +
             SerializeSExpr(bin.Right(), rt) + ")";
    }
    case TypeTag::kUnaryExp: {
      const auto& u = expr->AsUnaryExpression();
      const UnaryOpInfo* info = LookupUnaryOp(u.Op());
      return std::string("(") + (info != nullptr ? info->sexpr : "not") + " " +
             SerializeSExpr(u.Child(), UnaryChildType(u)) + ")";
    }
    case TypeTag::kCaseExp: {
      const auto& c = expr->AsCaseExpression();
      const GenType branch = InferType(expr);
      std::string out = "(case";
      for (const auto& [cond, value] : c.when_clauses_) {
        out += " (" + SerializeSExpr(cond, GenType::kBool) + " " +
               SerializeSExpr(value, branch) + ")";
      }
      out += " ";
      out +=
          c.else_clause_ ? SerializeSExpr(c.else_clause_, branch) : "(n int)";
      return out + ")";
    }
    case TypeTag::kInExp: {
      const auto& in = expr->AsInExpression();
      const GenType elem = InferType(in.child_);
      std::string out = "(in " + SerializeSExpr(in.child_, elem);
      for (const Expression& item : in.list_) {
        out += " " + SerializeSExpr(item, elem);
      }
      return out + ")";
    }
    case TypeTag::kFunctionCallExp: {
      const auto& call = expr->AsFunctionCallExpression();
      const std::string& fname = call.FuncName();
      // Distinguish function DIV/MOD from binary / and % tokens.
      std::string out =
          "(" + ((fname == "div" || fname == "mod") ? "f" + fname : fname);
      const bool is_bit = std::ranges::any_of(
          kBitInfix, [&](const auto& p) { return p.first == fname; });
      const bool is_substr = fname == "substr" || fname == "substring";
      const bool is_str = IsCommonStringArgFn(fname);
      const GenType elem =
          (is_bit || is_substr || is_str) ? GenType::kInt : InferType(expr);
      for (size_t i = 0; i < call.Args().size(); ++i) {
        const GenType at = is_bit ? GenType::kInt
                           : is_substr
                               ? (i == 0 ? GenType::kString : GenType::kInt)
                           : is_str                       ? GenType::kString
                           : (IsRoundFn(fname) && i == 1) ? GenType::kInt
                                                          : elem;
        out += " " + SerializeSExpr(call.Args()[i], at);
      }
      return out + ")";
    }
    case TypeTag::kCastExp: {
      const auto& cast = expr->AsCastExpression();
      const std::string& t = cast.TargetTypeName();
      const char* tag = t == "FLOAT64"  ? "cast-float"
                        : t == "BOOL"   ? "cast-bool"
                        : t == "STRING" ? "cast-string"
                                        : "cast-int";
      return std::string("(") + tag + " " +
             SerializeSExpr(cast.Child(), InferType(cast.Child())) + ")";
    }
    default:
      return "(n int)";
  }
}

struct EvalOutcome {
  bool threw = false;
  std::string error;
  Value value;
};

EvalOutcome EvaluateTree(const Expression& expr) {
  EvalOutcome outcome;
  try {
    // TryEvaluate (not the throwing Evaluate) so a failed Status keeps its
    // code: ToString(Status) is "Code: message", which is what makes the
    // throw-detail comparison below catch code-only swaps (P558 family).
    StatusOr<Value> result = expr->TryEvaluate(Row(), Schema());
    if (result.HasValue()) {
      outcome.value = result.MoveValue();
    } else {
      outcome.threw = true;
      outcome.error = std::string(ToString(result.GetStatus()));
    }
  } catch (const std::exception& error) {
    outcome.threw = true;
    outcome.error = error.what();
  } catch (...) {
    outcome.threw = true;
    outcome.error = "unknown exception";
  }
  return outcome;
}

}  // namespace

std::string ToSimplifySql(const Expression& expr) {
  return SerializeSql(expr, InferType(expr));
}

std::string ToSimplifySExpr(const Expression& expr) {
  return SerializeSExpr(expr, InferType(expr));
}

GeneratedExpr GenerateSimplifyExpr(std::mt19937& rng,
                                   const ExprGenConfig& config) {
  Gen g(rng);
  ExprGenConfig bounded = config;
  bounded.max_depth = std::clamp(bounded.max_depth, 1, 6);
  TypedExpr typed = GenTyped(g, RandomType(g), bounded.max_depth, bounded);
  GeneratedExpr out;
  out.expr = std::move(typed.expr);
  GenType inferred = InferType(out.expr);
  out.sql = SerializeSql(out.expr, inferred);
  out.sexpr = SerializeSExpr(out.expr, inferred);
  return out;
}

std::string CheckSimplifyEquivalence(const Expression& expr) {
  if (!expr) {
    return "null expression";
  }
  const EvalOutcome original = EvaluateTree(expr);
  Expression rewritten;
  try {
    ExpressionRuleSet rules = ExpressionRuleSet::Default();
    rules.Remove("inner_join_not_null_inference");
    rewritten = ExpressionRewriter(rules).Rewrite(expr);
    rewritten = RewriteTypedArithmetic(rewritten, Schema());
  } catch (const std::exception& error) {
    return std::string("rewriter threw: ") + error.what() +
           "\noriginal: " + expr->ToString();
  } catch (...) {
    return "rewriter threw an unknown exception\noriginal: " + expr->ToString();
  }
  const EvalOutcome simplified = EvaluateTree(rewritten);
  // Integer overflow has two canonical domains (operator vs function-style);
  // legal folds such as `x * -1 -> -x` move between them.
  auto norm_err = [](std::string_view e) -> std::string_view {
    return e.find("integer overflow") != std::string_view::npos
               ? std::string_view("integer overflow")
               : e;
  };
  auto fmt_outcome = [](const EvalOutcome& o) {
    return o.threw ? "threw: " + o.error
                   : "value: " + FormatSimplifyValue(o.value);
  };
  const char* kind = nullptr;
  if (original.threw && simplified.threw) {
    if (norm_err(original.error) != norm_err(simplified.error)) {
      kind = "throw-detail mismatch";
    }
  } else if (original.threw != simplified.threw) {
    kind = "throw mismatch";
  } else if (!SimplifyValuesEqual(original.value, simplified.value)) {
    kind = "value mismatch";
  }
  if (kind == nullptr) {
    return "";
  }
  return std::string(kind) + "\noriginal: " + expr->ToString() +
         "\nrewritten: " + rewritten->ToString() + "\noriginal " +
         fmt_outcome(original) + "\nrewritten " + fmt_outcome(simplified) +
         "\nsql: SELECT " + ToSimplifySql(expr) +
         "\nsexpr: " + ToSimplifySExpr(expr);
}

Expression ShrinkSimplifyCounterexample(const Expression& expr) {
  if (!expr || CheckSimplifyEquivalence(expr).empty()) {
    return expr;
  }
  // Typed-neutral replacements ordered from most to least destructive.
  const std::vector<Expression> kReplacements = {
      ConstantValueExp(Value()),
      ConstantValueExp(Value(int64_t{0})),
      ConstantValueExp(Value(int64_t{1})),
      ConstantValueExp(Value(true)),
      ConstantValueExp(Value(0.0)),
      ConstantValueExp(Value(std::string("")))};
  // `install` rebuilds the whole counterexample around a candidate subtree,
  // so replacement checks run IN CONTEXT: a bare constant is never a
  // counterexample by itself, but swapped into its parent it can preserve
  // the mismatch while strictly shrinking the tree.
  const std::function<Expression(const Expression&)> install_self =
      [](const Expression& candidate) { return candidate; };
  std::function<Expression(const Expression&,
                           const std::function<Expression(const Expression&)>&)>
      shrink = [&](const Expression& node,
                   const std::function<Expression(const Expression&)>& install)
      -> Expression {
    if (!node) {
      return node;
    }
    for (const Expression& replacement : kReplacements) {
      if (!CheckSimplifyEquivalence(install(replacement)).empty()) {
        // A replacement that preserves the mismatch is strictly smaller.
        return replacement;
      }
    }
    std::vector<Expression> children = ExpressionChildren(node);
    bool changed = false;
    for (size_t index = 0; index < children.size(); ++index) {
      const Expression original = children[index];
      auto install_child = [&](const Expression& shrunk_child) {
        std::vector<Expression> rebuilt = children;
        rebuilt[index] = shrunk_child;
        return install(WithExpressionChildren(node, rebuilt));
      };
      Expression shrunk = shrink(original, install_child);
      if (shrunk != original) {
        children[index] = std::move(shrunk);
        changed = true;
      }
    }
    if (!changed) {
      return node;
    }
    Expression candidate = WithExpressionChildren(node, children);
    if (!CheckSimplifyEquivalence(install(candidate)).empty()) {
      return candidate;
    }
    return node;
  };
  Expression current = expr;
  for (int i = 0; i < 8; ++i) {
    Expression next = shrink(current, install_self);
    if (next == current) {
      break;
    }
    current = std::move(next);
  }
  return current;
}

}  // namespace tinylamb
