/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPR_SIMPLIFY_ORACLE_HPP
#define TINYLAMB_EXPR_SIMPLIFY_ORACLE_HPP

#include <cstdint>
#include <random>
#include <string>

#include "expression/expression.hpp"

namespace tinylamb {

// Seeded random scalar-expression generator and rewrite-equivalence oracle.

struct ExprGenConfig {
  int max_depth = 4;
  int null_percent = 15;
  // Kept false by default to preserve deterministic RNG replay of pinned tests.
  bool extended_ops = false;
};

struct GeneratedExpr {
  Expression expr;
  std::string sql;
  std::string sexpr;
};

GeneratedExpr GenerateSimplifyExpr(std::mt19937& rng,
                                   const ExprGenConfig& config = {});
std::string ToSimplifySql(const Expression& expr);
std::string ToSimplifySExpr(const Expression& expr);
std::string CheckSimplifyEquivalence(const Expression& expr);

// Bit-level oracle equality (P561: distinguishes +0.0 from -0.0).
[[nodiscard]] bool SimplifyValuesEqual(const Value& a, const Value& b);
std::string FormatSimplifyValue(const Value& value);
Expression ShrinkSimplifyCounterexample(const Expression& expr);

}  // namespace tinylamb

#endif  // TINYLAMB_EXPR_SIMPLIFY_ORACLE_HPP
