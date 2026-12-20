/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_DISJUNCTIVE_JOIN_BRANCHES_HPP
#define TINYLAMB_EXECUTOR_DETAIL_DISJUNCTIVE_JOIN_BRANCHES_HPP

#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/platform/process.hpp"
#include "common/value_type.hpp"
#include "expression/binary_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "type/collation.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb::relational_detail {

// Lean proofs:
//   - lean/TinylambOpt/Execution/OuterOrBranches.lean (outer_or_branches_sound)
//   - lean/TinylambOpt/Execution/CrossTableDisjunctiveBranchMask.lean
//     (sound)
// Splits `ON p OR q` (up to 4 error-free disjunctive equi-branches) into
// exclusive branch-by-branch hash lookups. A right row emits in branch i iff
// IS_TRUE(d_i) AND NOT IS_TRUE(d_j) for all j < i (preserving
// `p = UNKNOWN, q = TRUE` under three-valued logic) and LEFT JOIN pads left
// rows with zero matches across all branches.
inline constexpr size_t kMaxDisjunctiveJoinBranches = 4;

struct DisjunctiveJoinBranchSpec {
  Expression expr;
  size_t left_col{0};
  size_t right_col{0};
  ValueType key_type{ValueType::kNull};
  bool is_unsigned{false};
};

namespace disjunctive_detail {

inline void CollectOrDisjuncts(const Expression& expr,
                               std::vector<Expression>* out) {
  if (expr && expr->Type() == TypeTag::kBinaryExp &&
      expr->AsBinaryExpression().Op() == BinaryOperation::kOr) {
    CollectOrDisjuncts(expr->AsBinaryExpression().Left(), out);
    CollectOrDisjuncts(expr->AsBinaryExpression().Right(), out);
    return;
  }
  if (expr) {
    out->push_back(expr);
  }
}

struct ScalarLeafType {
  bool valid{false};
  bool is_null_literal{false};
  ValueType type{ValueType::kNull};
  bool is_unsigned{false};
};

inline bool IsSupportedScalarType(ValueType t) noexcept {
  return t == ValueType::kInt64 || t == ValueType::kDate ||
         t == ValueType::kDouble || t == ValueType::kVarChar;
}

inline ScalarLeafType InspectScalarLeaf(const Expression& expr,
                                        const Schema& combined_schema) {
  if (!expr) {
    return {};
  }
  if (expr->Type() == TypeTag::kColumnValue) {
    const int off =
        combined_schema.Offset(expr->AsColumnValue().GetColumnName());
    if (off < 0 || std::cmp_greater_equal(off, combined_schema.ColumnCount())) {
      return {};
    }
    const Column& col = combined_schema.GetColumn(static_cast<size_t>(off));
    if (col.IsInterval() || !IsSupportedScalarType(col.Type())) {
      return {};
    }
    return {.valid = true,
            .is_null_literal = false,
            .type = col.Type(),
            .is_unsigned = col.IsUnsigned()};
  }
  if (expr->Type() == TypeTag::kConstantValue &&
      dynamic_cast<const ParameterSlot*>(expr.get()) == nullptr) {
    const Value& v = expr->AsConstantValue().GetValue();
    if (v.IsNull()) {
      return {.valid = true,
              .is_null_literal = true,
              .type = ValueType::kNull,
              .is_unsigned = false};
    }
    if (v.IsCaseInsensitive() || v.IsInterval() ||
        !IsSupportedScalarType(v.type)) {
      return {};
    }
    return {.valid = true,
            .is_null_literal = false,
            .type = v.type,
            .is_unsigned = v.IsUnsigned()};
  }
  return {};
}

inline bool IsErrorFreeJoinExpr(const Expression& expr,
                                const Schema& combined_schema) {
  if (!expr || CollationOfExpression(expr) == Collation::kCaseInsensitive) {
    return false;
  }
  switch (expr->Type()) {
    case TypeTag::kColumnValue:
    case TypeTag::kConstantValue: {
      const ScalarLeafType leaf = InspectScalarLeaf(expr, combined_schema);
      return leaf.valid;
    }
    case TypeTag::kUnaryExp: {
      const auto& u = expr->AsUnaryExpression();
      if (u.Op() == UnaryOperation::kIsNull ||
          u.Op() == UnaryOperation::kIsNotNull) {
        return InspectScalarLeaf(u.Child(), combined_schema).valid;
      }
      if (u.Op() == UnaryOperation::kNot) {
        return IsErrorFreeJoinExpr(u.Child(), combined_schema);
      }
      return false;
    }
    case TypeTag::kBinaryExp: {
      const auto& bin = expr->AsBinaryExpression();
      switch (bin.Op()) {
        case BinaryOperation::kAnd:
        case BinaryOperation::kOr:
        case BinaryOperation::kXor:
          return IsErrorFreeJoinExpr(bin.Left(), combined_schema) &&
                 IsErrorFreeJoinExpr(bin.Right(), combined_schema);
        case BinaryOperation::kEquals:
        case BinaryOperation::kNotEquals:
        case BinaryOperation::kLessThan:
        case BinaryOperation::kLessThanEquals:
        case BinaryOperation::kGreaterThan:
        case BinaryOperation::kGreaterThanEquals:
        case BinaryOperation::kIsDistinctFrom:
        case BinaryOperation::kIsNotDistinctFrom: {
          if (CollationOfExpression(bin.Left()) ==
                  Collation::kCaseInsensitive ||
              CollationOfExpression(bin.Right()) ==
                  Collation::kCaseInsensitive) {
            return false;
          }
          const ScalarLeafType lhs =
              InspectScalarLeaf(bin.Left(), combined_schema);
          const ScalarLeafType rhs =
              InspectScalarLeaf(bin.Right(), combined_schema);
          return lhs.valid && rhs.valid &&
                 (lhs.is_null_literal || rhs.is_null_literal ||
                  (lhs.type == rhs.type && lhs.is_unsigned == rhs.is_unsigned));
        }
        default:
          return false;
      }
    }
    default:
      return false;
  }
}

inline bool PlainHashableVarChar(const Value& v) noexcept {
  if (v.IsCaseInsensitive() || v.IsInterval()) {
    return false;
  }
  const std::string_view s = v.value.varchar_value;
  // Timestamp equality trims whitespace and compares instants. Different
  // spellings of the same instant must go through the scalar comparison.
  if (s.find_first_of(" \t\r\n\v\f") != std::string_view::npos ||
      (s.size() >= 19 && s[4] == '-' && s[7] == '-' &&
       (s[10] == 'T' || s[10] == 't'))) {
    return false;
  }
  return !s.starts_with('{');
}

}  // namespace disjunctive_detail

inline bool DisjunctiveOrBranchesDisabled() noexcept {
  return ::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_OUTER_OR_BRANCHES");
}

inline std::optional<std::vector<DisjunctiveJoinBranchSpec>>
ExtractDisjunctiveJoinBranches(const Expression& predicate,
                               const Schema& left_schema,
                               const Schema& right_schema,
                               const Schema& combined_schema) {
  if (!predicate || DisjunctiveOrBranchesDisabled()) {
    return std::nullopt;
  }
  std::vector<Expression> disjuncts;
  disjunctive_detail::CollectOrDisjuncts(predicate, &disjuncts);
  if (disjuncts.size() < 2 || disjuncts.size() > kMaxDisjunctiveJoinBranches) {
    return std::nullopt;
  }
  const size_t left_width = left_schema.ColumnCount();
  std::vector<DisjunctiveJoinBranchSpec> branches;
  branches.reserve(disjuncts.size());

  for (const Expression& d : disjuncts) {
    if (!disjunctive_detail::IsErrorFreeJoinExpr(d, combined_schema)) {
      return std::nullopt;
    }
    std::optional<DisjunctiveJoinBranchSpec> matched_spec;
    const auto try_pair = [&](int l, int cl, int r, int cr, size_t* lo,
                              size_t* ro) {
      if (l >= 0 && std::cmp_less(l, left_width) && cl == l && r >= 0 &&
          static_cast<size_t>(cr) == left_width + static_cast<size_t>(r)) {
        *lo = static_cast<size_t>(l);
        *ro = static_cast<size_t>(r);
        return true;
      }
      return false;
    };
    for (const Expression& conj : SplitConjuncts(d)) {
      if (!conj || conj->Type() != TypeTag::kBinaryExp) {
        continue;
      }
      const auto& bin = conj->AsBinaryExpression();
      if (bin.Op() != BinaryOperation::kEquals || !bin.Left() || !bin.Right() ||
          bin.Left()->Type() != TypeTag::kColumnValue ||
          bin.Right()->Type() != TypeTag::kColumnValue ||
          CollationOfExpression(conj) == Collation::kCaseInsensitive ||
          CollationOfExpression(bin.Left()) == Collation::kCaseInsensitive ||
          CollationOfExpression(bin.Right()) == Collation::kCaseInsensitive) {
        continue;
      }
      const ColumnName& cn1 = bin.Left()->AsColumnValue().GetColumnName();
      const ColumnName& cn2 = bin.Right()->AsColumnValue().GetColumnName();
      const int c1 = combined_schema.Offset(cn1);
      const int c2 = combined_schema.Offset(cn2);
      if (c1 < 0 || c2 < 0) {
        continue;
      }
      size_t ls = 0, rs = 0;
      if (!try_pair(left_schema.Offset(cn1), c1, right_schema.Offset(cn2), c2,
                    &ls, &rs) &&
          !try_pair(left_schema.Offset(cn2), c2, right_schema.Offset(cn1), c1,
                    &ls, &rs)) {
        continue;
      }
      const Column& lc = left_schema.GetColumn(ls);
      const Column& rc = right_schema.GetColumn(rs);
      if (lc.Type() != rc.Type() || lc.IsUnsigned() != rc.IsUnsigned() ||
          lc.IsInterval() || rc.IsInterval() ||
          (lc.Type() != ValueType::kInt64 && lc.Type() != ValueType::kDate &&
           lc.Type() != ValueType::kVarChar)) {
        continue;
      }
      matched_spec = DisjunctiveJoinBranchSpec{
          .expr = d,
          .left_col = ls,
          .right_col = rs,
          .key_type = lc.Type(),
          .is_unsigned = lc.IsUnsigned(),
      };
      break;
    }
    if (!matched_spec.has_value()) {
      return std::nullopt;
    }
    branches.push_back(std::move(*matched_spec));
  }
  return branches;
}

class DisjunctiveBranchBuckets {
 public:
  explicit DisjunctiveBranchBuckets(DisjunctiveJoinBranchSpec spec)
      : spec_(std::move(spec)) {}

  // Right rows MUST stay pinned in memory while `str_buckets_` holds
  // string_views referencing right VARCHAR cells.
  [[nodiscard]] bool AddRightRow(uint32_t right_idx, const Row& row) {
    bool is_null = false;
    const Value* v = ExtractHashableKey(row, spec_.right_col, &is_null);
    if (v == nullptr) {
      return is_null;
    }
    if (spec_.key_type == ValueType::kVarChar) {
      str_buckets_[v->value.varchar_value].push_back(right_idx);
    } else {
      int_buckets_[v->value.int_value].push_back(right_idx);
    }
    return true;
  }

  void Reserve(size_t right_count) {
    if (spec_.key_type == ValueType::kVarChar) {
      str_buckets_.reserve(right_count);
    } else {
      int_buckets_.reserve(right_count);
    }
  }

  // Returns `true` if indexed lookup answered conclusively (`*out` may be
  // empty for NULL/unmatched); `false` if linear fallback is needed.
  [[nodiscard]] bool Probe(const Row& left_row,
                           std::span<const uint32_t>* out) const noexcept {
    *out = {};
    bool is_null = false;
    const Value* v = ExtractHashableKey(left_row, spec_.left_col, &is_null);
    if (v == nullptr) {
      return is_null;
    }
    if (spec_.key_type == ValueType::kVarChar) {
      const auto it = str_buckets_.find(v->value.varchar_value);
      if (it != str_buckets_.end()) {
        *out = it->second;
      }
      return true;
    }
    const auto it = int_buckets_.find(v->value.int_value);
    if (it != int_buckets_.end()) {
      *out = it->second;
    }
    return true;
  }

  [[nodiscard]] const DisjunctiveJoinBranchSpec& Spec() const noexcept {
    return spec_;
  }

 private:
  [[nodiscard]] const Value* ExtractHashableKey(const Row& row, size_t col,
                                                bool* is_null) const noexcept {
    if (col >= row.values_.size()) {
      return nullptr;
    }
    const Value& v = row[col];
    if (v.IsNull()) {
      *is_null = true;
      return nullptr;
    }
    if (v.type != spec_.key_type || v.IsUnsigned() != spec_.is_unsigned ||
        v.IsCaseInsensitive() || v.IsInterval()) {
      return nullptr;
    }
    if (spec_.key_type == ValueType::kVarChar &&
        !disjunctive_detail::PlainHashableVarChar(v)) {
      return nullptr;
    }
    return &v;
  }
  DisjunctiveJoinBranchSpec spec_;
  std::unordered_map<int64_t, std::vector<uint32_t>> int_buckets_;
  std::unordered_map<std::string_view, std::vector<uint32_t>> str_buckets_;
};

}  // namespace tinylamb::relational_detail

#endif  // TINYLAMB_EXECUTOR_DETAIL_DISJUNCTIVE_JOIN_BRANCHES_HPP
