/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_TYPED_STREAM_AGGREGATE_HPP
#define TINYLAMB_EXECUTOR_DETAIL_TYPED_STREAM_AGGREGATE_HPP

#include <array>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "common/constants.hpp"
#include "common/literal_like_pattern.hpp"
#include "common/runtime_filter.hpp"
#include "common/status_or.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/planning_heuristics.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/scan_filter.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/bytecode.hpp"
#include "expression/expression.hpp"
#include "query/statement.hpp"
#include "table/scan_options.hpp"
#include "table/table.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb::relational_detail {

ValueType ValueTypeFromTypeTag(TypeTag tag);

struct AggregateAccumulator;

struct TypedFilterCompare {
  enum class StringMatchKind : uint8_t {
    kExact,
    kPrefix,
    kSuffix,
    kContains,
    kContainsTwo,
    kLikePattern,
  };
  slot_t left{0};
  slot_t right{0};
  BinaryOperation op{BinaryOperation::kEquals};
  bool is_double{false};
  bool constant_payload{false};
  int64_t int_constant{0};
  double double_constant{0.0};
  bool string_payload{false};
  std::string string_constant{};
  std::string string_constant2{};
  StringMatchKind string_match{StringMatchKind::kExact};
};

// The compiler admits only literal LIKE segments with optional edge '%'.
// These byte comparisons match the AST's no-'_' LIKE path, without creating
// owned Values. NULL rejection remains the caller's responsibility.
// Lean proof: lean/TinylambOpt/VectorizedJoinAndPruning.lean
//   (two_segment_like_greedy_earliest_iff, two_segment_like_no_first_literal)
inline bool MatchTypedStringCompare(
    std::string_view value, const TypedFilterCompare& compare) noexcept {
  const std::string_view literal = compare.string_constant;
  bool matched = false;
  switch (compare.string_match) {
    case TypedFilterCompare::StringMatchKind::kExact:
      matched = value == literal;
      break;
    case TypedFilterCompare::StringMatchKind::kPrefix:
      matched = value.starts_with(literal);
      break;
    case TypedFilterCompare::StringMatchKind::kSuffix:
      matched = value.ends_with(literal);
      break;
    case TypedFilterCompare::StringMatchKind::kContains:
      matched = value.find(literal) != std::string_view::npos;
      break;
    case TypedFilterCompare::StringMatchKind::kContainsTwo: {
      const size_t pos = value.find(literal);
      matched = pos != std::string_view::npos &&
                value.find(compare.string_constant2, pos + literal.size()) !=
                    std::string_view::npos;
      break;
    }
    case TypedFilterCompare::StringMatchKind::kLikePattern: {
      const std::string_view anchor = compare.string_constant2;
      matched =
          (anchor.empty() || value.find(anchor) != std::string_view::npos) &&
          EscapedLikeMatch(value, literal);
      break;
    }
  }
  return compare.op == BinaryOperation::kNotEquals ||
                 compare.op == BinaryOperation::kNotLike
             ? !matched
             : matched;
}

struct TypedNullCompare {
  slot_t column{0};
  bool is_null{true};
};

struct TypedConditionalInput {
  TypedFilterCompare condition;
  std::optional<slot_t> then_column;
  int64_t then_int_constant{0};
  ValueType result_type{ValueType::kNull};
  bool has_else_constant{false};
  int64_t else_int_constant{0};
};

struct TypedDoubleExprOp {
  enum class Kind : uint8_t {
    kLoadDoubleCol,
    kLoadIntColAsDouble,
    kConstant,
    kAdd,
    kSub,
    kMul,
  } kind{Kind::kConstant};
  slot_t column{0};
  double constant{0.0};
};

struct TypedDoubleExprInput {
  enum class Shape : uint8_t {
    kGeneric = 0,
    kSingleDoubleCol,
    kMulTwoDoubleCols,
    kMulConstMinusCol,
    kMulConstMinusColMulConstPlusCol,
  } shape{Shape::kGeneric};
  slot_t col0{0};
  slot_t col1{0};
  slot_t col2{0};
  double k0{0.0};
  double k1{0.0};
  std::vector<TypedDoubleExprOp> ops;
};

struct TypedIntExprOp {
  enum class Kind : uint8_t {
    kLoadIntCol,
    kConstant,
    kAdd,
    kSub,
    kMul,
  } kind{Kind::kConstant};
  slot_t column{0};
  int64_t constant{0};
};

struct TypedIntExprInput {
  enum class Shape : uint8_t {
    kGeneric = 0,
    kSingleIntCol,
    kMulTwoIntCols,
    kMulTwoIntColsPlusCol,
  } shape{Shape::kGeneric};
  slot_t col0{0};
  slot_t col1{0};
  slot_t col2{0};
  std::vector<TypedIntExprOp> ops;
};

struct TypedCoalesceDoubleInput {
  TypedDoubleExprInput expr;
  Value fallback;
};

struct TypedAggregateInput {
  const AggregateExpression* aggregate{nullptr};
  std::optional<slot_t> column;
  std::optional<TypedConditionalInput> conditional;
  std::optional<TypedDoubleExprInput> double_expr;
  std::optional<TypedCoalesceDoubleInput> coalesce_double;
  std::optional<TypedIntExprInput> int_expr;
  std::optional<BytecodeProgram> child;
};

enum class SlimAggKind : uint8_t {
  kNone = 0,
  kCount,
  kSumInt64,
  kSumDouble,
  kAvgDouble,
  kCountDistinctInt64,
  kCountDistinctDouble,
  kMinInt64,
  kMaxInt64,
  kMinDate,
  kMaxDate,
  kMinDouble,
  kMaxDouble,
};

[[nodiscard]] constexpr bool IsSlimDistinctKind(SlimAggKind kind) {
  return kind == SlimAggKind::kCountDistinctInt64 ||
         kind == SlimAggKind::kCountDistinctDouble;
}

[[nodiscard]] constexpr bool IsSlimMinMaxKind(SlimAggKind kind) {
  return kind == SlimAggKind::kMinInt64 || kind == SlimAggKind::kMaxInt64 ||
         kind == SlimAggKind::kMinDate || kind == SlimAggKind::kMaxDate ||
         kind == SlimAggKind::kMinDouble || kind == SlimAggKind::kMaxDouble;
}

constexpr size_t kSlimDistinctSlots = 8;

struct PostAggExpr {
  struct Slot {
    bool is_key{false};
    size_t index{0};
  };
  std::vector<Slot> slots;
  Expression expr;
  Schema eval_schema;
  std::optional<BytecodeProgram> program;
};

struct TypedEmitItem {
  bool is_key{false};
  size_t index{0};
  std::optional<Value> constant{std::nullopt};
  std::optional<size_t> dependent_key{std::nullopt};
  std::shared_ptr<const PostAggExpr> post_agg{nullptr};
};

struct TypedInListCompare {
  slot_t column{0};
  bool is_double{false};
  bool is_string{false};
  size_t prefix_len{0};
  std::vector<int64_t> int_values;
  std::vector<double> double_values;
  std::vector<std::string> strings;
};

struct TypedAggregationPlan {
  bool eligible{false};
  std::vector<slot_t> key_offsets;
  // Integer expressions determined by the plain group keys. Evaluate once
  // for every completed group, before HAVING/TopN can hide an overflow.
  std::vector<BytecodeProgram> dependent_key_programs;
  // Aligned checked integer kernels for non-NULL dictionary inputs. Bytecode
  // remains the fallback for NULL and failed fast evaluation.
  std::vector<TypedIntExprInput> dependent_key_inputs;
  std::vector<TypedAggregateInput> aggregates;
  bool slim{false};
  std::vector<SlimAggKind> slim_kinds;
  std::vector<TypedEmitItem> emit_items;
  std::vector<TypedEmitItem> order_items;
  std::vector<bool> order_ascending;
  std::vector<bool> order_nulls_first;
  std::vector<BytecodeProgram> filter_programs;
  std::vector<TypedFilterCompare> filter_compares;
  // AND of disjunctions; each disjunction is an OR of non-throwing compare
  // conjunctions. NULL comparisons cannot make an AND branch pass.
  std::vector<std::vector<std::vector<TypedFilterCompare>>> filter_disjunctions;
  std::vector<TypedInListCompare> inlist_compares;
  std::vector<TypedNullCompare> null_filters;
  bool only_null_filter_programs{false};
};

struct PositionalHaving {
  size_t agg_index{0};
  BinaryOperation op{BinaryOperation::kEquals};
  Value constant;
  bool has_constant{false};
  bool rhs_is_agg{false};
  size_t rhs_agg_index{0};
};

bool HavingReferencesOnlyKeysAndAggregates(
    const Expression& expression, const Schema& schema,
    const std::vector<slot_t>& key_offsets);

bool MatchTypedStringInList(std::string_view v,
                            const TypedInListCompare& list) noexcept;

bool DecideTypedFilterCompare(const Value& left, const Value& right,
                              const TypedFilterCompare& compare);

template <typename IsNullFn, typename MakeValueFn>
inline bool DecideTypedFilterCompareCells(const TypedFilterCompare& compare,
                                          const int64_t* cells,
                                          IsNullFn&& is_null,
                                          MakeValueFn&& make_value) {
  if (is_null(compare.left)) {
    return false;
  }
  if (compare.string_payload) {
    const Value left = make_value(compare.left);
    return DecideTypedFilterCompare(left, left, compare);
  }
  if (compare.constant_payload) {
    if (compare.is_double) {
      const auto a = std::bit_cast<double>(cells[compare.left]);
      switch (compare.op) {
        case BinaryOperation::kEquals:
          return a == compare.double_constant;
        case BinaryOperation::kNotEquals:
          return a != compare.double_constant || std::isnan(a) ||
                 std::isnan(compare.double_constant);
        case BinaryOperation::kLessThan:
          return a < compare.double_constant;
        case BinaryOperation::kLessThanEquals:
          return a <= compare.double_constant;
        case BinaryOperation::kGreaterThan:
          return a > compare.double_constant;
        default:
          return a >= compare.double_constant;
      }
    }
    const int64_t a = cells[compare.left];
    switch (compare.op) {
      case BinaryOperation::kEquals:
        return a == compare.int_constant;
      case BinaryOperation::kNotEquals:
        return a != compare.int_constant;
      case BinaryOperation::kLessThan:
        return a < compare.int_constant;
      case BinaryOperation::kLessThanEquals:
        return a <= compare.int_constant;
      case BinaryOperation::kGreaterThan:
        return a > compare.int_constant;
      default:
        return a >= compare.int_constant;
    }
  }
  if (is_null(compare.right)) {
    return false;
  }
  if (compare.is_double) {
    const auto a = std::bit_cast<double>(cells[compare.left]);
    const auto b = std::bit_cast<double>(cells[compare.right]);
    switch (compare.op) {
      case BinaryOperation::kEquals:
        return a == b;
      case BinaryOperation::kNotEquals:
        return a != b || std::isnan(a) || std::isnan(b);
      case BinaryOperation::kLessThan:
        return a < b;
      case BinaryOperation::kLessThanEquals:
        return a <= b;
      case BinaryOperation::kGreaterThan:
        return a > b;
      default:
        return a >= b;
    }
  }
  const int64_t a = cells[compare.left];
  const int64_t b = cells[compare.right];
  switch (compare.op) {
    case BinaryOperation::kEquals:
      return a == b;
    case BinaryOperation::kNotEquals:
      return a != b;
    case BinaryOperation::kLessThan:
      return a < b;
    case BinaryOperation::kLessThanEquals:
      return a <= b;
    case BinaryOperation::kGreaterThan:
      return a > b;
    default:
      return a >= b;
  }
}

template <typename IsNullFn>
inline bool EvaluateTypedDoubleExprCells(const TypedDoubleExprInput& expr,
                                         const int64_t* cells,
                                         IsNullFn&& is_null, double* out) {
  switch (expr.shape) {
    case TypedDoubleExprInput::Shape::kSingleDoubleCol:
      if (is_null(expr.col0)) {
        return false;
      }
      *out = std::bit_cast<double>(cells[expr.col0]);
      return true;
    case TypedDoubleExprInput::Shape::kMulTwoDoubleCols:
      if (is_null(expr.col0) || is_null(expr.col1)) {
        return false;
      }
      *out = std::bit_cast<double>(cells[expr.col0]) *
             std::bit_cast<double>(cells[expr.col1]);
      return true;
    case TypedDoubleExprInput::Shape::kMulConstMinusCol:
      if (is_null(expr.col0) || is_null(expr.col1)) {
        return false;
      }
      *out = std::bit_cast<double>(cells[expr.col0]) *
             (expr.k0 - std::bit_cast<double>(cells[expr.col1]));
      return true;
    case TypedDoubleExprInput::Shape::kMulConstMinusColMulConstPlusCol:
      if (is_null(expr.col0) || is_null(expr.col1) || is_null(expr.col2)) {
        return false;
      }
      *out = std::bit_cast<double>(cells[expr.col0]) *
             (expr.k0 - std::bit_cast<double>(cells[expr.col1])) *
             (expr.k1 + std::bit_cast<double>(cells[expr.col2]));
      return true;
    case TypedDoubleExprInput::Shape::kGeneric:
      break;
  }
  std::array<double, 16> stack{};
  size_t sp = 0;
  // Producers cap ops at 16 entries so pushes can never exceed the stack;
  // keep that bound explicit here instead of relying on the upstream
  // compiler invariant.
  if (expr.ops.size() > stack.size()) {
    return false;
  }
  for (const TypedDoubleExprOp& op : expr.ops) {
    switch (op.kind) {
      case TypedDoubleExprOp::Kind::kLoadDoubleCol:
        if (is_null(op.column)) {
          return false;
        }
        stack[sp++] = std::bit_cast<double>(cells[op.column]);
        break;
      case TypedDoubleExprOp::Kind::kLoadIntColAsDouble:
        if (is_null(op.column)) {
          return false;
        }
        stack[sp++] = static_cast<double>(cells[op.column]);
        break;
      case TypedDoubleExprOp::Kind::kConstant:
        stack[sp++] = op.constant;
        break;
      case TypedDoubleExprOp::Kind::kAdd:
        if (sp < 2) {
          return false;
        }
        stack[sp - 2] += stack[sp - 1];
        --sp;
        break;
      case TypedDoubleExprOp::Kind::kSub:
        if (sp < 2) {
          return false;
        }
        stack[sp - 2] -= stack[sp - 1];
        --sp;
        break;
      case TypedDoubleExprOp::Kind::kMul:
        if (sp < 2) {
          return false;
        }
        stack[sp - 2] *= stack[sp - 1];
        --sp;
        break;
    }
  }
  if (sp != 1) {
    return false;
  }
  *out = stack[0];
  return true;
}

template <typename IsNullFn>
inline bool EvaluateTypedIntExprCells(const TypedIntExprInput& expr,
                                      const int64_t* cells, IsNullFn&& is_null,
                                      int64_t* out, Status* error) {
  std::array<int64_t, 16> stack{};
  size_t sp = 0;
  // Producers cap ops at 16 entries so pushes can never exceed the stack;
  // keep that bound explicit here instead of relying on the upstream
  // compiler invariant.
  if (expr.ops.size() > stack.size()) {
    *error = StatusError(StatusCode::kInvalidArgument,
                         "typed INT expression operand stack overflow");
    return false;
  }
  for (const TypedIntExprOp& op : expr.ops) {
    switch (op.kind) {
      case TypedIntExprOp::Kind::kLoadIntCol:
        if (is_null(op.column)) {
          return false;
        }
        stack[sp++] = cells[op.column];
        break;
      case TypedIntExprOp::Kind::kConstant:
        stack[sp++] = op.constant;
        break;
      case TypedIntExprOp::Kind::kAdd: {
        if (sp < 2) {
          *error = StatusError(StatusCode::kInvalidArgument,
                               "typed INT expression stack underflow");
          return false;
        }
        int64_t v = 0;
        if (__builtin_add_overflow(stack[sp - 2], stack[sp - 1], &v)) {
          *error =
              StatusError(StatusCode::kIsInfinity, "integer overflow on '+'");
          return false;
        }
        stack[sp - 2] = v;
        --sp;
        break;
      }
      case TypedIntExprOp::Kind::kSub: {
        if (sp < 2) {
          *error = StatusError(StatusCode::kInvalidArgument,
                               "typed INT expression stack underflow");
          return false;
        }
        int64_t v = 0;
        if (__builtin_sub_overflow(stack[sp - 2], stack[sp - 1], &v)) {
          *error =
              StatusError(StatusCode::kIsInfinity, "integer overflow on '-'");
          return false;
        }
        stack[sp - 2] = v;
        --sp;
        break;
      }
      case TypedIntExprOp::Kind::kMul: {
        if (sp < 2) {
          *error = StatusError(StatusCode::kInvalidArgument,
                               "typed INT expression stack underflow");
          return false;
        }
        int64_t v = 0;
        if (__builtin_mul_overflow(stack[sp - 2], stack[sp - 1], &v)) {
          *error =
              StatusError(StatusCode::kIsInfinity, "integer overflow on '*'");
          return false;
        }
        stack[sp - 2] = v;
        --sp;
        break;
      }
    }
  }
  if (sp != 1) {
    *error = StatusError(StatusCode::kInvalidArgument,
                         "typed INT expression requires one result");
    return false;
  }
  *out = stack[0];
  return true;
}

inline bool TryPackShortVarcharSpan(std::string_view sv, uint32_t* out) {
  if (sv.size() > 3 || !PlainStringComparable(sv)) {
    return false;
  }
  auto part = static_cast<uint32_t>(sv.size() + 1);
  for (size_t i = 0; i < sv.size(); ++i) {
    part |= static_cast<uint32_t>(static_cast<uint8_t>(sv[i])) << ((i + 1) * 8);
  }
  *out = part;
  return true;
}

std::optional<TypedFilterCompare> TryCompileTypedFilterCompare(
    const Expression& predicate, const Schema& scan_schema,
    bool allow_const_fold);

std::optional<TypedConditionalInput> TryCompileTypedConditionalInput(
    const Expression& expr, const Schema& scan_schema);

std::optional<TypedDoubleExprInput> TryCompileTypedDoubleExpr(
    const Expression& expr, const Schema& scan_schema);

std::optional<TypedCoalesceDoubleInput> TryCompileTypedCoalesceDouble(
    const Expression& expr, const Schema& scan_schema);

std::optional<TypedIntExprInput> TryCompileTypedIntExpr(
    const Expression& expr, const Schema& scan_schema);

Value EvaluateTypedConditionalOnRow(const TypedConditionalInput& cond,
                                    const Row& row);

Value EvaluateTypedDoubleExprOnRow(const TypedDoubleExprInput& expr,
                                   const Row& row);

Value EvaluateTypedCoalesceDoubleOnRow(const TypedCoalesceDoubleInput& coalesce,
                                       const Row& row);

StatusOr<Value> EvaluateTypedIntExprOnRow(const TypedIntExprInput& expr,
                                          const Row& row);

std::optional<PositionalHaving> TryCompilePositionalHaving(
    const Expression& having,
    const std::vector<TypedAggregateInput>& aggregates);

bool TryCompilePositionalHavingConjuncts(
    const Expression& having,
    const std::vector<TypedAggregateInput>& aggregates,
    std::vector<PositionalHaving>* out);

TypedAggregationPlan PlanTypedAggregation(
    const SelectStatement& stmt, const Expression& having_expr,
    const Schema& scan_schema,
    const std::vector<const AggregateExpression*>& aggregate_expressions,
    const std::vector<Expression>& scan_predicates,
    bool allow_composite_select = false);

StatusOr<std::optional<std::vector<Relation>>> TryCompactGroupingSets(
    TransactionContext& context,
    const std::vector<const SelectStatement*>& sets, Relation& input,
    bool finest_keys_unique = false);

StatusOr<std::optional<Relation>> TryCompactRelationAggregate(
    TransactionContext& context, const SelectStatement& statement,
    const Relation& input,
    const std::vector<const AggregateExpression*>& aggregates);

StatusOr<std::optional<Relation>> TryCompactStatisticalAggregate(
    TransactionContext& context, const SelectStatement& statement,
    const Relation& input,
    const std::vector<const AggregateExpression*>& aggregates,
    const CteMap& ctes);

// Partial COUNT(*) by physical dictionary code, followed by one scalar key
// evaluation per observed value and canonical regrouping. No shared scan-cache
// publication: reusable sources read the validated snapshot independently.
// Callers must decline HAVING; LIMIT is optional for inner aggregate stages.
StatusOr<std::optional<Relation>> TryDictionaryExpressionAggregate(
    TransactionContext& context, const SelectStatement& statement,
    const Table& table, const std::vector<slot_t>& projection,
    const Schema& qualified_schema,
    const std::vector<const AggregateExpression*>& aggregates,
    const std::vector<Expression>& predicates, const CteMap& ctes);

// Fold a single VARCHAR input into first-occurrence-ordered values and
// multiplicities. Shared dictionaries avoid repeated scalar work; otherwise
// bounded waves read the column directly. COUNT, MIN/MAX and proven-exact
// BYTE_LENGTH averages permit parallel partial states. Workers evaluate only
// allowlisted pure AST expressions, after filtering; callbacks run serially
// in encounter order. The ordinary callback must apply the original filter.
StatusOr<bool> TryFoldDictionaryAggregateRows(
    TransactionContext& context, const SelectStatement& statement,
    const Table& table, const std::vector<slot_t>& projection,
    const Schema& schema,
    const std::vector<const AggregateExpression*>& aggregates,
    const std::vector<Expression>& predicates,
    const std::function<Status(const Row&, int64_t)>& consume,
    const std::function<Status(const Row&, int64_t, const Value&,
                               const std::vector<AggregateAccumulator>&)>&
        prepared_consume = {});

StatusOr<Relation> RunTypedParallelStreamAggregate(
    TransactionContext& context, const SelectStatement& stmt,
    const Expression& having_expr, const Table& table,
    const std::string& table_name, bool reusable,
    const std::vector<slot_t>& projection, const Schema& qualified_schema,
    const Schema& table_schema,
    const std::vector<IntegerPeekCompare>& peek_compares,
    const std::vector<const AggregateExpression*>& aggregate_expressions,
    const CteMap& ctes, TypedAggregationPlan plan,
    const RuntimeFilterGroup* stream_runtime_filter = nullptr,
    ValueType stream_runtime_filter_type = ValueType::kNull,
    std::optional<slot_t> stream_key_column = std::nullopt,
    const PrebuiltMembershipPredicate* stream_prebuilt_membership = nullptr);

// A finest grouped join produces proven-exact integer SUM/COUNT partials;
// the rewritten AVG grouping sets consume those partials once per fine group.
struct ExactIntegerGroupingSets {
  SelectStatement partial;
  std::vector<SelectStatement> sets;
  bool allow_float_sums{false};
};

std::optional<ExactIntegerGroupingSets> PlanExactIntegerGroupingSets(
    const std::vector<const SelectStatement*>& sets);
bool CanUseExactIntegerGroupingSets(TransactionContext& context,
                                    const SelectStatement& statement);

GroupedJoinFusionSpec BuildGroupedJoinFusionSpec(
    const SelectStatement& statement);

}  // namespace tinylamb::relational_detail

#endif  // TINYLAMB_EXECUTOR_DETAIL_TYPED_STREAM_AGGREGATE_HPP
