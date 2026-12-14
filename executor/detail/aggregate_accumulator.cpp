/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <algorithm>
#include <array>
#include <bit>
#include <cctype>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <exception>
#include <functional>
#include <iterator>
#include <limits>
#include <memory>
#include <optional>
#include <random>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/digest.hpp"
#include "common/hash.hpp"
#include "common/math_utils.hpp"
#include "common/platform/extended_float.hpp"
#include "common/platform/int128_conversion.hpp"
#include "common/regex_guard.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/relational_sort_limit.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/array_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/interval_expression.hpp"
#include "expression/json_doc.hpp"
#include "expression/json_text.hpp"
#include "expression/named_expression.hpp"
#include "expression/proto_text.hpp"
#include "expression/query_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "type/collation.hpp"
#include "type/column_name.hpp"
#include "type/date.hpp"
#include "type/interval.hpp"
#include "type/row_block_codec.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb::relational_detail {

bool ContainsAggregate(  // NOLINT(misc-no-recursion)
    const Expression& expression) {
  if (!expression) {
    return false;
  }
  switch (expression->Type()) {
    case TypeTag::kAggregateExp:
      return true;
    case TypeTag::kBinaryExp:
      return ContainsAggregate(expression->AsBinaryExpression().Left()) ||
             ContainsAggregate(expression->AsBinaryExpression().Right());
    case TypeTag::kUnaryExp:
      return ContainsAggregate(expression->AsUnaryExpression().Child());
    case TypeTag::kInExp: {
      const auto& value = expression->AsInExpression();
      if (ContainsAggregate(value.child_)) {
        return true;
      }
      return std::ranges::any_of(
          value.list_,
          [](const Expression& item) {  // NOLINT(misc-no-recursion)
            return ContainsAggregate(item);
          });
    }
    case TypeTag::kCaseExp: {
      const auto& value = expression->AsCaseExpression();
      for (const auto& [condition, result] : value.when_clauses_) {
        if (ContainsAggregate(condition) || ContainsAggregate(result)) {
          return true;
        }
      }
      return ContainsAggregate(value.else_clause_);
    }
    case TypeTag::kFunctionCallExp:
      for (const Expression& argument :
           expression->AsFunctionCallExpression().Args()) {
        if (ContainsAggregate(argument)) {
          return true;
        }
      }
      return false;
    case TypeTag::kCastExp:
      return ContainsAggregate(expression->AsCastExpression().Child());
    case TypeTag::kArrayExp:
      return std::ranges::any_of(
          expression->AsArrayExpression().Elements(),
          [](const Expression& element) {  // NOLINT(misc-no-recursion)
            return ContainsAggregate(element);
          });
    default:
      return false;
  }
}

void CollectAggregates(  // NOLINT(misc-no-recursion)
    const Expression& expression,
    std::vector<const AggregateExpression*>* aggregates,
    std::unordered_set<const AggregateExpression*>* seen) {
  if (!expression) {
    return;
  }
  if (expression->Type() == TypeTag::kAggregateExp) {
    const AggregateExpression* aggregate = &expression->AsAggregateExpression();
    if (seen->insert(aggregate).second) {
      aggregates->push_back(aggregate);
    }
    return;
  }
  for (const Expression& child : ExpressionChildren(expression)) {
    CollectAggregates(child, aggregates, seen);
  }
}

namespace {

// Lean proof: lean/TinylambOpt/AvgMinMaxHavingDistinct.lean
//   (min_max_distinct_elim_sound)
constexpr bool IsIdempotentDistinctInsensitive(AggregationType type) noexcept {
  switch (type) {
    case AggregationType::kMin:
    case AggregationType::kMax:
    case AggregationType::kLogicalAnd:
    case AggregationType::kLogicalOr:
    case AggregationType::kBitAnd:
    case AggregationType::kBitOr:
      return true;
    default:
      return false;
  }
}

std::string RuntimeElementSqlType(const Value& value) {
  if (value.IsArray()) {
    return "ARRAY<" + value.ArrayElementSqlType() + ">";
  }
  if (value.type == ValueType::kInt64 && value.IsUnsigned()) {
    return "UINT64";
  }
  if (value.type == ValueType::kVarChar) {
    if (value.IsInterval()) {
      return "INTERVAL";
    }
    return "STRING";
  }
  return std::string(ElementSqlTypeName(value.type));
}

std::string CanonicalArrayElemType(std::string_view type) {
  std::string upper(type);
  for (char& c : upper) {
    c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
  }
  const size_t paren = upper.find('(');
  const std::string_view bare = paren == std::string_view::npos
                                    ? std::string_view(upper)
                                    : std::string_view(upper).substr(0, paren);
  if (bare == "DOUBLE" || bare == "FLOAT" || bare == "FLOAT32" ||
      bare == "FLOAT64" || bare == "REAL") {
    return "FLOAT64";
  }
  if (bare == "BIGINT" || bare == "INT64" || bare == "INT" ||
      bare == "INTEGER" || bare == "INT32" || bare == "INT16" ||
      bare == "SMALLINT" || bare == "INT8" || bare == "TINYINT") {
    return "INT64";
  }
  if (bare == "VARCHAR" || bare == "TEXT" || bare == "CHAR" ||
      bare == "STRING") {
    return "STRING";
  }
  if (bare == "BOOLEAN" || bare == "BOOL") {
    return "BOOL";
  }
  return upper;
}

}  // namespace

AggregateAccumulator::Shape AggregateAccumulator::AnalyzeShape(
    const AggregateExpression* aggregate, const Schema* input_schema) {
  Shape shape;
  if (aggregate == nullptr) {
    return shape;  // Placeholder for an empty aggregate slot.
  }
  // The DISTINCT hash set is allocated lazily (EnsureDistinctSet): INT64/DATE
  // distinct tracking never needs it, and per-group allocation dominated
  // multi-million-group COUNT(DISTINCT) builds.
  // For idempotent folds (MIN/MAX/LOGICAL_AND/LOGICAL_OR/BIT_AND/BIT_OR)
  // without group-context modifiers, DISTINCT is a mathematical no-op (even
  // with DOUBLE NaN poisoning, since saw_nan_ is boolean OR).
  shape.distinct_mode =
      aggregate->Distinct() &&
      (aggregate->NeedsGroupContext() ||
       !IsIdempotentDistinctInsensitive(aggregate->GetType()));
  shape.resolved_element_type = aggregate->ArrayElementSqlType();
  if (shape.resolved_element_type.empty() &&
      aggregate->GetType() == AggregationType::kApproxQuantiles &&
      aggregate->Child() != nullptr) {
    static const Schema empty_schema;
    const TextDomain domain =
        ProjectionExpressionColumn(
            "", aggregate->Child(),
            input_schema != nullptr ? *input_schema : empty_schema)
            .GetTextDomain();
    if (domain == TextDomain::kString) {
      shape.resolved_element_type = "STRING";
    } else if (domain == TextDomain::kTimestamp) {
      shape.resolved_element_type = "TIMESTAMP";
    }
  }
  if (shape.resolved_element_type.empty() &&
      aggregate->GetType() == AggregationType::kArrayAgg &&
      aggregate->Child() != nullptr) {
    if (aggregate->Child()->Type() == TypeTag::kCastExp) {
      shape.resolved_element_type =
          aggregate->Child()->AsCastExpression().TargetTypeName();
    } else {
      static const Schema empty_schema;
      const Column column = ProjectionExpressionColumn(
          "", aggregate->Child(),
          input_schema != nullptr ? *input_schema : empty_schema);
      shape.resolved_element_type = ElementSqlTypeName(column.Type());
      if (column.Type() == ValueType::kInt64 && column.IsUnsigned()) {
        shape.resolved_element_type = "UINT64";
      } else if (column.Type() == ValueType::kVarChar) {
        if (column.IsInterval()) {
          shape.resolved_element_type = "INTERVAL";
        } else if (column.GetTextDomain() == TextDomain::kTimestamp) {
          shape.resolved_element_type = "TIMESTAMP";
        }
      }
    }
  }
  shape.sum_is_uint64 = aggregate->GetType() == AggregationType::kSum &&
                        shape.resolved_element_type == "UINT64";
  shape.needs_buffer = aggregate->GetType() == AggregationType::kArrayAgg ||
                       aggregate->GetType() == AggregationType::kStringAgg ||
                       aggregate->NeedsGroupContext();
  return shape;
}

struct AggregateAccumulator::DistinctValueState {
  std::unique_ptr<DistinctValueSet> set;
  size_t inline_value_count{0};
  std::array<Value, kInlineDistinctValueCapacity> inline_values{};
};

struct AggregateAccumulator::ColdState {
  struct BufferedRow {
    Value value;
    std::vector<Value> order_keys;
    Value condition;
    Value auxiliary;
    std::vector<Value> trailing_values;
  };
  struct StatState {
    platform::ExtendedFloat sx = 0;   // Σx (or Σy for two-input forms)
    platform::ExtendedFloat sxx = 0;  // Σx²
    platform::ExtendedFloat sy = 0;   // Σy
    platform::ExtendedFloat syy = 0;  // Σy²
    platform::ExtendedFloat sxy = 0;  // Σxy
  };
  struct SumWeight {
    Value value;
    platform::ExtendedFloat sum = 0;
    int64_t int_sum = 0;
    int64_t weights = 0;  // non-null weight count (0 => NULL sum)
    bool is_double = false;
  };

  SumWeight& FindOrAddTopSum(const Value& value);
  int64_t& FindOrAddTopCount(const Value& value);

  std::unique_ptr<std::vector<BufferedRow>> buffer_;
  std::vector<Value> array_values_;
  std::optional<std::string> delimiter_;
  // BIT_AND/OR/XOR fold state.
  int64_t bit_acc_{0};
  bool bit_saw_value_{false};
  bool bit_is_uint64_{false};
  // ARRAY_AGG DISTINCT: a repeated NULL collapses to one element.
  bool array_saw_null_{false};
  // ARRAY_AGG element type resolved against the input schema at
  // construction: runtime values cannot recover the declared type when
  // every element is NULL (an all-NULL INT64 column produced ARRAY<>).
  std::string resolved_element_type_;
  // ARRAY_CONCAT_AGG declared element type (captured even for empty arrays)
  // and count of accepted input arrays (for LIMIT, where [] counts as 1).
  std::string concat_elem_type_;
  bool concat_has_non_empty_type_{false};
  size_t concat_array_count_{0};
  // ELEMENTWISE_SUM/AVG positional state.
  std::vector<int64_t> ew_int_sum_;
  std::vector<double> ew_double_sum_;
  std::vector<int64_t> ew_count_;
  std::vector<bool> ew_saw_double_;
  size_t ew_len_{0};
  bool ew_any_input_{false};
  std::string ew_input_elem_type_;

  StatState stat_;
  bool saw_any_ = false;         // ANY_VALUE captured its value
  bool saw_null_param_ = false;  // KLL INIT: NULL precision seen
  std::unique_ptr<ApproxQuantilesKll> approx_quantiles_;
  int64_t quantile_count_ = 0;
  bool quantile_count_valid_ = false;
  int64_t top_count_limit_ = 0;
  bool top_count_valid_ = false;
  // Entries kept insertion-ordered; lookup uses NULL-aware equality because
  // NULL is a legitimate APPROX_TOP_* input and Value::operator< rejects it.
  std::vector<SumWeight> top_sums_;
  std::vector<Value> top_count_values_;
  std::vector<int64_t> top_count_counts_;
  // MODE: counts keyed by value, with the value vector pinned in
  // first-insertion order so ties resolve deterministically (first value to
  // reach the maximum count wins).
  std::vector<Value> mode_values_;
  std::vector<int64_t> mode_counts_;
  std::unique_ptr<std::unordered_map<Value, size_t>> mode_index_;
  std::vector<std::string> sketch_values_;  // HLL/KLL distinct entries
  int sketch_type_ = 0;                     // 0 = unset
  int64_t sketch_precision_ = 0;
  // PERCENTILE_CONT inputs and the group-wide percentile parameter.
  std::vector<double> percentile_values_;
  size_t percentile_null_count_{0};
  // T2243: PERCENTILE_DISC must return an actual input element (type
  // preserved), so keep the original Values next to the double projection.
  std::vector<Value> percentile_originals_;
  double percentile_p_ = 0;
  bool percentile_p_valid_ = false;
  // Bounded-memory HyperLogLog++ sketch for APPROX_COUNT_DISTINCT (AGG-05).
  std::unique_ptr<ApproxDistinctHll> approx_distinct_;
};

AggregateAccumulator::AggregateAccumulator(const AggregateExpression* aggregate,
                                           const Shape& shape)
    : expression(aggregate),
      core_type_((aggregate != nullptr) ? aggregate->GetType()
                                        : AggregationType::kCount),
      sum_is_uint64(shape.sum_is_uint64),
      distinct_mode_(shape.distinct_mode) {
  if (shape.needs_buffer ||
      (!shape.resolved_element_type.empty() &&
       (core_type_ == AggregationType::kArrayAgg ||
        core_type_ == AggregationType::kApproxQuantiles))) {
    ColdState& cold = EnsureCold();
    cold.resolved_element_type_ = shape.resolved_element_type;
    if (shape.needs_buffer) {
      cold.buffer_ = std::make_unique<std::vector<ColdState::BufferedRow>>();
    }
  }
}

AggregateAccumulator::~AggregateAccumulator() = default;
AggregateAccumulator::AggregateAccumulator(AggregateAccumulator&&) noexcept =
    default;
AggregateAccumulator& AggregateAccumulator::operator=(
    AggregateAccumulator&&) noexcept = default;

AggregateAccumulator::ColdState& AggregateAccumulator::EnsureCold() {
  if (cold_ == nullptr) {
    cold_ = std::make_unique<ColdState>();
  }
  return *cold_;
}

size_t AggregateAccumulator::ApproxDistinctRetainedBytesForTest()
    const noexcept {
  return (cold_ != nullptr && cold_->approx_distinct_)
             ? cold_->approx_distinct_->RetainedBytes()
             : 0;
}

size_t AggregateAccumulator::ApproxQuantilesRetainedItemsForTest()
    const noexcept {
  return (cold_ != nullptr && cold_->approx_quantiles_)
             ? cold_->approx_quantiles_->RetainedItems()
             : 0;
}

DistinctValueSet& AggregateAccumulator::EnsureDistinctSet() {
  if (distinct_values_ == nullptr) {
    distinct_values_ = std::make_unique<DistinctValueState>();
  }
  if (distinct_values_->set == nullptr) {
    distinct_values_->set = std::make_unique<DistinctValueSet>();
  }
  return *distinct_values_->set;
}
namespace {

// Forward declarations for helpers defined further below (sketch codec and
// long-double conversion); the accumulator methods above use them.
StatusOr<platform::ExtendedFloat> TryToLongDouble(const Value& value);
std::string FormatWeightDouble(double w);

}  // namespace

Status AggregateAccumulator::TryApplyCore(
    const Value& value, const std::vector<Value>& trailing_values,
    const std::vector<Value>& order_keys) {
  // APPROX_TOP_COUNT counts NULL inputs and APPROX_TOP_SUM tracks values
  // whose weights are all NULL; every other aggregate ignores NULL inputs.
  const AggregationType core_type = expression->GetType();
  if (core_type == AggregationType::kApproxTopCount) {
    RETURN_IF_FAIL(TryRecordLimitParam(trailing_values));
    ++EnsureCold().FindOrAddTopCount(value);
    return Status::kSuccess;
  }
  if (core_type == AggregationType::kApproxTopSum) {
    RETURN_IF_FAIL(TryRecordLimitParam(trailing_values));
    ColdState::SumWeight& entry = EnsureCold().FindOrAddTopSum(value);
    const Value& weight =
        trailing_values.empty() ? Value() : trailing_values[0];
    if (!weight.IsNull()) {
      if (weight.type == ValueType::kInt64) {
        if (weight.value.int_value < 0) {
          return StatusError(
              StatusCode::kIsInfinity,
              "APPROX_TOP_SUM does not support negative or NaN weights in "
              "the second argument; got " +
                  std::to_string(weight.value.int_value));
        }
        if (!entry.is_double) {
          int64_t next_sum = 0;
          if (__builtin_add_overflow(entry.int_sum, weight.value.int_value,
                                     &next_sum)) {
            return StatusError(
                StatusCode::kIsInfinity,
                "int64 overflow: " + std::to_string(entry.int_sum) + " + " +
                    std::to_string(weight.value.int_value));
          }
          entry.int_sum = next_sum;
          entry.sum = static_cast<platform::ExtendedFloat>(next_sum);
        } else {
          entry.sum +=
              static_cast<platform::ExtendedFloat>(weight.value.int_value);
        }
      } else if (weight.type == ValueType::kDouble) {
        const double w = weight.value.double_value;
        if (std::isnan(w)) {
          return StatusError(
              StatusCode::kIsInfinity,
              "APPROX_TOP_SUM does not support negative or NaN weights in "
              "the second argument; got nan");
        }
        if (w < 0) {
          return StatusError(
              StatusCode::kIsInfinity,
              "APPROX_TOP_SUM does not support negative or NaN weights in "
              "the second argument; got " +
                  FormatWeightDouble(w));
        }
        if (!entry.is_double) {
          entry.is_double = true;
          entry.sum = static_cast<platform::ExtendedFloat>(entry.int_sum);
        }
        entry.sum += static_cast<platform::ExtendedFloat>(w);
        entry.is_double = true;
      } else if (weight.type == ValueType::kNull) {
        // fall through: NULL weight contributes nothing
      } else {
        return StatusError(StatusCode::kInvalidArgument,
                           "numeric weight required");
      }
      ++entry.weights;
    }
    return Status::kSuccess;
  }
  if (core_type == AggregationType::kArrayAgg && value.IsNull() &&
      !expression->IgnoreNulls()) {
    ColdState& cold = EnsureCold();
    if (!distinct_mode_ || !cold.array_saw_null_) {
      cold.array_saw_null_ = true;
      cold.array_values_.push_back(value);
    }
    return Status::kSuccess;
  }
  if (value.IsNull() && core_type != AggregationType::kPercentileCont &&
      core_type != AggregationType::kPercentileDisc &&
      (core_type != AggregationType::kApproxQuantiles ||
       !expression->RespectNulls())) {
    return Status::kSuccess;
  }
  if (distinct_mode_) {
    if (value.type == ValueType::kInt64 || value.type == ValueType::kDate) {
      if (!InsertDistinctInt(value.value.int_value)) {
        return Status::kSuccess;
      }
    } else if (!InsertDistinctValue(CanonicalDistinctValue(value))) {
      return Status::kSuccess;
    }
  }
  switch (core_type) {
    case AggregationType::kCount:
      ++count;
      break;
    case AggregationType::kSum:
      if (value.type == ValueType::kNumeric) {
        if (total_is_double) {
          total += value.value.numeric_value.ToDouble();
        } else {
          if (!total_is_numeric) {
            if (count > 0) {
              numeric_total = sum_is_uint64
                                  ? Numeric128::FromUint64(uint_total, 0)
                                  : Numeric128::FromInt64(int_total, 0);
              int_total = 0;
              uint_total = 0;
              sum_is_uint64 = false;
            }
            total_is_numeric = true;
          }
          ASSIGN_OR_RETURN(
              Numeric128, updated,
              Numeric128::Add(numeric_total, value.value.numeric_value));
          numeric_total = updated;
        }
      } else if (value.type == ValueType::kDouble) {
        if (std::isinf(value.value.double_value)) {
          sum_saw_infinite_input_ = true;
        }
        if (total_is_numeric) {
          total += numeric_total.ToDouble();
          numeric_total = Numeric128::Zero(0);
          total_is_numeric = false;
        }
        total += value.value.double_value;
        total_is_double = true;
      } else if (value.type == ValueType::kInt64 ||
                 value.type == ValueType::kDate) {
        if (total_is_numeric) {
          const Numeric128 input_num =
              value.IsUnsigned()
                  ? Numeric128::FromUint64(
                        static_cast<uint64_t>(value.value.int_value), 0)
                  : Numeric128::FromInt64(value.value.int_value, 0);
          ASSIGN_OR_RETURN(Numeric128, updated,
                           Numeric128::Add(numeric_total, input_num));
          numeric_total = updated;
          ++count;
          break;
        }
        if (sum_is_uint64 || value.IsUnsigned()) {
          const platform::Int128 prior =
              sum_is_uint64 ? static_cast<platform::Int128>(uint_total)
                            : int_total;
          const platform::Int128 input =
              value.IsUnsigned()
                  ? static_cast<platform::Int128>(
                        static_cast<uint64_t>(value.value.int_value))
                  : static_cast<platform::Int128>(value.value.int_value);
          const platform::Int128 next = prior + input;
          constexpr platform::Int128 max_uint64 =
              std::numeric_limits<uint64_t>::max();
          if (next < 0 || next > max_uint64) {
            return StatusError(StatusCode::kIsInfinity,
                               "uint64 overflow in SUM");
          }
          sum_is_uint64 = true;
          uint_total = static_cast<uint64_t>(next);
          int_total = 0;
          ++count;
          break;
        }
        // Signed accumulation keeps negative inputs exact (GoogleSQL SUM
        // raises on INT64 overflow rather than wrapping).
        int64_t updated = 0;
        if (__builtin_add_overflow(int_total, value.value.int_value,
                                   &updated)) {
          return StatusError(StatusCode::kIsInfinity,
                             "integer overflow in SUM");
        }
        int_total = updated;
      } else {
        return StatusError(StatusCode::kInvalidArgument,
                           "numeric value required");
      }
      ++count;
      break;
    case AggregationType::kAvg:
      // AVG(INT64) returns FLOAT64 and sums through a double intermediate,
      // so INT64 overflow never applies here. AVG(NUMERIC) accumulates
      // exactly via Numeric128.
      if (value.type == ValueType::kNumeric) {
        if (total_is_double || (count > 0 && !total_is_numeric)) {
          total += value.value.numeric_value.ToDouble();
          total_is_double = true;
        } else if (!total_is_numeric) {
          numeric_total = value.value.numeric_value;
          total_is_numeric = true;
        } else {
          ASSIGN_OR_RETURN(
              Numeric128, updated,
              Numeric128::Add(numeric_total, value.value.numeric_value));
          numeric_total = updated;
        }
      } else if (value.type == ValueType::kDouble) {
        if (total_is_numeric) {
          total += numeric_total.ToDouble();
          numeric_total = Numeric128::Zero(0);
          total_is_numeric = false;
        }
        total += value.value.double_value;
        total_is_double = true;
      } else if (value.type == ValueType::kInt64 ||
                 value.type == ValueType::kDate) {
        if (total_is_numeric) {
          const Numeric128 input_num =
              value.IsUnsigned()
                  ? Numeric128::FromUint64(
                        static_cast<uint64_t>(value.value.int_value), 0)
                  : Numeric128::FromInt64(value.value.int_value, 0);
          ASSIGN_OR_RETURN(Numeric128, updated,
                           Numeric128::Add(numeric_total, input_num));
          numeric_total = updated;
        } else {
          total += value.IsUnsigned()
                       ? static_cast<double>(
                             static_cast<uint64_t>(value.value.int_value))
                       : static_cast<double>(value.value.int_value);
        }
      } else {
        return StatusError(StatusCode::kInvalidArgument,
                           "numeric value required");
      }
      ++count;
      break;
    case AggregationType::kMin:
      if (value.IsArray()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "MIN does not support ARRAY arguments");
      }
      if (!value.IsNull() && value.type == ValueType::kDouble &&
          std::isnan(value.value.double_value)) {
        saw_nan_ = true;
      } else if (!saw_nan_) {
        if (extreme.IsNull()) {
          extreme = value;
        } else {
          ASSIGN_OR_RETURN(bool, is_less, value.TryLess(extreme));
          if (is_less) {
            extreme = value;
          }
        }
      }
      // count is the "saw a contributing input" marker the parallel merge
      // paths test to skip empty partials; MIN/MAX must set it like the
      // other streaming aggregates or a worker partial is silently dropped.
      ++count;
      break;
    case AggregationType::kMax:
      if (value.IsArray()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "MAX does not support ARRAY arguments");
      }
      if (!value.IsNull() && value.type == ValueType::kDouble &&
          std::isnan(value.value.double_value)) {
        saw_nan_ = true;
      } else if (!saw_nan_) {
        if (extreme.IsNull()) {
          extreme = value;
        } else {
          ASSIGN_OR_RETURN(bool, is_less, extreme.TryLess(value));
          if (is_less) {
            extreme = value;
          }
        }
      }
      ++count;
      break;
    case AggregationType::kLogicalAnd:
      if (!value.IsNull()) {
        if (extreme.IsNull()) {
          extreme = Value(value.Truthy() ? int64_t{1} : int64_t{0});
        } else {
          extreme = Value((extreme.Truthy() && value.Truthy()) ? int64_t{1}
                                                               : int64_t{0});
        }
      }
      break;
    case AggregationType::kLogicalOr:
      if (!value.IsNull()) {
        if (extreme.IsNull()) {
          extreme = Value(value.Truthy() ? int64_t{1} : int64_t{0});
        } else {
          extreme = Value((extreme.Truthy() || value.Truthy()) ? int64_t{1}
                                                               : int64_t{0});
        }
      }
      break;
    case AggregationType::kCountIf:
      if (!value.IsNull() && Truthy(value)) {
        ++count;
      }
      break;
    case AggregationType::kArrayAgg:
    case AggregationType::kStringAgg:
      EnsureCold().array_values_.push_back(value);
      break;
    case AggregationType::kBitAnd:
    case AggregationType::kBitOr:
    case AggregationType::kBitXor: {
      if (value.type != ValueType::kInt64) {
        return StatusError(StatusCode::kInvalidArgument,
                           "BIT aggregate requires an integer argument");
      }
      ColdState& cold = EnsureCold();
      const int64_t next = value.value.int_value;
      if (value.IsUnsigned()) {
        cold.bit_is_uint64_ = true;
      }
      if (!cold.bit_saw_value_) {
        cold.bit_acc_ = next;
        cold.bit_saw_value_ = true;
      } else if (expression->GetType() == AggregationType::kBitAnd) {
        cold.bit_acc_ &= next;
      } else if (expression->GetType() == AggregationType::kBitOr) {
        cold.bit_acc_ |= next;
      } else {
        cold.bit_acc_ ^= next;
      }
      break;
    }
    case AggregationType::kArrayConcatAgg: {
      if (!value.IsArray()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "ARRAY_CONCAT_AGG requires an ARRAY argument");
      }
      ColdState& cold = EnsureCold();
      const auto& elements = value.ArrayElements();
      std::string arr_type = value.ArrayElementSqlType();
      if (arr_type.empty() && !elements.empty()) {
        for (const Value& element : elements) {
          if (!element.IsNull()) {
            arr_type = RuntimeElementSqlType(element);
            break;
          }
        }
      }
      if (!elements.empty()) {
        if (!arr_type.empty()) {
          if (!cold.concat_has_non_empty_type_) {
            cold.concat_elem_type_ = arr_type;
            cold.concat_has_non_empty_type_ = true;
          } else if (CanonicalArrayElemType(cold.concat_elem_type_) !=
                     CanonicalArrayElemType(arr_type)) {
            return StatusError(
                StatusCode::kInvalidArgument,
                "ARRAY_CONCAT_AGG arguments must have matching element types");
          }
        }
      } else if (!cold.concat_has_non_empty_type_ &&
                 cold.concat_elem_type_.empty() && !arr_type.empty()) {
        cold.concat_elem_type_ = arr_type;
      }
      for (const Value& element : elements) {
        cold.array_values_.push_back(element);
      }
      ++cold.concat_array_count_;
      break;
    }
    case AggregationType::kElementwiseSum:
    case AggregationType::kElementwiseAvg:
      RETURN_IF_FAIL(TryElementwiseApply(value));
      break;
    case AggregationType::kAnyValue:
      // GoogleSQL leaves the choice unspecified; keep the first non-NULL
      // input so results are deterministic.
      if (cold_ == nullptr || !cold_->saw_any_) {
        extreme = value;
        EnsureCold().saw_any_ = true;
      }
      break;
    case AggregationType::kMode: {
      ColdState& cold = EnsureCold();
      if (!cold.mode_index_) {
        cold.mode_index_ =
            std::make_unique<std::unordered_map<Value, size_t>>();
      }
      const auto [iterator, inserted] =
          cold.mode_index_->try_emplace(value, cold.mode_values_.size());
      if (inserted) {
        cold.mode_values_.push_back(value);
        cold.mode_counts_.push_back(1);
      } else {
        ++cold.mode_counts_[iterator->second];
      }
      break;
    }
    case AggregationType::kVarSamp:
    case AggregationType::kVarPop:
    case AggregationType::kStddevSamp:
    case AggregationType::kStddevPop: {
      ASSIGN_OR_RETURN(platform::ExtendedFloat, x, (TryToLongDouble(value)));

      ColdState& cold = EnsureCold();
      // Welford's online update: stat_.sx holds the running mean and
      // stat_.sxx holds M2 = Σ(x_i - mean)^2, avoiding catastrophic
      // cancellation (negative variance / NaN stddev on constant inputs).
      ++count;
      const platform::ExtendedFloat delta = x - cold.stat_.sx;
      cold.stat_.sx += delta / count;
      const platform::ExtendedFloat delta2 = x - cold.stat_.sx;
      cold.stat_.sxx += delta * delta2;
      break;
    }
    case AggregationType::kCovarSamp:
    case AggregationType::kCovarPop:
    case AggregationType::kCorr:
    case AggregationType::kRegrSlope:
    case AggregationType::kRegrIntercept:
    case AggregationType::kRegrCount:
    case AggregationType::kRegrR2:
    case AggregationType::kRegrAvgX:
    case AggregationType::kRegrAvgY:
    case AggregationType::kRegrSxx:
    case AggregationType::kRegrSyy:
    case AggregationType::kRegrSxy: {
      if (trailing_values.empty()) {
        return StatusError(StatusCode::kInvalidArgument,
                           ::tinylamb::ToString(expression->GetType()) +
                               " requires two arguments");
      }
      const Value& other = trailing_values[0];
      // Paired-row semantics: rows where either side is NULL are skipped.
      if (other.IsNull()) {
        break;
      }
      ASSIGN_OR_RETURN(platform::ExtendedFloat, y, (TryToLongDouble(value)));

      ASSIGN_OR_RETURN(platform::ExtendedFloat, x, (TryToLongDouble(other)));

      ColdState& cold = EnsureCold();
      cold.stat_.sy += y;
      cold.stat_.syy += y * y;
      cold.stat_.sx += x;
      cold.stat_.sxx += x * x;
      cold.stat_.sxy += x * y;
      ++count;
      break;
    }
    case AggregationType::kApproxQuantiles: {
      RETURN_IF_FAIL(TryRecordQuantileParam(trailing_values));
      ColdState& cold = EnsureCold();
      if (!cold.approx_quantiles_) {
        cold.approx_quantiles_ = std::make_unique<ApproxQuantilesKll>();
      }
      cold.approx_quantiles_->Add(value);
      break;
    }
    case AggregationType::kHllInit:
    case AggregationType::kKllInitInt64:
    case AggregationType::kKllInitUint64:
    case AggregationType::kKllInitDouble:
      RETURN_IF_FAIL(SketchAdd(value, trailing_values));
      break;
    case AggregationType::kHllMerge:
    case AggregationType::kHllMergePartial:
    case AggregationType::kKllMergePartial:
      RETURN_IF_FAIL(TrySketchMerge(value));
      break;
    case AggregationType::kApproxCountDistinct: {
      ColdState& cold = EnsureCold();
      if (!cold.approx_distinct_) {
        cold.approx_distinct_ = std::make_unique<ApproxDistinctHll>();
      }
      cold.approx_distinct_->Add(value);
      break;
    }
    case AggregationType::kApproxTopCount:
    case AggregationType::kApproxTopSum:
      // These are accumulated by the specialized path above.
      break;
    case AggregationType::kPercentileCont:
    case AggregationType::kPercentileDisc: {
      // T2243: PERCENTILE_DISC shares the PERCENTILE_CONT accumulation; only
      // the finalize step differs (element pick vs interpolation).
      const std::string fname = core_type_ == AggregationType::kPercentileDisc
                                    ? "PERCENTILE_DISC"
                                    : "PERCENTILE_CONT";
      Value val;
      Value percentile;
      if (!trailing_values.empty()) {
        val = value;
        percentile = trailing_values[0];
      } else if (!order_keys.empty()) {
        percentile = value;
        val = order_keys[0];
      } else {
        return StatusError(StatusCode::kInvalidArgument,
                           fname + " requires two arguments");
      }
      if (val.IsNull() && !expression->RespectNulls()) {
        break;
      }
      if (percentile.IsNull() || (percentile.type != ValueType::kInt64 &&
                                  percentile.type != ValueType::kDouble &&
                                  percentile.type != ValueType::kNumeric)) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "The second argument to " + fname + " must be numeric");
      }
      const double p = percentile.type == ValueType::kInt64
                           ? static_cast<double>(percentile.value.int_value)
                           : (percentile.type == ValueType::kNumeric
                                  ? percentile.value.numeric_value.ToDouble()
                                  : percentile.value.double_value);
      if (!std::isfinite(p) || p < 0.0 || p > 1.0) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "The second argument to " + fname + " must be between 0 and 1");
      }
      ColdState& cold = EnsureCold();
      cold.percentile_p_ = p;
      cold.percentile_p_valid_ = true;
      if (val.IsNull()) {
        if (core_type_ == AggregationType::kPercentileDisc) {
          cold.percentile_originals_.emplace_back();
        } else {
          ++cold.percentile_null_count_;
        }
      } else if (core_type_ == AggregationType::kPercentileDisc) {
        cold.percentile_originals_.push_back(val);
      } else if (val.type == ValueType::kDouble) {
        cold.percentile_values_.push_back(val.value.double_value);
      } else if (val.type == ValueType::kNumeric) {
        cold.percentile_values_.push_back(val.value.numeric_value.ToDouble());
      } else if (val.type == ValueType::kInt64) {
        cold.percentile_values_.push_back(
            static_cast<double>(val.value.int_value));
      } else {
        return StatusError(StatusCode::kInvalidArgument,
                           "numeric value required");
      }
      break;
    }
  }

  return Status::kSuccess;
}

Status AggregateAccumulator::TryElementwiseApply(const Value& arr) {
  if (!arr.IsArray()) {
    return StatusError(StatusCode::kInvalidArgument,
                       expression->GetType() == AggregationType::kElementwiseSum
                           ? "ELEMENTWISE_SUM requires an ARRAY argument"
                           : "ELEMENTWISE_AVG requires an ARRAY argument");
  }
  ColdState& cold = EnsureCold();
  cold.ew_any_input_ = true;
  if (cold.ew_input_elem_type_.empty()) {
    cold.ew_input_elem_type_ = arr.ArrayElementSqlType();
  }
  const auto& elements = arr.ArrayElements();
  if (elements.size() > cold.ew_len_) {
    cold.ew_len_ = elements.size();
    cold.ew_int_sum_.resize(cold.ew_len_, 0);
    cold.ew_double_sum_.resize(cold.ew_len_, 0.0);
    cold.ew_count_.resize(cold.ew_len_, 0);
    cold.ew_saw_double_.resize(cold.ew_len_, false);
  }
  for (size_t i = 0; i < elements.size(); ++i) {
    const Value& element = elements[i];
    if (element.IsNull()) {
      continue;
    }
    if (element.type == ValueType::kDouble) {
      ++cold.ew_count_[i];
      cold.ew_saw_double_[i] = true;
      cold.ew_double_sum_[i] += element.value.double_value;
    } else if (element.type == ValueType::kInt64 ||
               element.type == ValueType::kDate) {
      ++cold.ew_count_[i];
      // GoogleSQL SUM raises on INT64 overflow rather than wrapping; keep
      // ELEMENTWISE_SUM on the same contract. AVG (and SUM lanes already
      // widened to DOUBLE) finish in double, so spill the addend there.
      int64_t updated = 0;
      if (__builtin_add_overflow(cold.ew_int_sum_[i], element.value.int_value,
                                 &updated)) {
        if (expression->GetType() == AggregationType::kElementwiseSum &&
            !cold.ew_saw_double_[i]) {
          return StatusError(StatusCode::kIsInfinity,
                             "integer overflow in ELEMENTWISE_SUM");
        }
        cold.ew_double_sum_[i] += static_cast<double>(element.value.int_value);
      } else {
        cold.ew_int_sum_[i] = updated;
      }
    } else {
      // VARCHAR/ARRAY/other payloads have no int_value to sum; reading
      // the union member anyway produced meaningless totals (matches
      // window_eval.cpp).
      return StatusError(StatusCode::kInvalidArgument,
                         "numeric value required");
    }
  }

  return Status::kSuccess;
}

Status AggregateAccumulator::TryRecordQuantileParam(
    const std::vector<Value>& trailing_values) {
  if (trailing_values.empty()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "APPROX_QUANTILES requires two arguments");
  }
  const Value& number = trailing_values[0];
  if (number.IsNull()) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "The second argument to APPROX_QUANTILES function must not be NULL");
  }
  if (number.type != ValueType::kInt64 && number.type != ValueType::kDouble) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "The second argument to APPROX_QUANTILES function must be an integer");
  }
  if (number.type == ValueType::kDouble) {
    const double d = number.value.double_value;
    if (std::isnan(d) || d < 1.0) {
      return StatusError(
          StatusCode::kInvalidArgument,
          "The second argument to APPROX_QUANTILES function must be positive");
    }
    if (d > 100000.0) {
      return StatusError(
          StatusCode::kInvalidArgument,
          "The second argument to APPROX_QUANTILES function cannot be greater "
          "than 100000");
    }
    // An integral DOUBLE (2.0) is accepted for compatibility, but a
    // fractional one must not be silently truncated into a different
    // quantile count (2.9 -> 2).
    if (std::floor(d) != d) {
      return StatusError(StatusCode::kInvalidArgument,
                         "The second argument to APPROX_QUANTILES function "
                         "must be an integer");
    }
  }
  const int64_t n = number.type == ValueType::kInt64
                        ? number.value.int_value
                        : static_cast<int64_t>(number.value.double_value);
  if (n < 1) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "The second argument to APPROX_QUANTILES function must be positive");
  }
  if (n > 100000) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "The second argument to APPROX_QUANTILES function cannot be greater "
        "than 100000");
  }
  ColdState& cold = EnsureCold();
  cold.quantile_count_ = n;
  cold.quantile_count_valid_ = true;

  return Status::kSuccess;
}

Status AggregateAccumulator::TryRecordLimitParam(
    const std::vector<Value>& trailing_values) {
  if (trailing_values.empty()) {
    return Status::kSuccess;
  }
  const std::string which =
      expression->GetType() == AggregationType::kApproxTopSum
          ? "APPROX_TOP_SUM"
          : "APPROX_TOP_COUNT";
  const Value& number = trailing_values.back();
  if (number.IsNull()) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "The second argument to " + which + " function must not be NULL");
  }
  int64_t n = 0;
  if (number.type == ValueType::kInt64) {
    n = number.value.int_value;
  } else if (number.type == ValueType::kDouble) {
    const double d = number.value.double_value;
    if (!std::isfinite(d) || std::floor(d) != d) {
      return StatusError(
          StatusCode::kInvalidArgument,
          "The second argument to " + which + " must be an integer");
    }
    n = static_cast<int64_t>(d);
  } else {
    return StatusError(
        StatusCode::kInvalidArgument,
        "The second argument to " + which + " must be an integer");
  }
  if (n < 1) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "The second argument to " + which + " function must be positive");
  }
  if (n > 100000) {
    return StatusError(StatusCode::kInvalidArgument,
                       "The second argument to " + which +
                           " function cannot be greater than 100000");
  }
  ColdState& cold = EnsureCold();
  cold.top_count_limit_ = n;
  cold.top_count_valid_ = true;

  return Status::kSuccess;
}

AggregateAccumulator::ColdState::SumWeight&
AggregateAccumulator::ColdState::FindOrAddTopSum(const Value& value) {
  for (SumWeight& entry : top_sums_) {
    if ((entry.value.IsNull() && value.IsNull()) ||
        (!entry.value.IsNull() && !value.IsNull() && entry.value == value)) {
      return entry;
    }
  }
  SumWeight created;
  created.value = value;
  top_sums_.push_back(std::move(created));
  return top_sums_.back();
}

int64_t& AggregateAccumulator::ColdState::FindOrAddTopCount(
    const Value& value) {
  for (size_t i = 0; i < top_count_values_.size(); ++i) {
    const Value& seen = top_count_values_[i];
    if ((seen.IsNull() && value.IsNull()) ||
        (!seen.IsNull() && !value.IsNull() && seen == value)) {
      return top_count_counts_[i];
    }
  }
  top_count_values_.push_back(value);
  top_count_counts_.push_back(0);
  return top_count_counts_.back();
}

namespace {

// Long-double conversion shared by the statistical accumulators.
StatusOr<platform::ExtendedFloat> TryToLongDouble(const Value& value) {
  if (value.type == ValueType::kDouble) {
    return static_cast<platform::ExtendedFloat>(value.value.double_value);
  }
  if (value.type == ValueType::kNumeric) {
    return static_cast<platform::ExtendedFloat>(
        value.value.numeric_value.ToDouble());
  }
  if (value.type == ValueType::kInt64 || value.type == ValueType::kDate) {
    if (value.IsUnsigned()) {
      // UINT64 shares the int64_t payload with INT64. Statistical sums must
      // see the unsigned magnitude, otherwise UINT64_MAX becomes -1 and
      // variance/covariance collapse whenever a set mixes small and large
      // unsigned values.
      return static_cast<platform::ExtendedFloat>(
          static_cast<uint64_t>(value.value.int_value));
    }
    return static_cast<platform::ExtendedFloat>(value.value.int_value);
  }
  return StatusError(StatusCode::kInvalidArgument, "numeric value required");
}

std::string FormatWeightDouble(double w) {
  if (std::isnan(w)) {
    return "nan";
  }
  if (std::isinf(w)) {
    return w > 0 ? "inf" : "-inf";
  }
  std::array<char, 64> buffer{};
  auto [ptr, ec] =
      std::to_chars(buffer.data(), buffer.data() + buffer.size(), w);
  (void)ec;
  return {buffer.data(), static_cast<size_t>(ptr - buffer.data())};
}

// ---------------------------------------------------------------------------
// HLL_COUNT / KLL_QUANTILES sketches.
//
// The compliance corpus pins exact small-input outputs (EXTRACT over a few
// values returns the exact distinct count / exact quantiles), so the sketch
// keeps an exact multiset of the ingested values. Payloads are hex-encoded
// before they ride through BYTES columns.
// ---------------------------------------------------------------------------

constexpr std::string_view kSketchMagic = "TLHX1";

int SketchTypeCode(AggregationType type, const Value& first) {
  switch (type) {
    case AggregationType::kKllInitInt64:
      return 1;
    case AggregationType::kKllInitUint64:
      return 2;
    case AggregationType::kKllInitDouble:
      return 3;
    default:
      switch (first.type) {
        case ValueType::kInt64:
          return 1;
        case ValueType::kDouble:
          return 3;
        case ValueType::kDate:
          return 6;
        default:
          return 4;
      }
  }
}

std::string SqlTypeNameForSketchCode(int code) {
  switch (code) {
    case 1:
      return "INT64";
    case 2:
      return "UINT64";
    case 3:
      return "DOUBLE";
    case 6:
      return "DATE";
    default:
      return "STRING";
  }
}

std::string HexEncode(std::string_view raw) {
  static constexpr std::string_view kDigits = "0123456789abcdef";
  std::string out;
  out.reserve(raw.size() * 2);
  for (const char c : raw) {
    const auto byte = static_cast<unsigned char>(c);
    out.push_back(kDigits[byte >> 4]);
    out.push_back(kDigits[byte & 0xF]);
  }
  return out;
}

int HexDigit(char c) {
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

bool HexDecode(std::string_view hex, std::string* out) {
  if (hex.size() % 2 != 0) {
    return false;
  }
  out->clear();
  out->reserve(hex.size() / 2);
  for (size_t i = 0; i < hex.size(); i += 2) {
    const int hi = HexDigit(hex[i]);
    const int lo = HexDigit(hex[i + 1]);
    if (hi < 0 || lo < 0) {
      return false;
    }
    out->push_back(static_cast<char>((hi << 4) | lo));
  }
  return true;
}

void AppendU32(std::string* out, uint32_t v) {
  for (int i = 0; i < 4; ++i) {
    out->push_back(static_cast<char>((v >> (i * 8)) & 0xFF));
  }
}

uint32_t ReadU32(std::string_view raw, size_t pos) {
  uint32_t v = 0;
  for (int i = 0; i < 4; ++i) {
    v |= static_cast<uint32_t>(
        static_cast<unsigned char>(raw[pos + static_cast<size_t>(i)])
        << (i * 8));
  }
  return v;
}

void AppendU64(std::string* out, uint64_t v) {
  for (int i = 0; i < 8; ++i) {
    out->push_back(static_cast<char>((v >> (i * 8)) & 0xFF));
  }
}

uint64_t ReadU64(std::string_view raw, size_t pos) {
  uint64_t v = 0;
  for (int i = 0; i < 8; ++i) {
    v |= static_cast<uint64_t>(
             static_cast<unsigned char>(raw[pos + static_cast<size_t>(i)]))
         << (i * 8);
  }
  return v;
}

// Encodes one sketch payload: magic + typecode + precision + entries.
std::string EncodeSketch(int typecode, int64_t precision,
                         const std::vector<std::string>& entries) {
  std::string raw;
  size_t payload_bytes = 22;  // magic(5) + type(1) + precision(8) + count(8)
  for (const std::string& entry : entries) {
    payload_bytes += 4 + entry.size();
  }
  raw.reserve(payload_bytes);
  raw += kSketchMagic;
  raw.push_back(static_cast<char>(typecode));
  AppendU64(&raw, static_cast<uint64_t>(precision));
  AppendU64(&raw, static_cast<uint64_t>(entries.size()));
  for (const std::string& entry : entries) {
    AppendU32(&raw, static_cast<uint32_t>(entry.size()));
    raw += entry;
  }
  return HexEncode(raw);
}

}  // namespace

bool DecodeSketch(std::string_view bytes, int* typecode, int64_t* precision,
                  std::vector<std::string>* entries) {
  std::string raw;
  if (!HexDecode(bytes, &raw)) {
    return false;
  }
  constexpr size_t kHeader = 5 + 1 + 8 + 8;
  if (raw.size() < kHeader || raw.compare(0, 5, kSketchMagic) != 0) {
    return false;
  }
  *typecode = static_cast<unsigned char>(raw[5]);
  *precision = static_cast<int64_t>(ReadU64(raw, 6));
  const uint64_t count = ReadU64(raw, 14);
  size_t pos = 22;
  entries->clear();
  entries->reserve(static_cast<size_t>(std::min<uint64_t>(count, 1U << 20)));
  for (uint64_t i = 0; i < count; ++i) {
    if (pos + 4 > raw.size()) {
      return false;
    }
    const uint32_t len = ReadU32(raw, pos);
    pos += 4;
    if (pos + len > raw.size()) {
      return false;
    }
    entries->emplace_back(raw.substr(pos, len));
    pos += len;
  }
  return true;
}

// Renders a decoded sketch entry back into a Value with the sketch's type.
namespace {

Value SketchEntryToValue(int typecode, const std::string& entry) {
  switch (typecode) {
    case 1:
    case 2: {
      int64_t v = 0;
      if (entry.size() == sizeof(int64_t)) {
        std::memcpy(&v, entry.data(), sizeof(int64_t));
      }
      return Value(v);
    }
    case 3: {
      double v = 0;
      if (entry.size() == sizeof(double)) {
        std::memcpy(&v, entry.data(), sizeof(double));
      }
      return Value(v);
    }
    case 6:
      return Value::DateFromDays(entry.size() == sizeof(int64_t) ? [&] {
        int64_t v = 0;
        std::memcpy(&v, entry.data(), sizeof(int64_t));
        return v;
      }()
                                                                 : int64_t{0});
    default:
      return Value(std::string(entry));
  }
}

std::string ValueToSketchEntry(int typecode, const Value& raw_value) {
  // Canonicalize the same way DISTINCT / Count(DISTINCT) does: -0.0 folds to
  // +0.0, every NaN folds to one quiet payload, and CI VARCHAR is folded.
  // Raw byte encoding would otherwise count these as separate values.
  const Value value = CanonicalDistinctValue(raw_value);
  switch (typecode) {
    case 1:
    case 2: {
      int64_t v = value.type == ValueType::kDouble
                      ? static_cast<int64_t>(value.value.double_value)
                      : value.value.int_value;
      std::string out(sizeof(int64_t), '\0');
      std::memcpy(out.data(), &v, sizeof(int64_t));
      return out;
    }
    case 3: {
      double v = value.type == ValueType::kDouble
                     ? value.value.double_value
                     : static_cast<double>(value.value.int_value);
      std::string out(sizeof(double), '\0');
      std::memcpy(out.data(), &v, sizeof(double));
      return out;
    }
    case 6: {
      const int64_t days = value.type == ValueType::kDate
                               ? value.DateDays()
                               : value.value.int_value;
      std::string out(sizeof(int64_t), '\0');
      std::memcpy(out.data(), &days, sizeof(int64_t));
      return out;
    }
    default:
      if (value.type == ValueType::kVarChar) {
        return std::string(value.value.varchar_value);
      }
      return value.AsString();
  }
}

}  // namespace

std::string SketchBytesOf(const Value& sketch) {
  if (sketch.type == ValueType::kVarChar) {
    return std::string(sketch.value.varchar_value);
  }
  return sketch.AsString();
}

// KLL_QUANTILES.EXTRACT_<T>: decode a sketch and emit number+1 ordered
// quantiles covering min..max.
StatusOr<Value> TryExtractSketchQuantilesStatic(const Value& sketch,
                                                int64_t number) {
  int typecode = 0;
  int64_t precision = 0;
  std::vector<std::string> entries;
  if (!DecodeSketch(SketchBytesOf(sketch), &typecode, &precision, &entries)) {
    return StatusError(StatusCode::kInvalidArgument,
                       "Invalid or incompatible sketch");
  }
  std::vector<Value> values;
  values.reserve(entries.size());
  for (const std::string& entry : entries) {
    values.push_back(SketchEntryToValue(typecode, entry));
  }
  std::sort(values.begin(), values.end(), [](const Value& a, const Value& b) {
    return CompareForOrderBy(a, b) < 0;
  });
  const auto n = static_cast<int64_t>(values.size());
  std::vector<Value> picked;
  for (int64_t i = 0; i <= number; ++i) {
    const int64_t index =
        n == 0 ? -1 : std::min<int64_t>((i * n) / number, n - 1);
    picked.push_back(index >= 0 ? values[static_cast<size_t>(index)] : Value());
  }
  return Value::Array(std::move(picked), SqlTypeNameForSketchCode(typecode));
}

namespace {

// STRUCT values use named JSON members so field access can distinguish the
// ranking metric from the ranked value.
std::string TopEntryString(const Value& value, std::string_view metric_name,
                           std::string_view metric_text) {
  std::string out = "{\"value\":";
  if (value.IsNull()) {
    out += "null";
  } else if (value.type == ValueType::kVarChar ||
             value.type == ValueType::kBytes) {
    // BYTES members are stored like STRING ones: struct text has no BYTES
    // literal, and b"..." would not be JSON.
    out += json_text::EncodeJsonString(value.RawBytesView());
  } else if (value.type == ValueType::kDate) {
    out += json_text::EncodeJsonString(FormatDateDays(value.DateDays()));
  } else {
    out += value.AsString();
  }
  out += ",\"";
  out += metric_name;
  out += "\":";
  out += metric_text;
  out += "}";
  return out;
}

// Timestamps have no dedicated runtime tag: they are strings rendered as
// "...+00".  Recognize that canonical shape so ARRAY_AGG over TIMESTAMP
// expressions reports the reference's element type instead of STRING.
bool LooksLikeZonedTimestampText(std::string_view text) {
  if (text.size() < 20 || text[4] != '-' || text[7] != '-' || text[10] != ' ' ||
      text[13] != ':' || text[16] != ':') {
    return false;
  }
  for (const int idx : {0, 1, 2, 3, 5, 6, 8, 9, 11, 12, 14, 15}) {
    if (std::isdigit(
            static_cast<unsigned char>(text[static_cast<size_t>(idx)])) == 0) {
      return false;
    }
  }
  const size_t zone = text.find_first_of("+-", 17);
  if (zone == std::string_view::npos || zone + 3 > text.size()) {
    return false;
  }
  return std::all_of(text.begin() + zone + 1, text.end(), [](char c) {
    return std::isdigit(static_cast<unsigned char>(c)) != 0;
  });
}

}  // namespace

namespace {

uint64_t HashValueForHll(const Value& canonical) {
  const uint64_t base = static_cast<uint64_t>(DistinctValueHash{}(canonical));
  // Mix the type tag into a secondary salt so distinct types that happen to
  // share a raw std::hash value land in independent HLL registers.
  const uint64_t salted =
      base ^ (static_cast<uint64_t>(canonical.type) * 0x9e3779b97f4a7c15ULL);
  return SplitMix64(salted);
}

void UpdateHllRegisters(std::vector<uint8_t>& registers, uint64_t h) noexcept {
  constexpr unsigned kShift = 64U - ApproxDistinctHll::kPrecision;
  const size_t idx = static_cast<size_t>(h >> kShift);
  const uint64_t rem = (h << ApproxDistinctHll::kPrecision) |
                       (uint64_t{1} << (ApproxDistinctHll::kPrecision - 1U));
  const auto rho = static_cast<uint8_t>(std::countl_zero(rem) + 1);
  if (rho > registers[idx]) {
    registers[idx] = rho;
  }
}

size_t KllLevelCapacity(size_t level, size_t height) noexcept {
  if (height <= 1) {
    return ApproxQuantilesKll::kBaseK * 2;
  }
  const size_t dist_from_top = (height - 1) - level;
  double cap = static_cast<double>(ApproxQuantilesKll::kBaseK);
  for (size_t i = 0; i < dist_from_top; ++i) {
    cap *= (2.0 / 3.0);
  }
  return std::max<size_t>(16, static_cast<size_t>(std::ceil(cap)));
}

}  // namespace

void ApproxDistinctHll::Add(const Value& value) {
  Value canonical = CanonicalDistinctValue(value);
  if (!dense) {
    if (sparse.size() < kSparseCap) {
      sparse.insert(std::move(canonical));
      return;
    }
    if (sparse.contains(canonical)) {
      return;
    }
    registers.assign(kNumRegisters, 0);
    for (const Value& existing : sparse) {
      UpdateHllRegisters(registers, HashValueForHll(existing));
    }
    sparse.clear();
    DistinctValueSet().swap(sparse);
    dense = true;
  }
  UpdateHllRegisters(registers, HashValueForHll(canonical));
}

void ApproxDistinctHll::Merge(const ApproxDistinctHll& other) {
  if (!other.dense) {
    for (const Value& value : other.sparse) {
      Add(value);
    }
    return;
  }
  if (!dense) {
    registers.assign(kNumRegisters, 0);
    for (const Value& existing : sparse) {
      UpdateHllRegisters(registers, HashValueForHll(existing));
    }
    sparse.clear();
    DistinctValueSet().swap(sparse);
    dense = true;
  }
  for (size_t i = 0; i < kNumRegisters; ++i) {
    if (other.registers[i] > registers[i]) {
      registers[i] = other.registers[i];
    }
  }
}

int64_t ApproxDistinctHll::Estimate() const noexcept {
  if (!dense) {
    return static_cast<int64_t>(sparse.size());
  }
  constexpr double kM = static_cast<double>(kNumRegisters);
  constexpr double kAlphaM = 0.7213 / (1.0 + 1.079 / kM);
  double harmonic_denom = 0.0;
  size_t zeros = 0;
  for (const uint8_t reg : registers) {
    if (reg == 0) {
      ++zeros;
      harmonic_denom += 1.0;
    } else {
      harmonic_denom += std::ldexp(1.0, -static_cast<int>(reg));
    }
  }
  double est = (kAlphaM * kM * kM) / harmonic_denom;
  if (est <= 2.5 * kM && zeros > 0) {
    est = kM * std::log(kM / static_cast<double>(zeros));
  }
  return static_cast<int64_t>(std::llround(est));
}

size_t ApproxDistinctHll::RetainedBytes() const noexcept {
  if (dense) {
    return registers.capacity() * sizeof(uint8_t);
  }
  return sparse.size() * (sizeof(Value) + 32);
}

void ApproxQuantilesKll::Add(const Value& value) {
  ++total_count;
  if (!has_endpoints) {
    min_val = value;
    max_val = value;
    has_endpoints = true;
  } else {
    if (CompareForOrderBy(value, min_val) < 0) {
      min_val = value;
    }
    if (CompareForOrderBy(max_val, value) < 0) {
      max_val = value;
    }
  }
  if (!value.IsNull()) {
    if (!saw_non_null) {
      saw_non_null = true;
      first_non_null_type = value.type;
    }
    if (value.type != ValueType::kVarChar) {
      all_bool_text = false;
    } else {
      const std::string_view text = value.value.varchar_value;
      if (text != "true" && text != "false") {
        all_bool_text = false;
      }
      if (!saw_timestamp_text && text.size() >= 20 && text[4] == '-' &&
          text[7] == '-' && text[10] == ' ' &&
          text.find('+', 19) != std::string_view::npos) {
        saw_timestamp_text = true;
      }
    }
  }
  if (levels.empty()) {
    levels.emplace_back();
    level_parity.push_back(0);
  }
  levels[0].push_back(value);
  for (size_t h = 0; h < levels.size(); ++h) {
    if (levels[h].size() < KllLevelCapacity(h, levels.size())) {
      break;
    }
    CompactLevel(h);
  }
}

void ApproxQuantilesKll::Merge(const ApproxQuantilesKll& other) {
  if (other.total_count == 0) {
    return;
  }
  total_count += other.total_count;
  if (!has_endpoints) {
    min_val = other.min_val;
    max_val = other.max_val;
    has_endpoints = true;
  } else if (other.has_endpoints) {
    if (CompareForOrderBy(other.min_val, min_val) < 0) {
      min_val = other.min_val;
    }
    if (CompareForOrderBy(max_val, other.max_val) < 0) {
      max_val = other.max_val;
    }
  }
  if (other.saw_non_null) {
    if (!saw_non_null) {
      saw_non_null = true;
      first_non_null_type = other.first_non_null_type;
    }
    all_bool_text = all_bool_text && other.all_bool_text;
    saw_timestamp_text = saw_timestamp_text || other.saw_timestamp_text;
  }
  if (levels.size() < other.levels.size()) {
    levels.resize(other.levels.size());
    level_parity.resize(other.levels.size(), 0);
  }
  for (size_t h = 0; h < other.levels.size(); ++h) {
    if (!other.levels[h].empty()) {
      levels[h].insert(levels[h].end(), other.levels[h].begin(),
                       other.levels[h].end());
    }
  }
  for (size_t h = 0; h < levels.size(); ++h) {
    while (levels[h].size() >= KllLevelCapacity(h, levels.size())) {
      CompactLevel(h);
    }
  }
}

void ApproxQuantilesKll::CompactLevel(size_t level) {
  std::vector<Value>& cur = levels[level];
  std::sort(cur.begin(), cur.end(), [](const Value& a, const Value& b) {
    return CompareForOrderBy(a, b) < 0;
  });
  if (level + 1 >= levels.size()) {
    levels.emplace_back();
    level_parity.push_back(0);
  }
  // Compact an even prefix so sum(levels[h].size() * 2^h) == total_count stays
  // exact across all compactions.
  const size_t compact_n = cur.size() & ~size_t{1};
  const size_t offset = level_parity[level] & 1U;
  level_parity[level] ^= 1U;
  std::vector<Value>& next = levels[level + 1];
  for (size_t i = offset; i < compact_n; i += 2) {
    next.push_back(std::move(cur[i]));
  }
  if (compact_n < cur.size()) {
    Value leftover = std::move(cur.back());
    cur.clear();
    cur.push_back(std::move(leftover));
  } else {
    cur.clear();
  }
}

size_t ApproxQuantilesKll::RetainedItems() const noexcept {
  size_t total = 0;
  for (const auto& lvl : levels) {
    total += lvl.size();
  }
  return total;
}

std::vector<Value> ApproxQuantilesKll::ExtractQuantiles(
    int64_t num_quantiles) const {
  if (total_count == 0 || num_quantiles <= 0) {
    return {};
  }
  if (levels.size() == 1) {
    // Exact fast path when no compaction occurred.
    std::vector<Value> sorted = levels[0];
    std::sort(sorted.begin(), sorted.end(), [](const Value& a, const Value& b) {
      return CompareForOrderBy(a, b) < 0;
    });
    std::vector<Value> picked;
    picked.reserve(static_cast<size_t>(num_quantiles) + 1);
    const auto n = static_cast<int64_t>(sorted.size());
    for (int64_t i = 0; i <= num_quantiles; ++i) {
      const int64_t index = std::min<int64_t>((i * n) / num_quantiles, n - 1);
      picked.push_back(sorted[static_cast<size_t>(index)]);
    }
    return picked;
  }
  struct WeightedValue {
    const Value* val;
    uint64_t weight;
  };
  std::vector<WeightedValue> items;
  items.reserve(RetainedItems());
  for (size_t h = 0; h < levels.size(); ++h) {
    const uint64_t w = uint64_t{1} << std::min<size_t>(h, 62);
    for (const Value& v : levels[h]) {
      items.push_back(WeightedValue{.val = &v, .weight = w});
    }
  }
  std::sort(items.begin(), items.end(),
            [](const WeightedValue& a, const WeightedValue& b) {
              return CompareForOrderBy(*a.val, *b.val) < 0;
            });
  std::vector<uint64_t> cum_weights;
  cum_weights.reserve(items.size());
  uint64_t acc = 0;
  for (const WeightedValue& item : items) {
    acc += item.weight;
    cum_weights.push_back(acc);
  }
  std::vector<Value> picked;
  picked.reserve(static_cast<size_t>(num_quantiles) + 1);
  for (int64_t i = 0; i <= num_quantiles; ++i) {
    if (i == 0) {
      picked.push_back(min_val);
      continue;
    }
    if (i == num_quantiles) {
      picked.push_back(max_val);
      continue;
    }
    const uint64_t target =
        (static_cast<uint64_t>(i) * acc) / static_cast<uint64_t>(num_quantiles);
    const auto it =
        std::upper_bound(cum_weights.begin(), cum_weights.end(), target);
    const size_t idx =
        it == cum_weights.end()
            ? items.size() - 1
            : static_cast<size_t>(std::distance(cum_weights.begin(), it));
    picked.push_back(*items[idx].val);
  }
  return picked;
}

std::string ApproxQuantilesKll::InferElementTypeName() const {
  if (saw_non_null && all_bool_text) {
    return "BOOL";
  }
  if (saw_timestamp_text) {
    return "TIMESTAMP";
  }
  switch (first_non_null_type) {
    case ValueType::kInt64:
      return "INT64";
    case ValueType::kDouble:
      return "DOUBLE";
    case ValueType::kNumeric:
      return "NUMERIC";
    case ValueType::kVarChar:
      return "STRING";
    case ValueType::kDate:
      return "DATE";
    case ValueType::kBytes:
      return "BYTES";
    default:
      return "INT64";
  }
}

Status AggregateAccumulator::SketchAdd(
    const Value& value, const std::vector<Value>& trailing_values) {
  const AggregationType type = expression->GetType();
  if (type == AggregationType::kHllInit ||
      type == AggregationType::kKllInitInt64 ||
      type == AggregationType::kKllInitUint64 ||
      type == AggregationType::kKllInitDouble) {
    // Optional trailing precision parameter.
    if (!trailing_values.empty()) {
      const Value& precision = trailing_values[0];
      if (precision.IsNull()) {
        // KLL treats a NULL precision as "no sketch at all".
        EnsureCold().saw_null_param_ = true;
        return Status::kSuccess;
      }
      if (precision.type != ValueType::kInt64) {
        // Reading int_value of a DOUBLE/VARCHAR cell type-puns the union.
        return StatusError(StatusCode::kInvalidArgument,
                           "KLL/HLL precision must be an INT64");
      }
      const int64_t p = precision.value.int_value;
      if (p < 1 || p > 200000000) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "KLL failed: Provided inv_eps:" + std::to_string(p) +
                " but inv_eps needs to be >= 1 and <= 200000000.");
      }
      ColdState& cold = EnsureCold();
      cold.sketch_precision_ = std::max(cold.sketch_precision_, p);
    }
    ColdState& cold = EnsureCold();
    if (cold.sketch_type_ == 0) {
      cold.sketch_type_ = SketchTypeCode(type, value);
    }
    cold.sketch_values_.push_back(ValueToSketchEntry(cold.sketch_type_, value));
  }

  return Status::kSuccess;
}

Status AggregateAccumulator::TrySketchMerge(const Value& sketch_bytes) {
  int typecode = 0;
  int64_t precision = 0;
  std::vector<std::string> entries;
  if (!DecodeSketch(SketchBytesOf(sketch_bytes), &typecode, &precision,
                    &entries)) {
    return StatusError(StatusCode::kInvalidArgument,
                       "Invalid or incompatible sketch");
  }
  ColdState& cold = EnsureCold();
  if (cold.sketch_type_ != 0 && cold.sketch_type_ != typecode) {
    return StatusError(StatusCode::kInvalidArgument,
                       "Invalid or incompatible sketch");
  }
  cold.sketch_type_ = typecode;
  cold.sketch_precision_ = std::max(cold.sketch_precision_, precision);
  cold.sketch_values_.insert(cold.sketch_values_.end(),
                             std::make_move_iterator(entries.begin()),
                             std::make_move_iterator(entries.end()));

  return Status::kSuccess;
}

Value AggregateAccumulator::FinishSketch(bool extract_count) const {
  if (cold_ == nullptr || cold_->sketch_type_ == 0 || cold_->saw_null_param_) {
    return {};
  }
  const bool distinct_entries =
      expression->GetType() == AggregationType::kHllInit ||
      expression->GetType() == AggregationType::kHllMerge ||
      expression->GetType() == AggregationType::kHllMergePartial;
  std::vector<std::string> entries;
  if (distinct_entries) {
    std::set<std::string> unique_entries(cold_->sketch_values_.begin(),
                                         cold_->sketch_values_.end());
    entries.assign(unique_entries.begin(), unique_entries.end());
  } else {
    // KLL sketches are multisets: duplicate inputs shift quantiles.
    entries = cold_->sketch_values_;
    std::sort(entries.begin(), entries.end());
  }
  std::string encoded =
      EncodeSketch(cold_->sketch_type_, cold_->sketch_precision_, entries);
  if (extract_count) {
    return Value(static_cast<int64_t>(entries.size()));
  }
  return Value(std::move(encoded));
}

bool AggregateAccumulator::IsDone() const {
  return expression != nullptr && core_type_ == AggregationType::kAnyValue &&
         cold_ != nullptr && cold_->saw_any_ && !extreme.IsNull();
}

Status AggregateAccumulator::Add(AggregateInput input) {
  if (IsDone()) {
    return Status::kSuccess;
  }
  if (cold_ == nullptr || cold_->buffer_ == nullptr) {
    return TryApplyCore(input.value, input.trailing_values, input.order_keys);
  }
  cold_->buffer_->push_back(ColdState::BufferedRow{
      .value = std::move(input.value),
      .order_keys = std::move(input.order_keys),
      .condition = std::move(input.condition),
      .auxiliary = std::move(input.auxiliary),
      .trailing_values = std::move(input.trailing_values)});
  return Status::kSuccess;
}

size_t AggregateAccumulator::DistinctIntCount() const {
  return distinct_ints != nullptr ? distinct_ints->size()
                                  : inline_distinct_int_count;
}

bool AggregateAccumulator::InsertDistinctInt(int64_t raw) {
  if (distinct_ints != nullptr) {
    return distinct_ints->insert(raw).second;
  }
  for (size_t i = 0; i < inline_distinct_int_count; ++i) {
    if (inline_distinct_ints[i] == raw) {
      return false;
    }
  }
  if (inline_distinct_int_count < kInlineDistinctIntCapacity) {
    inline_distinct_ints[inline_distinct_int_count++] = raw;
    return true;
  }
  distinct_ints = std::make_unique<std::unordered_set<int64_t>>();
  distinct_ints->reserve(kInlineDistinctIntCapacity * 2);
  distinct_ints->insert(inline_distinct_ints.begin(),
                        inline_distinct_ints.end());
  inline_distinct_int_count = 0;
  return distinct_ints->insert(raw).second;
}

size_t AggregateAccumulator::DistinctValueCount() const {
  if (distinct_values_ == nullptr) {
    return 0;
  }
  return distinct_values_->set != nullptr
             ? distinct_values_->set->size()
             : distinct_values_->inline_value_count;
}

size_t AggregateAccumulator::DistinctRetainedBytes() const {
  // Charge the live distinct keys only, not the raw input rows: duplicate-heavy
  // groups keep one set entry per distinct value. EstimateValueMemoryBytes
  // already includes VARCHAR/ARRAY heap payloads; add unordered_set node
  // overhead for the promoted (overflow) sets.
  constexpr size_t kSetNodeOverhead = 32;
  size_t bytes = 0;
  const size_t n_int = DistinctIntCount();
  if (n_int > std::numeric_limits<size_t>::max() /
                  (sizeof(int64_t) + kSetNodeOverhead)) {
    return std::numeric_limits<size_t>::max();
  }
  bytes += n_int * (sizeof(int64_t) + kSetNodeOverhead);
  if (distinct_values_ != nullptr) {
    const DistinctValueState& dv = *distinct_values_;
    if (dv.set != nullptr) {
      for (const Value& v : *dv.set) {
        const size_t vbytes = EstimateValueMemoryBytes(v) + kSetNodeOverhead;
        if (vbytes > std::numeric_limits<size_t>::max() - bytes) {
          return std::numeric_limits<size_t>::max();
        }
        bytes += vbytes;
      }
    } else {
      for (size_t i = 0; i < dv.inline_value_count; ++i) {
        const size_t vbytes = EstimateValueMemoryBytes(dv.inline_values[i]);
        if (vbytes > std::numeric_limits<size_t>::max() - bytes) {
          return std::numeric_limits<size_t>::max();
        }
        bytes += vbytes;
      }
    }
  }
  return bytes;
}

bool AggregateAccumulator::InsertDistinctValue(Value canonical) {
  if (distinct_values_ == nullptr) {
    distinct_values_ = std::make_unique<DistinctValueState>();
  }
  DistinctValueState& dv = *distinct_values_;
  if (dv.set != nullptr) {
    return dv.set->insert(std::move(canonical)).second;
  }
  for (size_t i = 0; i < dv.inline_value_count; ++i) {
    if (DistinctValueEqual{}(dv.inline_values[i], canonical)) {
      return false;
    }
  }
  if (dv.inline_value_count < kInlineDistinctValueCapacity) {
    dv.inline_values[dv.inline_value_count++] = std::move(canonical);
    return true;
  }
  DistinctValueSet& set = EnsureDistinctSet();
  set.reserve(kInlineDistinctValueCapacity * 2);
  for (size_t i = 0; i < dv.inline_value_count; ++i) {
    set.insert(std::move(dv.inline_values[i]));
  }
  dv.inline_value_count = 0;
  return set.insert(std::move(canonical)).second;
}

bool AggregateAccumulator::CanMerge() const {
  return (cold_ == nullptr || cold_->buffer_ == nullptr) &&
         !expression->NeedsGroupContext() &&
         (expression->GetType() == AggregationType::kCount ||
          expression->GetType() == AggregationType::kSum ||
          expression->GetType() == AggregationType::kAvg ||
          expression->GetType() == AggregationType::kMin ||
          expression->GetType() == AggregationType::kMax ||
          expression->GetType() == AggregationType::kApproxCountDistinct ||
          expression->GetType() == AggregationType::kApproxQuantiles) &&
         // COUNT(DISTINCT) merges by set union below; MIN/MAX(DISTINCT) are
         // idempotent folds whose DISTINCT modifier is a no-op.
         (!expression->Distinct() ||
          expression->GetType() == AggregationType::kCount ||
          IsIdempotentDistinctInsensitive(expression->GetType()));
}

Status AggregateAccumulator::Merge(const AggregateAccumulator& other) {
  const AggregationType type = expression->GetType();
  if (type == AggregationType::kApproxCountDistinct) {
    if (other.cold_ != nullptr && other.cold_->approx_distinct_ != nullptr) {
      ColdState& cold = EnsureCold();
      if (!cold.approx_distinct_) {
        cold.approx_distinct_ = std::make_unique<ApproxDistinctHll>();
      }
      cold.approx_distinct_->Merge(*other.cold_->approx_distinct_);
    }
    return Status::kSuccess;
  }
  if (type == AggregationType::kApproxQuantiles) {
    if (other.cold_ != nullptr) {
      if (other.cold_->quantile_count_valid_) {
        ColdState& cold = EnsureCold();
        if (!cold.quantile_count_valid_) {
          cold.quantile_count_ = other.cold_->quantile_count_;
          cold.quantile_count_valid_ = true;
        } else if (cold.quantile_count_ != other.cold_->quantile_count_) {
          return StatusError(StatusCode::kInvalidArgument,
                             "APPROX_QUANTILES requires a constant number of "
                             "quantiles");
        }
      }
      if (other.cold_->approx_quantiles_ != nullptr) {
        ColdState& cold = EnsureCold();
        if (!cold.approx_quantiles_) {
          cold.approx_quantiles_ = std::make_unique<ApproxQuantilesKll>();
        }
        cold.approx_quantiles_->Merge(*other.cold_->approx_quantiles_);
      }
    }
    return Status::kSuccess;
  }
  if (type == AggregationType::kCount) {
    if (expression->Distinct()) {
      // Set-union merge: COUNT(DISTINCT) partials overlap, so partial counts
      // must never be added.  Int64/date values live in the int state and
      // everything else in the canonical Value set; the merged count is the
      // merged-set size, exactly like the serial Add path kept it.
      if (other.distinct_values_ != nullptr) {
        const DistinctValueState& odv = *other.distinct_values_;
        if (odv.set != nullptr) {
          for (const Value& value : *odv.set) {
            static_cast<void>(InsertDistinctValue(value));
          }
        }
        for (size_t i = 0; i < odv.inline_value_count; ++i) {
          static_cast<void>(InsertDistinctValue(odv.inline_values[i]));
        }
      }
      if (other.distinct_ints != nullptr) {
        for (const int64_t raw : *other.distinct_ints) {
          static_cast<void>(InsertDistinctInt(raw));
        }
      }
      for (size_t i = 0; i < other.inline_distinct_int_count; ++i) {
        static_cast<void>(InsertDistinctInt(other.inline_distinct_ints[i]));
      }
      count = static_cast<int64_t>(DistinctIntCount() + DistinctValueCount());
      return Status::kSuccess;
    }
    count += other.count;
    return Status::kSuccess;
  }
  if (type == AggregationType::kSum) {
    if (total_is_numeric || other.total_is_numeric) {
      if (total_is_double || other.total_is_double) {
        if (total_is_numeric) {
          total += numeric_total.ToDouble();
          numeric_total = Numeric128::Zero(0);
          total_is_numeric = false;
        }
        if (other.total_is_numeric) {
          total += other.numeric_total.ToDouble();
        } else {
          total += other.total;
          total += other.sum_is_uint64 ? static_cast<double>(other.uint_total)
                                       : static_cast<double>(other.int_total);
        }
        count += other.count;
        total_is_double = true;
        sum_saw_infinite_input_ =
            sum_saw_infinite_input_ || other.sum_saw_infinite_input_;
        return Status::kSuccess;
      }
      const Numeric128 lhs_num =
          total_is_numeric
              ? numeric_total
              : (sum_is_uint64 ? Numeric128::FromUint64(uint_total, 0)
                               : Numeric128::FromInt64(int_total, 0));
      const Numeric128 rhs_num =
          other.total_is_numeric
              ? other.numeric_total
              : (other.sum_is_uint64
                     ? Numeric128::FromUint64(other.uint_total, 0)
                     : Numeric128::FromInt64(other.int_total, 0));
      ASSIGN_OR_RETURN(Numeric128, merged_num,
                       Numeric128::Add(lhs_num, rhs_num));
      numeric_total = merged_num;
      total_is_numeric = true;
      int_total = 0;
      uint_total = 0;
      sum_is_uint64 = false;
      count += other.count;
      return Status::kSuccess;
    }
    count += other.count;
    if (sum_is_uint64 || other.sum_is_uint64) {
      const platform::Int128 left =
          sum_is_uint64 ? static_cast<platform::Int128>(uint_total) : int_total;
      const platform::Int128 right =
          other.sum_is_uint64 ? static_cast<platform::Int128>(other.uint_total)
                              : other.int_total;
      const platform::Int128 next = left + right;
      constexpr platform::Int128 max_uint64 =
          std::numeric_limits<uint64_t>::max();
      if (next < 0 || next > max_uint64) {
        return StatusError(StatusCode::kIsInfinity, "uint64 overflow in SUM");
      }
      sum_is_uint64 = true;
      uint_total = static_cast<uint64_t>(next);
      int_total = 0;
    } else {
      int64_t updated = 0;
      if (__builtin_add_overflow(int_total, other.int_total, &updated)) {
        return StatusError(StatusCode::kIsInfinity, "integer overflow in SUM");
      }
      int_total = updated;
    }
    total += other.total;
    total_is_double = total_is_double || other.total_is_double;
    sum_saw_infinite_input_ =
        sum_saw_infinite_input_ || other.sum_saw_infinite_input_;
    return Status::kSuccess;
  }
  if (type == AggregationType::kAvg) {
    if (total_is_numeric || other.total_is_numeric) {
      if (total_is_numeric && other.total_is_numeric) {
        ASSIGN_OR_RETURN(Numeric128, merged_num,
                         Numeric128::Add(numeric_total, other.numeric_total));
        numeric_total = merged_num;
      } else if (other.total_is_numeric && count == 0) {
        numeric_total = other.numeric_total;
        total_is_numeric = true;
      } else if (total_is_numeric && other.count == 0) {
        // Keep numeric_total intact.
      } else {
        if (total_is_numeric) {
          total += numeric_total.ToDouble();
          numeric_total = Numeric128::Zero(0);
          total_is_numeric = false;
        }
        total += other.total_is_numeric ? other.numeric_total.ToDouble()
                                        : other.total;
        total_is_double = true;
      }
      count += other.count;
      return Status::kSuccess;
    }
    count += other.count;
    total += other.total;
    return Status::kSuccess;
  }
  saw_nan_ = saw_nan_ || other.saw_nan_;
  count += other.count;
  if (!saw_nan_) {
    if (extreme.IsNull()) {
      extreme = other.extreme;
    } else if (!other.extreme.IsNull()) {
      ASSIGN_OR_RETURN(bool, other_better,
                       type == AggregationType::kMin
                           ? other.extreme.TryLess(extreme)
                           : extreme.TryLess(other.extreme));
      if (other_better) {
        extreme = other.extreme;
      }
    }
  }
  return Status::kSuccess;
}

bool AggregateAccumulator::CanSerializePartial() const noexcept {
  if ((cold_ != nullptr && cold_->buffer_ != nullptr) || distinct_mode_ ||
      expression == nullptr || expression->NeedsGroupContext() ||
      (expression->Distinct() &&
       !IsIdempotentDistinctInsensitive(core_type_))) {
    return false;
  }
  switch (core_type_) {
    case AggregationType::kCount:
    case AggregationType::kCountIf:
    case AggregationType::kSum:
    case AggregationType::kAvg:
    case AggregationType::kMin:
    case AggregationType::kMax:
    case AggregationType::kLogicalAnd:
    case AggregationType::kLogicalOr:
    case AggregationType::kBitAnd:
    case AggregationType::kBitOr:
    case AggregationType::kBitXor:
    case AggregationType::kAnyValue:
      return true;
    default:
      return false;
  }
}

namespace {

template <typename T>
void AppendAggPod(T v, std::string* dst) {
  // append() alone avoids the zero-fill that resize() would perform on the
  // bytes this memcpy would immediately overwrite anyway.
  dst->append(reinterpret_cast<const char*>(&v), sizeof(T));
}

template <typename T>
Status ReadAggPod(std::string_view* src, T* out) {
  if (src->size() < sizeof(T)) {
    return StatusError(StatusCode::kCorrupt,
                       "truncated partial aggregate state");
  }
  src->copy(reinterpret_cast<char*>(out), sizeof(T));
  src->remove_prefix(sizeof(T));
  return Status::kSuccess;
}

}  // namespace

Status AggregateAccumulator::SerializePartialState(std::string* dst) const {
  if (dst == nullptr || !CanSerializePartial()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "aggregate cannot serialize partial state");
  }
  switch (core_type_) {
    case AggregationType::kCount:
    case AggregationType::kCountIf:
      AppendAggPod(count, dst);
      return Status::kSuccess;
    case AggregationType::kSum: {
      AppendAggPod(count, dst);
      AppendAggPod(int_total, dst);
      AppendAggPod(uint_total, dst);
      AppendAggPod(total, dst);
      const auto flags = static_cast<uint8_t>(
          (sum_is_uint64 ? 1U : 0U) | (total_is_double ? 2U : 0U) |
          (sum_saw_infinite_input_ ? 4U : 0U) | (total_is_numeric ? 8U : 0U));
      AppendAggPod(flags, dst);
      if (total_is_numeric) {
        AppendAggPod(numeric_total.RawHi(), dst);
        AppendAggPod(numeric_total.RawLo(), dst);
        AppendAggPod(numeric_total.Scale(), dst);
      }
      return Status::kSuccess;
    }
    case AggregationType::kAvg:
      AppendAggPod(count, dst);
      AppendAggPod(total, dst);
      AppendAggPod(static_cast<uint8_t>(total_is_numeric ? 1U : 0U), dst);
      if (total_is_numeric) {
        AppendAggPod(numeric_total.RawHi(), dst);
        AppendAggPod(numeric_total.RawLo(), dst);
        AppendAggPod(numeric_total.Scale(), dst);
      }
      return Status::kSuccess;
    case AggregationType::kMin:
    case AggregationType::kMax:
      AppendAggPod(count, dst);
      AppendAggPod(static_cast<uint8_t>(saw_nan_ ? 1U : 0U), dst);
      return EncodeSpillValue(extreme, dst);
    case AggregationType::kLogicalAnd:
    case AggregationType::kLogicalOr:
      return EncodeSpillValue(extreme, dst);
    case AggregationType::kBitAnd:
    case AggregationType::kBitOr:
    case AggregationType::kBitXor:
      if (cold_ == nullptr) {
        AppendAggPod(int64_t{0}, dst);
        AppendAggPod(uint8_t{0}, dst);
        AppendAggPod(uint8_t{0}, dst);
      } else {
        AppendAggPod(cold_->bit_acc_, dst);
        AppendAggPod(static_cast<uint8_t>(cold_->bit_saw_value_ ? 1U : 0U),
                     dst);
        AppendAggPod(static_cast<uint8_t>(cold_->bit_is_uint64_ ? 1U : 0U),
                     dst);
      }
      return Status::kSuccess;
    case AggregationType::kAnyValue:
      AppendAggPod(
          static_cast<uint8_t>(cold_ != nullptr && cold_->saw_any_ ? 1U : 0U),
          dst);
      return EncodeSpillValue(extreme, dst);
    default:
      return StatusError(StatusCode::kInvalidArgument,
                         "unsupported aggregate partial serialization");
  }
}

Status AggregateAccumulator::MergeSerializedPartialState(
    std::string_view* src) {
  return MergeSerializedPartialState(src, AnalyzeShape(expression, nullptr));
}

Status AggregateAccumulator::MergeSerializedPartialState(std::string_view* src,
                                                         const Shape& shape) {
  if (src == nullptr || !CanSerializePartial()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "aggregate cannot merge serialized partial state");
  }
  switch (core_type_) {
    case AggregationType::kCount:
    case AggregationType::kCountIf: {
      int64_t other_count = 0;
      RETURN_IF_FAIL(ReadAggPod(src, &other_count));
      count += other_count;
      return Status::kSuccess;
    }
    case AggregationType::kSum: {
      AggregateAccumulator tmp(expression, shape);
      uint8_t flags = 0;
      RETURN_IF_FAIL(ReadAggPod(src, &tmp.count));
      RETURN_IF_FAIL(ReadAggPod(src, &tmp.int_total));
      RETURN_IF_FAIL(ReadAggPod(src, &tmp.uint_total));
      RETURN_IF_FAIL(ReadAggPod(src, &tmp.total));
      RETURN_IF_FAIL(ReadAggPod(src, &flags));
      tmp.sum_is_uint64 = (flags & 1U) != 0U;
      tmp.total_is_double = (flags & 2U) != 0U;
      tmp.sum_saw_infinite_input_ = (flags & 4U) != 0U;
      tmp.total_is_numeric = (flags & 8U) != 0U;
      if (tmp.total_is_numeric) {
        int64_t hi = 0;
        uint64_t lo = 0;
        uint8_t scale = 0;
        RETURN_IF_FAIL(ReadAggPod(src, &hi));
        RETURN_IF_FAIL(ReadAggPod(src, &lo));
        RETURN_IF_FAIL(ReadAggPod(src, &scale));
        tmp.numeric_total = Numeric128::FromRaw(hi, lo, scale);
      }
      return Merge(tmp);
    }
    case AggregationType::kAvg: {
      AggregateAccumulator tmp(expression, shape);
      uint8_t is_numeric = 0;
      RETURN_IF_FAIL(ReadAggPod(src, &tmp.count));
      RETURN_IF_FAIL(ReadAggPod(src, &tmp.total));
      RETURN_IF_FAIL(ReadAggPod(src, &is_numeric));
      tmp.total_is_numeric = (is_numeric != 0U);
      if (tmp.total_is_numeric) {
        int64_t hi = 0;
        uint64_t lo = 0;
        uint8_t scale = 0;
        RETURN_IF_FAIL(ReadAggPod(src, &hi));
        RETURN_IF_FAIL(ReadAggPod(src, &lo));
        RETURN_IF_FAIL(ReadAggPod(src, &scale));
        tmp.numeric_total = Numeric128::FromRaw(hi, lo, scale);
      }
      return Merge(tmp);
    }
    case AggregationType::kMin:
    case AggregationType::kMax: {
      AggregateAccumulator tmp(expression, shape);
      uint8_t other_nan = 0;
      RETURN_IF_FAIL(ReadAggPod(src, &tmp.count));
      RETURN_IF_FAIL(ReadAggPod(src, &other_nan));
      tmp.saw_nan_ = (other_nan != 0U);
      ASSIGN_OR_RETURN(Value, other_extreme, DecodeSpillValue(src));
      tmp.extreme = std::move(other_extreme);
      return Merge(tmp);
    }
    case AggregationType::kLogicalAnd:
    case AggregationType::kLogicalOr: {
      ASSIGN_OR_RETURN(Value, other_val, DecodeSpillValue(src));
      if (!other_val.IsNull()) {
        RETURN_IF_FAIL(Add(other_val));
      }
      return Status::kSuccess;
    }
    case AggregationType::kBitAnd:
    case AggregationType::kBitOr:
    case AggregationType::kBitXor: {
      int64_t other_acc = 0;
      uint8_t other_saw = 0;
      uint8_t other_uint = 0;
      RETURN_IF_FAIL(ReadAggPod(src, &other_acc));
      RETURN_IF_FAIL(ReadAggPod(src, &other_saw));
      RETURN_IF_FAIL(ReadAggPod(src, &other_uint));
      if (other_saw != 0U) {
        Value v(other_acc);
        if (other_uint != 0U) {
          v.SetUnsigned();
        }
        RETURN_IF_FAIL(Add(v));
      }
      return Status::kSuccess;
    }
    case AggregationType::kAnyValue: {
      uint8_t other_saw = 0;
      RETURN_IF_FAIL(ReadAggPod(src, &other_saw));
      ASSIGN_OR_RETURN(Value, other_val, DecodeSpillValue(src));
      if (other_saw != 0U && (cold_ == nullptr || !cold_->saw_any_)) {
        extreme = std::move(other_val);
        EnsureCold().saw_any_ = true;
      }
      return Status::kSuccess;
    }
    default:
      return StatusError(StatusCode::kInvalidArgument,
                         "unsupported aggregate partial merge");
  }
}

Status AggregateAccumulator::Add(const Value& value) {
  if (IsDone()) {
    return Status::kSuccess;
  }
  if (cold_ != nullptr && cold_->buffer_ != nullptr) {
    cold_->buffer_->push_back(ColdState::BufferedRow{.value = value,
                                                     .order_keys = {},
                                                     .condition = Value(),
                                                     .auxiliary = Value(),
                                                     .trailing_values = {}});
    return Status::kSuccess;
  }
  // Streaming fast lanes for the two multi-million-input kinds (Q18/Q21
  // GROUP BY shapes).  Mirrors TryApplyCore exactly for these shapes -- NULL
  // inputs are ignored, COUNT(DISTINCT) and UINT64 promotion stay on the
  // general path, SUM overflow still raises -- while skipping the repeated
  // virtual GetType() dispatches per input row.
  if (core_type_ == AggregationType::kCount && !distinct_mode_) {
    if (!value.IsNull()) {
      ++count;
    }
    return Status::kSuccess;
  }
  if (core_type_ == AggregationType::kSum && !distinct_mode_ &&
      !sum_is_uint64 && !total_is_numeric && value.type == ValueType::kInt64 &&
      !value.IsNull() && !value.IsUnsigned()) {
    // Signed accumulation keeps negative inputs exact (GoogleSQL SUM raises
    // on INT64 overflow rather than wrapping).
    int64_t updated = 0;
    if (__builtin_add_overflow(int_total, value.value.int_value, &updated)) {
      return StatusError(StatusCode::kIsInfinity, "integer overflow in SUM");
    }
    int_total = updated;
    ++count;
    return Status::kSuccess;
  }
  return TryApplyCore(value);
}

StatusOr<Value> AggregateAccumulator::TryFinish() {
  // Replay buffered rows: gate through the HAVING modifier, apply inner
  // ORDER BY / LIMIT, then feed the survivors into the streaming logic
  // (or build the ARRAY/STRING payload directly).
  if (cold_ != nullptr && cold_->buffer_ != nullptr) {
    if (expression == nullptr) {
      return StatusError(StatusCode::kInvalidArgument,
                         "aggregate accumulator has no expression");
    }
    std::vector<ColdState::BufferedRow>& rows = *cold_->buffer_;
    if (expression->Having() != AggregateHavingModifier::kNone) {
      bool saw_threshold = false;
      Value threshold;
      for (const ColdState::BufferedRow& row : rows) {
        if (row.condition.IsNull()) {
          continue;
        }
        if (!saw_threshold) {
          threshold = row.condition;
          saw_threshold = true;
        } else if (expression->Having() == AggregateHavingModifier::kMax) {
          ASSIGN_OR_RETURN(bool, less, threshold.TryLess(row.condition));
          if (less) {
            threshold = row.condition;
          }
        } else {
          ASSIGN_OR_RETURN(bool, less, row.condition.TryLess(threshold));
          if (less) {
            threshold = row.condition;
          }
        }
      }
      std::vector<ColdState::BufferedRow> gated;
      gated.reserve(rows.size());
      for (ColdState::BufferedRow& row : rows) {
        if (saw_threshold && !row.condition.IsNull() &&
            row.condition == threshold) {
          gated.push_back(std::move(row));
        }
      }
      rows = std::move(gated);
    }
    if (!expression->InnerOrderBy().empty()) {
      const auto& terms = expression->InnerOrderBy();
      std::stable_sort(rows.begin(), rows.end(),
                       [&](const ColdState::BufferedRow& left,
                           const ColdState::BufferedRow& right) {
                         for (size_t t = 0; t < terms.size(); ++t) {
                           const WindowOrderTerm& term = terms[t];
                           const Value& a = t < left.order_keys.size()
                                                ? left.order_keys[t]
                                                : Value();
                           const Value& b = t < right.order_keys.size()
                                                ? right.order_keys[t]
                                                : Value();
                           const bool a_null = a.IsNull();
                           const bool b_null = b.IsNull();
                           if (a_null && b_null) {
                             continue;
                           }
                           const bool nulls_first =
                               term.nulls_first.value_or(term.ascending);
                           if (a_null) {
                             return nulls_first;
                           }
                           if (b_null) {
                             return !nulls_first;
                           }
                           {
                             const int c = CompareForOrderBy(a, b);
                             if (c == 0) {
                               continue;  // Tie: the next ORDER BY key decides.
                             }
                             const bool a_less = c < 0;
                             return term.ascending ? a_less : !a_less;
                           }
                         }
                         return false;
                       });
    }
    // Inner LIMIT applies to the post-DISTINCT / post-NULL-filter element
    // stream, not to the raw buffered rows. Count accepted elements: IGNORE
    // NULLS / DISTINCT removal happens inside TryApplyCore, so truncating
    // `rows` up front would drop elements the user should still see.
    const bool limited =
        expression->InnerLimit().has_value() &&
        (expression->GetType() == AggregationType::kArrayAgg ||
         expression->GetType() == AggregationType::kStringAgg ||
         expression->GetType() == AggregationType::kArrayConcatAgg);
    const size_t limit = limited ? *expression->InnerLimit() : 0;
    const bool is_concat_agg =
        expression->GetType() == AggregationType::kArrayConcatAgg;
    for (const ColdState::BufferedRow& row : rows) {
      // GoogleSQL: ARRAY_CONCAT_AGG LIMIT bounds the number of non-NULL input
      // arrays (an empty array counts as 1), not the number of flattened output
      // elements.
      if (limited && (is_concat_agg ? cold_->concat_array_count_
                                    : cold_->array_values_.size()) >= limit) {
        break;
      }
      RETURN_IF_FAIL(
          TryApplyCore(row.value, row.trailing_values, row.order_keys));
      // STRING_AGG delimiter comes from the first buffered row.
      if (expression->GetType() == AggregationType::kStringAgg &&
          !cold_->delimiter_.has_value()) {
        if (!row.auxiliary.IsNull()) {
          // Raw text: AsString wraps VARCHAR values in display quotes.
          const Value& delim = row.auxiliary;
          cold_->delimiter_ = delim.type == ValueType::kVarChar ||
                                      delim.type == ValueType::kBytes
                                  ? std::string(delim.value.varchar_value)
                                  : delim.AsString();
        } else if (expression->SecondaryArg()) {
          // A delimiter argument that evaluates to NULL is rejected by
          // GoogleSQL instead of falling back to a default separator.
          return StatusError(StatusCode::kInvalidArgument,
                             "STRING_AGG delimiter must not be NULL");
        }
      }
    }
    cold_->buffer_.reset();  // replayed
  }
  switch (expression->GetType()) {
    case AggregationType::kCount:
      return Value(count);
    case AggregationType::kAvg:
      if (count == 0) {
        return Value();
      }
      if (total_is_numeric) {
        ASSIGN_OR_RETURN(
            Numeric128, avg,
            Numeric128::Divide(numeric_total, Numeric128::FromInt64(count, 0)));
        return Value::Numeric(avg);
      }
      return Value((total + static_cast<double>(int_total)) /
                   static_cast<double>(count));
    case AggregationType::kSum:
      if (count == 0) {
        return Value();
      }
      if (total_is_numeric) {
        return Value::Numeric(numeric_total);
      }
      if (sum_is_uint64 && !total_is_double) {
        return Value(static_cast<int64_t>(uint_total)).WithUnsigned();
      }
      if (!total_is_double && total == 0.0) {
        return Value(int_total);
      }
      {
        const double sum_result =
            total + (sum_is_uint64 ? static_cast<double>(uint_total)
                                   : static_cast<double>(int_total));
        if (!sum_saw_infinite_input_ && std::isinf(sum_result)) {
          // Finite inputs whose sum leaves the double range overflow:
          // GoogleSQL raises instead of returning inf.
          return StatusError(StatusCode::kIsInfinity,
                             "SUM overflow: result is infinite");
        }
        return Value(sum_result);
      }
    case AggregationType::kMin:
    case AggregationType::kMax:
      // GoogleSQL: any NaN in the group makes MIN/MAX NaN.
      if (saw_nan_) {
        return Value(std::numeric_limits<double>::quiet_NaN());
      }
      return extreme;
    case AggregationType::kLogicalAnd:
    case AggregationType::kLogicalOr:
      // No non-NULL input: LOGICAL_AND/OR are NULL, not vacuously true.
      return extreme.IsNull() ? Value() : extreme;
    case AggregationType::kArrayAgg: {
      // An empty input produces a NULL array, not an empty one.
      if (cold_ == nullptr || cold_->array_values_.empty()) {
        return Value();
      }
      // Prefer the statically inferred element type (BOOL/INT32/... are
      // indistinguishable from INT64 in runtime values); the constructor
      // resolved plain column references against the input schema.
      // VARCHAR columns back both STRING and TIMESTAMP (the engine has no
      // dedicated TIMESTAMP value type), so a schema-resolved STRING is
      // still upgraded when the buffered values carry the canonical
      // zoned-timestamp shape; without this the schema resolution turns
      // every ARRAY_AGG over TIMESTAMP into ARRAY<STRING>.
      std::string element_type = cold_->resolved_element_type_;
      if (element_type.empty()) {
        for (const Value& value : cold_->array_values_) {
          if (!value.IsNull()) {
            element_type = RuntimeElementSqlType(value);
            break;
          }
        }
      }
      if (element_type == "STRING") {
        for (const Value& value : cold_->array_values_) {
          if (!value.IsNull()) {
            if (value.type == ValueType::kVarChar &&
                LooksLikeZonedTimestampText(value.value.varchar_value)) {
              element_type = "TIMESTAMP";
            }
            break;
          }
        }
      }
      if (element_type.empty()) {
        element_type = "INT64";
      }
      return Value::Array(cold_->array_values_, std::move(element_type));
    }
    case AggregationType::kStringAgg: {
      // No rows: STRING_AGG is NULL, not the empty string.
      if (cold_ == nullptr || cold_->array_values_.empty()) {
        return Value();
      }
      // STRING_AGG(BYTES[, BYTES]) concatenates raw bytes and returns BYTES;
      // AsString() would splice the b"..." display form into the result.
      bool bytes = false;
      for (const Value& element : cold_->array_values_) {
        if (!element.IsNull()) {
          bytes = element.type == ValueType::kBytes;
          break;
        }
      }
      std::string out;
      out.reserve(cold_->array_values_.size());
      for (size_t i = 0; i < cold_->array_values_.size(); ++i) {
        if (i != 0U) {
          out += cold_->delimiter_.value_or(",");
        }
        // Raw text, not AsString(): AsString wraps VARCHAR values in quotes.
        const Value& element = cold_->array_values_[i];
        if (element.IsNull()) {
          continue;
        }
        out += element.type == ValueType::kVarChar ||
                       element.type == ValueType::kBytes
                   ? std::string(element.value.varchar_value)
                   : element.AsString();
      }
      return bytes ? Value::Bytes(std::move(out)) : Value(std::move(out));
    }
    case AggregationType::kCountIf:
      return Value(count);
    case AggregationType::kAnyValue:
      return (cold_ != nullptr && cold_->saw_any_) ? extreme : Value();
    case AggregationType::kVarPop: {
      if (count == 0 || cold_ == nullptr) {
        return Value();
      }
      const platform::ExtendedFloat ssd =
          cold_->stat_.sxx < 0 ? platform::ExtendedFloat{0} : cold_->stat_.sxx;
      return Value(static_cast<double>(ssd / count));
    }
    case AggregationType::kVarSamp: {
      if (count < 2 || cold_ == nullptr) {
        return Value();
      }
      const platform::ExtendedFloat ssd =
          cold_->stat_.sxx < 0 ? platform::ExtendedFloat{0} : cold_->stat_.sxx;
      return Value(static_cast<double>(ssd / (count - 1)));
    }
    case AggregationType::kStddevPop: {
      if (count == 0 || cold_ == nullptr) {
        return Value();
      }
      const platform::ExtendedFloat ssd =
          cold_->stat_.sxx < 0 ? platform::ExtendedFloat{0} : cold_->stat_.sxx;
      return Value(static_cast<double>(platform::Sqrt(ssd / count)));
    }
    case AggregationType::kStddevSamp: {
      if (count < 2 || cold_ == nullptr) {
        return Value();
      }
      const platform::ExtendedFloat ssd =
          cold_->stat_.sxx < 0 ? platform::ExtendedFloat{0} : cold_->stat_.sxx;
      return Value(static_cast<double>(platform::Sqrt(ssd / (count - 1))));
    }
    case AggregationType::kCovarPop: {
      if (count == 0 || cold_ == nullptr) {
        return Value();
      }
      const platform::ExtendedFloat mx = cold_->stat_.sx / count;
      const platform::ExtendedFloat my = cold_->stat_.sy / count;
      const platform::ExtendedFloat sdd = cold_->stat_.sxy - (count * mx * my);
      return Value(static_cast<double>(sdd / count));
    }
    case AggregationType::kCovarSamp: {
      if (count < 2 || cold_ == nullptr) {
        return Value();
      }
      const platform::ExtendedFloat mx = cold_->stat_.sx / count;
      const platform::ExtendedFloat my = cold_->stat_.sy / count;
      const platform::ExtendedFloat sdd = cold_->stat_.sxy - (count * mx * my);
      return Value(static_cast<double>(sdd / (count - 1)));
    }
    case AggregationType::kCorr: {
      if (count < 2 || cold_ == nullptr) {
        return Value();
      }
      const platform::ExtendedFloat mx = cold_->stat_.sx / count;
      const platform::ExtendedFloat my = cold_->stat_.sy / count;
      const platform::ExtendedFloat sdd = cold_->stat_.sxy - (count * mx * my);
      const platform::ExtendedFloat vx = cold_->stat_.sxx - (count * mx * mx);
      const platform::ExtendedFloat vy = cold_->stat_.syy - (count * my * my);
      if (vx <= 0 || vy <= 0) {
        return Value(std::numeric_limits<double>::quiet_NaN());
      }
      return Value(static_cast<double>(sdd / platform::Sqrt(vx * vy)));
    }
    case AggregationType::kMode: {
      // First-insertion order + strictly-greater comparison keeps the first
      // value to reach the maximum count; no non-NULL input yields NULL.
      if (cold_ == nullptr) {
        return Value();
      }
      Value best;
      int64_t best_count = -1;
      for (size_t i = 0; i < cold_->mode_values_.size(); ++i) {
        if (cold_->mode_counts_[i] > best_count) {
          best_count = cold_->mode_counts_[i];
          best = cold_->mode_values_[i];
        }
      }
      return best;
    }
    case AggregationType::kRegrCount:
      // Number of non-NULL (y, x) pairs; defined (0) even on empty input.
      return Value(count);
    case AggregationType::kRegrSlope:
    case AggregationType::kRegrIntercept:
    case AggregationType::kRegrR2:
    case AggregationType::kRegrAvgX:
    case AggregationType::kRegrAvgY:
    case AggregationType::kRegrSxx:
    case AggregationType::kRegrSyy:
    case AggregationType::kRegrSxy: {
      if (count == 0 || cold_ == nullptr) {
        return Value();
      }
      // x is the trailing argument, y the child: Σx lives in sx.
      const platform::ExtendedFloat mx = cold_->stat_.sx / count;
      const platform::ExtendedFloat my = cold_->stat_.sy / count;
      const platform::ExtendedFloat sxy = cold_->stat_.sxy - (count * mx * my);
      const platform::ExtendedFloat sxx = cold_->stat_.sxx - (count * mx * mx);
      const platform::ExtendedFloat syy = cold_->stat_.syy - (count * my * my);
      switch (expression->GetType()) {
        case AggregationType::kRegrAvgX:
          return Value(static_cast<double>(mx));
        case AggregationType::kRegrAvgY:
          return Value(static_cast<double>(my));
        case AggregationType::kRegrSxx:
          return Value(static_cast<double>(sxx));
        case AggregationType::kRegrSyy:
          return Value(static_cast<double>(syy));
        case AggregationType::kRegrSxy:
          return Value(static_cast<double>(sxy));
        case AggregationType::kRegrSlope:
          // A constant x column leaves the slope undefined: NULL, like the
          // SQL standard's division-by-zero convention for REGR_*.
          if (count < 2 || sxx <= 0) {
            return Value();
          }
          return Value(static_cast<double>(sxy / sxx));
        case AggregationType::kRegrIntercept:
          if (count < 2 || sxx <= 0) {
            return Value();
          }
          return Value(static_cast<double>(my - ((sxy / sxx) * mx)));
        case AggregationType::kRegrR2: {
          // R² is the squared correlation; undefined when either side is
          // constant.
          if (count < 2 || sxx <= 0 || syy <= 0) {
            return Value();
          }
          const auto r2 = static_cast<double>((sxy * sxy) / (sxx * syy));
          return Value(std::clamp(r2, 0.0, 1.0));  // R^2 is in [0,1]
        }
        default:
          return Value();
      }
    }
    case AggregationType::kApproxQuantiles: {
      // No rows reached the aggregate (empty input): the result is a NULL
      // array rather than an error.
      if (cold_ == nullptr || !cold_->quantile_count_valid_ ||
          !cold_->approx_quantiles_ || cold_->approx_quantiles_->Empty()) {
        return Value();
      }
      const int64_t number = cold_->quantile_count_;
      std::vector<Value> picked =
          cold_->approx_quantiles_->ExtractQuantiles(number);
      std::string element_type = cold_->resolved_element_type_;
      if (element_type.empty()) {
        element_type = cold_->approx_quantiles_->InferElementTypeName();
      }
      if (element_type == "BOOL") {
        // Boolean inputs materialize as text; report canonical INT64
        // truth values so downstream BOOL handling sees real booleans.
        for (Value& value : picked) {
          if (value.type == ValueType::kVarChar) {
            value = Value(value.value.varchar_value == "true" ? int64_t{1}
                                                              : int64_t{0});
          }
        }
      }
      return Value::Array(std::move(picked), std::move(element_type));
    }
    case AggregationType::kApproxTopCount: {
      if (cold_ == nullptr || !cold_->top_count_valid_ ||
          cold_->top_count_values_.empty()) {
        return Value();
      }
      const int64_t number = cold_->top_count_limit_;
      std::vector<size_t> order(cold_->top_count_values_.size());
      for (size_t i = 0; i < order.size(); ++i) {
        order[i] = i;
      }
      std::stable_sort(order.begin(), order.end(), [&](size_t a, size_t b) {
        return cold_->top_count_counts_[a] > cold_->top_count_counts_[b];
      });
      std::vector<Value> elements;
      for (size_t idx : order) {
        if (std::cmp_greater_equal(elements.size(), number)) {
          break;
        }
        elements.emplace_back(
            TopEntryString(cold_->top_count_values_[idx], "count",
                           std::to_string(cold_->top_count_counts_[idx])));
      }
      // Struct entries ride as text payloads; the "STRING" element type
      // lets the compliance matcher compare struct content field-wise.
      return Value::Array(std::move(elements), "STRING");
    }
    case AggregationType::kApproxTopSum: {
      if (cold_ == nullptr || !cold_->top_count_valid_ ||
          cold_->top_sums_.empty()) {
        return Value();
      }
      const int64_t number = cold_->top_count_limit_;
      std::vector<size_t> order(cold_->top_sums_.size());
      for (size_t i = 0; i < order.size(); ++i) {
        order[i] = i;
      }
      // Highest sum first; entries whose weights were all NULL rank last.
      std::stable_sort(order.begin(), order.end(), [&](size_t a, size_t b) {
        const ColdState::SumWeight& left = cold_->top_sums_[a];
        const ColdState::SumWeight& right = cold_->top_sums_[b];
        if (left.weights == 0 || right.weights == 0) {
          return left.weights != 0 && right.weights == 0;
        }
        return left.sum > right.sum;
      });
      bool any_double = false;
      for (const ColdState::SumWeight& weight : cold_->top_sums_) {
        any_double = any_double || weight.is_double;
      }
      std::vector<Value> elements;
      for (size_t idx : order) {
        if (std::cmp_greater_equal(elements.size(), number)) {
          break;
        }
        const ColdState::SumWeight& weight = cold_->top_sums_[idx];
        std::string sum_text;
        if (weight.weights == 0) {
          sum_text = "null";
        } else {
          const auto as_double = static_cast<double>(weight.sum);
          sum_text = any_double ? FormatWeightDouble(as_double)
                                : std::to_string(weight.int_sum);
        }
        elements.emplace_back(TopEntryString(weight.value, "sum", sum_text));
      }
      return Value::Array(std::move(elements), "STRING");
    }
    case AggregationType::kBitAnd:
    case AggregationType::kBitOr:
    case AggregationType::kBitXor:
      return (cold_ != nullptr && cold_->bit_saw_value_)
                 ? (cold_->bit_is_uint64_
                        ? Value(cold_->bit_acc_).WithUnsigned()
                        : Value(cold_->bit_acc_))
                 : Value();
    case AggregationType::kArrayConcatAgg:
      if (cold_ == nullptr || cold_->concat_array_count_ == 0) {
        // No non-NULL input arrays reached the accumulator: NULL array.
        return Value();
      }
      if (cold_->concat_elem_type_.empty()) {
        cold_->concat_elem_type_ = "INT64";
      }
      return Value::Array(cold_->array_values_, cold_->concat_elem_type_);
    case AggregationType::kElementwiseSum:
    case AggregationType::kElementwiseAvg: {
      const bool is_avg =
          expression->GetType() == AggregationType::kElementwiseAvg;
      if (cold_ == nullptr || !cold_->ew_any_input_) {
        // All input arrays were NULL: NULL result.
        return Value();
      }
      auto mapped_elem_type = [](const std::string& input) {
        std::string upper;
        upper.reserve(input.size());
        for (char c : input) {
          upper.push_back(
              static_cast<char>(std::toupper(static_cast<unsigned char>(c))));
        }
        if (upper.find("UINT") != std::string::npos) {
          return "UINT64";
        }
        if (upper.find("DOUBLE") != std::string::npos ||
            upper.find("FLOAT") != std::string::npos) {
          return "DOUBLE";
        }
        return "INT64";
      };
      std::vector<Value> elements;
      elements.reserve(cold_->ew_len_);
      for (size_t i = 0; i < cold_->ew_len_; ++i) {
        if (cold_->ew_count_[i] == 0) {
          elements.emplace_back();
          continue;
        }
        if (is_avg || cold_->ew_saw_double_[i]) {
          const double sum = cold_->ew_double_sum_[i] +
                             static_cast<double>(cold_->ew_int_sum_[i]);
          elements.push_back(
              is_avg ? Value(sum / static_cast<double>(cold_->ew_count_[i]))
                     : Value(sum));
        } else {
          elements.emplace_back(cold_->ew_int_sum_[i]);
        }
      }
      const std::string elem_type =
          is_avg ? "DOUBLE" : mapped_elem_type(cold_->ew_input_elem_type_);
      return Value::Array(std::move(elements), elem_type);
    }
    case AggregationType::kHllMerge:
      if (cold_ == nullptr || cold_->sketch_type_ == 0) {
        return Value(int64_t{0});
      }
      return FinishSketch(/*extract_count=*/true);
    // These two merge entry points intentionally share the same finalization.
    // NOLINTNEXTLINE(bugprone-branch-clone)
    case AggregationType::kHllMergePartial:
    case AggregationType::kKllMergePartial:
      return FinishSketch(/*extract_count=*/false);
    case AggregationType::kHllInit:
    case AggregationType::kKllInitInt64:
    case AggregationType::kKllInitUint64:
    case AggregationType::kKllInitDouble:
      return FinishSketch(/*extract_count=*/false);
    case AggregationType::kApproxCountDistinct:
      return Value((cold_ != nullptr && cold_->approx_distinct_)
                       ? cold_->approx_distinct_->Estimate()
                       : int64_t{0});
    case AggregationType::kPercentileDisc: {
      // GoogleSQL semantics: NULL inputs are ignored, NaN sorts before every
      // other value (including -inf), and PERCENTILE_DISC accepts any
      // orderable input type and returns an actual input element (type
      // preserved), mirroring executor/detail/window_eval.cpp.
      if (cold_ == nullptr || !cold_->percentile_p_valid_ ||
          cold_->percentile_originals_.empty()) {
        return Value();
      }
      std::sort(cold_->percentile_originals_.begin(),
                cold_->percentile_originals_.end(),
                [](const Value& a, const Value& b) {
                  if (a.IsNull() || b.IsNull()) {
                    return a.IsNull() && !b.IsNull();
                  }
                  const bool a_nan = a.type == ValueType::kDouble &&
                                     std::isnan(a.value.double_value);
                  const bool b_nan = b.type == ValueType::kDouble &&
                                     std::isnan(b.value.double_value);
                  if (a_nan || b_nan) {
                    return a_nan && !b_nan;
                  }
                  return CompareForOrderBy(a, b) < 0;
                });
      if (!std::isfinite(cold_->percentile_p_) || cold_->percentile_p_ < 0.0 ||
          cold_->percentile_p_ > 1.0) {
        return StatusError(StatusCode::kInvalidArgument,
                           "invalid percentile position");
      }
      // GoogleSQL PERCENTILE_DISC returns the first value with cume_dist >= p,
      // i.e. 0-based index max(1, ceil(p * n)) - 1 (0 when p == 0).
      const double disc_pos =
          std::ceil(cold_->percentile_p_ *
                    static_cast<double>(cold_->percentile_originals_.size()));
      const size_t pick =
          disc_pos <= 1.0 ? 0
                          : std::min(static_cast<size_t>(disc_pos) - 1,
                                     cold_->percentile_originals_.size() - 1);
      return cold_->percentile_originals_[pick];
    }
    case AggregationType::kPercentileCont: {
      // GoogleSQL semantics: default IGNORE NULLS (RESPECT NULLS sorts NULLs
      // before every value), NaN sorts before -inf, and linear interpolation
      // between NULL and a non-NULL value yields the non-NULL value.
      if (cold_ == nullptr) {
        return Value();
      }
      const size_t total_count =
          cold_->percentile_null_count_ + cold_->percentile_values_.size();
      if (!cold_->percentile_p_valid_ || total_count == 0) {
        return Value();
      }
      const auto nan_first = [](double x, double y) {
        const bool xn = std::isnan(x);
        const bool yn = std::isnan(y);
        if (xn || yn) {
          return xn && !yn;
        }
        return x < y;
      };
      std::sort(cold_->percentile_values_.begin(),
                cold_->percentile_values_.end(), nan_first);
      const double position =
          cold_->percentile_p_ * static_cast<double>(total_count - 1);
      // Defensive: p is validated in Add(), but a corrupted partial state must
      // not turn into an out-of-range index on a hostile deserialized value.
      if (!std::isfinite(position) || position < 0.0 ||
          position > static_cast<double>(total_count - 1)) {
        return StatusError(StatusCode::kInvalidArgument,
                           "invalid percentile position");
      }
      const auto low = static_cast<size_t>(std::floor(position));
      const auto high = static_cast<size_t>(std::ceil(position));
      const bool low_null = low < cold_->percentile_null_count_;
      const bool high_null = high < cold_->percentile_null_count_;
      if (low_null && high_null) {
        return Value();
      }
      if (low_null) {
        return Value(
            cold_->percentile_values_[high - cold_->percentile_null_count_]);
      }
      if (high_null) {
        return Value(
            cold_->percentile_values_[low - cold_->percentile_null_count_]);
      }
      const double a =
          cold_->percentile_values_[low - cold_->percentile_null_count_];
      const double b =
          cold_->percentile_values_[high - cold_->percentile_null_count_];
      // Guard the degenerate fractions: 0 * inf is NaN, so exact positions
      // must return the boundary value untouched. The weighted form
      // a*(1-f) + b*f matches the reference engine on infinite bounds.
      const double fraction = position - static_cast<double>(low);
      if (fraction <= 0.0) {
        return Value(a);
      }
      if (fraction >= 1.0 || a == b) {
        return Value(b);
      }
      return Value((a * (1.0 - fraction)) + (b * fraction));
    }
  }
  return Value();
}

}  // namespace tinylamb::relational_detail
