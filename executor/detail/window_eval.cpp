/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/window_eval.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <iostream>
#include <limits>
#include <map>
#include <memory>
#include <numeric>
#include <optional>
#include <ranges>
#include <span>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/hash.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/extended_float.hpp"
#include "common/platform/int128_conversion.hpp"
#include "common/platform/process.hpp"
#include "common/query_parallelism.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/columnar_table.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/flat_int_key_map.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/relational_sort_limit.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/detail/window_eval_internal.hpp"
#include "executor/query_memory.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/interval_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/rewrite.hpp"
#include "expression/window_function_expression.hpp"
#include "query/statement.hpp"
#include "type/collation.hpp"
#include "type/column.hpp"
#include "type/date.hpp"
#include "type/interval.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb::relational_detail {

namespace {

enum class PrefixFrameMode { kWholePartition, kRows, kPeer };
enum class PrefixOp { kCount, kSum, kAvg, kMin, kMax };

StatusOr<Relation> ExtendColumnarRelationWithWindowsImpl(
    TransactionContext& context, Relation&& input,
    std::span<const WindowFunctionCallExpression* const> win_nodes,
    std::span<const std::string> win_names, const Scope* outer,
    const CteMap& ctes, std::optional<std::span<const size_t>> keep_base_slots,
    bool record_window_timer);

}  // namespace

// Hash of a PARTITION BY key tuple. It only has to agree with the partition
// equality in the safe direction -- equal tuples must hash equally. Every
// non-interval VARCHAR component is hashed directly with
// HashFoldedForCollation (matching WorkTableRowHash), so binary-tagged,
// CI-tagged, and untagged equal strings always produce the same hash
// regardless of collation tag. Other types delegate to std::hash<Value>
// (which canonicalizes NULL, NaN, and interval values). A collision (e.g. a
// case-sensitive VARCHAR pair, or an INT64 and a UINT64 sharing bits) is
// harmless because PartitionKeyEq still decides.
size_t WindowPartitionKeyHash(const std::vector<Value>& key) {
  uint64_t hash = 0x9e3779b97f4a7c15ULL;
  // EqualUnderCollation folds BOTH sides when either operand is CI, and
  // ignores collation tags when comparing binary vs untagged strings. Hash
  // every non-interval VARCHAR (including nested STRUCT/ARRAY fields) with
  // HashWindowValue so equal tuples always land in the same bucket.
  for (const Value& value : key) {
    hash = HashCombine64(hash, HashWindowValue(value));
  }
  return static_cast<size_t>(hash);
}

const std::vector<Expression>* FindSharedPartitionKey(
    std::span<const WindowFunctionCallExpression* const> calls) {
  const std::vector<Expression>* shared = nullptr;
  for (const WindowFunctionCallExpression* call : calls) {
    if (call == nullptr) {
      return nullptr;
    }
    const std::vector<Expression>& partition_by = call->partition_by;
    if (shared == nullptr) {
      shared = &partition_by;
      continue;
    }
    if (partition_by.size() != shared->size()) {
      return nullptr;
    }
    for (size_t i = 0; i < partition_by.size(); ++i) {
      const std::string left = partition_by[i] == nullptr
                                   ? std::string()
                                   : partition_by[i]->ToString();
      const std::string right =
          (*shared)[i] == nullptr ? std::string() : (*shared)[i]->ToString();
      if (left != right) {
        return nullptr;
      }
    }
  }
  return shared;
}

namespace {

using FrameBounds = std::pair<size_t, size_t>;
using WindowNodeMap = std::map<const WindowFunctionCallExpression*, size_t>;
using ReplacementMap =
    std::unordered_map<const WindowFunctionCallExpression*, Expression>;

Status InvalidArg(const std::string& msg) {
  return StatusError(StatusCode::kInvalidArgument, msg);
}

Status InfError(const std::string& msg) {
  return StatusError(StatusCode::kIsInfinity, msg);
}

const WindowFunctionCallExpression* AsWindow(const Expression& expression) {
  if (expression && expression->Type() == TypeTag::kWindowFunctionExp) {
    return dynamic_cast<const WindowFunctionCallExpression*>(expression.get());
  }
  return nullptr;
}

bool HasWindowChildTag(TypeTag tag) {
  return tag == TypeTag::kBinaryExp || tag == TypeTag::kUnaryExp ||
         tag == TypeTag::kCaseExp || tag == TypeTag::kInExp ||
         tag == TypeTag::kFunctionCallExp || tag == TypeTag::kArrayExp ||
         tag == TypeTag::kCastExp;
}

void CollectWindows(const Expression& expression, WindowNodeMap* found) {
  if (!expression) {
    return;
  }
  if (const auto* window = AsWindow(expression)) {
    found->try_emplace(window, found->size());
    return;
  }
  if (HasWindowChildTag(expression->Type())) {
    for (const Expression& child : ExpressionChildren(expression)) {
      CollectWindows(child, found);
    }
  }
}

bool ContainsWindow(const Expression& expression) {
  WindowNodeMap found;
  CollectWindows(expression, &found);
  return !found.empty();
}

Expression Rebuild(const Expression& expression, const ReplacementMap& map) {
  if (!expression) {
    return expression;
  }
  if (const auto* window = AsWindow(expression)) {
    const auto found = map.find(window);
    return found != map.end() ? found->second : expression;
  }
  if (!HasWindowChildTag(expression->Type())) {
    return expression;
  }
  std::vector<Expression> children = ExpressionChildren(expression);
  bool changed = false;
  for (Expression& child : children) {
    Expression mapped = Rebuild(child, map);
    if (mapped != child) {
      changed = true;
      child = std::move(mapped);
    }
  }
  return changed ? WithExpressionChildren(expression, std::move(children))
                 : expression;
}

bool ValueLess(const Value& a, const Value& b, bool ascending,
               const std::optional<bool>& nulls_first = std::nullopt) {
  const bool nf = nulls_first.value_or(ascending);
  if (a.IsNull() || b.IsNull()) {
    return a.IsNull() && !b.IsNull() ? nf : (!a.IsNull() && b.IsNull() && !nf);
  }
  const bool a_nan =
      a.type == ValueType::kDouble && std::isnan(a.value.double_value);
  const bool b_nan =
      b.type == ValueType::kDouble && std::isnan(b.value.double_value);
  if (a_nan || b_nan) {
    return (a_nan != b_nan) && (ascending ? a_nan : b_nan);
  }
  try {
    return ascending ? a < b : b < a;
  } catch (...) {
    const int c = CompareForOrderBy(a, b);
    return ascending ? c < 0 : c > 0;
  }
}

bool WindowOrderLess(const Value& a, const Value& b,
                     const WindowOrderTerm& term) {
  if (a.type == ValueType::kVarChar && b.type == ValueType::kVarChar &&
      !a.IsInterval() && !b.IsInterval()) {
    const int cmp = CompareWithCollation(a, b);
    return term.ascending ? cmp < 0 : cmp > 0;
  }
  return ValueLess(a, b, term.ascending, term.nulls_first);
}

bool ValuesEqual(const Value& a, const Value& b) {
  if (a.IsNull() || b.IsNull()) {
    return a.IsNull() && b.IsNull();
  }
  if (a.type == ValueType::kDouble && b.type == ValueType::kDouble &&
      std::isnan(a.value.double_value) && std::isnan(b.value.double_value)) {
    return true;
  }
  try {
    return a == b;
  } catch (...) {
    return false;
  }
}

struct PartitionKeyHash {
  size_t operator()(const std::vector<Value>& key) const {
    return WindowPartitionKeyHash(key);
  }
};

struct PartitionKeyEq {
  bool operator()(const std::vector<Value>& a,
                  const std::vector<Value>& b) const {
    return a.size() == b.size() &&
           std::equal(a.begin(), a.end(), b.begin(), EqualUnderCollation);
  }
};

double NumericOf(const Value& value) {
  if (value.type == ValueType::kDouble) {
    return value.value.double_value;
  }
  if (value.type == ValueType::kNumeric) {
    return value.value.numeric_value.ToDouble();
  }
  return value.type == ValueType::kInt64
             ? static_cast<double>(value.value.int_value)
             : std::numeric_limits<double>::quiet_NaN();
}

platform::ExtendedFloat ExtFloatOf(const Value& value) {
  if (value.type == ValueType::kInt64) {
    return value.IsUnsigned()
               ? static_cast<platform::ExtendedFloat>(
                     static_cast<uint64_t>(value.value.int_value))
               : static_cast<platform::ExtendedFloat>(value.value.int_value);
  }
  return static_cast<platform::ExtendedFloat>(NumericOf(value));
}

size_t ParallelPartitionWorkers(size_t n, size_t parts) {
  return (n < 1024 || parts <= 1) ? 1
                                  : ParallelWorkerCount(std::min(
                                        parts, std::max<size_t>(2, n / 1024)));
}

std::string ElementSqlTypeOf(const Value& value) {
  switch (value.type) {
    case ValueType::kInt64:
      return value.IsUnsigned() ? "UINT64" : "INT64";
    case ValueType::kVarChar:
      return value.IsInterval() ? "INTERVAL" : "STRING";
    case ValueType::kArray:
      return "ARRAY<" + value.ArrayElementSqlType() + ">";
    default:
      return std::string(ElementSqlTypeName(value.type));
  }
}

std::string FirstNonNullSqlType(std::span<const Value> vals,
                                std::string_view fallback) {
  for (const Value& v : vals) {
    if (!v.IsNull()) {
      return ElementSqlTypeOf(v);
    }
  }
  return std::string(fallback);
}

std::string CanonicalWindowArrayElementType(std::string_view type) {
  std::string upper = AsciiToUpper(type);
  const size_t paren = upper.find('(');
  const std::string_view bare = paren == std::string_view::npos
                                    ? upper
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
  return (bare == "BOOLEAN" || bare == "BOOL") ? "BOOL" : upper;
}

bool IsConstantOffsetExpr(const Expression& expr) {
  if (!expr) {
    return false;
  }
  switch (expr->Type()) {
    case TypeTag::kConstantValue:
    case TypeTag::kIntervalExp:
      return true;
    case TypeTag::kUnaryExp:
    case TypeTag::kBinaryExp:
    case TypeTag::kCastExp:
    case TypeTag::kFunctionCallExp:
    case TypeTag::kCaseExp:
      return std::ranges::all_of(ExpressionChildren(expr),
                                 IsConstantOffsetExpr);
    default:
      return false;
  }
}

std::optional<Value> TryEvaluateConstantOffset(const Expression& expr) {
  if (!expr) {
    return std::nullopt;
  }
  if (expr->Type() == TypeTag::kConstantValue) {
    return expr->AsConstantValue().GetValue();
  }
  if (!IsConstantOffsetExpr(expr)) {
    return std::nullopt;
  }
  try {
    return expr->Evaluate(Row{}, Schema{});
  } catch (...) {
    return std::nullopt;
  }
}

Status ValidateFrameOffsetValue(const Value& val, const char* type_msg,
                                bool allow_numeric, bool allow_unsigned,
                                bool unsigned_nonneg = false) {
  if (val.IsNull()) {
    return InvalidArg(
        "Window frame offset for PRECEDING or FOLLOWING cannot be NULL");
  }
  if (val.type != ValueType::kInt64 &&
      (!allow_numeric || val.type != ValueType::kDouble)) {
    return InvalidArg(type_msg);
  }
  if (!allow_unsigned && val.type == ValueType::kInt64 && val.IsUnsigned()) {
    return InvalidArg(type_msg);
  }
  if (val.type == ValueType::kDouble && std::isnan(val.value.double_value)) {
    return InvalidArg(
        "Window frame offset for PRECEDING or FOLLOWING cannot be NaN");
  }
  const bool neg =
      val.type == ValueType::kInt64
          ? ((!unsigned_nonneg || !val.IsUnsigned()) && val.value.int_value < 0)
          : (val.value.double_value < 0.0);
  if (neg) {
    return InvalidArg(
        "Window frame offset for PRECEDING or FOLLOWING must be non-negative");
  }
  return Status::kSuccess;
}

int64_t ParseRowsOffset(const WindowFrameBound& bound, Status* err,
                        bool allow_unsigned = true) {
  if (!bound.offset || bound.offset->Type() != TypeTag::kConstantValue) {
    *err = InvalidArg("ROWS offset must be a constant integer");
    return 0;
  }
  const Value& val = bound.offset->AsConstantValue().GetValue();
  const Status st = ValidateFrameOffsetValue(
      val, "ROWS offset must be a constant integer", false, allow_unsigned);
  if (!st.ok()) {
    *err = st;
    return 0;
  }
  return val.value.int_value;
}

std::optional<size_t> ResolvePhysicalRowsBound(size_t pos, size_t m,
                                               WindowFrameBoundType type,
                                               int64_t off, bool is_start) {
  const auto uoff = static_cast<size_t>(off);
  switch (type) {
    case WindowFrameBoundType::kUnboundedPreceding:
      return size_t{0};
    case WindowFrameBoundType::kUnboundedFollowing:
      return m - 1;
    case WindowFrameBoundType::kCurrentRow:
      return pos;
    case WindowFrameBoundType::kOffsetPreceding:
      return uoff <= pos
                 ? std::optional<size_t>(pos - uoff)
                 : (is_start ? std::optional<size_t>(size_t{0}) : std::nullopt);
    case WindowFrameBoundType::kOffsetFollowing:
      return uoff <= (m - 1) - pos
                 ? std::optional<size_t>(pos + uoff)
                 : (is_start ? std::nullopt : std::optional<size_t>(m - 1));
  }
  return std::nullopt;
}

FrameBounds ComputePhysicalRowsBounds(size_t pos, size_t m,
                                      WindowFrameBoundType start_type,
                                      int64_t start_off,
                                      WindowFrameBoundType end_type,
                                      int64_t end_off) {
  const auto lo = ResolvePhysicalRowsBound(pos, m, start_type, start_off, true);
  const auto hi = ResolvePhysicalRowsBound(pos, m, end_type, end_off, false);
  return (!lo || !hi || *lo > *hi) ? FrameBounds{1, 0} : FrameBounds{*lo, *hi};
}

size_t ParseGroupsOffset(const WindowFrameBound& bound, size_t group_count,
                         Status* err) {
  if (!bound.offset || bound.offset->Type() != TypeTag::kConstantValue) {
    *err = InvalidArg("GROUPS offset requires a constant value");
    return 0;
  }
  const Value& val = bound.offset->AsConstantValue().GetValue();
  const Status st = ValidateFrameOffsetValue(
      val, "GROUPS offset must be numeric", true, true);
  if (!st.ok()) {
    *err = st;
    return 0;
  }
  if (val.type == ValueType::kInt64) {
    return static_cast<size_t>(std::min<uint64_t>(
        static_cast<uint64_t>(val.value.int_value), group_count));
  }
  const double value = val.value.double_value;
  if (!std::isfinite(value) || value != std::floor(value)) {
    *err = InvalidArg("GROUPS offset must be an integer");
    return 0;
  }
  return value >= static_cast<double>(group_count) ? group_count
                                                   : static_cast<size_t>(value);
}

struct RangeBoundSpec {
  platform::ExtendedFloat numeric{0};
  bool is_interval{false};
  IntervalValue interval;
};

std::optional<RangeBoundSpec> ParseRangeBound(const WindowFrameBound& bound,
                                              size_t order_cols, Status* err) {
  if (order_cols != 1 || !bound.offset) {
    *err = InvalidArg("RANGE offset requires one constant key");
    return std::nullopt;
  }
  auto check_interval =
      [&](const IntervalValue& iv) -> std::optional<RangeBoundSpec> {
    if (iv.months < 0 || iv.days < 0 || iv.nanos < 0) {
      *err = InvalidArg(
          "Window frame interval offset for PRECEDING or "
          "FOLLOWING must be non-negative");
      return std::nullopt;
    }
    return RangeBoundSpec{.is_interval = true, .interval = iv};
  };
  if (bound.offset->Type() == TypeTag::kIntervalExp) {
    return check_interval(
        bound.offset->AsIntervalExpression().GetIntervalValue());
  }
  const std::optional<Value> evaluated =
      TryEvaluateConstantOffset(bound.offset);
  if (!evaluated) {
    *err = InvalidArg("RANGE offset requires one constant key");
    return std::nullopt;
  }
  const Value& off_val = *evaluated;
  if (off_val.type == ValueType::kVarChar) {
    if (auto iv = IntervalValue::TryParse(off_val.value.varchar_value);
        iv.HasValue()) {
      return check_interval(iv.MoveValue());
    }
  }
  const Status st = ValidateFrameOffsetValue(
      off_val, "RANGE offset must be numeric", true, true,
      /*unsigned_nonneg=*/true);
  if (!st.ok()) {
    *err = st;
    return std::nullopt;
  }
  return RangeBoundSpec{.numeric = ExtFloatOf(off_val), .interval = {}};
}

std::optional<int64_t> IntervalBoundaryDays(const Value& key, int sign,
                                            const IntervalValue& interval,
                                            Status* err) {
  if (key.type != ValueType::kDate) {
    *err = InvalidArg("RANGE INTERVAL offset requires a DATE order key");
    return std::nullopt;
  }
  if (interval.nanos != 0) {
    *err =
        InvalidArg("RANGE INTERVAL offset must be day-aligned for DATE keys");
    return std::nullopt;
  }
  int64_t days = key.value.int_value;
  for (const auto& [amount, unit] :
       {std::pair{interval.months, "month"}, std::pair{interval.days, "day"}}) {
    if (amount == 0) {
      continue;
    }
    StatusOr<int64_t> shifted =
        TryAddDateIntervalDays(days, sign * amount, unit);
    if (!shifted.HasValue()) {
      *err = shifted.GetStatus();
      return std::nullopt;
    }
    days = shifted.MoveValue();
  }
  return days;
}

StatusOr<int64_t> ParseBoundedPositiveArg(
    const Expression& expr, const Row& row, const WindowRuntime& runtime,
    const char* null_msg, const char* range_msg, const std::string& type_msg) {
  const Scope scope{
      .row = &row, .schema = runtime.schema, .outer = runtime.outer};
  ASSIGN_OR_RETURN(
      Value, arg_val,
      (TryEvaluate(expr, scope, nullptr, runtime.context, *runtime.ctes)));
  if (arg_val.IsNull()) {
    return InvalidArg(null_msg);
  }
  int64_t val = -1;
  if (arg_val.type == ValueType::kInt64) {
    val = arg_val.value.int_value;
  } else if (arg_val.type == ValueType::kDouble) {
    const double d = arg_val.value.double_value;
    if (std::isnan(d) || d < 1.0 || d > 100000.0) {
      return InvalidArg(range_msg);
    }
    val = static_cast<int64_t>(d);
  } else {
    return InvalidArg(type_msg);
  }
  if (val <= 0 || val > 100000) {
    return InvalidArg(range_msg);
  }
  return val;
}

void DeduplicateDistinctValues(std::vector<Value>& values,
                               std::vector<std::vector<Value>>* order_keys) {
  std::vector<Value> unique;
  std::vector<Value> unique_canonical;
  std::vector<std::vector<Value>> unique_keys;
  unique.reserve(values.size());
  unique_canonical.reserve(values.size());
  if (order_keys != nullptr && !order_keys->empty()) {
    unique_keys.reserve(values.size());
  }
  for (size_t i = 0; i < values.size(); ++i) {
    Value canonical = CanonicalDistinctValue(values[i]);
    if (!std::ranges::any_of(unique_canonical, [&](const Value& kept) {
          return DistinctValueEqual{}(kept, canonical);
        })) {
      unique.push_back(std::move(values[i]));
      unique_canonical.push_back(std::move(canonical));
      if (order_keys != nullptr && !order_keys->empty()) {
        unique_keys.push_back(std::move((*order_keys)[i]));
      }
    }
  }
  values = std::move(unique);
  if (order_keys != nullptr) {
    *order_keys = std::move(unique_keys);
  }
}

std::string InferWindowColumnSqlType(const Column& col) {
  switch (col.Type()) {
    case ValueType::kInt64:
      return col.IsUnsigned() ? "UINT64" : "INT64";
    case ValueType::kDouble:
      return "FLOAT64";
    case ValueType::kVarChar:
      if (col.IsInterval()) {
        return "INTERVAL";
      }
      return col.GetTextDomain() == TextDomain::kTimestamp ? "TIMESTAMP"
                                                           : "STRING";
    case ValueType::kDate:
      return "DATE";
    default:
      return std::string(ElementSqlTypeName(col.Type()));
  }
}

Status NumericAddValue(Numeric128& acc, const Value& value) {
  const Numeric128 input_num =
      value.type == ValueType::kNumeric
          ? value.value.numeric_value
          : (value.IsUnsigned()
                 ? Numeric128::FromUint64(
                       static_cast<uint64_t>(value.value.int_value), 0)
                 : Numeric128::FromInt64(value.value.int_value, 0));
  ASSIGN_OR_RETURN(Numeric128, updated, Numeric128::Add(acc, input_num));
  acc = updated;
  return Status::kSuccess;
}

std::optional<double> ParseExactDoubleString(std::string_view sv) {
  try {
    const std::string text(sv);
    size_t consumed = 0;
    const double candidate = std::stod(text, &consumed);
    return consumed == text.size() ? std::optional<double>(candidate)
                                   : std::nullopt;
  } catch (const std::invalid_argument&) {
    return std::nullopt;
  } catch (const std::out_of_range&) {
    return std::nullopt;
  }
}

StatusOr<Value> ComputeWindowNumericSumOrAvg(
    const std::string& fn, const std::vector<Value>& non_null) {
  for (const Value& v : non_null) {
    if (v.type != ValueType::kInt64 && v.type != ValueType::kDouble &&
        v.type != ValueType::kNumeric) {
      return InvalidArg(fn + " requires a numeric argument");
    }
  }
  const bool is_avg = fn == "AVG";
  NeumaierSum double_acc;
  Numeric128 num_total = Numeric128::Zero(0);
  platform::Int128 i128_total = 0;
  uint64_t u_total = 0;
  int64_t i_total = 0;
  bool sum_u64 = false, is_dbl = false, is_num = false, all_int = true;
  size_t seen = 0;
  auto to_u128_i128 = [](const Value& v) {
    return v.IsUnsigned() ? static_cast<platform::Int128>(
                                static_cast<uint64_t>(v.value.int_value))
                          : static_cast<platform::Int128>(v.value.int_value);
  };
  for (const Value& v : non_null) {
    if (v.type == ValueType::kNumeric) {
      if (is_dbl) {
        double_acc.Add(v.value.numeric_value.ToDouble());
      } else if (!is_num) {
        all_int = false;
        if (seen > 0 && is_avg) {
          if (auto prior = WindowInt128ToNumeric(i128_total);
              prior.HasValue()) {
            num_total = prior.Value();
            is_num = true;
          } else {
            double_acc.Add(static_cast<double>(i128_total));
            double_acc.Add(v.value.numeric_value.ToDouble());
            is_dbl = true;
          }
        } else {
          if (seen > 0) {
            num_total = sum_u64 ? Numeric128::FromUint64(u_total, 0)
                                : Numeric128::FromInt64(i_total, 0);
            i_total = 0;
            u_total = 0;
            sum_u64 = false;
          }
          is_num = true;
        }
      }
      if (is_num) {
        RETURN_IF_FAIL(NumericAddValue(num_total, v));
      }
    } else if (v.type == ValueType::kDouble) {
      if (is_num) {
        double_acc.Add(num_total.ToDouble());
        num_total = Numeric128::Zero(0);
        is_num = false;
      } else if (is_avg && all_int && seen > 0) {
        const auto hi = static_cast<double>(i128_total);
        double_acc.sum = hi;
        double_acc.comp = static_cast<double>(
            static_cast<platform::ExtendedFloat>(i128_total) -
            static_cast<platform::ExtendedFloat>(hi));
      }
      all_int = false;
      double_acc.Add(v.value.double_value);
      is_dbl = true;
    } else if (is_num) {
      RETURN_IF_FAIL(NumericAddValue(num_total, v));
    } else if (is_dbl) {
      double_acc.Add(static_cast<double>(ExtFloatOf(v)));
    } else if (is_avg) {
      i128_total += to_u128_i128(v);
    } else if (sum_u64 || v.IsUnsigned()) {
      const platform::Int128 next =
          (sum_u64 ? static_cast<platform::Int128>(u_total)
                   : static_cast<platform::Int128>(i_total)) +
          to_u128_i128(v);
      if (next < 0 || next > std::numeric_limits<uint64_t>::max()) {
        return InfError("uint64 overflow in SUM");
      }
      sum_u64 = true;
      u_total = static_cast<uint64_t>(next);
      i_total = 0;
    } else if (__builtin_add_overflow(i_total, v.value.int_value, &i_total)) {
      return InfError("integer overflow in SUM");
    }
    ++seen;
  }
  if (is_num) {
    if (!is_avg) {
      return Value::Numeric(num_total);
    }
    ASSIGN_OR_RETURN(
        Numeric128, avg,
        Numeric128::Divide(
            num_total,
            Numeric128::FromInt64(static_cast<int64_t>(non_null.size()), 0)));
    return Value::Numeric(avg);
  }
  if (is_avg) {
    return all_int ? Value(FinalizeWindowInt128Avg(
                         i128_total, static_cast<int64_t>(non_null.size())))
                   : Value(double_acc.Result() /
                           static_cast<double>(non_null.size()));
  }
  if (!is_dbl) {
    return sum_u64 ? Value(static_cast<int64_t>(u_total)).WithUnsigned()
                   : Value(i_total);
  }
  double_acc.Add(sum_u64 ? static_cast<double>(u_total)
                         : static_cast<double>(i_total));
  return Value(double_acc.Result());
}

StatusOr<Value> ComputeWindowPairAggregate(
    const std::string& fn, const WindowFunctionCallExpression& window,
    const std::vector<Row>& rows, std::span<const size_t> ordered,
    const std::vector<size_t>& frame_survivors, const WindowRuntime& runtime) {
  auto numeric_of = [&](const Value& v) -> StatusOr<double> {
    if (v.type != ValueType::kDouble && v.type != ValueType::kInt64) {
      return InvalidArg(fn + " requires numeric arguments");
    }
    return static_cast<double>(ExtFloatOf(v));
  };
  std::vector<std::pair<double, double>> pairs;
  std::vector<Value> seen_distinct;
  pairs.reserve(frame_survivors.size());
  for (const size_t r : frame_survivors) {
    const size_t row = ordered[r];
    ASSIGN_OR_RETURN(Value, x, (runtime.EvalAt(window.args[0], rows, row)));
    if (x.IsNull()) {
      continue;
    }
    ASSIGN_OR_RETURN(double, xv, numeric_of(x));
    double yv = xv;
    if (window.args.size() > 1) {
      ASSIGN_OR_RETURN(Value, y, (runtime.EvalAt(window.args[1], rows, row)));
      if (y.IsNull()) {
        continue;
      }
      ASSIGN_OR_RETURN(double, parsed_y, numeric_of(y));
      yv = parsed_y;
    }
    if (window.distinct) {
      Value canonical = CanonicalDistinctValue(x);
      if (std::ranges::any_of(seen_distinct, [&](const Value& kept) {
            return DistinctValueEqual{}(kept, canonical);
          })) {
        continue;
      }
      seen_distinct.push_back(std::move(canonical));
    }
    pairs.emplace_back(xv, yv);
  }
  const size_t n = pairs.size();
  if (fn == "REGR_COUNT") {
    return Value(static_cast<int64_t>(n));
  }
  if (n == 0 || (n < 2 && fn != "COVAR_POP")) {
    return Value();
  }
  platform::ExtendedFloat sx = 0, sy = 0, cxy = 0, cxx = 0, cyy = 0;
  for (const auto& [xv, yv] : pairs) {
    sx += static_cast<platform::ExtendedFloat>(xv);
    sy += static_cast<platform::ExtendedFloat>(yv);
  }
  const auto nf = static_cast<platform::ExtendedFloat>(n);
  const platform::ExtendedFloat mx = sx / nf, my = sy / nf;
  for (const auto& [xv, yv] : pairs) {
    const auto dx = static_cast<platform::ExtendedFloat>(xv) - mx;
    const auto dy = static_cast<platform::ExtendedFloat>(yv) - my;
    cxy += dx * dy;
    cxx += dx * dx;
    cyy += dy * dy;
  }
  const auto covar_pop = static_cast<double>(cxy / nf);
  const auto var_y = static_cast<double>(cxx / nf);
  const auto var_x = static_cast<double>(cyy / nf);
  const auto sxy = static_cast<double>(cxy), sxx = static_cast<double>(cyy),
             syy = static_cast<double>(cxx);
  if (fn == "COVAR_POP") {
    return Value(covar_pop);
  }
  if (fn == "COVAR_SAMP") {
    return Value(covar_pop * static_cast<double>(n) /
                 static_cast<double>(n - 1));
  }
  if (fn == "CORR") {
    return (var_y <= 0.0 || var_x <= 0.0)
               ? Value(std::numeric_limits<double>::quiet_NaN())
               : Value(covar_pop / std::sqrt(var_y * var_x));
  }
  if (fn == "REGR_SXX") {
    return Value(sxx);
  }
  if (fn == "REGR_SYY") {
    return Value(syy);
  }
  if (fn == "REGR_SXY") {
    return Value(sxy);
  }
  if (fn == "REGR_AVGX") {
    return Value(static_cast<double>(my));
  }
  if (fn == "REGR_AVGY") {
    return Value(static_cast<double>(mx));
  }
  if (var_x <= 0.0) {
    return Value();
  }
  const double slope = sxy / sxx;
  if (fn == "REGR_SLOPE") {
    return Value(slope);
  }
  if (fn == "REGR_INTERCEPT") {
    return Value(static_cast<double>(mx) - (slope * static_cast<double>(my)));
  }
  return var_y <= 0.0 ? Value() : Value((sxy * sxy) / (sxx * syy));
}

bool OrderRowEqual(std::span<const Value> a, std::span<const Value> b) {
  if (a.size() != b.size()) {
    return false;
  }
  for (size_t t = 0; t < a.size(); ++t) {
    if (!ValuesEqual(a[t], b[t])) {
      return false;
    }
  }
  return true;
}

bool IsFrameRowExcluded(WindowFrameExclusion exclusion, bool has_order_by,
                        const WindowOrderValues& order_values, size_t current,
                        size_t candidate) {
  switch (exclusion) {
    case WindowFrameExclusion::kNone:
      return false;
    case WindowFrameExclusion::kCurrentRow:
      return candidate == current;
    case WindowFrameExclusion::kGroup:
    case WindowFrameExclusion::kTies: {
      const bool is_group = exclusion == WindowFrameExclusion::kGroup;
      if (!has_order_by) {
        return is_group ? true : candidate != current;
      }
      if (order_values.empty() || current >= order_values.row_count ||
          candidate >= order_values.row_count ||
          order_values[current].empty()) {
        return is_group ? candidate == current : false;
      }
      const bool peer =
          OrderRowEqual(order_values[candidate], order_values[current]);
      return is_group ? peer : (peer && candidate != current);
    }
  }
  return false;
}

StatusOr<int64_t> ParsePositiveNthArg(const Expression& expr,
                                      const std::vector<Row>& rows,
                                      size_t row_idx,
                                      const WindowRuntime& runtime) {
  ASSIGN_OR_RETURN(Value, nth_value, (runtime.EvalAt(expr, rows, row_idx)));
  if (nth_value.IsNull()) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "The N value for the NthValue function must not be NULL");
  }
  if (nth_value.type != ValueType::kInt64) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "The N value for the NthValue function must be an integer");
  }
  if (nth_value.value.int_value <= 0) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "The N value for the NthValue function must be positive");
  }
  return nth_value.value.int_value;
}

template <typename Fn>
Status ForEachPartitionParallel(size_t workers, size_t partition_count,
                                Fn&& fn) {
  if (workers <= 1) {
    for (size_t p = 0; p < partition_count; ++p) {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      if (!fn(size_t{0}, p)) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        return Status::kSuccess;
      }
    }
    return Status::kSuccess;
  }
  const int64_t deadline_ns = Transaction::ThreadStatementDeadlineNs();
  alignas(64) std::atomic<bool> timed_out{false};
  alignas(64) std::atomic<size_t> next_p{0};
  RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t worker) {
    Transaction::ScopedThreadStatementDeadline deadline_guard(deadline_ns);
    while (!timed_out.load(std::memory_order_relaxed)) {
      if (Transaction::CheckThreadStatementTimeout() != Status::kSuccess) {
        timed_out.store(true, std::memory_order_relaxed);
        return;
      }
      const size_t p = next_p.fetch_add(1, std::memory_order_relaxed);
      if (p >= partition_count) {
        break;
      }
      if (!fn(worker, p)) {
        timed_out.store(true, std::memory_order_relaxed);
        return;
      }
    }
  }));
  if (timed_out.load(std::memory_order_relaxed)) {
    RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
  }
  return Status::kSuccess;
}

StatusOr<Value> EvalWindowPercentile(const std::string& fn,
                                     const WindowFunctionCallExpression& window,
                                     const std::vector<Row>& rows,
                                     std::span<const size_t> ordered, size_t lo,
                                     std::vector<Value>&& non_null,
                                     size_t total_values,
                                     const WindowRuntime& runtime) {
  std::vector<Value> frame_values = std::move(non_null);
  if (window.respect_nulls) {
    frame_values.resize(total_values);
  }
  if (frame_values.empty() || window.args.size() < 2) {
    return Value();
  }
  ASSIGN_OR_RETURN(Value, p_value,
                   (runtime.EvalAt(window.args[1], rows, ordered[lo])));
  if (p_value.IsNull()) {
    return Value();
  }
  double p = 0.0;
  if (p_value.type == ValueType::kVarChar) {
    const auto parsed = ParseExactDoubleString(p_value.AsStringView());
    if (!parsed) {
      return Value();
    }
    p = *parsed;
  } else if (p_value.type == ValueType::kInt64 ||
             p_value.type == ValueType::kDouble ||
             p_value.type == ValueType::kNumeric) {
    p = NumericOf(p_value);
  } else {
    return InvalidArg("PERCENTILE argument must be numeric");
  }
  if (!std::isfinite(p) || p < 0.0 || p > 1.0) {
    return InvalidArg("PERCENTILE argument must be between 0 and 1");
  }
  struct Entry {
    Value value;
    std::optional<double> parsed;
  };
  std::vector<Entry> sorted;
  sorted.reserve(frame_values.size());
  for (Value& v : frame_values) {
    std::optional<double> parsed;
    if (v.type == ValueType::kVarChar && !v.IsInterval()) {
      parsed = ParseExactDoubleString(v.AsStringView());
    }
    if (fn == "PERCENTILE_CONT" && !v.IsNull() && v.type != ValueType::kInt64 &&
        v.type != ValueType::kDouble && v.type != ValueType::kNumeric &&
        !parsed) {
      return InvalidArg("numeric value required");
    }
    sorted.push_back({std::move(v), parsed});
  }
  std::sort(sorted.begin(), sorted.end(), [](const auto& a, const auto& b) {
    const Value ak = a.parsed ? Value(*a.parsed) : a.value;
    const Value bk = b.parsed ? Value(*b.parsed) : b.value;
    if (ak.IsNull() || bk.IsNull()) {
      return ak.IsNull() && !bk.IsNull();
    }
    const bool an =
        ak.type == ValueType::kDouble && std::isnan(ak.value.double_value);
    const bool bn =
        bk.type == ValueType::kDouble && std::isnan(bk.value.double_value);
    return (an || bn) ? (an && !bn) : (CompareForOrderBy(ak, bk) < 0);
  });
  if (fn == "PERCENTILE_DISC") {
    const double dpos = std::ceil(p * static_cast<double>(sorted.size()));
    const size_t pick = dpos <= 1.0 ? 0
                                    : std::min(static_cast<size_t>(dpos) - 1,
                                               sorted.size() - 1);
    return sorted[pick].value;
  }
  const double rank = p * static_cast<double>(sorted.size() - 1);
  const auto lo_idx = static_cast<size_t>(std::floor(rank));
  const auto hi_idx = static_cast<size_t>(std::ceil(rank));
  const auto val_at = [&](size_t idx) {
    return sorted[idx].parsed.value_or(NumericOf(sorted[idx].value));
  };
  if (lo_idx == hi_idx) {
    const Value& hit = sorted[lo_idx].value;
    if (hit.IsNull()) {
      return Value();
    }
    return (hit.type == ValueType::kInt64 || hit.type == ValueType::kDouble ||
            hit.type == ValueType::kNumeric)
               ? Value(NumericOf(hit))
               : hit;
  }
  const bool ln = sorted[lo_idx].value.IsNull(),
             hn = sorted[hi_idx].value.IsNull();
  if (ln && hn) {
    return Value();
  }
  if (ln || hn) {
    return Value(val_at(ln ? hi_idx : lo_idx));
  }
  const double frac = rank - static_cast<double>(lo_idx);
  return Value((val_at(lo_idx) * (1.0 - frac)) + (val_at(hi_idx) * frac));
}

StatusOr<Value> EvalElementwiseArrayWindow(const std::string& fn,
                                           const std::vector<Value>& non_null) {
  const bool is_avg = fn == "ELEMENTWISE_AVG";
  bool saw_array = false, any_pos_dbl = false;
  size_t width = 0;
  std::string input_elem_type;
  for (const Value& v : non_null) {
    if (!v.IsNull() && v.IsArray()) {
      saw_array = true;
      if (input_elem_type.empty()) {
        input_elem_type = v.ArrayElementSqlType();
      }
      width = std::max(width, v.ArrayElements().size());
    }
  }
  if (!saw_array) {
    return Value();
  }
  std::vector<Value> out;
  out.reserve(width);
  for (size_t pos = 0; pos < width; ++pos) {
    bool any_dbl = false;
    int64_t int_sum = 0, seen = 0;
    platform::Int128 avg_i128 = 0;
    NeumaierSum dacc;
    for (const Value& v : non_null) {
      if (v.IsNull() || !v.IsArray() || pos >= v.ArrayElements().size() ||
          v.ArrayElements()[pos].IsNull()) {
        continue;
      }
      const Value& el = v.ArrayElements()[pos];
      ++seen;
      if (el.type == ValueType::kDouble) {
        any_dbl = true;
        dacc.Add(el.value.double_value);
      } else if (el.type == ValueType::kInt64 || el.type == ValueType::kDate) {
        if (is_avg) {
          avg_i128 += static_cast<platform::Int128>(el.value.int_value);
        } else {
          int64_t updated = 0;
          if (__builtin_add_overflow(int_sum, el.value.int_value, &updated)) {
            if (!any_dbl) {
              return InfError("integer overflow in ELEMENTWISE_SUM");
            }
            dacc.Add(static_cast<double>(el.value.int_value));
          } else {
            int_sum = updated;
          }
        }
      } else {
        return InvalidArg("numeric value required");
      }
    }
    any_pos_dbl |= any_dbl;
    if (seen == 0) {
      out.emplace_back();
    } else if (is_avg) {
      if (!any_dbl) {
        out.emplace_back(FinalizeWindowInt128Avg(avg_i128, seen));
      } else {
        dacc.Add(static_cast<double>(avg_i128));
        out.emplace_back(dacc.Result() / static_cast<double>(seen));
      }
    } else if (any_dbl) {
      dacc.Add(static_cast<double>(int_sum));
      out.emplace_back(dacc.Result());
    } else {
      out.emplace_back(Value(int_sum));  // NOLINT(modernize-use-emplace)
    }
  }
  const std::string upper = AsciiToUpper(input_elem_type);
  const std::string elem_type =
      (is_avg || any_pos_dbl)
          ? "DOUBLE"
          : (upper.find("UINT") != std::string::npos
                 ? "UINT64"
                 : ((upper.find("DOUBLE") != std::string::npos ||
                     upper.find("FLOAT") != std::string::npos)
                        ? "DOUBLE"
                        : "INT64"));
  return Value::Array(std::move(out), elem_type);
}

std::optional<size_t> ResolveGroupsFrameBound(const WindowFrameBound& bound,
                                              std::span<const size_t> ends,
                                              size_t current_group, size_t m,
                                              bool is_start, Status* err) {
  auto gfirst = [&](size_t g) { return g == 0 ? size_t{0} : ends[g - 1] + 1; };
  const size_t ngrp = ends.size();
  switch (bound.type) {
    case WindowFrameBoundType::kUnboundedPreceding:
      if (!is_start) {
        *err = InvalidArg("Window frame end cannot be UNBOUNDED PRECEDING");
        return std::nullopt;
      }
      return size_t{0};
    case WindowFrameBoundType::kUnboundedFollowing:
      if (is_start) {
        *err = InvalidArg("Window frame start cannot be UNBOUNDED FOLLOWING");
        return std::nullopt;
      }
      return m - 1;
    case WindowFrameBoundType::kCurrentRow:
      return is_start ? gfirst(current_group) : ends[current_group];
    case WindowFrameBoundType::kOffsetPreceding: {
      const size_t off = ParseGroupsOffset(bound, ngrp, err);
      if (!is_start && off > current_group) {
        return std::nullopt;
      }
      const size_t g = off > current_group ? size_t{0} : current_group - off;
      return is_start ? gfirst(g) : ends[g];
    }
    case WindowFrameBoundType::kOffsetFollowing: {
      const size_t off = ParseGroupsOffset(bound, ngrp, err);
      if (is_start && off >= ngrp - current_group) {
        return std::nullopt;
      }
      const size_t g =
          off >= ngrp - current_group ? ngrp - 1 : current_group + off;
      return is_start ? gfirst(g) : ends[g];
    }
  }
  return std::nullopt;
}

std::optional<size_t> ResolveRangeFrameBound(
    const WindowFunctionCallExpression& window, const WindowFrameBound& bound,
    const WindowOrderValues& order_values, const std::vector<size_t>& peer_end,
    size_t pos, size_t m, bool is_start, Status* err) {
  auto first_peer = [&](size_t idx) {
    size_t j = idx;
    while (j > 0 && OrderRowEqual(order_values[j - 1], order_values[idx])) {
      --j;
    }
    return j;
  };
  if (bound.type == WindowFrameBoundType::kUnboundedPreceding) {
    return size_t{0};
  }
  if (bound.type == WindowFrameBoundType::kUnboundedFollowing) {
    return m - 1;
  }
  if (bound.type == WindowFrameBoundType::kCurrentRow) {
    return is_start ? first_peer(pos) : peer_end[pos];
  }
  const auto spec = ParseRangeBound(bound, window.order_by.size(), err);
  if (!spec) {
    return std::nullopt;
  }
  const Value& key = order_values[pos][0];
  if (key.IsNull() ||
      (key.type == ValueType::kDouble && std::isnan(key.value.double_value))) {
    return is_start ? first_peer(pos) : peer_end[pos];
  }
  const bool asc = window.order_by[0].ascending;
  const bool nf = window.order_by[0].nulls_first.value_or(asc);
  const bool is_prec = bound.type == WindowFrameBoundType::kOffsetPreceding;
  const int sign = (is_prec == asc) ? -1 : 1;
  auto scan_match = [&](auto&& pred) -> std::optional<size_t> {
    std::optional<size_t> reached;
    for (size_t j = 0; j < m; ++j) {
      if (pred(order_values[j][0])) {
        if (is_start) {
          return j;
        }
        reached = j;
      }
    }
    return reached;
  };
  if (spec->is_interval) {
    const auto bdays = IntervalBoundaryDays(key, sign, spec->interval, err);
    if (!bdays) {
      return std::nullopt;
    }
    if (!is_start && is_prec && spec->interval.months == 0 &&
        spec->interval.days == 0 && spec->interval.nanos == 0) {
      return peer_end[pos];
    }
    return scan_match([&](const Value& c) {
      return c.IsNull() ? (is_start ? !nf : nf)
                        : ((is_start == asc) ? (c.value.int_value >= *bdays)
                                             : (c.value.int_value <= *bdays));
    });
  }
  const platform::ExtendedFloat off = spec->numeric;
  if (key.type != ValueType::kInt64 && key.type != ValueType::kDouble) {
    *err = InvalidArg("RANGE numeric offset requires a numeric order key");
    return std::nullopt;
  }
  if (!is_start && is_prec && off == static_cast<platform::ExtendedFloat>(0)) {
    return peer_end[pos];
  }
  const platform::ExtendedFloat limit =
      sign < 0 ? ExtFloatOf(key) - off : ExtFloatOf(key) + off;
  if (platform::IsNaN(limit)) {
    *err = InvalidArg("RANGE offset arithmetic resulted in NaN");
    return std::nullopt;
  }
  return scan_match([&](const Value& c) {
    if (c.IsNull()) {
      return is_start ? !nf : nf;
    }
    if (c.type == ValueType::kDouble && std::isnan(c.value.double_value)) {
      return is_start ? !asc : asc;
    }
    const platform::ExtendedFloat cv = ExtFloatOf(c);
    return (is_start == asc) ? (cv >= limit) : (cv <= limit);
  });
}

}  // namespace

// Resolves [lo, hi] (inclusive) frame bounds within the ordered partition.
StatusOr<std::pair<size_t, size_t>> WindowRuntime::ResolveFrame(
    const WindowFunctionCallExpression& window,
    const std::vector<Row>& /*rows*/, std::span<const size_t> ordered,
    const WindowOrderValues& order_values, size_t position,
    const std::vector<size_t>& peer_end,
    const std::vector<size_t>& group_ends) {
  const size_t m = ordered.size();
  if (!window.has_frame) {
    return std::pair<size_t, size_t>{
        0, window.order_by.empty() ? (m - 1) : peer_end[position]};
  }
  Status err = Status::kSuccess;
  std::optional<size_t> lo, hi;
  if (window.frame_unit == WindowFrameUnit::kRows) {
    auto res = [&](const WindowFrameBound& b, bool is_start) {
      const int64_t off = (b.type == WindowFrameBoundType::kOffsetPreceding ||
                           b.type == WindowFrameBoundType::kOffsetFollowing)
                              ? ParseRowsOffset(b, &err)
                              : 0;
      return ResolvePhysicalRowsBound(position, m, b.type, off, is_start);
    };
    lo = res(window.frame_start, true);
    hi = res(window.frame_end, false);
  } else if (window.frame_unit == WindowFrameUnit::kGroups) {
    if (window.order_by.empty()) {
      return InvalidArg("GROUPS frame requires an ORDER BY key");
    }
    std::vector<size_t> fallback_ends;
    const std::vector<size_t>* ends = &group_ends;
    if (ends->empty()) {
      fallback_ends.reserve(m);
      for (size_t i = 0; i < m; i = peer_end[i] + 1) {
        fallback_ends.push_back(peer_end[i]);
      }
      ends = &fallback_ends;
    }
    const size_t cur_grp = static_cast<size_t>(
        std::lower_bound(ends->begin(), ends->end(), position) - ends->begin());
    lo = ResolveGroupsFrameBound(window.frame_start, *ends, cur_grp, m, true,
                                 &err);
    hi = ResolveGroupsFrameBound(window.frame_end, *ends, cur_grp, m, false,
                                 &err);
  } else {
    lo = ResolveRangeFrameBound(window, window.frame_start, order_values,
                                peer_end, position, m, true, &err);
    hi = ResolveRangeFrameBound(window, window.frame_end, order_values,
                                peer_end, position, m, false, &err);
  }
  RETURN_IF_FAIL(err);
  return (!lo || !hi || *lo > *hi) ? std::pair<size_t, size_t>{1, 0}
                                   : std::pair<size_t, size_t>{*lo, *hi};
}

// Frame rows (positions within [lo, hi] of the ordered partition) that
// survive the frame EXCLUDE clause and the aggregate WHERE filter, in
// frame order.
StatusOr<std::vector<size_t>> WindowRuntime::FrameSurvivors(
    const WindowFunctionCallExpression& window, const std::vector<Row>& rows,
    std::span<const size_t> ordered, const WindowOrderValues& order_values,
    size_t current, size_t lo, size_t hi) const {
  std::vector<size_t> survivors;
  survivors.reserve(hi - lo + 1);
  for (size_t p = lo; p <= hi; ++p) {
    if (IsFrameRowExcluded(window.exclusion, !window.order_by.empty(),
                           order_values, current, p)) {
      continue;
    }
    if (window.where_filter) {
      ASSIGN_OR_RETURN(Value, keep,
                       (EvalAt(window.where_filter, rows, ordered[p])));
      if (!Truthy(keep)) {
        continue;
      }
    }
    survivors.push_back(p);
  }
  return survivors;
}

StatusOr<Value> WindowRuntime::AggregateOverFrame(
    const WindowFunctionCallExpression& window, const std::vector<Row>& rows,
    std::span<const size_t> ordered, const WindowOrderValues& order_values,
    size_t current, size_t lo, size_t hi) const {
  const std::string& fn = window.function;
  if (hi < lo || ordered.empty() || hi >= ordered.size()) {
    return (fn == "COUNT" || fn == "COUNTIF") ? Value(int64_t{0}) : Value();
  }
  const bool count_star =
      fn == "COUNT" &&
      (window.args.empty() ||
       (window.args.size() == 1 &&
        window.args[0]->Type() == TypeTag::kColumnValue &&
        window.args[0]->AsColumnValue().GetColumnName().name == "*"));
  ASSIGN_OR_RETURN(
      std::vector<size_t>, frame_survivors,
      (FrameSurvivors(window, rows, ordered, order_values, current, lo, hi)));

  if (fn == "STRING_AGG") {
    if (window.args.empty()) {
      return Value();
    }
    AggregateExpression agg(AggregationType::kStringAgg, window.args[0],
                            window.distinct);
    if (window.args.size() > 1) {
      agg.SetSecondaryArg(window.args[1]);
    }
    agg.SetInnerOrderBy(window.inner_order_by);
    agg.SetInnerLimit(window.inner_limit);
    AggregateAccumulator acc(&agg);
    for (const size_t p : frame_survivors) {
      AggregateInput in;
      ASSIGN_OR_RETURN(Value, v, (EvalAt(agg.Child(), rows, ordered[p])));
      in.value = std::move(v);
      if (agg.SecondaryArg()) {
        ASSIGN_OR_RETURN(Value, d,
                         (EvalAt(agg.SecondaryArg(), rows, ordered[p])));
        in.auxiliary = std::move(d);
      }
      in.order_keys.reserve(window.inner_order_by.size());
      for (const WindowOrderTerm& term : window.inner_order_by) {
        ASSIGN_OR_RETURN(Value, k, (EvalAt(term.expression, rows, ordered[p])));
        in.order_keys.push_back(std::move(k));
      }
      RETURN_IF_FAIL(acc.Add(std::move(in)));
    }
    return acc.TryFinish();
  }
  if (fn == "APPROX_TOP_COUNT" || fn == "APPROX_TOP_SUM") {
    const bool top_sum = fn == "APPROX_TOP_SUM";
    if (frame_survivors.empty() || window.args.empty()) {
      return Value();
    }
    int64_t k = 1;
    if (const size_t n_arg = top_sum ? 2 : 1; window.args.size() > n_arg) {
      ASSIGN_OR_RETURN(
          int64_t, pk,
          (ParseBoundedPositiveArg(window.args[n_arg], rows[ordered[lo]], *this,
                                   "Null top-k count is not supported",
                                   "Invalid top-k count",
                                   fn + " requires an integer count")));
      k = pk;
    }
    const AggregateExpression agg(top_sum ? AggregationType::kApproxTopSum
                                          : AggregationType::kApproxTopCount,
                                  window.args[0]);
    AggregateAccumulator acc(&agg);
    std::string elem_type;
    bool floating_weight = false;
    for (const size_t p : frame_survivors) {
      ASSIGN_OR_RETURN(Value, value,
                       (EvalAt(window.args[0], rows, ordered[p])));
      if (elem_type.empty()) {
        elem_type = ElementSqlTypeOf(value);
      }
      AggregateInput in;
      in.value = std::move(value);
      if (top_sum) {
        Value weight(1);
        if (window.args.size() > 1) {
          ASSIGN_OR_RETURN(Value, w,
                           (EvalAt(window.args[1], rows, ordered[p])));
          weight = std::move(w);
        }
        if (weight.IsUnsigned() && weight.value.int_value < 0) {
          weight = Value(static_cast<double>(
              static_cast<uint64_t>(weight.value.int_value)));
        }
        floating_weight |= weight.type == ValueType::kDouble;
        in.trailing_values.push_back(std::move(weight));
      }
      in.trailing_values.emplace_back(k);
      RETURN_IF_FAIL(acc.Add(std::move(in)));
    }
    ASSIGN_OR_RETURN(Value, result, acc.TryFinish());
    if (!result.IsArray()) {
      return result;
    }
    if (elem_type.empty()) {
      elem_type = "STRING";
    }
    return Value::Array(
        result.ArrayElements(),
        "STRUCT<value " + elem_type + ", " +
            (top_sum ? (floating_weight ? "sum FLOAT64" : "sum INT64")
                     : "count INT64") +
            ">");
  }

  const auto row_count = static_cast<int64_t>(frame_survivors.size());
  const bool need_keys = fn == "ARRAY_AGG" && !window.inner_order_by.empty();
  std::vector<Value> values;
  std::vector<std::vector<Value>> order_keys;
  if (!count_star && !window.args.empty()) {
    values.reserve(frame_survivors.size());
    if (need_keys) {
      order_keys.reserve(frame_survivors.size());
    }
    for (const size_t p : frame_survivors) {
      ASSIGN_OR_RETURN(Value, v, (EvalAt(window.args[0], rows, ordered[p])));
      values.push_back(std::move(v));
      if (need_keys) {
        std::vector<Value> keys;
        keys.reserve(window.inner_order_by.size());
        for (const WindowOrderTerm& term : window.inner_order_by) {
          ASSIGN_OR_RETURN(Value, k,
                           (EvalAt(term.expression, rows, ordered[p])));
          keys.push_back(std::move(k));
        }
        order_keys.push_back(std::move(keys));
      }
    }
  }
  if (window.distinct) {
    DeduplicateDistinctValues(values, &order_keys);
  }
  if (!order_keys.empty()) {
    std::vector<size_t> perm(values.size());
    std::iota(perm.begin(), perm.end(), 0);
    std::stable_sort(perm.begin(), perm.end(), [&](size_t a, size_t b) {
      for (size_t t = 0; t < window.inner_order_by.size(); ++t) {
        const auto& term = window.inner_order_by[t];
        if (!ValuesEqual(order_keys[a][t], order_keys[b][t])) {
          return ValueLess(order_keys[a][t], order_keys[b][t], term.ascending,
                           term.nulls_first);
        }
      }
      return false;
    });
    std::vector<Value> sorted;
    sorted.reserve(values.size());
    for (const size_t i : perm) {
      sorted.push_back(std::move(values[i]));
    }
    values = std::move(sorted);
  }

  std::vector<Value> non_null;
  non_null.reserve(values.size());
  for (Value& v : values) {
    if ((fn == "APPROX_QUANTILES" && window.respect_nulls) ||
        ((fn != "ARRAY_AGG" || window.ignore_nulls) && !v.IsNull())) {
      non_null.push_back(std::move(v));
    }
  }

  if (fn == "COUNT") {
    return Value(count_star ? row_count
                            : static_cast<int64_t>(non_null.size()));
  }
  if (fn == "APPROX_COUNT_DISTINCT") {
    std::vector<Value> unique = non_null;
    DeduplicateDistinctValues(unique, nullptr);
    return Value(static_cast<int64_t>(unique.size()));
  }
  if (fn == "ARRAY_CONCAT_AGG") {
    std::vector<Value> merged;
    std::string elem_type, canon_type;
    bool has_type = false;
    size_t consumed = 0;
    for (const Value& arr : non_null) {
      if (arr.IsNull()) {
        continue;
      }
      if (window.inner_limit && consumed >= *window.inner_limit) {
        break;
      }
      if (!arr.IsArray()) {
        return InvalidArg("ARRAY_CONCAT_AGG requires an ARRAY argument");
      }
      const auto& els = arr.ArrayElements();
      std::string at = arr.ArrayElementSqlType();
      if (at.empty()) {
        at = FirstNonNullSqlType(els, "");
      }
      if (!els.empty() && !at.empty()) {
        std::string ac = CanonicalWindowArrayElementType(at);
        if (!has_type) {
          elem_type = at;
          canon_type = std::move(ac);
          has_type = true;
        } else if (canon_type != ac) {
          return InvalidArg(
              "ARRAY_CONCAT_AGG arguments must have matching element types");
        }
      } else if (!has_type && elem_type.empty() && !at.empty()) {
        elem_type = at;
      }
      merged.insert(merged.end(), els.begin(), els.end());
      ++consumed;
    }
    return consumed == 0
               ? Value()
               : Value::Array(std::move(merged),
                              elem_type.empty() ? "INT64" : elem_type);
  }
  if (fn == "APPROX_QUANTILES") {
    if (non_null.empty() || window.args.size() < 2) {
      return Value();
    }
    ASSIGN_OR_RETURN(int64_t, num,
                     (ParseBoundedPositiveArg(
                         window.args[1], rows[ordered[lo]], *this,
                         "Null number of quantiles is not supported",
                         "Invalid number of quantiles",
                         "APPROX_QUANTILES requires an integer count")));
    std::vector<Value> sorted = std::move(non_null);
    std::sort(sorted.begin(), sorted.end(), [](const Value& a, const Value& b) {
      return CompareForOrderBy(a, b) < 0;
    });
    std::vector<Value> quantiles;
    quantiles.reserve(static_cast<size_t>(num) + 1);
    for (int64_t i = 0; i <= num; ++i) {
      quantiles.push_back(sorted[static_cast<size_t>(
          static_cast<platform::Int128>(i) *
          static_cast<platform::Int128>(sorted.size() - 1) /
          static_cast<platform::Int128>(num))]);
    }
    return Value::Array(std::move(quantiles),
                        FirstNonNullSqlType(sorted, "INT64"));
  }
  if (fn == "COUNTIF") {
    return Value(static_cast<int64_t>(std::ranges::count_if(
        non_null, [](const Value& v) { return Truthy(v); })));
  }
  if (non_null.empty() && fn != "ARRAY_AGG") {
    return Value();
  }
  if (fn == "SUM" || fn == "AVG") {
    return ComputeWindowNumericSumOrAvg(fn, non_null);
  }
  if (fn == "MIN" || fn == "MAX") {
    const Value* best = non_null.data();
    for (const Value& v : non_null) {
      if (v.IsArray()) {
        return InvalidArg(fn + " does not support ARRAY arguments");
      }
      if (v.type == ValueType::kDouble && std::isnan(v.value.double_value)) {
        return v;
      }
      if (fn == "MIN" ? ValueLess(v, *best, true) : ValueLess(*best, v, true)) {
        best = &v;
      }
    }
    return *best;
  }
  if (fn == "ARRAY_AGG") {
    std::vector<Value> final_vals =
        window.ignore_nulls ? std::move(non_null) : std::move(values);
    if (window.inner_limit && final_vals.size() > *window.inner_limit) {
      final_vals.resize(*window.inner_limit);
    }
    if (final_vals.empty()) {
      return Value();
    }
    std::string elem_type = FirstNonNullSqlType(final_vals, "");
    if (elem_type.empty() && !window.args.empty() && window.args[0]) {
      if (window.args[0]->Type() == TypeTag::kCastExp) {
        elem_type = window.args[0]->AsCastExpression().TargetTypeName();
      } else {
        static const Schema empty_schema;
        elem_type = InferWindowColumnSqlType(ProjectionExpressionColumn(
            "", window.args[0], schema != nullptr ? *schema : empty_schema));
      }
    }
    return Value::Array(std::move(final_vals),
                        elem_type.empty() ? "INT64" : elem_type);
  }
  if (fn == "LOGICAL_AND" || fn == "LOGICAL_OR") {
    bool saw_t = false, saw_f = false;
    for (const Value& v : non_null) {
      (Truthy(v) ? saw_t : saw_f) = true;
    }
    return Value(
        static_cast<int64_t>((fn == "LOGICAL_AND" ? !saw_f : saw_t) ? 1 : 0));
  }
  if (fn == "BIT_AND" || fn == "BIT_OR" || fn == "BIT_XOR") {
    bool is_u64 = false;
    for (const Value& v : non_null) {
      if (v.type != ValueType::kInt64) {
        return InvalidArg(fn + " requires an integer argument");
      }
      is_u64 |= v.IsUnsigned();
    }
    int64_t acc = non_null[0].value.int_value;
    for (size_t i = 1; i < non_null.size(); ++i) {
      const int64_t nx = non_null[i].value.int_value;
      acc = fn == "BIT_AND" ? (acc & nx)
                            : (fn == "BIT_OR" ? (acc | nx) : (acc ^ nx));
    }
    return is_u64 ? Value(acc).WithUnsigned() : Value(acc);
  }
  if (fn == "VAR_POP" || fn == "VAR_SAMP" || fn == "VARIANCE" ||
      fn == "STDDEV_POP" || fn == "STDDEV_SAMP" || fn == "STDDEV") {
    const bool samp = fn != "VAR_POP" && fn != "STDDEV_POP";
    const size_t n = non_null.size();
    if (samp && n < 2) {
      return Value();
    }
    platform::ExtendedFloat mean = 0, ss = 0;
    for (const Value& v : non_null) {
      if (v.type != ValueType::kDouble && v.type != ValueType::kInt64) {
        return InvalidArg(fn + " requires numeric arguments");
      }
      mean += ExtFloatOf(v);
    }
    mean /= static_cast<platform::ExtendedFloat>(n);
    for (const Value& v : non_null) {
      const platform::ExtendedFloat d = ExtFloatOf(v) - mean;
      ss += d * d;
    }
    const platform::ExtendedFloat var =
        ss / static_cast<platform::ExtendedFloat>(samp ? (n - 1) : n);
    return Value(static_cast<double>(
        (fn == "STDDEV_POP" || fn == "STDDEV_SAMP" || fn == "STDDEV")
            ? platform::Sqrt(var)
            : var));
  }
  if (fn == "ANY_VALUE") {
    return non_null[0];
  }
  if (fn == "COVAR_POP" || fn == "COVAR_SAMP" || fn == "CORR" ||
      fn == "REGR_SLOPE" || fn == "REGR_INTERCEPT" || fn == "REGR_COUNT" ||
      fn == "REGR_R2" || fn == "REGR_AVGX" || fn == "REGR_AVGY" ||
      fn == "REGR_SXX" || fn == "REGR_SYY" || fn == "REGR_SXY") {
    return ComputeWindowPairAggregate(fn, window, rows, ordered,
                                      frame_survivors, *this);
  }
  if (fn == "MODE") {
    std::unordered_map<Value, int64_t, DistinctValueHash, DistinctValueEqual>
        counts;
    counts.reserve(non_null.size());
    Value best;
    int64_t best_count = -1;
    for (const Value& v : non_null) {
      if (const int64_t seen = ++counts[CanonicalDistinctValue(v)];
          seen > best_count) {
        best_count = seen;
        best = v;
      }
    }
    return best;
  }
  if (fn == "PERCENTILE_CONT" || fn == "PERCENTILE_DISC") {
    return EvalWindowPercentile(fn, window, rows, ordered, lo,
                                std::move(non_null), values.size(), *this);
  }
  if (fn == "ELEMENTWISE_SUM" || fn == "ELEMENTWISE_AVG") {
    return EvalElementwiseArrayWindow(fn, non_null);
  }
  return InvalidArg("unsupported window aggregate " + fn);
}

namespace {

std::string WindowLayoutKey(const WindowFunctionCallExpression& window) {
  std::string key;
  key.reserve(128);
  key.append("P:");
  for (const Expression& expression : window.partition_by) {
    key.append(expression ? expression->ToString() : "(null)");
    key.push_back('|');
  }
  key.append("O:");
  for (const WindowOrderTerm& term : window.order_by) {
    key.append(term.expression ? term.expression->ToString() : "(null)");
    key.push_back(term.ascending ? 'A' : 'D');
    if (term.nulls_first.has_value()) {
      key.push_back(*term.nulls_first ? 'F' : 'L');
    } else {
      key.push_back('D');
    }
    key.push_back('|');
  }
  return key;
}

bool WindowLayoutNeedsOrderValues(const WindowFunctionCallExpression& window,
                                  bool* need_peer_end) {
  if (window.function == "ROW_NUMBER") {
    *need_peer_end = false;
    return false;
  }
  // The rank family is defined by peer groups, not by the frame: the general
  // evaluator indexes peer_end unconditionally, so even a pure ROWS frame
  // (which needs no peer boundaries for aggregates) must keep them here.
  if (window.function == "RANK" || window.function == "DENSE_RANK" ||
      window.function == "PERCENT_RANK" || window.function == "CUME_DIST") {
    *need_peer_end = true;
    return true;
  }
  const bool pure_rows_frame =
      window.has_frame && window.frame_unit == WindowFrameUnit::kRows &&
      !window.distinct && !window.where_filter &&
      window.inner_order_by.empty() && !window.inner_limit &&
      window.exclusion == WindowFrameExclusion::kNone &&
      !window.frame_start.offset && !window.frame_end.offset;
  if (pure_rows_frame) {
    *need_peer_end = false;
    return false;
  }
  *need_peer_end = true;
  return true;
}

template <bool kHasNull>
void SortEncodedNumericPartition(
    WindowOrderLayout& layout, WindowPartitionLayout& partition,
    std::vector<Row>& rows, const std::vector<uint64_t>& numeric_keys,
    const std::vector<uint8_t>& numeric_nulls, size_t order_slot,
    std::optional<size_t> rank_bound, bool ascending, bool nulls_first,
    bool need_order_values, bool need_peer_end) {
  std::span<size_t> ordered = layout.MutableOrdered(partition);
  const size_t n = ordered.size();
  if (n <= 1) {
    if (need_order_values && n == 1) {
      partition.order_values = WindowOrderValues(rows, ordered, order_slot);
    }
    if (need_peer_end && n == 1) {
      partition.peer_end.assign(1, 0);
    }
    return;
  }
  struct PlainItem {
    uint64_t key;
    size_t row;
  };
  struct NullItem {
    uint64_t key;
    size_t row;
    uint8_t null_rank;
  };
  using Item = std::conditional_t<kHasNull, NullItem, PlainItem>;
  std::vector<Item> items(n);
  const uint8_t null_pos = nulls_first ? 0 : 1;
  const uint8_t non_null_pos = nulls_first ? 1 : 0;
  for (size_t k = 0; k < n; ++k) {
    const size_t r = ordered[k];
    const uint64_t key = ascending ? numeric_keys[r] : ~numeric_keys[r];
    if constexpr (kHasNull) {
      items[k] = {key, r, numeric_nulls[r] != 0 ? null_pos : non_null_pos};
    } else {
      items[k] = {key, r};
    }
  }
  constexpr auto ordered_less = [](const Item& a, const Item& b) {
    if constexpr (kHasNull) {
      if (a.null_rank != b.null_rank) {
        return a.null_rank < b.null_rank;
      }
    }
    return a.key != b.key ? a.key < b.key : a.row < b.row;
  };
  if (rank_bound && *rank_bound < n) {
    auto nth = items.begin() + static_cast<std::ptrdiff_t>(*rank_bound - 1);
    std::nth_element(items.begin(), nth, items.end(), ordered_less);
    const Item boundary = *nth;
    const auto end = std::partition(
        items.begin(), items.end(), [&boundary](const Item& item) {
          if constexpr (kHasNull) {
            if (item.null_rank != boundary.null_rank) {
              return item.null_rank < boundary.null_rank;
            }
          }
          return item.key <= boundary.key;
        });
    const auto kept = static_cast<size_t>(end - items.begin());
    items.resize(kept);
    if (!layout.flat_ordered.empty()) {
      partition.flat_end = partition.flat_begin + kept;
    } else {
      partition.ordered.resize(kept);
    }
    ordered = layout.MutableOrdered(partition);
  }
  std::sort(items.begin(), items.end(), ordered_less);
  for (size_t k = 0; k < items.size(); ++k) {
    ordered[k] = items[k].row;
  }
  if (need_order_values) {
    partition.order_values = WindowOrderValues(rows, ordered, order_slot);
  }
  if (need_peer_end) {
    const size_t size = items.size();
    partition.peer_end.resize(size);
    for (size_t first = 0; first < size;) {
      size_t end = first + 1;
      while (end < size && items[end].key == items[first].key) {
        if constexpr (kHasNull) {
          if (items[end].null_rank != items[first].null_rank) {
            break;
          }
        }
        ++end;
      }
      std::fill(partition.peer_end.begin() + static_cast<std::ptrdiff_t>(first),
                partition.peer_end.begin() + static_cast<std::ptrdiff_t>(end),
                end - 1);
      first = end;
    }
  }
}

void ComputePartitionPeerEnd(WindowPartitionLayout& partition, size_t m) {
  partition.peer_end.resize(m);
  for (size_t a = 0; a < m;) {
    size_t end = a;
    while (end + 1 < m && OrderRowEqual(partition.order_values[a],
                                        partition.order_values[end + 1])) {
      ++end;
    }
    std::fill(partition.peer_end.begin() + static_cast<std::ptrdiff_t>(a),
              partition.peer_end.begin() + static_cast<std::ptrdiff_t>(end + 1),
              end);
    a = end + 1;
  }
}

std::optional<size_t> ResolveSimpleColOffset(const Schema& schema,
                                             const Expression& expr) {
  if (!expr || expr->Type() != TypeTag::kColumnValue) {
    return std::nullopt;
  }
  const auto& name = expr->AsColumnValue().GetColumnName();
  if (name.name.find('.') != std::string::npos ||
      name.schema.find('.') != std::string::npos) {
    return std::nullopt;
  }
  auto offset = LocalColumnOffset(schema, name);
  return (offset && schema.GetColumn(*offset).Name().name == name.name)
             ? offset
             : std::nullopt;
}

bool IsSignedIntOrDate(const Column& col) {
  return !col.IsUnsigned() &&
         (col.Type() == ValueType::kInt64 || col.Type() == ValueType::kDate);
}

bool IsDirectOrderValueType(ValueType vt) {
  return vt == ValueType::kNull || vt == ValueType::kInt64 ||
         vt == ValueType::kDate || vt == ValueType::kDouble;
}

struct WindowLayoutProof {
  std::vector<std::optional<size_t>> partition_offsets;
  std::vector<std::optional<size_t>> order_offsets;
  std::vector<size_t> direct_partition_columns;
  std::vector<Collation> partition_collations;
  bool integer_partition{false};
  size_t integer_column{0};
  bool use_dense_partition{false};
  int64_t dense_partition_lo{0};
  int64_t partition_max{0};
  bool direct_partition{false};
  bool direct_order{false};
  bool integer_order{false};
  bool double_order{false};
  std::optional<size_t> integer_order_slot;
};

StatusOr<WindowLayoutProof> AnalyzeWindowLayout(
    const WindowFunctionCallExpression& window, const std::vector<Row>& rows,
    const Schema& schema, bool uniform_cell_types) {
  WindowLayoutProof p;
  p.partition_offsets.reserve(window.partition_by.size());
  p.partition_collations.reserve(window.partition_by.size());
  p.direct_partition = true;
  for (const auto& key : window.partition_by) {
    const auto off = ResolveSimpleColOffset(schema, key);
    p.partition_offsets.push_back(off);
    p.partition_collations.push_back(CollationOfExpression(key));
    if (off) {
      p.direct_partition_columns.push_back(*off);
    } else {
      p.direct_partition = false;
    }
  }
  p.order_offsets.reserve(window.order_by.size());
  for (const auto& term : window.order_by) {
    p.order_offsets.push_back(ResolveSimpleColOffset(schema, term.expression));
  }

  const auto single_part = p.partition_offsets.size() == 1
                               ? p.partition_offsets.front()
                               : std::nullopt;
  p.integer_column = single_part.value_or(0);
  const ValueType part_type = single_part
                                  ? schema.GetColumn(p.integer_column).Type()
                                  : ValueType::kNull;
  bool prove_int_part =
      single_part && IsSignedIntOrDate(schema.GetColumn(p.integer_column));

  bool prove_direct_ord =
      !p.order_offsets.empty() &&
      std::ranges::all_of(p.order_offsets,
                          [](const auto& off) { return off.has_value(); });
  p.integer_order_slot = prove_direct_ord && p.order_offsets.size() == 1
                             ? p.order_offsets.front()
                             : std::nullopt;
  const ValueType ord_type =
      p.integer_order_slot ? schema.GetColumn(*p.integer_order_slot).Type()
                           : ValueType::kNull;
  bool prove_int_ord =
      p.integer_order_slot &&
      IsSignedIntOrDate(schema.GetColumn(*p.integer_order_slot));
  bool prove_dbl_ord = p.integer_order_slot.has_value();
  if ((prove_int_ord || prove_dbl_ord || prove_direct_ord) &&
      uniform_cell_types) {
    for (const auto& off : p.order_offsets) {
      if (prove_direct_ord &&
          (!off || !IsDirectOrderValueType(schema.GetColumn(*off).Type()))) {
        prove_direct_ord = false;
      }
    }
    if (p.integer_order_slot) {
      const auto& col = schema.GetColumn(*p.integer_order_slot);
      prove_int_ord = prove_direct_ord && IsSignedIntOrDate(col);
      prove_dbl_ord =
          prove_direct_ord && !prove_int_ord &&
          (col.Type() == ValueType::kDouble || col.Type() == ValueType::kNull);
    }
  }

  const bool need_ord_scan =
      !uniform_cell_types &&
      (prove_direct_ord || prove_int_ord || prove_dbl_ord);
  int64_t part_min = 0, part_max = 0;
  bool saw_part = false;
  if (prove_int_part || need_ord_scan) {
    struct State {
      bool ip{false}, do_{false}, io{false}, dbl{false}, saw{false};
      int64_t lo{std::numeric_limits<int64_t>::max()};
      int64_t hi{std::numeric_limits<int64_t>::min()};
    };
    auto prove_range = [&](size_t begin, size_t end) {
      State s{.ip = prove_int_part,
              .do_ = need_ord_scan && prove_direct_ord,
              .io = need_ord_scan && prove_int_ord,
              .dbl = need_ord_scan && prove_dbl_ord};
      for (size_t idx = begin; idx < end && (s.ip || s.do_ || s.io || s.dbl);
           ++idx) {
        const Row& row = rows[idx];
        if (s.ip) {
          const Value& v = row[p.integer_column];
          if (!v.IsNull() && !uniform_cell_types &&
              (v.type != part_type || v.IsUnsigned())) {
            s.ip = false;
          } else if (!v.IsNull()) {
            s.lo =
                s.saw ? std::min(s.lo, v.value.int_value) : v.value.int_value;
            s.hi =
                s.saw ? std::max(s.hi, v.value.int_value) : v.value.int_value;
            s.saw = true;
          }
        }
        if (s.do_) {
          for (const auto& off : p.order_offsets) {
            if (!IsDirectOrderValueType(row[*off].type)) {
              s.do_ = s.io = s.dbl = false;
              break;
            }
          }
        }
        if (s.io) {
          const Value& v = row[*p.integer_order_slot];
          if (!v.IsNull() && (v.type != ord_type || v.IsUnsigned())) {
            s.io = false;
          }
        }
        if (s.dbl) {
          const Value& v = row[*p.integer_order_slot];
          if (!v.IsNull() && v.type != ValueType::kDouble) {
            s.dbl = false;
          }
        }
      }
      return s;
    };
    const size_t workers =
        rows.size() >= 4096 ? ParallelWorkerCount(rows.size() / 2048) : 1;
    std::vector<State> states(workers);
    if (workers > 1) {
      RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t w) {
        states[w] = prove_range((rows.size() * w) / workers,
                                (rows.size() * (w + 1)) / workers);
      }));
    } else {
      states[0] = prove_range(0, rows.size());
    }
    for (const State& s : states) {
      prove_int_part &= s.ip;
      if (need_ord_scan) {
        prove_direct_ord &= s.do_;
        prove_int_ord &= s.io;
        prove_dbl_ord &= s.dbl;
      }
      if (s.saw) {
        part_min = saw_part ? std::min(part_min, s.lo) : s.lo;
        part_max = saw_part ? std::max(part_max, s.hi) : s.hi;
        saw_part = true;
      }
    }
  }

  p.integer_partition = prove_int_part;
  p.dense_partition_lo = part_min;
  p.partition_max = part_max;
  if (p.integer_partition && saw_part && part_max >= part_min) {
    const uint64_t span =
        static_cast<uint64_t>(part_max) - static_cast<uint64_t>(part_min);
    p.use_dense_partition =
        span <= 1000000 &&
        (rows.empty() || span <= rows.size() * 4 || span <= 65536);
  }
  p.direct_order = prove_direct_ord;
  p.integer_order = prove_int_ord && p.direct_order;
  p.double_order = prove_dbl_ord && p.direct_order && !p.integer_order;
  return p;
}

template <typename HashDirect, typename EqDirect>
Status RunParallelBucketPartition(const std::vector<Row>& rows,
                                  const WindowLayoutProof& p,
                                  size_t part_workers,
                                  const HashDirect& hash_direct,
                                  const EqDirect& eq_direct,
                                  WindowOrderLayout& layout) {
  constexpr size_t kBuckets = 64;
  std::vector<std::array<std::vector<size_t>, kBuckets>> worker_buckets(
      part_workers);
  const size_t approx =
      std::max<size_t>(4, ((rows.size() / part_workers) / kBuckets) + 4);
  for (auto& buckets : worker_buckets) {
    for (auto& vec : buckets) {
      vec.reserve(approx);
    }
  }
  RETURN_IF_FAIL(RunParallelTasks(part_workers, [&](size_t w) {
    const size_t begin = (rows.size() * w) / part_workers;
    const size_t end = (rows.size() * (w + 1)) / part_workers;
    for (size_t i = begin; i < end; ++i) {
      size_t b = 0;
      if (p.integer_partition) {
        const Value& v = rows[i][p.integer_column];
        if (!v.IsNull()) {
          const auto uv = static_cast<uint64_t>(v.value.int_value);
          b = p.use_dense_partition
                  ? static_cast<size_t>(
                        (uv - static_cast<uint64_t>(p.dense_partition_lo)) &
                        63ULL)
                  : static_cast<size_t>(SplitMix64(uv) >> 58);
        }
      } else {
        b = static_cast<size_t>(
            SplitMix64(static_cast<uint64_t>(hash_direct(i))) >> 58);
      }
      worker_buckets[w][b].push_back(i);
    }
  }));

  std::array<size_t, kBuckets> bucket_base{};
  size_t total_flat = 0;
  for (size_t b = 0; b < kBuckets; ++b) {
    bucket_base[b] = total_flat;
    for (size_t tw = 0; tw < part_workers; ++tw) {
      total_flat += worker_buckets[tw][b].size();
    }
  }
  layout.flat_ordered.resize(total_flat);

  std::array<std::vector<WindowPartitionLayout>, kBuckets> bucket_parts;
  struct LocalGrp {
    size_t count{0}, cursor{0}, first_row{0};
  };
  const size_t dense_slots =
      p.use_dense_partition
          ? static_cast<size_t>((static_cast<uint64_t>(p.partition_max) -
                                 static_cast<uint64_t>(p.dense_partition_lo)) >>
                                6) +
                1
          : 0;
  RETURN_IF_FAIL(RunParallelTasks(part_workers, [&](size_t w) {
    std::vector<LocalGrp> local_groups;
    std::vector<uint32_t> elem_group;
    std::vector<uint32_t> slot_of(dense_slots, UINT32_MAX);
    FlatIntKeyMap<uint32_t> local_int;
    std::unordered_map<size_t, uint32_t, HashDirect, EqDirect> local_direct(
        0, hash_direct, eq_direct);
    auto touch = [&](uint32_t& slot, size_t i) -> uint32_t {
      if (slot == UINT32_MAX) {
        slot = static_cast<uint32_t>(local_groups.size());
        local_groups.push_back({0, 0, i});
      }
      return slot;
    };
    for (size_t b = w; b < kBuckets; b += part_workers) {
      size_t total_b = 0;
      for (size_t tw = 0; tw < part_workers; ++tw) {
        total_b += worker_buckets[tw][b].size();
      }
      if (total_b == 0) {
        continue;
      }
      local_groups.clear();
      elem_group.clear();
      elem_group.reserve(total_b);
      std::fill(slot_of.begin(), slot_of.end(), UINT32_MAX);
      local_int.Clear();
      local_direct.clear();
      uint32_t null_slot = UINT32_MAX;
      for (size_t tw = 0; tw < part_workers; ++tw) {
        for (size_t i : worker_buckets[tw][b]) {
          uint32_t g = 0;
          if (!p.integer_partition) {
            const auto [entry, ins] = local_direct.try_emplace(
                i, static_cast<uint32_t>(local_groups.size()));
            if (ins) {
              local_groups.push_back({0, 0, i});
            }
            g = entry->second;
          } else if (const auto& v = rows[i][p.integer_column]; v.IsNull()) {
            g = touch(null_slot, i);
          } else if (p.use_dense_partition) {
            const auto sidx = static_cast<size_t>(
                (static_cast<uint64_t>(v.value.int_value) -
                 static_cast<uint64_t>(p.dense_partition_lo)) >>
                6);
            g = touch(slot_of[sidx], i);
          } else {
            bool ins = false;
            auto* slot = local_int.TryEmplace(v.value.int_value, &ins);
            if (ins) {
              *slot = static_cast<uint32_t>(local_groups.size());
              local_groups.push_back({0, 0, i});
            }
            g = *slot;
          }
          ++local_groups[g].count;
          elem_group.push_back(g);
        }
      }
      auto& out = bucket_parts[b];
      out.reserve(local_groups.size());
      size_t pos = bucket_base[b];
      for (auto& grp : local_groups) {
        WindowPartitionLayout part;
        part.flat_begin = pos;
        part.flat_end = pos + grp.count;
        part.first_row = grp.first_row;
        out.push_back(std::move(part));
        grp.cursor = pos;
        pos += grp.count;
      }
      size_t e = 0;
      for (size_t tw = 0; tw < part_workers; ++tw) {
        for (size_t i : worker_buckets[tw][b]) {
          layout.flat_ordered[local_groups[elem_group[e++]].cursor++] = i;
        }
        std::vector<size_t>().swap(worker_buckets[tw][b]);
      }
    }
  }));

  size_t total_parts = 0;
  for (const auto& parts : bucket_parts) {
    total_parts += parts.size();
  }
  layout.partitions.reserve(total_parts);
  for (auto& parts : bucket_parts) {
    layout.partitions.insert(layout.partitions.end(),
                             std::make_move_iterator(parts.begin()),
                             std::make_move_iterator(parts.end()));
  }
  if (layout.partitions.size() > 1) {
    std::sort(
        layout.partitions.begin(), layout.partitions.end(),
        [](const WindowPartitionLayout& a, const WindowPartitionLayout& b) {
          return a.first_row < b.first_row;
        });
  }
  return Status::kSuccess;
}

Status PartitionWindowRows(const WindowFunctionCallExpression& window,
                           const std::vector<Row>& rows,
                           const WindowRuntime& runtime,
                           const WindowLayoutProof& p,
                           WindowOrderLayout& layout) {
  if (p.partition_offsets.empty()) {
    layout.partitions.resize(1);
    layout.partitions[0].ordered.resize(rows.size());
    std::iota(layout.partitions[0].ordered.begin(),
              layout.partitions[0].ordered.end(), 0);
    return Status::kSuccess;
  }

  const auto hash_direct = [&](size_t row) {
    uint64_t h = 0x9e3779b97f4a7c15ULL;
    for (size_t idx = 0; idx < p.direct_partition_columns.size(); ++idx) {
      const Value& raw = rows[row][p.direct_partition_columns[idx]];
      const Collation col = p.partition_collations[idx];
      h = HashCombine64(
          h, HashWindowValue((col != Collation::kNone || raw.Collation() != 0)
                                 ? ApplyKeyCollation(raw, col)
                                 : raw));
    }
    return static_cast<size_t>(h);
  };
  const auto eq_direct = [&](size_t a, size_t b) {
    for (size_t idx = 0; idx < p.direct_partition_columns.size(); ++idx) {
      const size_t col_idx = p.direct_partition_columns[idx];
      const Collation col = p.partition_collations[idx];
      const Value& va = rows[a][col_idx];
      const Value& vb = rows[b][col_idx];
      const bool hc =
          col != Collation::kNone || va.Collation() != 0 || vb.Collation() != 0;
      if (hc ? !ValuesEqual(ApplyKeyCollation(va, col),
                            ApplyKeyCollation(vb, col))
             : !ValuesEqual(va, vb)) {
        return false;
      }
    }
    return true;
  };

  const size_t part_workers =
      rows.size() >= 4096 && (p.integer_partition || p.direct_partition)
          ? ParallelWorkerCount(rows.size() / 2048)
          : 1;
  if (part_workers > 1) {
    return RunParallelBucketPartition(rows, p, part_workers, hash_direct,
                                      eq_direct, layout);
  }

  std::unordered_map<std::vector<Value>, size_t, PartitionKeyHash,
                     PartitionKeyEq>
      groups;
  std::unordered_map<size_t, size_t, decltype(hash_direct), decltype(eq_direct)>
      direct_groups(0, hash_direct, eq_direct);
  FlatIntKeyMap<size_t> integer_groups;
  uint32_t null_part = UINT32_MAX;
  const uint64_t dense_span =
      p.use_dense_partition ? (static_cast<uint64_t>(p.partition_max) -
                               static_cast<uint64_t>(p.dense_partition_lo))
                            : 0;
  std::vector<uint32_t> dense_part(
      p.use_dense_partition ? static_cast<size_t>(dense_span) + 1 : 0,
      UINT32_MAX);
  auto touch_part = [&](uint32_t& slot) -> size_t {
    if (slot == UINT32_MAX) {
      slot = static_cast<uint32_t>(layout.partitions.size());
      layout.partitions.emplace_back();
    }
    return slot;
  };
  for (size_t i = 0; i < rows.size(); ++i) {
    size_t group = 0;
    if (p.integer_partition) {
      const auto& v = rows[i][p.integer_column];
      if (v.IsNull()) {
        group = touch_part(null_part);
      } else if (p.use_dense_partition) {
        group = touch_part(dense_part[static_cast<size_t>(
            v.value.int_value - p.dense_partition_lo)]);
      } else {
        bool ins = false;
        auto* slot = integer_groups.TryEmplace(v.value.int_value, &ins);
        if (ins) {
          *slot = layout.partitions.size();
          layout.partitions.emplace_back();
        }
        group = *slot;
      }
    } else if (p.direct_partition) {
      const auto [entry, ins] =
          direct_groups.try_emplace(i, layout.partitions.size());
      if (ins) {
        layout.partitions.emplace_back();
      }
      group = entry->second;
    } else {
      std::vector<Value> keys;
      keys.reserve(window.partition_by.size());
      for (size_t k = 0; k < window.partition_by.size(); ++k) {
        if (const auto off = p.partition_offsets[k]) {
          keys.push_back(
              ApplyKeyCollation(rows[i][*off], p.partition_collations[k]));
        } else {
          ASSIGN_OR_RETURN(Value, pk,
                           runtime.EvalAt(window.partition_by[k], rows, i));
          keys.push_back(ApplyKeyCollation(pk, p.partition_collations[k]));
        }
      }
      const auto [entry, ins] =
          groups.try_emplace(std::move(keys), layout.partitions.size());
      if (ins) {
        layout.partitions.emplace_back();
      }
      group = entry->second;
    }
    layout.partitions[group].ordered.push_back(i);
  }
  return Status::kSuccess;
}

StatusOr<bool> TrySortNumericEncodedOrder(
    const WindowFunctionCallExpression& window, std::vector<Row>& rows,
    const WindowLayoutProof& p, std::optional<size_t> rank_bound,
    bool need_order_values, bool need_peer_end, WindowOrderLayout& layout) {
  if ((!p.integer_order && !p.double_order) ||
      rows.size() > SIZE_MAX / (sizeof(uint64_t) + sizeof(uint8_t))) {
    return false;
  }
  auto num_charge =
      TryReserveQueryMemory(rows.size() * (sizeof(uint64_t) + sizeof(uint8_t)));
  if (!num_charge) {
    return false;
  }
  std::vector<uint64_t> num_keys(rows.size());
  std::vector<uint8_t> num_nulls(rows.size());
  constexpr uint64_t kSign = uint64_t{1} << 63;
  const size_t enc_workers =
      rows.size() >= 4096 ? ParallelWorkerCount(rows.size() / 2048) : 1;
  auto encode_range = [&](size_t begin, size_t end, bool* hn_out) {
    bool local_null = false;
    for (size_t r = begin; r < end; ++r) {
      const auto& v = rows[r][*p.integer_order_slot];
      if (v.IsNull()) {
        num_nulls[r] = 1;
        local_null = true;
      } else if (p.integer_order) {
        num_keys[r] = std::bit_cast<uint64_t>(v.value.int_value) ^ kSign;
      } else if (std::isnan(v.value.double_value)) {
        num_keys[r] = 0;
      } else {
        const auto bits = std::bit_cast<uint64_t>(
            v.value.double_value == 0.0 ? 0.0 : v.value.double_value);
        num_keys[r] = (bits & kSign) != 0 ? ~bits : (bits ^ kSign);
      }
    }
    *hn_out = local_null;
  };
  bool num_has_null = false;
  if (enc_workers > 1) {
    std::vector<uint8_t> wnulls(enc_workers, 0);
    RETURN_IF_FAIL(RunParallelTasks(enc_workers, [&](size_t w) {
      bool hn = false;
      encode_range((rows.size() * w) / enc_workers,
                   (rows.size() * (w + 1)) / enc_workers, &hn);
      wnulls[w] = hn ? 1 : 0;
    }));
    for (uint8_t hn : wnulls) {
      num_has_null |= (hn != 0);
    }
  } else {
    encode_range(0, rows.size(), &num_has_null);
  }
  const bool asc = window.order_by[0].ascending;
  const bool nf = window.order_by[0].nulls_first.value_or(asc);
  const size_t workers =
      ParallelPartitionWorkers(rows.size(), layout.partitions.size());
  auto sorter = num_has_null ? &SortEncodedNumericPartition<true>
                             : &SortEncodedNumericPartition<false>;
  RETURN_IF_FAIL(ForEachPartitionParallel(
      workers, layout.partitions.size(), [&](size_t /*w*/, size_t part_i) {
        sorter(layout, layout.partitions[part_i], rows, num_keys, num_nulls,
               *p.integer_order_slot, rank_bound, asc, nf, need_order_values,
               need_peer_end);
        return true;
      }));
  return true;
}

StatusOr<WindowOrderLayout> BuildWindowOrderLayout(
    const WindowFunctionCallExpression& window, std::vector<Row>& rows,
    const WindowRuntime& runtime, std::optional<size_t> rank_bound,
    bool need_order_values, bool need_peer_end) {
  double* layout_ms =
      runtime.context.execution_runtime() != nullptr
          ? &runtime.context.execution_runtime()->window_layout_ms
          : nullptr;
  PhaseTimer layout_timer(layout_ms);
  WindowOrderLayout layout;
  ASSIGN_OR_RETURN(WindowLayoutProof, p,
                   (AnalyzeWindowLayout(window, rows, *runtime.schema,
                                        runtime.uniform_cell_types)));

  const auto part_started = std::chrono::steady_clock::now();
  RETURN_IF_FAIL(PartitionWindowRows(window, rows, runtime, p, layout));
  if (::tinylamb::platform::EnvTruthy("TINYLAMB_GROUP_PHASES") &&
      rows.size() >= 100000) {
    const double ms = std::chrono::duration<double, std::milli>(
                          std::chrono::steady_clock::now() - part_started)
                          .count();
    std::cerr << "[window] partition rows=" << rows.size()
              << " parts=" << layout.partitions.size() << " ms=" << ms << "\n";
  }

  ASSIGN_OR_RETURN(
      bool, encoded_done,
      TrySortNumericEncodedOrder(window, rows, p, rank_bound, need_order_values,
                                 need_peer_end, layout));
  if (encoded_done) {
    return layout;
  }

  auto finish_peers = [&](WindowPartitionLayout& part, size_t m,
                          bool built_ov) {
    if (need_peer_end) {
      ComputePartitionPeerEnd(part, m);
    }
    if (built_ov && !need_order_values) {
      part.order_values = WindowOrderValues{};
    }
  };
  if (p.direct_order || window.order_by.empty()) {
    const size_t workers =
        ParallelPartitionWorkers(rows.size(), layout.partitions.size());
    RETURN_IF_FAIL(ForEachPartitionParallel(
        workers, layout.partitions.size(), [&](size_t /*w*/, size_t part_i) {
          auto& part = layout.partitions[part_i];
          std::span<size_t> ordered = layout.MutableOrdered(part);
          if (p.direct_order) {
            std::sort(ordered.begin(), ordered.end(), [&](size_t a, size_t b) {
              for (size_t t = 0; t < p.order_offsets.size(); ++t) {
                const auto& lhs = rows[a][*p.order_offsets[t]];
                const auto& rhs = rows[b][*p.order_offsets[t]];
                if (!ValuesEqual(lhs, rhs)) {
                  return WindowOrderLess(lhs, rhs, window.order_by[t]);
                }
              }
              return a < b;
            });
          }
          const bool build_ov =
              need_order_values || (need_peer_end && !window.order_by.empty());
          if (build_ov) {
            if (p.integer_order || p.double_order) {
              part.order_values =
                  WindowOrderValues(rows, ordered, *p.integer_order_slot);
            } else {
              part.order_values =
                  WindowOrderValues(ordered.size(), window.order_by.size());
              for (size_t k = 0; k < ordered.size(); ++k) {
                auto values = part.order_values[k];
                for (size_t t = 0; t < window.order_by.size(); ++t) {
                  values[t] = ApplyKeyCollation(
                      rows[ordered[k]][*p.order_offsets[t]],
                      CollationOfExpression(window.order_by[t].expression));
                }
              }
            }
          }
          finish_peers(part, ordered.size(), build_ov);
          return true;
        }));
    return layout;
  }

  std::vector<SortKeyOrder> order_domains;
  order_domains.reserve(window.order_by.size());
  for (const auto& term : window.order_by) {
    order_domains.emplace_back(term.ascending, std::nullopt,
                               CollationOfExpression(term.expression));
  }
  for (WindowPartitionLayout& part : layout.partitions) {
    RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    std::span<size_t> ordered = layout.MutableOrdered(part);
    part.order_values =
        WindowOrderValues(ordered.size(), window.order_by.size());
    for (size_t k = 0; k < ordered.size(); ++k) {
      auto values = part.order_values[k];
      for (size_t t = 0; t < window.order_by.size(); ++t) {
        const auto& term = window.order_by[t];
        Value key;
        if (const auto off = p.order_offsets[t]) {
          key = rows[ordered[k]][*off];
        } else {
          ASSIGN_OR_RETURN(Value, evaluated,
                           runtime.EvalAt(term.expression, rows, ordered[k]));
          key = std::move(evaluated);
        }
        RETURN_IF_FAIL(order_domains[t].Observe(key));
        values[t] =
            ApplyKeyCollation(key, CollationOfExpression(term.expression));
      }
    }
    std::vector<size_t> pos(ordered.size());
    std::iota(pos.begin(), pos.end(), 0);
    std::stable_sort(pos.begin(), pos.end(), [&](size_t a, size_t b) {
      for (size_t t = 0; t < window.order_by.size(); ++t) {
        if (!ValuesEqual(part.order_values[a][t], part.order_values[b][t])) {
          return WindowOrderLess(part.order_values[a][t],
                                 part.order_values[b][t], window.order_by[t]);
        }
      }
      return false;
    });
    std::vector<size_t> sorted_members(ordered.size());
    WindowOrderValues sorted_values(ordered.size(), window.order_by.size());
    for (size_t k = 0; k < pos.size(); ++k) {
      sorted_members[k] = ordered[pos[k]];
      std::ranges::move(part.order_values[pos[k]], sorted_values[k].begin());
    }
    std::ranges::copy(sorted_members, ordered.begin());
    part.order_values = std::move(sorted_values);
    finish_peers(part, ordered.size(), /*built_ov=*/true);
  }
  return layout;
}

bool IsPlainPrefixOp(std::string_view fn) {
  return fn == "SUM" || fn == "AVG" || fn == "MIN" || fn == "MAX" ||
         fn == "COUNT";
}

bool HasNoInnerModifiers(const WindowFunctionCallExpression& window) {
  return !window.where_filter && window.inner_order_by.empty() &&
         !window.inner_limit;
}

bool IsPlainWindowMeta(const WindowFunctionCallExpression& window) {
  return HasNoInnerModifiers(window) && !window.distinct &&
         window.exclusion == WindowFrameExclusion::kNone;
}

bool HasPrefixWindowShape(const WindowFunctionCallExpression& window) {
  if (!IsPlainWindowMeta(window) ||
      (window.frame_unit == WindowFrameUnit::kGroups &&
       window.order_by.empty())) {
    return false;
  }
  const bool whole_partition = !window.has_frame && window.order_by.empty();
  const bool prefix_frame =
      !window.has_frame ||
      (window.frame_start.type == WindowFrameBoundType::kUnboundedPreceding &&
       window.frame_end.type == WindowFrameBoundType::kCurrentRow &&
       !window.frame_start.offset && !window.frame_end.offset);
  return whole_partition || prefix_frame;
}

bool IsPrefixWindowEligible(const WindowFunctionCallExpression& window,
                            const Schema& schema,
                            std::optional<size_t>* slot_out) {
  if (!IsPlainPrefixOp(window.function) || !HasPrefixWindowShape(window) ||
      window.args.size() != 1 || !window.args[0] ||
      window.args[0]->Type() != TypeTag::kColumnValue) {
    return false;
  }
  *slot_out = LocalColumnOffset(
      schema, window.args[0]->AsColumnValue().GetColumnName());
  return slot_out->has_value();
}

PrefixFrameMode ClassifyPrefixFrame(
    const WindowFunctionCallExpression& window) {
  if (!window.has_frame && window.order_by.empty()) {
    return PrefixFrameMode::kWholePartition;
  }
  if (window.has_frame && window.frame_unit == WindowFrameUnit::kRows) {
    return PrefixFrameMode::kRows;
  }
  return PrefixFrameMode::kPeer;
}

PrefixOp ClassifyPrefixOp(const std::string& fn) {
  if (fn == "COUNT") {
    return PrefixOp::kCount;
  }
  if (fn == "SUM") {
    return PrefixOp::kSum;
  }
  if (fn == "AVG") {
    return PrefixOp::kAvg;
  }
  if (fn == "MIN") {
    return PrefixOp::kMin;
  }
  return PrefixOp::kMax;
}

void UpdateDoubleExtreme(bool is_min, bool& has_best, bool& best_nan,
                         double& best, double cur) {
  const bool cur_nan = std::isnan(cur);
  if (!has_best) {
    has_best = true;
    best = cur;
    best_nan = cur_nan;
  } else if (!best_nan && (cur_nan || (is_min ? (cur < best) : (cur > best)))) {
    best = cur;
    best_nan = cur_nan;
  }
}

bool IsColumnOrLiteralWindowArg(const Expression& arg, const Schema* schema) {
  if (!arg) {
    return false;
  }
  if (arg->Type() == TypeTag::kConstantValue &&
      dynamic_cast<const ParameterSlot*>(arg.get()) == nullptr) {
    return true;
  }
  if (arg->Type() != TypeTag::kColumnValue) {
    return false;
  }
  const auto& cname = arg->AsColumnValue().GetColumnName();
  return cname.name != "*" && LocalColumnOffset(*schema, cname).has_value();
}

bool ParseSlidingRowsBounds(const WindowFunctionCallExpression& window,
                            int64_t* start_off, int64_t* end_off) {
  auto parse_side = [&](const WindowFrameBound& bound, int64_t* out) {
    if (bound.type == WindowFrameBoundType::kUnboundedPreceding ||
        bound.type == WindowFrameBoundType::kUnboundedFollowing ||
        bound.type == WindowFrameBoundType::kCurrentRow) {
      *out = 0;
      return true;
    }
    Status err = Status::kSuccess;
    *out = ParseRowsOffset(bound, &err, /*allow_unsigned=*/false);
    return err == Status::kSuccess;
  };
  return parse_side(window.frame_start, start_off) &&
         parse_side(window.frame_end, end_off);
}

template <typename AdvanceFn, typename ResultFn, typename EmitFn>
StatusOr<bool> RunPrefixFrameLoop(std::span<const size_t> ordered,
                                  const std::vector<size_t>& peer_end,
                                  PrefixFrameMode mode, AdvanceFn&& advance,
                                  ResultFn&& result, EmitFn&& emit) {
  const size_t m = ordered.size();
  Status error = Status::kSuccess;
  switch (mode) {
    case PrefixFrameMode::kWholePartition:
      for (size_t k = 0; k < m; ++k) {
        if (!advance(ordered[k], k + 1, &error)) {
          return !error.ok() ? StatusOr<bool>(error) : StatusOr<bool>(false);
        }
      }
      {
        const Value total = result();
        for (size_t k = 0; k < m; ++k) {
          emit(ordered[k], Value(total));
        }
      }
      return true;
    case PrefixFrameMode::kRows:
      for (size_t k = 0; k < m; ++k) {
        if (!advance(ordered[k], k + 1, &error)) {
          return !error.ok() ? StatusOr<bool>(error) : StatusOr<bool>(false);
        }
        emit(ordered[k], result());
      }
      return true;
    case PrefixFrameMode::kPeer: {
      size_t consumed = 0;
      for (size_t k = 0; k < m;) {
        const size_t end = peer_end[k];
        while (consumed <= end) {
          if (!advance(ordered[consumed], consumed + 1, &error)) {
            return !error.ok() ? StatusOr<bool>(error) : StatusOr<bool>(false);
          }
          ++consumed;
        }
        const Value val = result();
        for (; k <= end; ++k) {
          emit(ordered[k], Value(val));
        }
      }
      return true;
    }
  }
  return false;
}

bool IsCountStarWindow(const WindowFunctionCallExpression& window) {
  return window.function == "COUNT" &&
         (window.args.empty() ||
          (window.args.size() == 1 && window.args[0] &&
           window.args[0]->Type() == TypeTag::kColumnValue &&
           window.args[0]->AsColumnValue().GetColumnName().name == "*"));
}

template <typename ResetFn, typename AddFn, typename RemFn>
bool SlideFrameRange(size_t lo, size_t hi, bool& valid, size_t& sl_lo,
                     size_t& sl_hi, ResetFn&& reset_fn, AddFn&& add_fn,
                     RemFn&& rem_fn) {
  if (lo > hi) {
    if (valid) {
      reset_fn();
      valid = false;
    }
    return true;
  }
  if (!valid || lo > sl_hi || hi < sl_lo) {
    if (valid) {
      reset_fn();
    }
    for (size_t p = lo; p <= hi; ++p) {
      add_fn(p);
    }
    sl_lo = lo;
    sl_hi = hi;
    valid = true;
    return true;
  }
  while (sl_lo < lo) {
    if (!rem_fn(sl_lo++)) {
      return false;
    }
  }
  while (sl_hi > hi) {
    if (!rem_fn(sl_hi--)) {
      return false;
    }
  }
  while (sl_lo > lo) {
    add_fn(--sl_lo);
  }
  while (sl_hi < hi) {
    add_fn(++sl_hi);
  }
  return true;
}

template <typename ValueT, PrefixOp kOp, bool kUniform, typename EmitFn>
StatusOr<bool> ComputeTypedScalarPrefix(const std::string& fn,
                                        const std::vector<Row>& rows,
                                        size_t slot,
                                        std::span<const size_t> ordered,
                                        const std::vector<size_t>& peer_end,
                                        PrefixFrameMode mode, EmitFn&& emit) {
  constexpr bool kIsDouble = std::is_same_v<ValueT, double>;
  constexpr ValueType kExpected =
      kIsDouble ? ValueType::kDouble : ValueType::kInt64;
  if constexpr (kOp == PrefixOp::kSum || kOp == PrefixOp::kAvg) {
    NeumaierSum dsum;
    int64_t isum = 0;
    platform::Int128 avg_int128 = 0;
    int64_t count = 0;
    const size_t m = ordered.size();
    auto advance = [&](size_t row_idx, size_t next_k, Status* err) {
      const Value& v = rows[row_idx][slot];
      if (v.IsNull()) {
        return true;
      }
      if constexpr (!kUniform) {
        if (v.type != kExpected || v.IsUnsigned()) {
          return false;
        }
      }
      if constexpr (kIsDouble) {
        dsum.Add(v.value.double_value);
      } else if constexpr (kOp == PrefixOp::kAvg) {
        avg_int128 += static_cast<platform::Int128>(v.value.int_value);
      } else if (__builtin_add_overflow(isum, v.value.int_value, &isum)) {
        if constexpr (!kUniform) {
          for (size_t rk = next_k; rk < m; ++rk) {
            const Value& rem = rows[ordered[rk]][slot];
            if (!rem.IsNull() && (rem.type != kExpected || rem.IsUnsigned())) {
              return false;
            }
          }
        }
        *err = InfError("integer overflow in " + fn);
        return false;
      }
      ++count;
      return true;
    };
    auto result = [&]() -> Value {
      if (count == 0) {
        return {};
      }
      if constexpr (kIsDouble) {
        return Value(kOp == PrefixOp::kAvg
                         ? dsum.Result() / static_cast<double>(count)
                         : dsum.Result());
      } else {
        return kOp == PrefixOp::kAvg
                   ? Value(FinalizeWindowInt128Avg(avg_int128, count))
                   : Value(isum);
      }
    };
    return RunPrefixFrameLoop(ordered, peer_end, mode, advance, result, emit);
  } else {
    bool has_best = false;
    bool best_nan = false;
    ValueT best{};
    auto advance = [&](size_t row_idx, size_t /*next_k*/, Status* /*err*/) {
      const Value& v = rows[row_idx][slot];
      if (v.IsNull()) {
        return true;
      }
      if constexpr (!kUniform) {
        if (v.type != kExpected || (!kIsDouble && v.IsUnsigned())) {
          return false;
        }
      }
      if constexpr (kIsDouble) {
        UpdateDoubleExtreme(kOp == PrefixOp::kMin, has_best, best_nan, best,
                            v.value.double_value);
      } else {
        const int64_t cur = v.value.int_value;
        if (!has_best ||
            (kOp == PrefixOp::kMin ? (cur < best) : (cur > best))) {
          has_best = true;
          best = cur;
        }
      }
      return true;
    };
    auto result = [&]() { return has_best ? Value(best) : Value(); };
    return RunPrefixFrameLoop(ordered, peer_end, mode, advance, result, emit);
  }
}

template <typename EmitFn>
StatusOr<bool> TryComputeColumnPrefixImpl(
    const WindowFunctionCallExpression& window, const std::vector<Row>& rows,
    size_t slot, std::span<const size_t> ordered,
    const std::vector<size_t>& peer_end, const Schema& schema,
    bool uniform_cell_types, EmitFn&& emit) {
  const size_t m = ordered.size();
  if (m == 0) {
    return true;
  }
  const PrefixOp op = ClassifyPrefixOp(window.function);
  const PrefixFrameMode mode = ClassifyPrefixFrame(window);
  if (op == PrefixOp::kCount) {
    int64_t count = 0;
    return RunPrefixFrameLoop(
        ordered, peer_end, mode,
        [&](size_t row_idx, size_t /*next_k*/, Status* /*err*/) {
          count += !rows[row_idx][slot].IsNull();
          return true;
        },
        [&]() { return Value(count); }, emit);
  }

  const Column& col = schema.GetColumn(slot);
  const ValueType col_type = col.Type();
  auto run_typed = [&]<typename ValueT, PrefixOp kOp>() {
    return uniform_cell_types
               ? ComputeTypedScalarPrefix<ValueT, kOp, true>(
                     window.function, rows, slot, ordered, peer_end, mode, emit)
               : ComputeTypedScalarPrefix<ValueT, kOp, false>(
                     window.function, rows, slot, ordered, peer_end, mode,
                     emit);
  };
  auto dispatch_type = [&]<typename ValueT>() -> StatusOr<bool> {
    switch (op) {
      case PrefixOp::kSum:
        return run_typed.template operator()<ValueT, PrefixOp::kSum>();
      case PrefixOp::kAvg:
        return run_typed.template operator()<ValueT, PrefixOp::kAvg>();
      case PrefixOp::kMin:
        return run_typed.template operator()<ValueT, PrefixOp::kMin>();
      case PrefixOp::kMax:
        return run_typed.template operator()<ValueT, PrefixOp::kMax>();
      default:
        return false;
    }
  };
  if (!col.IsUnsigned() && col_type == ValueType::kDouble) {
    return dispatch_type.template operator()<double>();
  }
  if (!col.IsUnsigned() && col_type == ValueType::kInt64) {
    return dispatch_type.template operator()<int64_t>();
  }

  const bool numeric = op == PrefixOp::kSum || op == PrefixOp::kAvg;
  const bool is_min = op == PrefixOp::kMin;
  ValueType seen_type = ValueType::kNull;
  int64_t count = 0;
  int64_t int_total = 0;
  platform::Int128 avg_int128 = 0;
  NeumaierSum double_acc;
  bool has_best_double = false;
  bool best_double_nan = false;
  double best_double = 0.0;
  Value best;
  const auto supported = [&](const Value& value) {
    return (value.type == ValueType::kInt64 ||
            value.type == ValueType::kDouble ||
            (!numeric && (value.type == ValueType::kDate ||
                          value.type == ValueType::kVarChar))) &&
           (!numeric || !value.IsUnsigned()) &&
           (seen_type == ValueType::kNull || seen_type == value.type);
  };
  auto advance = [&](size_t row_idx, size_t next_k, Status* err) -> bool {
    const auto& value = rows[row_idx][slot];
    if (value.IsNull()) {
      return true;
    }
    if (!supported(value)) {
      return false;
    }
    seen_type = value.type;
    ++count;
    if (numeric) {
      if (seen_type == ValueType::kDouble) {
        double_acc.Add(value.value.double_value);
      } else if (op == PrefixOp::kAvg) {
        avg_int128 += static_cast<platform::Int128>(value.value.int_value);
      } else if (__builtin_add_overflow(int_total, value.value.int_value,
                                        &int_total)) {
        for (size_t rk = next_k; rk < m; ++rk) {
          const auto& rem = rows[ordered[rk]][slot];
          if (!rem.IsNull() && !supported(rem)) {
            return false;
          }
        }
        *err = InfError("integer overflow in " + window.function);
        return false;
      }
      return true;
    }
    if (seen_type == ValueType::kDouble) {
      UpdateDoubleExtreme(is_min, has_best_double, best_double_nan, best_double,
                          value.value.double_value);
    } else if (best.IsNull() ||
               (((seen_type == ValueType::kInt64 ||
                  seen_type == ValueType::kDate) &&
                 !value.IsUnsigned() && !best.IsUnsigned())
                    ? (is_min ? (value.value.int_value < best.value.int_value)
                              : (value.value.int_value > best.value.int_value))
                    : (is_min ? ValueLess(value, best, true)
                              : ValueLess(best, value, true)))) {
      best = value;
    }
    return true;
  };
  auto result = [&]() -> Value {
    if (!numeric) {
      return has_best_double ? Value(best_double) : Value(best);
    }
    if (count == 0) {
      return {};
    }
    if (op == PrefixOp::kAvg) {
      return seen_type == ValueType::kDouble
                 ? Value(double_acc.Result() / static_cast<double>(count))
                 : Value(FinalizeWindowInt128Avg(avg_int128, count));
    }
    return seen_type == ValueType::kDouble ? Value(double_acc.Result())
                                           : Value(int_total);
  };
  return RunPrefixFrameLoop(ordered, peer_end, mode, advance, result, emit);
}

StatusOr<bool> TryComputeColumnPrefix(
    const WindowFunctionCallExpression& window, const std::vector<Row>& rows,
    std::optional<size_t> prefix_slot, std::span<const size_t> ordered,
    const std::vector<size_t>& peer_end, const Schema& schema,
    bool uniform_cell_types, std::vector<Value>* out) {
  std::optional<size_t> checked_slot;
  if (!prefix_slot || !IsPrefixWindowEligible(window, schema, &checked_slot)) {
    return false;
  }
  return TryComputeColumnPrefixImpl(
      window, rows, *prefix_slot, ordered, peer_end, schema, uniform_cell_types,
      [out](size_t row_idx, Value&& val) { (*out)[row_idx] = std::move(val); });
}

StatusOr<bool> TryComputeSlidingDistinctRows(
    const WindowFunctionCallExpression& window, const std::vector<Row>& rows,
    std::span<const size_t> ordered, const std::vector<size_t>& peer_end,
    const WindowRuntime& runtime, std::vector<Value>* out) {
  if (::tinylamb::platform::EnvTruthy(
          "TINYLAMB_DISABLE_WINDOW_DISTINCT_INVERSE")) {
    return false;
  }
  const bool exclude_ties = window.exclusion == WindowFrameExclusion::kTies;
  if (!window.distinct || !HasNoInnerModifiers(window) ||
      window.args.size() != 1 || !window.has_frame ||
      window.frame_unit != WindowFrameUnit::kRows ||
      (window.exclusion != WindowFrameExclusion::kNone &&
       window.exclusion != WindowFrameExclusion::kCurrentRow &&
       !exclude_ties) ||
      (window.function != "COUNT" && window.function != "SUM") ||
      (exclude_ties && window.function != "COUNT") ||
      !IsColumnOrLiteralWindowArg(window.args[0], runtime.schema)) {
    return false;
  }
  int64_t start_off = 0, end_off = 0;
  if (!ParseSlidingRowsBounds(window, &start_off, &end_off)) {
    return false;
  }
  const size_t m = ordered.size();
  if (m == 0) {
    return true;
  }

  std::vector<size_t> peer_lo, peer_hi;
  if (exclude_ties) {
    if (!window.order_by.empty() && peer_end.size() != m) {
      return false;
    }
    peer_lo.assign(m, size_t{0});
    peer_hi.assign(m, m - 1);
    if (!window.order_by.empty()) {
      for (size_t i = 0; i < m;) {
        const size_t e = peer_end[i];
        if (e < i || e >= m) {
          return false;
        }
        std::fill(peer_lo.begin() + static_cast<std::ptrdiff_t>(i),
                  peer_lo.begin() + static_cast<std::ptrdiff_t>(e + 1), i);
        std::fill(peer_hi.begin() + static_cast<std::ptrdiff_t>(i),
                  peer_hi.begin() + static_cast<std::ptrdiff_t>(e + 1), e);
        i = e + 1;
      }
    }
  }
  const bool is_sum = window.function == "SUM";
  std::vector<Value> vals;
  vals.reserve(m);
  for (size_t k = 0; k < m; ++k) {
    ASSIGN_OR_RETURN(Value, v,
                     (runtime.EvalAt(window.args[0], rows, ordered[k])));
    if (is_sum && !v.IsNull() &&
        (v.type != ValueType::kInt64 || v.IsUnsigned())) {
      return false;
    }
    vals.push_back(is_sum ? v : CanonicalDistinctValue(v));
  }

  struct DistinctCounter {
    std::unordered_map<Value, size_t, DistinctValueHash, DistinctValueEqual>
        counts;
    size_t distinct{0};
    platform::Int128 sum{0};
    platform::Int128 abs_sum{0};
    bool track_sum{false};

    void Reset() {
      counts.clear();
      distinct = 0;
      sum = abs_sum = 0;
    }
    void Add(const Value& v) {
      if (v.IsNull()) {
        return;
      }
      auto [it, ins] = counts.emplace(v, 0);
      if (ins || it->second == 0) {
        it->second = 1;
        ++distinct;
        if (track_sum) {
          const auto x = static_cast<platform::Int128>(v.value.int_value);
          sum += x;
          abs_sum += (x < 0 ? -x : x);
        }
      } else {
        ++(it->second);
      }
    }
    bool Remove(const Value& v) {
      if (v.IsNull()) {
        return true;
      }
      auto it = counts.find(v);
      if (it == counts.end()) {
        return false;
      }
      if (--(it->second) == 0) {
        if (track_sum) {
          const auto x = static_cast<platform::Int128>(v.value.int_value);
          sum -= x;
          abs_sum -= (x < 0 ? -x : x);
        }
        counts.erase(it);
        --distinct;
      }
      return true;
    }
  };
  DistinctCounter main_cnt, peer_cnt;
  main_cnt.track_sum = is_sum;
  main_cnt.counts.reserve(std::min<size_t>(m, 256));
  constexpr platform::Int128 kMaxI64 = std::numeric_limits<int64_t>::max();
  constexpr platform::Int128 kMinI64 = std::numeric_limits<int64_t>::min();

  bool cur_valid = false, peer_valid = false;
  size_t cur_lo = 1, cur_hi = 0, active_peer_lo = m, peer_cur_lo = 1,
         peer_cur_hi = 0;
  for (size_t k = 0; k < m; ++k) {
    const auto [lo, hi] =
        ComputePhysicalRowsBounds(k, m, window.frame_start.type, start_off,
                                  window.frame_end.type, end_off);
    if (!SlideFrameRange(
            lo, hi, cur_valid, cur_lo, cur_hi, [&]() { main_cnt.Reset(); },
            [&](size_t p) { main_cnt.Add(vals[p]); },
            [&](size_t p) { return main_cnt.Remove(vals[p]); })) {
      return false;
    }
    if (exclude_ties) {
      if (!cur_valid) {
        (*out)[ordered[k]] = Value(int64_t{0});
        continue;
      }
      if (peer_lo[k] != active_peer_lo) {
        peer_cnt.Reset();
        peer_valid = false;
        active_peer_lo = peer_lo[k];
      }
      const size_t ilo = std::max(lo, peer_lo[k]);
      const size_t ihi = std::min(hi, peer_hi[k]);
      SlideFrameRange(
          ilo, ihi, peer_valid, peer_cur_lo, peer_cur_hi,
          [&]() { peer_cnt.Reset(); }, [&](size_t p) { peer_cnt.Add(vals[p]); },
          [&](size_t p) {
            peer_cnt.Remove(vals[p]);
            return true;
          });
      size_t excl = 0;
      bool keep_cur = false;
      if (ilo <= ihi) {
        for (const auto& [pv, pcnt] : peer_cnt.counts) {
          const auto mit = main_cnt.counts.find(pv);
          if (mit != main_cnt.counts.end() && mit->second == pcnt) {
            ++excl;
          }
        }
        if (lo <= k && k <= hi && !vals[k].IsNull()) {
          const auto pit = peer_cnt.counts.find(vals[k]);
          const auto mit = main_cnt.counts.find(vals[k]);
          keep_cur = pit != peer_cnt.counts.end() &&
                     mit != main_cnt.counts.end() && pit->second == mit->second;
        }
      }
      (*out)[ordered[k]] = Value(static_cast<int64_t>(
          main_cnt.distinct - excl + (keep_cur ? size_t{1} : size_t{0})));
      continue;
    }

    const bool excl_k = window.exclusion == WindowFrameExclusion::kCurrentRow &&
                        cur_valid && lo <= k && k <= hi;
    if (excl_k && !main_cnt.Remove(vals[k])) {
      return false;
    }
    if (!is_sum) {
      (*out)[ordered[k]] = Value(static_cast<int64_t>(main_cnt.distinct));
    } else if (main_cnt.distinct == 0) {
      (*out)[ordered[k]] = Value();
    } else if (main_cnt.abs_sum > kMaxI64 || main_cnt.sum < kMinI64 ||
               main_cnt.sum > kMaxI64) {
      return false;
    } else {
      (*out)[ordered[k]] = Value(static_cast<int64_t>(main_cnt.sum));
    }
    if (excl_k) {
      main_cnt.Add(vals[k]);
    }
  }
  return true;
}

StatusOr<bool> TryComputeNthNonNullFrame(
    const WindowFunctionCallExpression& window, const std::vector<Row>& rows,
    std::span<const size_t> ordered, const WindowOrderValues& order_values,
    const std::vector<size_t>& peer_end, const std::vector<size_t>& group_ends,
    const WindowRuntime& runtime, std::vector<Value>* out) {
  if (::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_NTH_NON_NULL_FRAME") ||
      !window.ignore_nulls || window.where_filter ||
      (window.exclusion != WindowFrameExclusion::kNone &&
       window.exclusion != WindowFrameExclusion::kCurrentRow) ||
      window.args.empty() ||
      (window.function != "FIRST_VALUE" && window.function != "LAST_VALUE" &&
       window.function != "NTH_VALUE") ||
      (window.function == "NTH_VALUE" && window.args.size() < 2) ||
      !IsColumnOrLiteralWindowArg(window.args[0], runtime.schema)) {
    return false;
  }
  const size_t m = ordered.size();
  if (m == 0) {
    return true;
  }
  std::vector<size_t> ranks(m + 1, 0);
  std::vector<Value> non_nulls;
  non_nulls.reserve(m);
  for (size_t i = 0; i < m; ++i) {
    ASSIGN_OR_RETURN(Value, v,
                     (runtime.EvalAt(window.args[0], rows, ordered[i])));
    if (!v.IsNull()) {
      non_nulls.push_back(std::move(v));
    }
    ranks[i + 1] = non_nulls.size();
  }
  for (size_t k = 0; k < m; ++k) {
    ASSIGN_OR_RETURN(
        FrameBounds, fb,
        (WindowRuntime::ResolveFrame(window, rows, ordered, order_values, k,
                                     peer_end, group_ends)));
    const size_t lo = fb.first, hi = fb.second;
    if (hi < lo || lo >= m) {
      continue;
    }
    const size_t hi_excl = std::min(hi + 1, m);
    const size_t a = ranks[lo], b = ranks[hi_excl], cut = ranks[k];
    const bool rem = (window.exclusion == WindowFrameExclusion::kCurrentRow) &&
                     lo <= k && k < hi_excl && cut < ranks[k + 1];
    const size_t avail = (b - a) - (rem ? size_t{1} : size_t{0});
    uint64_t nth_u64 = 1;
    if (window.function == "LAST_VALUE") {
      if (avail == 0) {
        continue;
      }
      nth_u64 = avail;
    } else if (window.function == "NTH_VALUE") {
      ASSIGN_OR_RETURN(
          int64_t, nth,
          (ParsePositiveNthArg(window.args[1], rows, ordered[k], runtime)));
      nth_u64 = static_cast<uint64_t>(nth);
    }
    if (nth_u64 <= avail) {
      const size_t pos = a + static_cast<size_t>(nth_u64 - 1);
      const size_t target = (rem && cut <= pos) ? (pos + 1) : pos;
      if (target < b) {
        (*out)[ordered[k]] = non_nulls[target];
      }
    }
  }
  return true;
}

StatusOr<bool> TryComputeSlidingRetractableRows(
    const WindowFunctionCallExpression& window, const std::vector<Row>& rows,
    std::span<const size_t> ordered, const WindowRuntime& runtime,
    std::vector<Value>* out) {
  if (!IsPlainPrefixOp(window.function) || !IsPlainWindowMeta(window) ||
      !window.has_frame || window.frame_unit != WindowFrameUnit::kRows) {
    return false;
  }
  const PrefixOp op = ClassifyPrefixOp(window.function);
  const bool is_cnt = op == PrefixOp::kCount, is_sum = op == PrefixOp::kSum,
             is_avg = op == PrefixOp::kAvg, is_min = op == PrefixOp::kMin,
             is_max = op == PrefixOp::kMax;
  const bool is_cnt_star = IsCountStarWindow(window);
  if (!is_cnt_star &&
      (window.args.size() != 1 ||
       !IsColumnOrLiteralWindowArg(window.args[0], runtime.schema))) {
    return false;
  }
  int64_t start_off = 0, end_off = 0;
  if (!ParseSlidingRowsBounds(window, &start_off, &end_off)) {
    return false;
  }
  const size_t m = ordered.size();
  if (m == 0) {
    return true;
  }
  if (is_cnt_star) {
    for (size_t k = 0; k < m; ++k) {
      const auto [lo, hi] =
          ComputePhysicalRowsBounds(k, m, window.frame_start.type, start_off,
                                    window.frame_end.type, end_off);
      (*out)[ordered[k]] =
          Value((lo > hi) ? int64_t{0} : static_cast<int64_t>(hi - lo + 1));
    }
    return true;
  }
  std::vector<Value> vals;
  vals.reserve(m);
  ValueType etype = ValueType::kNull;
  int64_t max_abs = 0;
  for (size_t k = 0; k < m; ++k) {
    ASSIGN_OR_RETURN(Value, v,
                     (runtime.EvalAt(window.args[0], rows, ordered[k])));
    if (!v.IsNull()) {
      if (is_sum || is_avg) {
        if (v.type != ValueType::kInt64 || v.IsUnsigned() ||
            v.value.int_value == std::numeric_limits<int64_t>::min()) {
          return false;
        }
        max_abs = std::max(max_abs, std::abs(v.value.int_value));
      } else if ((is_min || is_max) &&
                 (v.IsUnsigned() || (v.type != ValueType::kInt64 &&
                                     v.type != ValueType::kDate))) {
        return false;
      }
      if (etype == ValueType::kNull) {
        etype = v.type;
      } else if (etype != v.type && !is_cnt) {
        return false;
      }
    }
    vals.push_back(std::move(v));
  }
  if (is_sum && etype == ValueType::kInt64 &&
      static_cast<platform::Int128>(max_abs) *
              static_cast<platform::Int128>(m) >
          static_cast<platform::Int128>(std::numeric_limits<int64_t>::max())) {
    return false;
  }

  bool cur_valid = false, ext_valid = false, need_rescan = false;
  size_t cur_lo = 1, cur_hi = 0;
  int64_t non_null_cnt = 0, ext_val = 0;
  platform::Int128 sum_acc = 0;
  auto upd_ext = [&](int64_t iv) {
    if (!ext_valid || (is_min ? (iv < ext_val) : (iv > ext_val))) {
      ext_val = iv;
      ext_valid = true;
    }
  };
  for (size_t k = 0; k < m; ++k) {
    need_rescan = false;
    const auto [lo, hi] =
        ComputePhysicalRowsBounds(k, m, window.frame_start.type, start_off,
                                  window.frame_end.type, end_off);
    SlideFrameRange(
        lo, hi, cur_valid, cur_lo, cur_hi,
        [&]() {
          non_null_cnt = 0;
          sum_acc = 0;
          ext_val = 0;
          ext_valid = need_rescan = false;
        },
        [&](size_t idx) {
          const Value& v = vals[idx];
          if (v.IsNull()) {
            return;
          }
          ++non_null_cnt;
          if (is_sum || is_avg) {
            sum_acc += static_cast<platform::Int128>(v.value.int_value);
          } else if (is_min || is_max) {
            upd_ext(v.value.int_value);
          }
        },
        [&](size_t idx) {
          const Value& v = vals[idx];
          if (!v.IsNull()) {
            --non_null_cnt;
            if (is_sum || is_avg) {
              sum_acc -= static_cast<platform::Int128>(v.value.int_value);
            } else if (is_min || is_max) {
              if (non_null_cnt == 0) {
                ext_valid = false;
              } else if (v.value.int_value == ext_val) {
                need_rescan = true;
              }
            }
          }
          return true;
        });
    if (need_rescan && non_null_cnt > 0) {
      ext_valid = false;
      for (size_t i = cur_lo; i <= cur_hi; ++i) {
        if (!vals[i].IsNull()) {
          upd_ext(vals[i].value.int_value);
        }
      }
    }
    if (is_cnt) {
      (*out)[ordered[k]] = Value(non_null_cnt);
    } else if (non_null_cnt == 0) {
      (*out)[ordered[k]] = Value();
    } else if (is_sum) {
      (*out)[ordered[k]] = Value(static_cast<int64_t>(sum_acc));
    } else if (is_avg) {
      (*out)[ordered[k]] = Value(static_cast<double>(sum_acc) /
                                 static_cast<double>(non_null_cnt));
    } else {
      (*out)[ordered[k]] = etype == ValueType::kDate
                               ? Value::DateFromDays(ext_val)
                               : Value(ext_val);
    }
  }
  return true;
}

StatusOr<bool> TryComputeRangeDistinctIndex(
    const WindowFunctionCallExpression& window, const std::vector<Row>& rows,
    std::span<const size_t> ordered, const WindowOrderValues& order_values,
    const std::vector<size_t>& peer_end, const std::vector<size_t>& group_ends,
    const WindowRuntime& runtime, std::vector<Value>* out) {
  if (::tinylamb::platform::EnvTruthy(
          "TINYLAMB_DISABLE_RANGE_DISTINCT_INDEX") ||
      !window.distinct || window.function != "COUNT" ||
      !HasNoInnerModifiers(window) ||
      window.exclusion != WindowFrameExclusion::kNone ||
      window.args.size() != 1 ||
      !IsColumnOrLiteralWindowArg(window.args[0], runtime.schema)) {
    return false;
  }
  const size_t m = ordered.size();
  if (m == 0) {
    return true;
  }
  struct MarksNode {
    uint32_t count{0}, left{0}, right{0};
  };
  uint32_t depth = 1;
  while ((size_t{1} << depth) < m) {
    ++depth;
  }
  std::vector<MarksNode> nodes(1);
  nodes.reserve(1 + (2 * m * (depth + 1)));

  auto update_mark = [&](auto&& self, uint32_t ni, size_t pos, bool on,
                         uint32_t d) -> uint32_t {
    if (d == 0) {
      if (!on) {
        return 0;
      }
      nodes.push_back({1, 0, 0});
      return static_cast<uint32_t>(nodes.size() - 1);
    }
    const size_t half = size_t{1} << (d - 1);
    uint32_t u = nodes[ni].left, v = nodes[ni].right;
    if (pos < half) {
      u = self(self, u, pos, on, d - 1);
    } else {
      v = self(self, v, pos - half, on, d - 1);
    }
    const uint32_t total = nodes[u].count + nodes[v].count;
    if (total == 0) {
      return 0;
    }
    nodes.push_back({total, u, v});
    return static_cast<uint32_t>(nodes.size() - 1);
  };
  auto query_suffix = [&](auto&& self, uint32_t ni, size_t lo,
                          uint32_t d) -> uint32_t {
    if (ni == 0 || lo == 0 || d == 0) {
      return (ni != 0 && lo == 0) ? nodes[ni].count : 0;
    }
    const size_t half = size_t{1} << (d - 1);
    return lo < half ? self(self, nodes[ni].left, lo, d - 1) +
                           nodes[nodes[ni].right].count
                     : self(self, nodes[ni].right, lo - half, d - 1);
  };

  std::vector<uint32_t> roots(1, 0);
  roots.reserve(m + 1);
  uint32_t tree = 0;
  std::unordered_map<Value, size_t> previous;
  previous.reserve(std::min<size_t>(m, 4096));
  for (size_t i = 0; i < m; ++i) {
    ASSIGN_OR_RETURN(Value, v,
                     (runtime.EvalAt(window.args[0], rows, ordered[i])));
    if (!v.IsNull()) {
      auto [it, ins] = previous.emplace(CanonicalDistinctValue(v), i);
      if (!ins) {
        tree = update_mark(update_mark, tree, it->second, false, depth);
        it->second = i;
      }
      tree = update_mark(update_mark, tree, i, true, depth);
    }
    roots.push_back(tree);
  }
  for (size_t k = 0; k < m; ++k) {
    ASSIGN_OR_RETURN(
        FrameBounds, fb,
        (WindowRuntime::ResolveFrame(window, rows, ordered, order_values, k,
                                     peer_end, group_ends)));
    (*out)[ordered[k]] =
        (fb.second < fb.first || fb.first >= m)
            ? Value(int64_t{0})
            : Value(static_cast<int64_t>(
                  query_suffix(query_suffix, roots[std::min(fb.second + 1, m)],
                               fb.first, depth)));
  }
  return true;
}

StatusOr<Value> EvalFrameNavigationAt(
    const WindowFunctionCallExpression& window, const std::vector<Row>& rows,
    std::span<const size_t> ordered, const WindowOrderValues& order_values,
    WindowRuntime& runtime, size_t k, size_t lo, size_t hi) {
  if (hi < lo || lo >= ordered.size()) {
    return Value();
  }
  const size_t safe_hi = std::min(hi, ordered.size() - 1);
  const std::string& fn = window.function;
  size_t target = lo;
  bool found = false;
  Value selected;
  auto try_accept = [&](size_t candidate) -> StatusOr<bool> {
    if (IsFrameRowExcluded(window.exclusion, !window.order_by.empty(),
                           order_values, k, candidate)) {
      return false;
    }
    if (window.where_filter) {
      ASSIGN_OR_RETURN(
          Value, keep,
          (runtime.EvalAt(window.where_filter, rows, ordered[candidate])));
      if (!Truthy(keep)) {
        return false;
      }
    }
    if (window.ignore_nulls) {
      ASSIGN_OR_RETURN(
          Value, val,
          (runtime.EvalAt(window.args[0], rows, ordered[candidate])));
      if (val.IsNull()) {
        return false;
      }
      selected = std::move(val);
    }
    return true;
  };
  if (fn == "LAST_VALUE") {
    for (size_t c = safe_hi;; --c) {
      ASSIGN_OR_RETURN(bool, ok, try_accept(c));
      if (ok) {
        target = c;
        found = true;
        break;
      }
      if (c == lo) {
        break;
      }
    }
  } else {
    int64_t nth = 1;
    if (fn == "NTH_VALUE") {
      if (window.args.size() < 2) {
        return InvalidArg("NTH_VALUE requires two arguments");
      }
      ASSIGN_OR_RETURN(
          int64_t, parsed,
          (ParsePositiveNthArg(window.args[1], rows, ordered[k], runtime)));
      nth = parsed;
    }
    size_t seen = 0;
    for (size_t c = lo; c <= safe_hi; ++c) {
      ASSIGN_OR_RETURN(bool, ok, try_accept(c));
      if (ok && std::cmp_equal(++seen, nth)) {
        target = c;
        found = true;
        break;
      }
    }
  }
  if (!found) {
    return Value();
  }
  if (!window.ignore_nulls) {
    ASSIGN_OR_RETURN(Value, sv,
                     (runtime.EvalAt(window.args[0], rows, ordered[target])));
    selected = std::move(sv);
  }
  return selected;
}

Status EvalNtilePartition(const WindowFunctionCallExpression& window,
                          const std::vector<Row>& rows,
                          std::span<const size_t> ordered,
                          const WindowRuntime& runtime,
                          std::vector<Value>* out) {
  if (window.args.empty()) {
    return InvalidArg("NTILE requires an argument");
  }
  ASSIGN_OR_RETURN(Value, bv,
                   (runtime.EvalAt(window.args[0], rows, ordered[0])));
  if (bv.IsNull()) {
    return InvalidArg(
        "The N value (number of buckets) for the NTILE function must not be "
        "NULL");
  }
  if (bv.type != ValueType::kInt64) {
    return InvalidArg("NTILE requires an integer bucket count");
  }
  const int64_t buckets = bv.value.int_value;
  if (buckets <= 0) {
    return InvalidArg(
        "The N value (number of buckets) for the NTILE function must be "
        "positive");
  }
  const size_t m = ordered.size();
  const int64_t base = static_cast<int64_t>(m) / buckets;
  const int64_t extra = static_cast<int64_t>(m) % buckets;
  size_t cursor = 0;
  for (int64_t b = 0; b < buckets && cursor < m; ++b) {
    if ((b & 4095) == 0) {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    }
    const int64_t sz = base + (b < extra ? 1 : 0);
    for (int64_t r = 0; r < sz && cursor < m; ++r) {
      if ((cursor & 4095U) == 0) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      }
      (*out)[ordered[cursor++]] = Value(b + 1);
    }
  }
  return Status::kSuccess;
}

Status EvalLagLeadPartition(const WindowFunctionCallExpression& window,
                            const std::vector<Row>& rows,
                            std::span<const size_t> ordered,
                            const WindowRuntime& runtime,
                            std::vector<Value>* out) {
  const std::string& fn = window.function;
  if (window.args.empty()) {
    return InvalidArg(fn + " requires at least one argument");
  }
  const size_t m = ordered.size();
  for (size_t k = 0; k < m; ++k) {
    if ((k & 4095U) == 0) {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    }
    int64_t offset = 1;
    if (window.args.size() > 1) {
      ASSIGN_OR_RETURN(Value, ov,
                       (runtime.EvalAt(window.args[1], rows, ordered[k])));
      const std::string pfx = "The offset to the function " + fn;
      if (ov.IsNull()) {
        return InvalidArg(pfx + " must not be NULL");
      }
      if (ov.type != ValueType::kInt64) {
        return InvalidArg(pfx + " must be an integer");
      }
      offset = ov.value.int_value;
      if (offset < 0) {
        return InvalidArg(pfx + " must not be negative");
      }
    }
    auto target = static_cast<int64_t>(k);
    if (fn == "LAG") {
      target -= offset;
    } else if (__builtin_add_overflow(target, offset, &target)) {
      target = std::numeric_limits<int64_t>::max();
    }
    if (target < 0 || std::cmp_greater_equal(target, m)) {
      if (window.args.size() > 2) {
        ASSIGN_OR_RETURN(Value, dv,
                         (runtime.EvalAt(window.args[2], rows, ordered[k])));
        (*out)[ordered[k]] = std::move(dv);
      }
      continue;
    }
    ASSIGN_OR_RETURN(Value, lv,
                     (runtime.EvalAt(window.args[0], rows,
                                     ordered[static_cast<size_t>(target)])));
    (*out)[ordered[k]] = std::move(lv);
  }
  return Status::kSuccess;
}

Status EvalRankFamilyPartition(const std::string& fn,
                               std::span<const size_t> peer_end,
                               std::span<const size_t> ordered,
                               std::vector<Value>* out) {
  const size_t m = ordered.size();
  int64_t dense = 0;
  const double denom = m > 1 ? static_cast<double>(m - 1) : 1.0;
  for (size_t k = 0; k < m;) {
    const size_t end = peer_end[k];
    ++dense;
    const auto rank = static_cast<int64_t>(k + 1);
    const Value val =
        fn == "RANK" ? Value(rank)
        : fn == "DENSE_RANK"
            ? Value(dense)
            : (fn == "PERCENT_RANK"
                   ? Value((static_cast<double>(rank) - 1.0) / denom)
                   : Value(static_cast<double>(end + 1) /
                           static_cast<double>(m)));
    for (size_t p = k; p <= end; ++p) {
      if ((p & 4095U) == 0) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      }
      (*out)[ordered[p]] = val;
    }
    k = end + 1;
  }
  return Status::kSuccess;
}

}  // namespace

Status ValidateWindowFunctionCall(const WindowFunctionCallExpression& window) {
  if (window.has_frame) {
    if (window.frame_start.type == WindowFrameBoundType::kUnboundedFollowing) {
      return InvalidArg("Window frame start cannot be UNBOUNDED FOLLOWING");
    }
    if (window.frame_end.type == WindowFrameBoundType::kUnboundedPreceding) {
      return InvalidArg("Window frame end cannot be UNBOUNDED PRECEDING");
    }
    if (window.frame_start.type == WindowFrameBoundType::kCurrentRow &&
        window.frame_end.type == WindowFrameBoundType::kOffsetPreceding) {
      return InvalidArg(
          "Window frame start CURRENT ROW cannot precede PRECEDING end bound");
    }
    if (window.frame_start.type == WindowFrameBoundType::kOffsetFollowing &&
        (window.frame_end.type == WindowFrameBoundType::kOffsetPreceding ||
         window.frame_end.type == WindowFrameBoundType::kCurrentRow)) {
      return InvalidArg(
          "Window frame start FOLLOWING cannot precede PRECEDING or CURRENT "
          "ROW end bound");
    }
  }
  const std::string& fn = window.function;
  if ((fn == "RANK" || fn == "DENSE_RANK" || fn == "PERCENT_RANK" ||
       fn == "CUME_DIST" || fn == "NTILE" || fn == "LAG" || fn == "LEAD") &&
      window.order_by.empty()) {
    return InvalidArg(fn + " requires an ORDER BY clause");
  }
  if (fn == "NTILE") {
    if (window.args.empty()) {
      return InvalidArg("NTILE requires an argument");
    }
    if (!window.args[0] || !window.args[0]->TouchedColumns().empty()) {
      return InvalidArg(
          "The N value (number of buckets) for the NTILE function must be a "
          "constant expression");
    }
  }
  return Status::kSuccess;
}

namespace {

Status ComputeOneWindowImpl(TransactionContext& context,
                            const WindowFunctionCallExpression& window,
                            std::vector<Row>& rows, const Schema& schema,
                            const Scope* outer, const CteMap& ctes,
                            std::vector<Value>* out,
                            const WindowOrderLayout* cached_layout,
                            bool uniform_cell_types) {
  RETURN_IF_FAIL(ValidateWindowFunctionCall(window));
  const size_t n = rows.size();
  out->assign(n, Value());
  if (n == 0) {
    return Status::kSuccess;
  }
  WindowRuntime runtime{.context = context,
                        .outer = outer,
                        .ctes = &ctes,
                        .schema = &schema,
                        .uniform_cell_types = uniform_cell_types};
  WindowOrderLayout local_layout;
  const WindowOrderLayout* layout = cached_layout;
  if (layout == nullptr) {
    bool need_peer_end = true;
    const bool need_ov = WindowLayoutNeedsOrderValues(window, &need_peer_end);
    ASSIGN_OR_RETURN(
        WindowOrderLayout, built,
        (BuildWindowOrderLayout(window, rows, runtime, std::nullopt, need_ov,
                                need_peer_end)));
    local_layout = std::move(built);
    layout = &local_layout;
  }

  const std::string& fn = window.function;
  std::optional<size_t> prefix_slot;
  if (IsPrefixWindowEligible(window, schema, &prefix_slot)) {
    if (const size_t workers =
            ParallelPartitionWorkers(n, layout->partitions.size());
        workers > 1) {
      std::vector<Status> errors(workers, Status::kSuccess);
      std::vector<size_t> err_parts(workers, SIZE_MAX);
      alignas(64) std::atomic<bool> unhandled{false};
      RETURN_IF_FAIL(ForEachPartitionParallel(
          workers, layout->partitions.size(), [&](size_t worker, size_t p) {
            const auto& part = layout->partitions[p];
            const auto res = TryComputeColumnPrefix(
                window, rows, prefix_slot, layout->Ordered(part), part.peer_end,
                schema, uniform_cell_types, out);
            if (!res.HasValue()) {
              if (p < err_parts[worker]) {
                errors[worker] = res.GetStatus();
                err_parts[worker] = p;
              }
            } else if (!res.Value()) {
              unhandled.store(true, std::memory_order_relaxed);
            }
            return true;
          }));
      if (!unhandled.load(std::memory_order_relaxed)) {
        const auto first = std::ranges::min_element(err_parts);
        return *first == SIZE_MAX
                   ? Status::kSuccess
                   : errors[static_cast<size_t>(first - err_parts.begin())];
      }
    }
  }
  const bool frame_ignoring =
      fn == "PERCENTILE_CONT" || fn == "PERCENTILE_DISC";
  const bool whole_fast_ok =
      !window.where_filter && window.exclusion == WindowFrameExclusion::kNone &&
      std::ranges::all_of(window.args,
                          [](const Expression& arg) {
                            return arg &&
                                   (arg->Type() == TypeTag::kColumnValue ||
                                    arg->Type() == TypeTag::kConstantValue);
                          }) &&
      (frame_ignoring ||
       (window.order_by.empty() &&
        window.frame_unit != WindowFrameUnit::kRows &&
        window.frame_unit != WindowFrameUnit::kGroups &&
        window.frame_start.type == WindowFrameBoundType::kUnboundedPreceding &&
        !window.frame_start.offset &&
        window.frame_end.type == WindowFrameBoundType::kCurrentRow &&
        !window.frame_end.offset));

  for (const WindowPartitionLayout& part : layout->partitions) {
    RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    std::span<const size_t> ordered = layout->Ordered(part);
    const auto& order_values = part.order_values;
    const auto& peer_end = part.peer_end;
    const size_t m = ordered.size();
    std::vector<size_t> group_ends;
    if (window.frame_unit == WindowFrameUnit::kGroups) {
      group_ends.reserve(m);
      for (size_t i = 0; i < m && i < peer_end.size(); i = peer_end[i] + 1) {
        group_ends.push_back(peer_end[i]);
      }
    }

    if (fn == "ROW_NUMBER") {
      for (size_t k = 0; k < m; ++k) {
        if ((k & 4095U) == 0) {
          RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        }
        (*out)[ordered[k]] = Value(static_cast<int64_t>(k + 1));
      }
      continue;
    }
    if (fn == "RANK" || fn == "DENSE_RANK" || fn == "PERCENT_RANK" ||
        fn == "CUME_DIST") {
      RETURN_IF_FAIL(EvalRankFamilyPartition(fn, peer_end, ordered, out));
      continue;
    }
    if (fn == "NTILE") {
      RETURN_IF_FAIL(EvalNtilePartition(window, rows, ordered, runtime, out));
      continue;
    }
    if (fn == "LAG" || fn == "LEAD") {
      RETURN_IF_FAIL(EvalLagLeadPartition(window, rows, ordered, runtime, out));
      continue;
    }
    const bool is_nav =
        fn == "FIRST_VALUE" || fn == "LAST_VALUE" || fn == "NTH_VALUE";
    if (is_nav) {
      if (window.args.empty()) {
        return InvalidArg(fn + " requires at least one argument");
      }
      ASSIGN_OR_RETURN(
          bool, nth_done,
          (TryComputeNthNonNullFrame(window, rows, ordered, order_values,
                                     peer_end, group_ends, runtime, out)));
      if (nth_done) {
        continue;
      }
    } else {
      ASSIGN_OR_RETURN(
          bool, prefix_done,
          TryComputeColumnPrefix(window, rows, prefix_slot, ordered, peer_end,
                                 schema, uniform_cell_types, out));
      if (prefix_done) {
        continue;
      }
      ASSIGN_OR_RETURN(bool, sliding_done,
                       (TryComputeSlidingRetractableRows(window, rows, ordered,
                                                         runtime, out)));
      if (sliding_done) {
        continue;
      }
      ASSIGN_OR_RETURN(bool, distinct_done,
                       (TryComputeSlidingDistinctRows(window, rows, ordered,
                                                      peer_end, runtime, out)));
      if (distinct_done) {
        continue;
      }
      ASSIGN_OR_RETURN(
          bool, range_distinct_done,
          (TryComputeRangeDistinctIndex(window, rows, ordered, order_values,
                                        peer_end, group_ends, runtime, out)));
      if (range_distinct_done) {
        continue;
      }
      if (whole_fast_ok) {
        ASSIGN_OR_RETURN(
            Value, agg_value,
            (runtime.AggregateOverFrame(window, rows, ordered, order_values, 0,
                                        0, m - 1)));
        for (size_t k = 0; k < m; ++k) {
          (*out)[ordered[k]] = agg_value;
        }
        continue;
      }
    }
    for (size_t k = 0; k < m; ++k) {
      if ((k & 1023U) == 0) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      }
      FrameBounds fb{0, m - 1};
      if (is_nav || !frame_ignoring) {
        ASSIGN_OR_RETURN(
            FrameBounds, resolved,
            (WindowRuntime::ResolveFrame(window, rows, ordered, order_values, k,
                                         peer_end, group_ends)));
        fb = resolved;
      }
      ASSIGN_OR_RETURN(
          Value, val,
          (is_nav
               ? EvalFrameNavigationAt(window, rows, ordered, order_values,
                                       runtime, k, fb.first, fb.second)
               : runtime.AggregateOverFrame(window, rows, ordered, order_values,
                                            k, fb.first, fb.second)));
      (*out)[ordered[k]] = std::move(val);
    }
  }
  return Status::kSuccess;
}

}  // namespace

bool HasWindowFunctions(const SelectStatement& statement) {
  if (statement.Qualify() != nullptr) {
    return true;
  }
  for (const NamedExpression& projection : statement.SelectList()) {
    if (ContainsWindow(projection.expression)) {
      return true;
    }
  }
  return std::ranges::any_of(statement.OrderBy(),
                             [](const SelectStatement::OrderByTerm& term) {
                               return ContainsWindow(term.expression);
                             });
}

namespace {

struct QualifyAliasMap {
  std::unordered_map<std::string, Expression> entries;
  std::unordered_set<std::string> ambiguous;

  void Add(const std::string& name, const Expression& expr) {
    if (name.empty()) {
      return;
    }
    auto [it, inserted] = entries.emplace(name, expr);
    if (!inserted && ((it->second == nullptr) != (expr == nullptr) ||
                      (it->second != nullptr && expr != nullptr &&
                       it->second->ToString() != expr->ToString()))) {
      ambiguous.insert(name);
    }
  }
};

// QUALIFY may reference select-list aliases; inline them so filtering works
// against pre-projection rows.  Real FROM columns win over aliases.
Expression InlineAliases(const Expression& expression,
                         const QualifyAliasMap& aliases, const Schema& schema,
                         Status* error = nullptr) {
  if (!expression) {
    return expression;
  }
  if (expression->Type() == TypeTag::kColumnValue) {
    const ColumnName& name = expression->AsColumnValue().GetColumnName();
    if (!name.schema.empty() || schema.Offset(name) >= 0) {
      return expression;
    }
    if (aliases.ambiguous.contains(name.name)) {
      if (error != nullptr && error->ok()) {
        *error = InvalidArg("ambiguous column " + name.name);
      }
      return expression;
    }
    const auto found = aliases.entries.find(name.name);
    return found != aliases.entries.end() ? found->second : expression;
  }
  if (expression->Type() == TypeTag::kQueryExp) {
    return expression;
  }
  std::vector<Expression> children = ExpressionChildren(expression);
  bool changed = false;
  for (Expression& child : children) {
    if (!child) {
      continue;
    }
    Expression mapped = InlineAliases(child, aliases, schema, error);
    if (mapped != child) {
      changed = true;
      child = std::move(mapped);
    }
  }
  return changed ? WithExpressionChildren(expression, std::move(children))
                 : expression;
}

void BuildQualifyAliasMap(const SelectStatement& statement,
                          const ReplacementMap* replacements,
                          QualifyAliasMap* aliases) {
  aliases->entries.reserve(statement.SelectList().size());
  for (const NamedExpression& projection : statement.SelectList()) {
    Expression expr = replacements != nullptr
                          ? Rebuild(projection.expression, *replacements)
                          : projection.expression;
    aliases->Add(projection.name, expr);
  }
}

StatusOr<Expression> InlineQualifyExpression(const Expression& expr,
                                             const QualifyAliasMap& aliases,
                                             const Schema& schema) {
  Status alias_error{Status::kSuccess};
  Expression out = InlineAliases(expr, aliases, schema, &alias_error);
  RETURN_IF_FAIL(alias_error);
  return out;
}

template <typename Range>
void CollectLayoutRequirements(const Range& windows, std::string_view key,
                               bool* need_order_values, bool* need_peer_end) {
  for (const auto* w : windows) {
    if (WindowLayoutKey(*w) == key) {
      bool wp = true;
      const bool wv = WindowLayoutNeedsOrderValues(*w, &wp);
      *need_order_values |= wv;
      *need_peer_end |= wp;
    }
  }
}

}  // namespace

// Single-window entry point for the Cascades WindowExecutor, which plans
// each call through the memo instead of the statement-level ApplyWindows
// above. Layout caching stays internal (pass-through null).
Status ComputeOneWindow(TransactionContext& context,
                        const WindowFunctionCallExpression& window,
                        std::vector<Row>& rows, const Schema& schema,
                        const Scope* outer, const CteMap& ctes,
                        std::vector<Value>* out) {
  return ComputeOneWindowImpl(context, window, rows, schema, outer, ctes, out,
                              nullptr, false);
}

StatusOr<Value> ComputeWindowSingleRowFrame(
    TransactionContext& context, const WindowFunctionCallExpression& window,
    const std::vector<Row>& rows, const Schema& schema, size_t lo, size_t hi,
    size_t current_rel) {
  const std::string& fn = window.function;
  if (rows.empty() || hi < lo || hi >= rows.size() ||
      current_rel >= rows.size()) {
    if (fn == "COUNT" || fn == "COUNTIF") {
      return Value(int64_t{0});
    }
    return Value();
  }
  static const CteMap kEmptyCtes;
  WindowRuntime runtime{.context = context,
                        .outer = nullptr,
                        .ctes = &kEmptyCtes,
                        .schema = &schema,
                        .uniform_cell_types = false};
  std::vector<size_t> ordered(rows.size());
  for (size_t i = 0; i < rows.size(); ++i) {
    ordered[i] = i;
  }
  WindowOrderValues order_values;
  if ((window.exclusion == WindowFrameExclusion::kGroup ||
       window.exclusion == WindowFrameExclusion::kTies) &&
      !window.order_by.empty()) {
    order_values = WindowOrderValues(rows.size(), window.order_by.size());
    for (size_t i = 0; i < rows.size(); ++i) {
      for (size_t t = 0; t < window.order_by.size(); ++t) {
        ASSIGN_OR_RETURN(
            Value, kv, runtime.EvalAt(window.order_by[t].expression, rows, i));
        order_values[i][t] = ApplyKeyCollation(
            kv, CollationOfExpression(window.order_by[t].expression));
      }
    }
  }
  if (fn == "FIRST_VALUE" || fn == "LAST_VALUE" || fn == "NTH_VALUE") {
    if (window.args.empty()) {
      return StatusError(StatusCode::kInvalidArgument,
                         fn + " requires at least one argument");
    }
    return EvalFrameNavigationAt(window, rows, ordered, order_values, runtime,
                                 current_rel, lo, hi);
  }
  return runtime.AggregateOverFrame(window, rows, ordered, order_values,
                                    current_rel, lo, hi);
}

namespace {

std::string WindowPartitionOnlyKey(const WindowFunctionCallExpression& window) {
  std::string key = "P:";
  key.reserve(64);
  for (const Expression& expr : window.partition_by) {
    const std::string s = expr ? expr->ToString() : "(null)";
    key.append(std::to_string(s.size())).push_back(':');
    key.append(s).push_back('|');
  }
  return key;
}

bool IsFoldableWholePartitionAgg(const WindowFunctionCallExpression& window) {
  return window.order_by.empty() && !window.has_frame &&
         IsPlainWindowMeta(window) && IsPlainPrefixOp(window.function);
}

enum class CoEvalKind : uint8_t {
  kRowNumber,
  kRank,
  kDenseRank,
  kPercentRank,
  kCumeDist,
  kCountStar,
  kCountCol,
  kSumInt64,
  kAvgInt64,
  kMinInt64,
  kMaxInt64,
  kSumDouble,
  kAvgDouble,
  kMinDouble,
  kMaxDouble,
};

struct CoEvalTask {
  size_t output_idx{0};
  CoEvalKind kind{CoEvalKind::kRowNumber};
  PrefixFrameMode mode{PrefixFrameMode::kRows};
  size_t col_slot{0};
};

struct CoEvalState {
  int64_t count{0};
  int64_t int_acc{0};
  platform::Int128 int128_acc{0};
  NeumaierSum dbl_acc;
  bool has_best{false};
  bool best_nan{false};

  void Reset() { *this = CoEvalState{}; }
};

std::optional<CoEvalTask> TryClassifyCoEvalTask(
    const WindowFunctionCallExpression& window, const Schema& schema,
    size_t output_idx, bool folded_unordered) {
  const std::string& fn = window.function;
  if (!folded_unordered && IsPlainWindowMeta(window)) {
    static constexpr std::array<
        std::tuple<const char*, CoEvalKind, PrefixFrameMode>, 5>
        kRanks = {{
            {"ROW_NUMBER", CoEvalKind::kRowNumber, PrefixFrameMode::kRows},
            {"RANK", CoEvalKind::kRank, PrefixFrameMode::kPeer},
            {"DENSE_RANK", CoEvalKind::kDenseRank, PrefixFrameMode::kPeer},
            {"PERCENT_RANK", CoEvalKind::kPercentRank, PrefixFrameMode::kPeer},
            {"CUME_DIST", CoEvalKind::kCumeDist, PrefixFrameMode::kPeer},
        }};
    for (const auto& [name, kind, mode] : kRanks) {
      if (fn == name) {
        return CoEvalTask{.output_idx = output_idx,
                          .kind = kind,
                          .mode = mode,
                          .col_slot = 0};
      }
    }
  }
  if (IsCountStarWindow(window) && HasPrefixWindowShape(window)) {
    return CoEvalTask{.output_idx = output_idx,
                      .kind = CoEvalKind::kCountStar,
                      .mode = ClassifyPrefixFrame(window),
                      .col_slot = 0};
  }
  std::optional<size_t> slot;
  if (!IsPrefixWindowEligible(window, schema, &slot) || !slot) {
    return std::nullopt;
  }
  const PrefixFrameMode mode = ClassifyPrefixFrame(window);
  const PrefixOp op = ClassifyPrefixOp(fn);
  if (op == PrefixOp::kCount) {
    return CoEvalTask{.output_idx = output_idx,
                      .kind = CoEvalKind::kCountCol,
                      .mode = mode,
                      .col_slot = *slot};
  }
  const Column& col = schema.GetColumn(*slot);
  if (col.IsUnsigned() ||
      (col.Type() != ValueType::kInt64 && col.Type() != ValueType::kDouble)) {
    return std::nullopt;
  }
  static constexpr std::array<CoEvalKind, 5> kIntK = {
      CoEvalKind::kCountCol, CoEvalKind::kSumInt64, CoEvalKind::kAvgInt64,
      CoEvalKind::kMinInt64, CoEvalKind::kMaxInt64};
  static constexpr std::array<CoEvalKind, 5> kDblK = {
      CoEvalKind::kCountCol, CoEvalKind::kSumDouble, CoEvalKind::kAvgDouble,
      CoEvalKind::kMinDouble, CoEvalKind::kMaxDouble};
  const auto oi = static_cast<size_t>(op);
  return CoEvalTask{
      .output_idx = output_idx,
      .kind = col.Type() == ValueType::kInt64 ? kIntK[oi] : kDblK[oi],
      .mode = mode,
      .col_slot = *slot};
}

inline bool AdvanceCoEvalAgg(const CoEvalTask& task, CoEvalState& st,
                             const Row& row) {
  if (task.kind == CoEvalKind::kCountStar) {
    ++st.count;
    return true;
  }
  const Value& v = row[task.col_slot];
  if (task.kind == CoEvalKind::kCountCol) {
    st.count += static_cast<int64_t>(!v.IsNull());
    return true;
  }
  if (v.IsNull()) {
    return true;
  }
  if (task.kind <= CoEvalKind::kMaxInt64) {
    if (v.type != ValueType::kInt64 || v.IsUnsigned()) {
      return false;
    }
    const int64_t iv = v.value.int_value;
    if (task.kind == CoEvalKind::kSumInt64) {
      if (__builtin_add_overflow(st.int_acc, iv, &st.int_acc)) {
        return false;
      }
      ++st.count;
    } else if (task.kind == CoEvalKind::kAvgInt64) {
      st.int128_acc += static_cast<platform::Int128>(iv);
      ++st.count;
    } else if (!st.has_best ||
               (task.kind == CoEvalKind::kMinInt64 ? iv < st.int_acc
                                                   : iv > st.int_acc)) {
      st.has_best = true;
      st.int_acc = iv;
    }
    return true;
  }
  if (v.type != ValueType::kDouble) {
    return false;
  }
  if (task.kind == CoEvalKind::kSumDouble ||
      task.kind == CoEvalKind::kAvgDouble) {
    if (v.IsUnsigned()) {
      return false;
    }
    st.dbl_acc.Add(v.value.double_value);
    ++st.count;
  } else {
    UpdateDoubleExtreme(task.kind == CoEvalKind::kMinDouble, st.has_best,
                        st.best_nan, st.dbl_acc.sum, v.value.double_value);
  }
  return true;
}

inline Value FinalizeCoEvalAgg(const CoEvalTask& task, const CoEvalState& st) {
  switch (task.kind) {
    case CoEvalKind::kCountStar:
    case CoEvalKind::kCountCol:
      return Value(st.count);
    case CoEvalKind::kSumInt64:
      return st.count == 0 ? Value() : Value(st.int_acc);
    case CoEvalKind::kAvgInt64:
      return st.count == 0
                 ? Value()
                 : Value(FinalizeWindowInt128Avg(st.int128_acc, st.count));
    case CoEvalKind::kAvgDouble:
      return st.count == 0
                 ? Value()
                 : Value(st.dbl_acc.Result() / static_cast<double>(st.count));
    case CoEvalKind::kSumDouble:
      return st.count == 0 ? Value() : Value(st.dbl_acc.Result());
    case CoEvalKind::kMinInt64:
    case CoEvalKind::kMaxInt64:
      return st.has_best ? Value(st.int_acc) : Value();
    case CoEvalKind::kMinDouble:
    case CoEvalKind::kMaxDouble:
      return st.has_best ? Value(st.dbl_acc.sum) : Value();
    default:
      return {};
  }
}

struct CoEvalGroup {
  const WindowFunctionCallExpression* representative{nullptr};
  bool need_order_values{false};
  bool need_peer_end{false};
  std::vector<size_t> member_indices;
  std::vector<bool> folded_unordered;
};

Status RunCoEvalGroupTasks(const WindowOrderLayout& layout,
                           std::span<const CoEvalTask> tasks,
                           const std::vector<Row>& rows,
                           std::vector<std::vector<Value>>* outputs,
                           std::vector<size_t>& fallback_indices) {
  const size_t n = rows.size(), num_tasks = tasks.size();
  bool any_whole = false, any_peer = false;
  for (const CoEvalTask& task : tasks) {
    (*outputs)[task.output_idx].assign(n, Value());
    any_whole |= (task.mode == PrefixFrameMode::kWholePartition);
    any_peer |= (task.mode == PrefixFrameMode::kPeer);
  }
  std::vector<PaddedAtomicBool> task_failed(num_tasks);
  const size_t workers = ParallelPartitionWorkers(n, layout.partitions.size());
  std::vector<std::vector<CoEvalState>> worker_states(
      workers, std::vector<CoEvalState>(num_tasks));
  std::vector<std::vector<uint8_t>> worker_failed(
      workers, std::vector<uint8_t>(num_tasks, 0));

  RETURN_IF_FAIL(ForEachPartitionParallel(
      workers, layout.partitions.size(), [&](size_t worker, size_t p) -> bool {
        auto& states = worker_states[worker];
        auto& lfailed = worker_failed[worker];
        const auto& part = layout.partitions[p];
        const std::span<const size_t> ordered = layout.Ordered(part);
        const size_t m = ordered.size();
        if (m == 0) {
          return true;
        }
        const auto& peer_end = part.peer_end;
        const bool has_peers = any_peer && peer_end.size() == m;
        for (size_t t = 0; t < num_tasks; ++t) {
          states[t].Reset();
          if (lfailed[t] == 0 &&
              task_failed[t].value.load(std::memory_order_relaxed)) {
            lfailed[t] = 1;
          }
        }
        size_t peer_start = 0, cur_peer_end = 0;
        int64_t dense_rank = 0;
        const double denom = m > 1 ? static_cast<double>(m - 1) : 1.0;
        const auto psize = static_cast<double>(m);
        for (size_t k = 0; k < m; ++k) {
          if ((k & 4095U) == 0 &&
              Transaction::CheckThreadStatementTimeout() != Status::kSuccess) {
            return false;
          }
          const size_t row_idx = ordered[k];
          const Row& row = rows[row_idx];
          if (has_peers && (k == 0 || k > cur_peer_end)) {
            peer_start = k;
            cur_peer_end = peer_end[k];
            ++dense_rank;
          }
          const bool at_peer_end = has_peers && (k == cur_peer_end);
          for (size_t t = 0; t < num_tasks; ++t) {
            if (lfailed[t] != 0) {
              continue;
            }
            const CoEvalTask& task = tasks[t];
            switch (task.kind) {
              case CoEvalKind::kRowNumber:
                (*outputs)[task.output_idx][row_idx] =
                    Value(static_cast<int64_t>(k + 1));
                break;
              case CoEvalKind::kRank:
                (*outputs)[task.output_idx][row_idx] =
                    Value(static_cast<int64_t>(peer_start + 1));
                break;
              case CoEvalKind::kDenseRank:
                (*outputs)[task.output_idx][row_idx] = Value(dense_rank);
                break;
              case CoEvalKind::kPercentRank:
                (*outputs)[task.output_idx][row_idx] =
                    Value(static_cast<double>(peer_start) / denom);
                break;
              case CoEvalKind::kCumeDist:
                (*outputs)[task.output_idx][row_idx] =
                    Value(static_cast<double>(cur_peer_end + 1) / psize);
                break;
              default:
                if (!AdvanceCoEvalAgg(task, states[t], row)) {
                  lfailed[t] = 1;
                  task_failed[t].value.store(true, std::memory_order_relaxed);
                  break;
                }
                if (task.mode == PrefixFrameMode::kRows) {
                  (*outputs)[task.output_idx][row_idx] =
                      FinalizeCoEvalAgg(task, states[t]);
                } else if (task.mode == PrefixFrameMode::kPeer && at_peer_end) {
                  const Value val = FinalizeCoEvalAgg(task, states[t]);
                  auto& out_col = (*outputs)[task.output_idx];
                  for (size_t q = peer_start; q <= cur_peer_end; ++q) {
                    out_col[ordered[q]] = val;
                  }
                }
                break;
            }
          }
        }
        if (any_whole) {
          for (size_t t = 0; t < num_tasks; ++t) {
            const CoEvalTask& task = tasks[t];
            if (task.mode != PrefixFrameMode::kWholePartition ||
                lfailed[t] != 0 ||
                task_failed[t].value.load(std::memory_order_relaxed)) {
              continue;
            }
            const Value val = FinalizeCoEvalAgg(task, states[t]);
            auto& out_col = (*outputs)[task.output_idx];
            for (size_t k = 0; k < m; ++k) {
              if ((k & 4095U) == 0 &&
                  Transaction::CheckThreadStatementTimeout() !=
                      Status::kSuccess) {
                return false;
              }
              out_col[ordered[k]] = val;
            }
          }
        }
        return true;
      }));
  for (size_t t = 0; t < num_tasks; ++t) {
    if (task_failed[t].value.load(std::memory_order_relaxed)) {
      fallback_indices.push_back(tasks[t].output_idx);
    }
  }
  return Status::kSuccess;
}

template <typename TargetVecFn, typename AfterWindowFn>
Status RunLayoutCachedFallbackWindows(
    TransactionContext& context,
    std::span<const WindowFunctionCallExpression* const> win_nodes,
    std::vector<Row>& rows, const Schema& base_schema, const Scope* outer,
    const CteMap& ctes, bool uniform_cell_types,
    std::optional<size_t> rank_bound,
    std::unordered_map<std::string, WindowOrderLayout>& layouts,
    QueryMemoryCharge* working_charge, TargetVecFn&& target_vec_fn,
    AfterWindowFn&& after_window_fn, bool split_by_reqs = false) {
  for (size_t w = 0; w < win_nodes.size(); ++w) {
    const WindowFunctionCallExpression* wn = win_nodes[w];
    bool need_peer = split_by_reqs;
    const bool split_vals =
        split_by_reqs ? WindowLayoutNeedsOrderValues(*wn, &need_peer) : false;
    const std::string base_key = WindowLayoutKey(*wn);
    const std::string lkey = split_by_reqs
                                 ? (base_key + (split_vals ? "|V" : "|v") +
                                    (need_peer ? "|P" : "|p"))
                                 : base_key;
    auto [lit, ins] = layouts.try_emplace(lkey);
    if (ins) {
      RETURN_IF_FAIL(TryChargeWindowArray(working_charge, rows.size(),
                                          sizeof(size_t) * 2,
                                          "window order layout"));
      bool need_vals = split_vals;
      if (!split_by_reqs) {
        need_peer = false;
        CollectLayoutRequirements(win_nodes, base_key, &need_vals, &need_peer);
      }
      WindowRuntime runtime{.context = context,
                            .outer = outer,
                            .ctes = &ctes,
                            .schema = &base_schema,
                            .uniform_cell_types = uniform_cell_types};
      ASSIGN_OR_RETURN(WindowOrderLayout, built,
                       (BuildWindowOrderLayout(*wn, rows, runtime, rank_bound,
                                               need_vals, need_peer)));
      lit->second = std::move(built);
    }
    std::vector<Value>* target_vec = nullptr;
    RETURN_IF_FAIL(target_vec_fn(w, &target_vec));
    RETURN_IF_FAIL(ComputeOneWindowImpl(context, *wn, rows, base_schema, outer,
                                        ctes, target_vec, &lit->second,
                                        uniform_cell_types));
    RETURN_IF_FAIL(after_window_fn(w, target_vec));
  }
  return Status::kSuccess;
}

}  // namespace

Status ComputeWindowColumns(
    TransactionContext& context,
    const std::vector<const WindowFunctionCallExpression*>& windows,
    std::vector<Row>& rows, const Schema& schema, const Scope* outer,
    const CteMap& ctes, std::vector<std::vector<Value>>* outputs,
    bool enable_coeval) {
  outputs->assign(windows.size(), {});
  if (windows.empty() || rows.empty()) {
    return Status::kSuccess;
  }
  if (!enable_coeval) {
    std::unordered_map<std::string, WindowOrderLayout> layouts;
    return RunLayoutCachedFallbackWindows(
        context, windows, rows, schema, outer, ctes, false, std::nullopt,
        layouts, nullptr,
        [&](size_t w, std::vector<Value>** out_vec) {
          *out_vec = &(*outputs)[w];
          return Status::kSuccess;
        },
        [](size_t, const std::vector<Value>*) { return Status::kSuccess; },
        /*split_by_reqs=*/true);
  }
  WindowRuntime runtime{.context = context,
                        .outer = outer,
                        .ctes = &ctes,
                        .schema = &schema,
                        .uniform_cell_types = false};

  for (const auto* w : windows) {
    RETURN_IF_FAIL(ValidateWindowFunctionCall(*w));
  }
  std::vector<CoEvalGroup> groups;
  std::unordered_map<std::string, size_t> lkey_map, pkey_map;
  auto add_to_grp = [&](size_t idx, size_t gi, bool folded, bool upd_flags) {
    CoEvalGroup& grp = groups[gi];
    if (upd_flags) {
      bool wp = true;
      grp.need_order_values |= WindowLayoutNeedsOrderValues(*windows[idx], &wp);
      grp.need_peer_end |= wp;
    }
    grp.member_indices.push_back(idx);
    grp.folded_unordered.push_back(folded);
  };
  for (size_t i = 0; i < windows.size(); ++i) {
    const auto* w = windows[i];
    if (w->order_by.empty()) {
      continue;
    }
    auto [it, ins] = lkey_map.emplace(WindowLayoutKey(*w), groups.size());
    if (ins) {
      groups.push_back(CoEvalGroup{.representative = w,
                                   .need_order_values = false,
                                   .need_peer_end = false,
                                   .member_indices = {},
                                   .folded_unordered = {}});
      pkey_map.try_emplace(WindowPartitionOnlyKey(*w), it->second);
    }
    add_to_grp(i, it->second, false, true);
  }
  for (size_t i = 0; i < windows.size(); ++i) {
    const auto* w = windows[i];
    if (!w->order_by.empty()) {
      continue;
    }
    if (IsFoldableWholePartitionAgg(*w)) {
      if (const auto pit = pkey_map.find(WindowPartitionOnlyKey(*w));
          pit != pkey_map.end()) {
        add_to_grp(i, pit->second, true, false);
        continue;
      }
    }
    auto [it, ins] = lkey_map.emplace(WindowLayoutKey(*w), groups.size());
    if (ins) {
      groups.push_back(CoEvalGroup{.representative = w,
                                   .need_order_values = false,
                                   .need_peer_end = false,
                                   .member_indices = {},
                                   .folded_unordered = {}});
    }
    add_to_grp(i, it->second, false, true);
  }

  for (const CoEvalGroup& grp : groups) {
    ASSIGN_OR_RETURN(WindowOrderLayout, layout,
                     (BuildWindowOrderLayout(
                         *grp.representative, rows, runtime, std::nullopt,
                         grp.need_order_values, grp.need_peer_end)));
    std::vector<CoEvalTask> tasks;
    std::vector<size_t> fallback_indices;
    tasks.reserve(grp.member_indices.size());
    for (size_t j = 0; j < grp.member_indices.size(); ++j) {
      const size_t idx = grp.member_indices[j];
      if (auto task = TryClassifyCoEvalTask(*windows[idx], schema, idx,
                                            grp.folded_unordered[j])) {
        tasks.push_back(*task);
      } else {
        fallback_indices.push_back(idx);
      }
    }
    if (!tasks.empty()) {
      RETURN_IF_FAIL(
          RunCoEvalGroupTasks(layout, tasks, rows, outputs, fallback_indices));
    }
    std::sort(fallback_indices.begin(), fallback_indices.end());
    for (size_t idx : fallback_indices) {
      RETURN_IF_FAIL(ComputeOneWindowImpl(context, *windows[idx], rows, schema,
                                          outer, ctes, &(*outputs)[idx],
                                          &layout, false));
    }
  }
  return Status::kSuccess;
}

namespace {

struct ColumnarWindowOutputCol {
  bool is_fixed{false};
  ValueType fixed_type{ValueType::kNull};
  bool fixed_can_null{false};
  size_t charged_bytes{0};
  std::vector<int64_t> ints;
  std::vector<double> doubles;
  std::vector<uint8_t> nulls;
  std::vector<Value> values;

  void StoreAt(size_t row_idx, Value&& val) {
    if (!is_fixed) {
      values[row_idx] = std::move(val);
      return;
    }
    if (val.IsNull()) {
      if (fixed_can_null) {
        nulls[row_idx] = 1;
      }
      return;
    }
    if (fixed_can_null) {
      nulls[row_idx] = 0;
    }
    if (fixed_type == ValueType::kDouble) {
      doubles[row_idx] = val.value.double_value;
    } else {
      ints[row_idx] = val.value.int_value;
    }
  }
};

template <typename PrepareFn, typename EmitFn, typename ResetFn>
Status TryRunFusedPrefixWindowsWithEmit(
    TransactionContext& context,
    std::span<const WindowFunctionCallExpression* const> win_nodes,
    std::vector<Row>& rows, const Schema& base_schema, const Scope* outer,
    const CteMap& ctes, bool uniform_cell_types,
    std::unordered_map<std::string, WindowOrderLayout>& layouts,
    std::vector<WindowColTypeSummary>& final_types, PrepareFn&& prepare_outputs,
    EmitFn&& emit_output, ResetFn&& reset_outputs, bool* fused_done,
    QueryMemoryCharge* working_charge) {
  *fused_done = false;
  const size_t win_count = win_nodes.size(), n = rows.size();
  if (win_count == 0 || n == 0) {
    return Status::kSuccess;
  }
  const std::string first_lkey = WindowLayoutKey(*win_nodes[0]);
  std::vector<std::optional<size_t>> prefix_slots(win_count);
  for (size_t w = 0; w < win_count; ++w) {
    if (WindowLayoutKey(*win_nodes[w]) != first_lkey ||
        !IsPrefixWindowEligible(*win_nodes[w], base_schema, &prefix_slots[w])) {
      return Status::kSuccess;
    }
  }
  RETURN_IF_FAIL(TryChargeWindowArray(working_charge, n, sizeof(size_t) * 2,
                                      "window order layout"));
  bool need_peer_end = false, need_order_values = false;
  CollectLayoutRequirements(win_nodes, first_lkey, &need_order_values,
                            &need_peer_end);
  WindowRuntime runtime{.context = context,
                        .outer = outer,
                        .ctes = &ctes,
                        .schema = &base_schema,
                        .uniform_cell_types = uniform_cell_types};
  ASSIGN_OR_RETURN(
      WindowOrderLayout, built_layout,
      (BuildWindowOrderLayout(*win_nodes[0], rows, runtime, std::nullopt,
                              need_order_values, need_peer_end)));
  prepare_outputs(win_count, n);
  const size_t fused_workers =
      ParallelPartitionWorkers(n, built_layout.partitions.size());
  std::vector<std::vector<Status>> errors(
      win_count, std::vector<Status>(fused_workers, Status::kSuccess));
  std::vector<std::vector<size_t>> err_parts(
      win_count, std::vector<size_t>(fused_workers, SIZE_MAX));
  std::vector<std::vector<WindowColTypeSummary>> worker_types(
      fused_workers, std::vector<WindowColTypeSummary>(win_count));
  alignas(64) std::atomic<bool> any_unhandled{false};
  RETURN_IF_FAIL(ForEachPartitionParallel(
      fused_workers, built_layout.partitions.size(),
      [&](size_t worker, size_t p) {
        auto& ltypes = worker_types[worker];
        const auto& part = built_layout.partitions[p];
        std::span<const size_t> ordered = built_layout.Ordered(part);
        for (size_t w = 0; w < win_count; ++w) {
          WindowColTypeSummary& summary = ltypes[w];
          const auto res = TryComputeColumnPrefixImpl(
              *win_nodes[w], rows, *prefix_slots[w], ordered, part.peer_end,
              base_schema, uniform_cell_types,
              [&](size_t row_idx, Value&& val) {
                summary.Observe(val);
                emit_output(w, row_idx, std::move(val));
              });
          if (!res.HasValue()) {
            if (p < err_parts[w][worker]) {
              errors[w][worker] = res.GetStatus();
              err_parts[w][worker] = p;
            }
            break;
          }
          if (!res.Value()) {
            any_unhandled.store(true, std::memory_order_relaxed);
            break;
          }
        }
        return true;
      }));
  if (any_unhandled.load(std::memory_order_relaxed)) {
    RETURN_IF_FAIL(reset_outputs());
    layouts.emplace(first_lkey, std::move(built_layout));
    return Status::kSuccess;
  }
  for (size_t w = 0; w < win_count; ++w) {
    const auto first = std::ranges::min_element(err_parts[w]);
    if (*first != SIZE_MAX) {
      return errors[w][static_cast<size_t>(first - err_parts[w].begin())];
    }
    for (size_t worker = 0; worker < fused_workers; ++worker) {
      final_types[w].MergeFrom(worker_types[worker][w]);
    }
  }
  *fused_done = true;
  return Status::kSuccess;
}

Status TryRunFusedPrefixWindows(
    TransactionContext& context,
    std::span<const WindowFunctionCallExpression* const> win_nodes,
    std::vector<Row>& rows, const Schema& base_schema, const Scope* outer,
    const CteMap& ctes, bool uniform_cell_types,
    std::unordered_map<std::string, WindowOrderLayout>& layouts,
    std::vector<WindowColTypeSummary>& final_types, bool* fused_done) {
  const size_t base_width = base_schema.ColumnCount();
  const size_t win_count = win_nodes.size(), n = rows.size();
  return TryRunFusedPrefixWindowsWithEmit(
      context, win_nodes, rows, base_schema, outer, ctes, uniform_cell_types,
      layouts, final_types, [](size_t /*wc*/, size_t /*row_count*/) {},
      [&](size_t w, size_t row_idx, Value&& val) {
        if (w == 0) {
          rows[row_idx].values_.reserve(base_width + win_count);
        }
        rows[row_idx].values_.push_back(std::move(val));
      },
      [&]() -> Status {
        const size_t append_workers =
            n < 4096 ? 1 : ParallelWorkerCount(n / 2048);
        return RunParallelTasks(append_workers, [&](size_t worker) {
          const size_t begin = n * worker / append_workers;
          const size_t end = n * (worker + 1) / append_workers;
          for (size_t r = begin; r < end; ++r) {
            if (rows[r].values_.size() > base_width) {
              rows[r].values_.resize(base_width);
            }
          }
        });
      },
      fused_done, nullptr);
}

Status FinalizeWindowedStatement(TransactionContext& context,
                                 const SelectStatement& statement,
                                 const Scope* outer, const CteMap& ctes,
                                 const ReplacementMap& replacements,
                                 size_t hidden_count, Relation&& window_output,
                                 WindowedInput* result) {
  std::vector<NamedExpression> rewritten_select;
  rewritten_select.reserve(statement.SelectList().size());
  for (const NamedExpression& proj : statement.SelectList()) {
    rewritten_select.emplace_back(proj.name,
                                  Rebuild(proj.expression, replacements));
  }
  std::vector<SelectStatement::OrderByTerm> rewritten_order;
  rewritten_order.reserve(statement.OrderBy().size());
  for (const auto& term : statement.OrderBy()) {
    rewritten_order.push_back({Rebuild(term.expression, replacements),
                               term.ascending, term.nulls_first});
  }
  result->statement->SetSelectList(std::move(rewritten_select));
  result->statement->SetOrderBy(std::move(rewritten_order));
  if (statement.Qualify()) {
    QualifyAliasMap aliases;
    BuildQualifyAliasMap(statement, &replacements, &aliases);
    ASSIGN_OR_RETURN(
        Expression, qualify,
        InlineQualifyExpression(Rebuild(statement.Qualify(), replacements),
                                aliases, window_output.schema));
    RETURN_IF_FAIL(
        FilterRelation(context, &window_output, {qualify}, outer, ctes));
  }
  result->input = std::move(window_output);
  result->hidden_columns = hidden_count;
  return Status::kSuccess;
}

StatusOr<std::optional<size_t>> ExtractQualifyRankBound(
    TransactionContext& context, const SelectStatement& statement,
    const Schema& schema, const WindowNodeMap& windows) {
  if (::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_RANK_BOUND") ||
      windows.size() != 1 || !statement.Qualify()) {
    return std::optional<size_t>{};
  }
  const auto* window = windows.begin()->first;
  QualifyAliasMap aliases;
  BuildQualifyAliasMap(statement, nullptr, &aliases);
  ASSIGN_OR_RETURN(
      Expression, qualify,
      InlineQualifyExpression(statement.Qualify(), aliases, schema));
  if (window->function != "RANK" || !window->args.empty() ||
      window->where_filter || window->distinct ||
      !window->inner_order_by.empty() || window->inner_limit ||
      window->has_frame || window->order_by.empty() ||
      qualify->Type() != TypeTag::kBinaryExp) {
    return std::optional<size_t>{};
  }
  const auto& pred = qualify->AsBinaryExpression();
  if (AsWindow(pred.Left()) != window || !pred.Right() ||
      pred.Right()->Type() != TypeTag::kConstantValue ||
      (pred.Op() != BinaryOperation::kLessThanEquals &&
       pred.Op() != BinaryOperation::kLessThan)) {
    return std::optional<size_t>{};
  }
  const auto& value = pred.Right()->AsConstantValue().GetValue();
  if (value.type != ValueType::kInt64 || value.IsUnsigned() ||
      value.value.int_value <= 0) {
    return std::optional<size_t>{};
  }
  const int64_t bound =
      value.value.int_value - (pred.Op() == BinaryOperation::kLessThan ? 1 : 0);
  if (bound <= 0 || !std::in_range<size_t>(bound)) {
    return std::optional<size_t>{};
  }
  if (auto* stats = context.execution_runtime()) {
    ++stats->rank_bounds;
  }
  return std::optional<size_t>(static_cast<size_t>(bound));
}

bool IsHaloExprSafe(const Expression& expr, const Schema& schema) {
  if (!expr) {
    return false;
  }
  switch (expr->Type()) {
    case TypeTag::kWindowFunctionExp:
      return true;
    case TypeTag::kColumnValue:
      return expr->AsColumnValue().GetColumnName().name != "*" &&
             LocalColumnOffset(schema, expr->AsColumnValue().GetColumnName())
                 .has_value();
    case TypeTag::kConstantValue:
      return dynamic_cast<const ParameterSlot*>(expr.get()) == nullptr;
    case TypeTag::kBinaryExp: {
      const auto op = expr->AsBinaryExpression().Op();
      return op != BinaryOperation::kDivide && op != BinaryOperation::kModulo &&
             op != BinaryOperation::kAdd && op != BinaryOperation::kSubtract &&
             op != BinaryOperation::kMultiply &&
             op != BinaryOperation::kShiftLeft &&
             op != BinaryOperation::kShiftRight &&
             IsHaloExprSafe(expr->AsBinaryExpression().Left(), schema) &&
             IsHaloExprSafe(expr->AsBinaryExpression().Right(), schema);
    }
    default:
      return false;
  }
}

bool ComputeWindowHaloBounds(const SelectStatement& statement,
                             const Schema& schema, const WindowNodeMap& windows,
                             std::vector<slot_t>* order_slots,
                             std::vector<SortKeyOrder>* order_specs,
                             size_t* max_preceding, size_t* max_following) {
  WindowNodeMap order_windows;
  for (const auto& term : statement.OrderBy()) {
    CollectWindows(term.expression, &order_windows);
  }
  if (order_windows.empty()) {
    return false;
  }
  order_slots->reserve(statement.OrderBy().size());
  order_specs->reserve(statement.OrderBy().size());
  for (const auto& term : statement.OrderBy()) {
    if (!term.expression || term.expression->Type() != TypeTag::kColumnValue) {
      return false;
    }
    const ColumnName& cn = term.expression->AsColumnValue().GetColumnName();
    const auto off =
        cn.name == "*" ? std::nullopt : LocalColumnOffset(schema, cn);
    if (!off) {
      return false;
    }
    if (cn.schema.empty()) {
      for (const NamedExpression& proj : statement.SelectList()) {
        if (!proj.name.empty() && IdentifierEquals(proj.name, cn.name)) {
          std::optional<slot_t> po;
          if (proj.expression &&
              proj.expression->Type() == TypeTag::kColumnValue) {
            po = LocalColumnOffset(
                schema, proj.expression->AsColumnValue().GetColumnName());
          }
          if (po != off) {
            return false;
          }
        }
      }
    }
    order_slots->push_back(*off);
    order_specs->emplace_back(term.ascending, term.nulls_first,
                              CollationOfExpression(term.expression));
  }
  for (const NamedExpression& item : statement.SelectList()) {
    if (!IsHaloExprSafe(item.expression, schema)) {
      return false;
    }
  }
  auto parse_bound = [](const WindowFrameBound& b, size_t* acc) {
    if (b.type == WindowFrameBoundType::kCurrentRow) {
      return true;
    }
    if (b.type == WindowFrameBoundType::kUnboundedPreceding ||
        b.type == WindowFrameBoundType::kUnboundedFollowing) {
      return false;
    }
    Status err = Status::kSuccess;
    const int64_t off = ParseRowsOffset(b, &err, /*allow_unsigned=*/false);
    if (err != Status::kSuccess) {
      return false;
    }
    if (acc != nullptr) {
      *acc = std::max(*acc, static_cast<size_t>(off));
    }
    return true;
  };
  for (const auto& [wp, wi] : windows) {
    (void)wi;
    if (wp == nullptr || !wp->partition_by.empty() || !wp->has_frame ||
        wp->frame_unit != WindowFrameUnit::kRows ||
        wp->exclusion != WindowFrameExclusion::kNone ||
        !HasNoInnerModifiers(*wp) || !IsPlainPrefixOp(wp->function) ||
        wp->order_by.size() != order_slots->size()) {
      return false;
    }
    for (const Expression& arg : wp->args) {
      if (!IsColumnOrLiteralWindowArg(arg, &schema) &&
          (!arg || arg->Type() != TypeTag::kColumnValue ||
           arg->AsColumnValue().GetColumnName().name != "*")) {
        return false;
      }
    }
    for (size_t j = 0; j < order_slots->size(); ++j) {
      const auto& wt = wp->order_by[j];
      const auto& ot = statement.OrderBy()[j];
      if (!wt.expression || wt.expression->Type() != TypeTag::kColumnValue) {
        return false;
      }
      const auto wslot = LocalColumnOffset(
          schema, wt.expression->AsColumnValue().GetColumnName());
      if (!wslot || *wslot != (*order_slots)[j] ||
          wt.ascending != ot.ascending ||
          wt.nulls_first.value_or(wt.ascending) !=
              ot.nulls_first.value_or(ot.ascending) ||
          CollationOfExpression(wt.expression) !=
              CollationOfExpression(ot.expression)) {
        return false;
      }
    }
    if (!parse_bound(
            wp->frame_start,
            wp->frame_start.type == WindowFrameBoundType::kOffsetPreceding
                ? max_preceding
                : nullptr) ||
        !parse_bound(
            wp->frame_end,
            wp->frame_end.type == WindowFrameBoundType::kOffsetFollowing
                ? max_following
                : nullptr)) {
      return false;
    }
  }
  return true;
}

Status TryApplyWindowHalo(TransactionContext& context,
                          const SelectStatement& statement,
                          const WindowNodeMap& windows, Relation* input,
                          WindowedInput* result, bool allow_window_halo,
                          bool has_rank_bound) {
  if (::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_WINDOW_HALO") ||
      !allow_window_halo || has_rank_bound || input->HasSpill() ||
      !statement.HasLimit() || statement.Limit() == 0 || statement.WithTies() ||
      statement.Qualify() || statement.Distinct() ||
      statement.HasDistinctOn() || !statement.GroupBy().empty() ||
      statement.Having() || statement.OrderBy().empty() ||
      statement.Offset() > SIZE_MAX - statement.Limit()) {
    return Status::kSuccess;
  }
  std::vector<slot_t> order_slots;
  std::vector<SortKeyOrder> order_specs;
  size_t max_prec = 0, max_fol = 0;
  if (!ComputeWindowHaloBounds(statement, input->schema, windows, &order_slots,
                               &order_specs, &max_prec, &max_fol)) {
    return Status::kSuccess;
  }
  const size_t total_n = input->HasColumnarOnly()
                             ? input->columnar->total_rows
                             : input->InMemoryRows().size();
  if (total_n == 0 || statement.Offset() >= total_n) {
    return Status::kSuccess;
  }
  const size_t halo_lo =
      statement.Offset() > max_prec ? (statement.Offset() - max_prec) : 0;
  const size_t out_end = statement.Offset() + statement.Limit();
  const size_t halo_hi = std::min(
      total_n, out_end <= SIZE_MAX - max_fol ? (out_end + max_fol) : SIZE_MAX);
  if (halo_hi <= halo_lo || (halo_hi - halo_lo) >= total_n) {
    return Status::kSuccess;
  }

  std::vector<size_t> idx(total_n);
  std::iota(idx.begin(), idx.end(), 0);
  auto sort_halo = [&](const auto& get_val) {
    auto cmp = [&](size_t a, size_t b) {
      for (size_t j = 0; j < order_specs.size(); ++j) {
        if (const int c = order_specs[j].Compare(get_val(a, j), get_val(b, j));
            c != 0) {
          return c < 0;
        }
      }
      return a < b;
    };
    if (halo_lo != 0) {
      std::nth_element(idx.begin(),
                       idx.begin() + static_cast<std::ptrdiff_t>(halo_lo),
                       idx.end(), cmp);
    }
    std::partial_sort(idx.begin() + static_cast<std::ptrdiff_t>(halo_lo),
                      idx.begin() + static_cast<std::ptrdiff_t>(halo_hi),
                      idx.end(), cmp);
  };
  Relation halo_input(context.execution_runtime());
  halo_input.schema = input->schema;
  halo_input.uniform_cell_types = input->uniform_cell_types;
  CopyExecutionStats(&halo_input, *input);
  halo_input.rows.reserve(halo_hi - halo_lo);

  if (input->HasColumnarOnly()) {
    const auto& col_tbl = *input->columnar;
    std::vector<size_t> chunk_offsets(1, 0);
    chunk_offsets.reserve(col_tbl.chunks.size() + 1);
    for (const auto& ch : col_tbl.chunks) {
      if (ch.columns.size() != halo_input.schema.ColumnCount()) {
        return StatusError(
            StatusCode::kCorrupt,
            "window halo columnar chunk does not match input schema");
      }
      chunk_offsets.push_back(chunk_offsets.back() + ch.rows);
    }
    std::vector<std::vector<Value>> sort_cols(order_slots.size(),
                                              std::vector<Value>(total_n));
    size_t base_r = 0;
    for (const auto& ch : col_tbl.chunks) {
      for (size_t j = 0; j < order_slots.size(); ++j) {
        const auto& ccol = ch.columns[order_slots[j]];
        for (size_t r = 0; r < ch.rows; ++r) {
          sort_cols[j][base_r + r] = ccol.ValueAt(r);
        }
      }
      base_r += ch.rows;
    }
    sort_halo(
        [&](size_t r, size_t j) -> const Value& { return sort_cols[j][r]; });
    for (size_t pos = halo_lo; pos < halo_hi; ++pos) {
      const size_t gr = idx[pos];
      const size_t ci =
          static_cast<size_t>(
              std::upper_bound(chunk_offsets.begin(), chunk_offsets.end(), gr) -
              chunk_offsets.begin()) -
          1;
      Row row = col_tbl.chunks[ci].MaterializeRow(gr - chunk_offsets[ci]);
      if (row.values_.size() != halo_input.schema.ColumnCount()) {
        return StatusError(
            StatusCode::kCorrupt,
            "window halo materialized row does not match input schema");
      }
      halo_input.AddRow(std::move(row));
    }
  } else {
    const std::span<const Row> in_rows = input->InMemoryRows();
    sort_halo([&](size_t r, size_t j) -> const Value& {
      return in_rows[r][order_slots[j]];
    });
    for (size_t pos = halo_lo; pos < halo_hi; ++pos) {
      if (input->HasSharedRowsOnly()) {
        halo_input.AddRow(in_rows[idx[pos]]);
      } else {
        halo_input.AddRow(std::move(input->rows[idx[pos]]));
      }
    }
  }
  RETURN_IF_FAIL(halo_input.FinishSpill());
  *input = std::move(halo_input);
  result->statement->SetOffset(statement.Offset() - halo_lo);
  return Status::kSuccess;
}

template <typename Fn>
Status ForEachRowWithTimeout(Relation& rel, Fn&& fn) {
  Status err = Status::kSuccess;
  size_t row_iter = 0;
  RETURN_IF_FAIL(rel.ForEachRow([&](const Row& row) {
    if (!err.ok()) {
      return;
    }
    if ((row_iter++ & 4095U) == 0) {
      if (const Status ts = Transaction::CheckThreadStatementTimeout();
          !ts.ok()) {
        err = ts;
        return;
      }
    }
    if constexpr (std::is_same_v<std::invoke_result_t<Fn&, const Row&>,
                                 Status>) {
      err = fn(row);
    } else {
      fn(row);
    }
  }));
  return err;
}

std::vector<Column> BuildExtendedWindowColumns(
    const Schema& base_schema,
    std::optional<std::span<const size_t>> kept_slots,
    std::span<const std::string> win_names) {
  const size_t kept_count =
      kept_slots ? kept_slots->size() : base_schema.ColumnCount();
  std::vector<Column> cols;
  cols.reserve(kept_count + win_names.size());
  if (kept_slots) {
    for (size_t s : *kept_slots) {
      cols.push_back(base_schema.GetColumn(s));
    }
  } else {
    for (size_t i = 0; i < kept_count; ++i) {
      cols.push_back(base_schema.GetColumn(i));
    }
  }
  for (const auto& name : win_names) {
    cols.emplace_back(name, ValueType::kNull);
  }
  return cols;
}

void FinalizeWindowTypeSummaries(
    std::span<const WindowColTypeSummary> final_types,
    std::span<Column> win_cols, bool* propagated_uniform) {
  for (size_t w = 0; w < final_types.size(); ++w) {
    final_types[w].ApplyToColumn(&win_cols[w], propagated_uniform);
  }
}

StatusOr<WindowedInput> RunPartitionedSpilledWindows(
    TransactionContext& context, const SelectStatement& statement,
    Relation&& input, const Scope* outer, const CteMap& ctes,
    const std::vector<Expression>& shared_part,
    const std::vector<const WindowFunctionCallExpression*>& win_nodes,
    const ReplacementMap& replacements, const Schema& base_schema,
    std::vector<Column>& extended_columns,
    std::vector<WindowColTypeSummary>& final_types) {
  constexpr size_t kSpillBuckets = 16;
  std::vector<SpillFile> buckets(kSpillBuckets);
  RETURN_IF_FAIL(ForEachRowWithTimeout(input, [&](const Row& row) -> Status {
    std::vector<Value> key;
    key.reserve(shared_part.size());
    Scope scope{.row = &row, .schema = &base_schema, .outer = outer};
    for (const Expression& term : shared_part) {
      ASSIGN_OR_RETURN(Value, v,
                       TryEvaluate(term, scope, nullptr, context, ctes));
      key.push_back(std::move(v));
    }
    return buckets[WindowPartitionKeyHash(key) % kSpillBuckets].Append(row);
  }));
  for (SpillFile& b : buckets) {
    RETURN_IF_FAIL(b.FinishWriting());
  }
  const size_t base_width = base_schema.ColumnCount();
  const size_t win_count = win_nodes.size();
  const bool input_uniform = input.uniform_cell_types;
  Relation extended(context.execution_runtime());
  extended.schema = Schema("", extended_columns);
  CopyExecutionStats(&extended, input);
  input.ResetContents();

  for (size_t b = 0; b < kSpillBuckets; ++b) {
    RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    if (buckets[b].Empty()) {
      buckets[b] = SpillFile{};
      continue;
    }
    ASSIGN_OR_RETURN(SpillFile::RowReader, reader, buckets[b].OpenRowReader());
    std::vector<Row> brows;
    Row row;
    bool has_row = false;
    for (size_t iter = 0;; ++iter) {
      if ((iter & 4095U) == 0) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      }
      RETURN_IF_FAIL(reader.Next(&row, &has_row));
      if (!has_row) {
        break;
      }
      brows.push_back(std::move(row));
    }
    buckets[b] = SpillFile{};
    if (brows.empty()) {
      continue;
    }
    if (auto* stats = context.execution_runtime()) {
      stats->window_input_rows += brows.size();
    }
    std::vector<std::vector<Value>> computed;
    RETURN_IF_FAIL(ComputeWindowColumns(context, win_nodes, brows, base_schema,
                                        outer, ctes, &computed));
    for (size_t r = 0; r < brows.size(); ++r) {
      brows[r].values_.reserve(base_width + win_count);
      for (size_t w = 0; w < win_count; ++w) {
        final_types[w].Observe(computed[w][r]);
        brows[r].values_.push_back(std::move(computed[w][r]));
      }
      extended.AddRow(std::move(brows[r]));
    }
  }
  bool propagated_uniform = input_uniform;
  FinalizeWindowTypeSummaries(
      final_types, std::span<Column>(extended_columns).subspan(base_width),
      &propagated_uniform);
  extended.schema = Schema("", std::move(extended_columns));
  extended.uniform_cell_types = propagated_uniform;
  RETURN_IF_FAIL(extended.FinishSpill());
  RETURN_IF_FAIL(extended.GetStatus());
  WindowedInput result;
  result.statement = std::make_shared<SelectStatement>(statement);
  RETURN_IF_FAIL(FinalizeWindowedStatement(context, statement, outer, ctes,
                                           replacements, win_count,
                                           std::move(extended), &result));
  return result;
}

}  // namespace

StatusOr<WindowedInput> ApplyWindows(TransactionContext& context,
                                     const SelectStatement& statement,
                                     Relation&& input, const Scope* outer,
                                     const CteMap& ctes,
                                     bool allow_window_halo) {
  double* window_ms = context.execution_runtime() != nullptr
                          ? &context.execution_runtime()->window_ms
                          : nullptr;
  PhaseTimer window_timer(window_ms);
  WindowedInput result;
  result.statement = std::make_shared<SelectStatement>(statement);

  WindowNodeMap windows;
  for (const NamedExpression& proj : statement.SelectList()) {
    CollectWindows(proj.expression, &windows);
  }
  for (const auto& term : statement.OrderBy()) {
    CollectWindows(term.expression, &windows);
  }
  CollectWindows(statement.Qualify(), &windows);
  if (windows.empty()) {
    if (statement.Qualify()) {
      QualifyAliasMap aliases;
      BuildQualifyAliasMap(statement, nullptr, &aliases);
      ASSIGN_OR_RETURN(
          Expression, qualify,
          InlineQualifyExpression(statement.Qualify(), aliases, input.schema));
      RETURN_IF_FAIL(FilterRelation(context, &input, {qualify}, outer, ctes));
    }
    result.input = std::move(input);
    return result;
  }
  for (const auto& [wn, idx] : windows) {
    (void)idx;
    RETURN_IF_FAIL(ValidateWindowFunctionCall(*wn));
  }

  ASSIGN_OR_RETURN(
      std::optional<size_t>, rank_bound,
      ExtractQualifyRankBound(context, statement, input.schema, windows));
  RETURN_IF_FAIL(input.FinishSpill());
  RETURN_IF_FAIL(input.GetStatus());
  RETURN_IF_FAIL(TryApplyWindowHalo(context, statement, windows, &input,
                                    &result, allow_window_halo,
                                    rank_bound.has_value()));

  ReplacementMap replacements;
  std::vector<const WindowFunctionCallExpression*> win_nodes;
  std::vector<std::string> win_names;
  win_nodes.reserve(windows.size());
  win_names.reserve(windows.size());
  for (const auto& [wn, index] : windows) {
    std::string name = "$win" + std::to_string(index);
    replacements.emplace(wn, ColumnValueExp(ColumnName(name)));
    win_nodes.push_back(wn);
    win_names.push_back(std::move(name));
  }
  if (!rank_bound && input.HasColumnarOnly()) {
    if (auto* stats = context.execution_runtime()) {
      stats->window_input_rows += input.columnar->total_rows;
    }
    ASSIGN_OR_RETURN(Relation, wout,
                     (ExtendColumnarRelationWithWindowsImpl(
                         context, std::move(input), win_nodes, win_names, outer,
                         ctes, std::nullopt, /*record_window_timer=*/false)));
    RETURN_IF_FAIL(FinalizeWindowedStatement(context, statement, outer, ctes,
                                             replacements, windows.size(),
                                             std::move(wout), &result));
    return result;
  }

  const Schema base_schema = input.schema;
  const bool input_uniform = input.uniform_cell_types;
  const size_t base_width = base_schema.ColumnCount();
  const size_t win_count = win_nodes.size();
  std::vector<Column> extended_columns =
      BuildExtendedWindowColumns(base_schema, std::nullopt, win_names);
  std::vector<WindowColTypeSummary> final_types(win_count);

  const std::vector<Expression>* shared_part =
      rank_bound ? nullptr : FindSharedPartitionKey(win_nodes);
  if (input.HasSpill() && shared_part != nullptr && !shared_part->empty()) {
    return RunPartitionedSpilledWindows(
        context, statement, std::move(input), outer, ctes, *shared_part,
        win_nodes, replacements, base_schema, extended_columns, final_types);
  }

  const bool input_had_spill = input.HasSpill();
  std::vector<Row> rows;
  if (!input_had_spill) {
    RETURN_IF_FAIL(input.EnsureRowsMaterializedChecked());
    rows = std::move(input.rows);
  } else {
    RETURN_IF_FAIL(ForEachRowWithTimeout(
        input, [&](const Row& row) { rows.push_back(row); }));
    input.ResetContents();
  }
  if (auto* stats = context.execution_runtime()) {
    stats->window_input_rows += rows.size();
  }

  std::unordered_map<std::string, WindowOrderLayout> layouts;
  bool fused_direct_done = false;
  const size_t append_workers =
      rows.size() < 4096 ? 1 : ParallelWorkerCount(rows.size() / 2048);
  if (!rank_bound && !input_had_spill && !rows.empty() && win_count > 0) {
    RETURN_IF_FAIL(TryRunFusedPrefixWindows(
        context, win_nodes, rows, base_schema, outer, ctes, input_uniform,
        layouts, final_types, &fused_direct_done));
  }

  std::vector<uint8_t> retained;
  if (!fused_direct_done) {
    std::vector<std::vector<Value>> computed(win_count);
    RETURN_IF_FAIL(RunLayoutCachedFallbackWindows(
        context, win_nodes, rows, base_schema, outer, ctes, input_uniform,
        rank_bound, layouts, nullptr,
        [&](size_t w, std::vector<Value>** out_vec) -> Status {
          *out_vec = &computed[w];
          return Status::kSuccess;
        },
        [](size_t /*w*/, const std::vector<Value>* /*vec*/) {
          return Status::kSuccess;
        }));
    if (rank_bound) {
      retained.resize(rows.size());
      for (size_t r = 0; r < rows.size(); ++r) {
        const auto& rk = computed.front()[r];
        retained[r] = static_cast<uint8_t>(
            !rk.IsNull() &&
            std::cmp_less_equal(rk.value.int_value, *rank_bound));
      }
    }
    std::vector<std::vector<WindowColTypeSummary>> wtypes(
        append_workers, std::vector<WindowColTypeSummary>(win_count));
    RETURN_IF_FAIL(RunParallelTasks(append_workers, [&](size_t worker) {
      const size_t begin = rows.size() * worker / append_workers;
      const size_t end = rows.size() * (worker + 1) / append_workers;
      for (size_t r = begin; r < end; ++r) {
        if (rank_bound && retained[r] == 0) {
          continue;
        }
        rows[r].values_.reserve(base_width + win_count);
        for (size_t w = 0; w < win_count; ++w) {
          wtypes[worker][w].Observe(computed[w][r]);
          rows[r].values_.push_back(std::move(computed[w][r]));
        }
      }
    }));
    for (size_t w = 0; w < win_count; ++w) {
      for (size_t worker = 0; worker < append_workers; ++worker) {
        final_types[w].MergeFrom(wtypes[worker][w]);
      }
    }
  }
  bool propagated_uniform = input_uniform;
  FinalizeWindowTypeSummaries(
      final_types, std::span<Column>(extended_columns).subspan(base_width),
      &propagated_uniform);
  size_t extra_charge = 0;
  if (!rank_bound && !input_had_spill) {
    for (const Row& row : rows) {
      for (size_t w = base_width; w < row.values_.size(); ++w) {
        extra_charge += EstimateValueBytes(row.values_[w]);
      }
    }
  }
  const bool reuse_input =
      !rank_bound && !input_had_spill &&
      (extra_charge == 0 ||
       QueryMemoryBudget::Global().TryReserve(extra_charge));
  Relation extended(context.execution_runtime());
  if (reuse_input) {
    input.charged_bytes_ += extra_charge;
    input.rows = std::move(rows);
    input.schema = Schema("", std::move(extended_columns));
    input.uniform_cell_types = propagated_uniform;
  } else {
    extended.schema = Schema("", std::move(extended_columns));
    CopyExecutionStats(&extended, input);
    input.ResetContents();
    for (size_t r = 0; r < rows.size(); ++r) {
      if (!rank_bound || retained[r] != 0) {
        extended.AddRow(std::move(rows[r]));
      }
    }
    rows.clear();
    rows.shrink_to_fit();
  }
  Relation& wout = reuse_input ? input : extended;
  RETURN_IF_FAIL(wout.FinishSpill());
  RETURN_IF_FAIL(wout.GetStatus());
  RETURN_IF_FAIL(FinalizeWindowedStatement(context, statement, outer, ctes,
                                           replacements, windows.size(),
                                           std::move(wout), &result));
  return result;
}

namespace {

Status AdjustWindowMemoryCharge(QueryMemoryCharge& charge, size_t cur_bytes,
                                size_t target_bytes) {
  if (target_bytes > cur_bytes) {
    if (!charge.TryAdd(target_bytes - cur_bytes)) {
      return StatusError(StatusCode::kMemoryLimitExceeded,
                         "columnar window output exceeded query memory budget");
    }
  } else if (cur_bytes > target_bytes) {
    charge.Release(cur_bytes - target_bytes);
  }
  return Status::kSuccess;
}

Status AssembleColumnarWindowOutput(
    Relation&& input, std::span<const size_t> kept_slots,
    std::vector<Column> extended_columns, bool propagated_uniform,
    const std::function<void(size_t chunk_idx, size_t row_off,
                             size_t chunk_rows, ColumnarChunk* dst_chunk)>&
        append_win_cols,
    Relation* out, QueryMemoryCharge* win_output_charge = nullptr) {
  const bool can_move_src =
      input.columnar != nullptr && input.columnar.use_count() == 1;
  const auto& src_table = *input.columnar;
  auto* mut_src =
      can_move_src ? const_cast<ColumnarTable*>(input.columnar.get()) : nullptr;
  const bool reuse_src_charge = can_move_src &&
                                mut_src->memory_charge != nullptr &&
                                mut_src->memory_charge.use_count() == 1;
  const bool keepalive_charge =
      !can_move_src && src_table.memory_charge != nullptr;
  auto out_table = std::make_shared<ColumnarTable>();
  if (can_move_src) {
    out_table->keepalives = std::move(mut_src->keepalives);
  } else {
    out_table->keepalives.reserve(src_table.keepalives.size() + 1);
    for (const auto& owner : src_table.keepalives) {
      if (owner != nullptr) {
        out_table->keepalives.push_back(owner);
      }
    }
    out_table->AppendKeepalive(input.columnar);
  }
  out_table->chunks.reserve(static_cast<size_t>(std::ranges::count_if(
      src_table.chunks, [](const ColumnarChunk& ch) { return ch.rows != 0; })));

  std::vector<size_t> ref_counts;
  for (const ColumnarChunk& ch : src_table.chunks) {
    if (ch.rows != 0) {
      for (const size_t s : kept_slots) {
        if (s >= ch.columns.size()) {
          return StatusError(StatusCode::kCorrupt,
                             "window kept slot exceeds chunk column count");
        }
      }
    }
  }
  size_t row_off = 0, added_win_bytes = 0;
  for (size_t ci = 0; ci < src_table.chunks.size(); ++ci) {
    const ColumnarChunk& src = src_table.chunks[ci];
    if (src.rows == 0) {
      continue;
    }
    ColumnarChunk dst;
    dst.rows = src.rows;
    dst.columns.resize(extended_columns.size());
    if (can_move_src) {
      ColumnarChunk& mut_ch = mut_src->chunks[ci];
      dst.string_arena = std::move(mut_ch.string_arena);
      dst.keepalives = std::move(mut_ch.keepalives);
      ref_counts.assign(mut_ch.columns.size(), 0);
      for (size_t s : kept_slots) {
        if (s < ref_counts.size()) {
          ++ref_counts[s];
        }
      }
      for (size_t k = 0; k < kept_slots.size(); ++k) {
        const size_t s = kept_slots[k];
        dst.RetainColumnOwners(mut_ch.columns[s]);
        dst.columns[k] = (--ref_counts[s] == 0) ? std::move(mut_ch.columns[s])
                                                : mut_ch.columns[s];
      }
    } else {
      for (size_t k = 0; k < kept_slots.size(); ++k) {
        dst.columns[k] = src.columns[kept_slots[k]];
      }
    }
    append_win_cols(ci, row_off, src.rows, &dst);
    if (keepalive_charge) {
      added_win_bytes = SaturatingAddWindowBytes(
          added_win_bytes,
          dst.string_arena != nullptr ? dst.string_arena->allocated_bytes : 0);
      for (size_t wc = kept_slots.size(); wc < dst.columns.size(); ++wc) {
        added_win_bytes = SaturatingAddWindowBytes(
            added_win_bytes, dst.columns[wc].EstimatedBytes());
      }
    }
    row_off += src.rows;
    out_table->total_rows += dst.rows;
    out_table->chunks.push_back(std::move(dst));
  }

  CopyExecutionStats(out, input);
  out->schema = Schema(input.schema.Name(), std::move(extended_columns));
  const size_t pre_bytes =
      win_output_charge != nullptr ? win_output_charge->DetachBytes() : 0;
  std::shared_ptr<QueryMemoryCharge> out_charge;
  if (reuse_src_charge) {
    const size_t out_est = out_table->EstimatedBytes();
    const size_t combined =
        SaturatingAddWindowBytes(mut_src->memory_charge->Bytes(), pre_bytes);
    if (out_est > combined) {
      if (!mut_src->memory_charge->TryAdd(out_est - combined)) {
        if (pre_bytes > 0) {
          QueryMemoryBudget::Global().Release(pre_bytes);
        }
        input.ResetContents();
        return StatusError(
            StatusCode::kMemoryLimitExceeded,
            "columnar window output exceeded query memory budget");
      }
      mut_src->memory_charge->Adopt(pre_bytes);
    } else {
      mut_src->memory_charge->Adopt(pre_bytes);
      if (combined > out_est) {
        mut_src->memory_charge->Release(combined - out_est);
      }
    }
    out_charge = std::move(mut_src->memory_charge);
    input.ResetContents();
  } else {
    const size_t target_bytes =
        keepalive_charge ? added_win_bytes : out_table->EstimatedBytes();
    input.ResetContents();
    out_charge = std::make_shared<QueryMemoryCharge>();
    out_charge->Adopt(pre_bytes);
    RETURN_IF_FAIL(
        AdjustWindowMemoryCharge(*out_charge, pre_bytes, target_bytes));
  }
  out_table->memory_charge = std::move(out_charge);
  out->SetColumnarTable(std::move(out_table), propagated_uniform);
  return Status::kSuccess;
}

void CollectWindowReferencedCols(const Expression& expr, const Schema& schema,
                                 std::vector<uint8_t>* used, bool* need_all) {
  if (!expr || *need_all) {
    return;
  }
  if (expr->Type() == TypeTag::kColumnValue) {
    if (const auto slot =
            LocalColumnOffset(schema, expr->AsColumnValue().GetColumnName());
        slot && *slot < used->size()) {
      (*used)[*slot] = 1;
    } else {
      *need_all = true;
    }
    return;
  }
  if (expr->Type() == TypeTag::kQueryExp ||
      expr->Type() == TypeTag::kAggregateExp) {
    *need_all = true;
    return;
  }
  for (const Expression& child : ExpressionChildren(expr)) {
    CollectWindowReferencedCols(child, schema, used, need_all);
  }
}

bool HasDuplicateColumnNamesCaseInsensitive(const Schema& schema) {
  std::vector<std::string> lower;
  lower.reserve(schema.ColumnCount());
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    lower.push_back(AsciiToLower(schema.GetColumn(i).Name().name));
  }
  std::sort(lower.begin(), lower.end());
  return std::adjacent_find(lower.begin(), lower.end()) != lower.end();
}

bool ValidateColumnarColumnShape(const ColumnarColumn& col, size_t chunk_rows,
                                 int depth = 0) {
  if (chunk_rows == 0) {
    return true;
  }
  switch (col.encoding) {
    case ColumnarColumn::Encoding::kFlat:
      if (!col.is_uniform) {
        return col.fallback.size() >= chunk_rows;
      }
      if (col.type == ValueType::kNull) {
        return true;
      }
      if (col.has_null && col.nulls.size() < chunk_rows) {
        return false;
      }
      switch (col.type) {
        case ValueType::kInt64:
        case ValueType::kDate:
          return col.ints.size() >= chunk_rows;
        case ValueType::kDouble:
          return col.doubles.size() >= chunk_rows;
        case ValueType::kVarChar:
          return col.strings.size() >= chunk_rows;
        case ValueType::kArray:
        case ValueType::kStruct:
        case ValueType::kNumeric:
          return col.fallback.size() >= chunk_rows;
        default:
          return false;
      }
    case ColumnarColumn::Encoding::kConstant:
      return true;
    case ColumnarColumn::Encoding::kDictionary:
      return col.borrowed_dict_u8 != nullptr
                 ? col.borrowed_count >= chunk_rows
                 : col.dict_codes.size() >= chunk_rows;
    case ColumnarColumn::Encoding::kFrameOfReference:
      if (col.has_null && col.borrowed_nulls != nullptr &&
          col.borrowed_count < chunk_rows) {
        return false;
      }
      return col.for_width == 0 ||
             ((col.for_width == 1 || col.for_width == 2 || col.for_width == 4 ||
               col.for_width == 8) &&
              col.for_bytes != nullptr && col.borrowed_count >= chunk_rows);
    case ColumnarColumn::Encoding::kGathered: {
      if (depth >= 8 || col.gather_index == nullptr ||
          col.gather_index->src_chunks.size() < chunk_rows ||
          col.gather_index->src_rows.size() < chunk_rows) {
        return false;
      }
      const auto& gi = *col.gather_index;
      if (gi.source_table == nullptr) {
        return true;
      }
      const size_t n_src = gi.source_table->chunks.size();
      std::vector<uint8_t> validated_leaf(n_src, 0);
      for (size_t r = 0; r < chunk_rows; ++r) {
        const uint32_t sr = gi.src_rows[r];
        if (sr == ChunkGatherIndex::kNullRow) {
          continue;
        }
        const uint32_t sc = gi.src_chunks[r];
        if (sc >= n_src) {
          return false;
        }
        const auto& leaf_ch = gi.source_table->chunks[sc];
        if (sr >= leaf_ch.rows || col.gather_col >= leaf_ch.columns.size() ||
            (validated_leaf[sc] == 0 &&
             !ValidateColumnarColumnShape(leaf_ch.columns[col.gather_col],
                                          leaf_ch.rows, depth + 1))) {
          return false;
        }
        validated_leaf[sc] = 1;
      }
      return true;
    }
    default:
      return false;
  }
}

Status ValidateColumnarWindowInput(const ColumnarTable& table,
                                   std::span<const size_t> kept_slots,
                                   size_t base_width, bool need_all,
                                   std::span<const uint8_t> used) {
  size_t total_chunk_rows = 0;
  for (const ColumnarChunk& ch : table.chunks) {
    if (ch.rows > std::numeric_limits<size_t>::max() - total_chunk_rows) {
      return StatusError(StatusCode::kCorrupt,
                         "window columnar chunk row count overflow");
    }
    total_chunk_rows += ch.rows;
    if (ch.rows == 0) {
      continue;
    }
    for (const size_t s : kept_slots) {
      if (s >= ch.columns.size() ||
          !ValidateColumnarColumnShape(ch.columns[s], ch.rows)) {
        return StatusError(StatusCode::kCorrupt,
                           "window kept slot columnar data is corrupt");
      }
    }
    for (size_t c = 0; c < base_width; ++c) {
      if ((need_all || used[c] != 0) &&
          (c >= ch.columns.size() ||
           !ValidateColumnarColumnShape(ch.columns[c], ch.rows))) {
        return StatusError(StatusCode::kCorrupt,
                           "window referenced columnar data is corrupt");
      }
    }
  }
  return total_chunk_rows == table.total_rows
             ? Status::kSuccess
             : StatusError(StatusCode::kCorrupt,
                           "window columnar total_rows mismatch");
}

bool TryGetFixedPrefixWindowColType(const WindowFunctionCallExpression& win,
                                    const Schema& schema,
                                    bool uniform_cell_types,
                                    ValueType* out_type, bool* can_null) {
  std::optional<size_t> slot;
  if (!IsPrefixWindowEligible(win, schema, &slot)) {
    return false;
  }
  const PrefixOp op = ClassifyPrefixOp(win.function);
  if (op == PrefixOp::kCount) {
    *out_type = ValueType::kInt64;
    *can_null = false;
    return true;
  }
  if (!uniform_cell_types || !slot || *slot >= schema.ColumnCount()) {
    return false;
  }
  const Column& col = schema.GetColumn(*slot);
  if (col.IsUnsigned() || col.IsInterval()) {
    return false;
  }
  const ValueType vt = col.Type();
  if (vt == ValueType::kDouble ||
      (vt == ValueType::kInt64 &&
       (op == PrefixOp::kSum || op == PrefixOp::kMin ||
        op == PrefixOp::kMax)) ||
      (vt == ValueType::kDate &&
       (op == PrefixOp::kMin || op == PrefixOp::kMax))) {
    *out_type = vt;
    *can_null = true;
    return true;
  }
  if (vt == ValueType::kInt64 && op == PrefixOp::kAvg) {
    *out_type = ValueType::kDouble;
    *can_null = true;
    return true;
  }
  return false;
}

Status MaterializeColumnarEvalRows(
    const ColumnarTable& table, const Schema& base_schema,
    std::span<const WindowFunctionCallExpression* const> win_nodes,
    std::span<const size_t> kept_slots, const Scope* outer,
    QueryMemoryCharge* working_charge, Schema* eval_schema,
    std::vector<Row>* eval_rows) {
  const size_t n = table.total_rows, base_width = base_schema.ColumnCount();
  std::vector<uint8_t> used(base_width, 0);
  bool need_all = (outer != nullptr);
  for (const auto* win : win_nodes) {
    auto add_terms = [&](std::span<const WindowOrderTerm> terms) {
      for (const auto& t : terms) {
        CollectWindowReferencedCols(t.expression, base_schema, &used,
                                    &need_all);
      }
    };
    for (const auto* list : {&win->partition_by, &win->args}) {
      for (const Expression& e : *list) {
        CollectWindowReferencedCols(e, base_schema, &used, &need_all);
      }
    }
    add_terms(win->order_by);
    add_terms(win->inner_order_by);
    CollectWindowReferencedCols(win->where_filter, base_schema, &used,
                                &need_all);
    if (need_all) {
      break;
    }
  }
  RETURN_IF_FAIL(ValidateColumnarWindowInput(table, kept_slots, base_width,
                                             need_all, used));

  std::vector<size_t> eval_src_cols;
  bool compact_schema =
      !need_all && !HasDuplicateColumnNamesCaseInsensitive(base_schema);
  if (compact_schema) {
    for (size_t c = 0; c < base_width; ++c) {
      if (used[c] != 0) {
        eval_src_cols.push_back(c);
      }
    }
    compact_schema = eval_src_cols.size() != base_width;
  }
  const size_t row_width = compact_schema ? eval_src_cols.size() : base_width;
  std::vector<Column> eval_cols;
  eval_cols.reserve(row_width);
  for (size_t i = 0; i < row_width; ++i) {
    eval_cols.push_back(
        base_schema.GetColumn(compact_schema ? eval_src_cols[i] : i));
  }
  *eval_schema = Schema(base_schema.Name(), std::move(eval_cols));
  if (n == 0) {
    return Status::kSuccess;
  }
  size_t vals_per_row = 0;
  if (!CheckedMulBytes(row_width, sizeof(Value), &vals_per_row) ||
      vals_per_row > SIZE_MAX - sizeof(Row)) {
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "window row materialization exceeded memory budget");
  }
  RETURN_IF_FAIL(TryChargeWindowArray(working_charge, n,
                                      sizeof(Row) + vals_per_row,
                                      "window row materialization"));
  eval_rows->resize(n);
  std::vector<size_t> chunk_offsets(table.chunks.size(), 0);
  for (size_t ci = 0, off = 0; ci < table.chunks.size(); ++ci) {
    chunk_offsets[ci] = off;
    off += table.chunks[ci].rows;
  }
  auto materialize_range = [&](const ColumnarChunk& ch, size_t dst_off,
                               size_t r_begin, size_t r_end) {
    for (size_t r = r_begin; r < r_end; ++r) {
      auto& vals = (*eval_rows)[dst_off + r].values_;
      vals.resize(row_width);
      if (compact_schema) {
        for (size_t dc = 0; dc < row_width; ++dc) {
          ch.columns[eval_src_cols[dc]].WriteValueInto(r, &vals[dc]);
        }
      } else {
        for (size_t c = 0; c < base_width; ++c) {
          if (need_all || used[c] != 0) {
            ch.columns[c].WriteValueInto(r, &vals[c]);
          }
        }
      }
    }
  };
  const size_t mat_workers =
      n < 2048
          ? 1
          : ParallelWorkerCount(table.chunks.size() > 1
                                    ? std::min(table.chunks.size(), n / 1024)
                                    : (n / 1024));
  if (table.chunks.size() == 1 && mat_workers > 1) {
    return RunParallelTasks(mat_workers, [&](size_t worker) {
      materialize_range(table.chunks[0], 0, n * worker / mat_workers,
                        n * (worker + 1) / mat_workers);
    });
  }
  const size_t cw = std::min(mat_workers, table.chunks.size());
  return RunParallelTasks(cw, [&](size_t worker) {
    for (size_t ci = worker; ci < table.chunks.size(); ci += cw) {
      materialize_range(table.chunks[ci], chunk_offsets[ci], 0,
                        table.chunks[ci].rows);
    }
  });
}

Status InitColumnarWindowOutputs(
    std::span<const WindowFunctionCallExpression* const> win_nodes,
    const Schema& eval_schema, bool uniform_cell_types, size_t n,
    QueryMemoryCharge* output_charge,
    std::vector<ColumnarWindowOutputCol>* outputs) {
  outputs->resize(win_nodes.size());
  for (size_t w = 0; w < win_nodes.size(); ++w) {
    auto& oc = (*outputs)[w];
    if (TryGetFixedPrefixWindowColType(*win_nodes[w], eval_schema,
                                       uniform_cell_types, &oc.fixed_type,
                                       &oc.fixed_can_null)) {
      oc.is_fixed = true;
      const size_t per_row =
          sizeof(int64_t) + (oc.fixed_can_null ? size_t{1} : size_t{0});
      if (n > 0) {
        RETURN_IF_FAIL(TryChargeWindowArray(output_charge, n, per_row,
                                            "window output values"));
        oc.charged_bytes = n * per_row;
        if (oc.fixed_type == ValueType::kDouble) {
          oc.doubles.resize(n);
        } else {
          oc.ints.resize(n);
        }
        if (oc.fixed_can_null) {
          oc.nulls.assign(n, 0);
        }
      }
    } else if (n > 0) {
      RETURN_IF_FAIL(TryChargeWindowArray(output_charge, n, sizeof(Value),
                                          "window output values"));
      oc.charged_bytes = n * sizeof(Value);
      oc.values.resize(n);
    }
  }
  return Status::kSuccess;
}

void WriteColumnarWindowChunk(size_t kept_width, size_t row_off,
                              size_t chunk_rows,
                              std::span<const WindowColTypeSummary> final_types,
                              std::span<ColumnarWindowOutputCol> outputs,
                              ColumnarChunk* dst_chunk) {
  ChunkStringArena* arena = nullptr;
  for (size_t w = 0; w < outputs.size(); ++w) {
    ColumnarColumn& dst = dst_chunk->columns[kept_width + w];
    const auto& summary = final_types[w];
    if (summary.mixed) {
      dst.InitFallback(summary.first_type, chunk_rows);
    } else if (summary.seen_non_null) {
      dst.Init(summary.type, summary.is_unsigned, summary.is_interval,
               chunk_rows);
    } else {
      dst.SetConstantNull(ValueType::kNull, false, false, chunk_rows);
      continue;
    }
    if (!summary.mixed && outputs[w].is_fixed) {
      if (outputs[w].fixed_can_null &&
          std::memchr(outputs[w].nulls.data() + row_off, 1, chunk_rows) !=
              nullptr) {
        dst.has_null = true;
        dst.nulls.assign(outputs[w].nulls.data() + row_off,
                         outputs[w].nulls.data() + row_off + chunk_rows);
      }
      if (summary.type == ValueType::kDouble) {
        dst.doubles.assign(outputs[w].doubles.data() + row_off,
                           outputs[w].doubles.data() + row_off + chunk_rows);
      } else {
        dst.ints.assign(outputs[w].ints.data() + row_off,
                        outputs[w].ints.data() + row_off + chunk_rows);
      }
      continue;
    }
    for (size_t r = 0; r < chunk_rows; ++r) {
      Value v = std::move(outputs[w].values[row_off + r]);
      if (!v.IsNull() && v.type == ValueType::kVarChar) {
        if (arena == nullptr) {
          arena = dst_chunk->EnsureArena();
        }
        if (!dst.is_uniform) {
          v.value.varchar_value = arena->Store(v.value.varchar_value);
        }
      }
      dst.AppendValue(v, arena, r);
    }
  }
}

StatusOr<Relation> RunGeneralColumnarWindows(
    TransactionContext& context, Relation&& input,
    std::span<const WindowFunctionCallExpression* const> win_nodes,
    std::span<const std::string> win_names, const Scope* outer,
    const CteMap& ctes, std::span<const size_t> kept_slots) {
  const ColumnarTable& table = *input.columnar;
  const size_t n = table.total_rows, win_count = win_nodes.size();
  const Schema& base_schema = input.schema;

  QueryMemoryCharge working_charge, output_charge;
  Schema eval_schema;
  std::vector<Row> eval_rows;
  RETURN_IF_FAIL(MaterializeColumnarEvalRows(table, base_schema, win_nodes,
                                             kept_slots, outer, &working_charge,
                                             &eval_schema, &eval_rows));

  std::vector<ColumnarWindowOutputCol> outputs;
  std::vector<WindowColTypeSummary> final_types(win_count);
  std::unordered_map<std::string, WindowOrderLayout> layouts;
  bool fused_done = false;
  if (win_count > 0) {
    RETURN_IF_FAIL(InitColumnarWindowOutputs(win_nodes, eval_schema,
                                             input.uniform_cell_types, n,
                                             &output_charge, &outputs));
    RETURN_IF_FAIL(TryRunFusedPrefixWindowsWithEmit(
        context, win_nodes, eval_rows, eval_schema, outer, ctes,
        input.uniform_cell_types, layouts, final_types,
        [](size_t /*wc*/, size_t /*rc*/) {},
        [&](size_t w, size_t row_idx, Value&& val) {
          outputs[w].StoreAt(row_idx, std::move(val));
        },
        [&]() -> Status {
          for (auto& oc : outputs) {
            if (oc.fixed_can_null) {
              std::fill(oc.nulls.begin(), oc.nulls.end(), uint8_t{0});
            }
          }
          return Status::kSuccess;
        },
        &fused_done, &working_charge));
  }

  if (!fused_done) {
    std::vector<Value> scratch_out;
    RETURN_IF_FAIL(RunLayoutCachedFallbackWindows(
        context, win_nodes, eval_rows, eval_schema, outer, ctes,
        input.uniform_cell_types, std::nullopt, layouts, &working_charge,
        [&](size_t w, std::vector<Value>** out_vec) -> Status {
          if (outputs[w].is_fixed) {
            if (n > 0 && scratch_out.empty()) {
              RETURN_IF_FAIL(TryChargeWindowArray(
                  &working_charge, n, sizeof(Value), "window output scratch"));
              scratch_out.resize(n);
            }
            *out_vec = &scratch_out;
          } else {
            *out_vec = &outputs[w].values;
          }
          return Status::kSuccess;
        },
        [&](size_t w, std::vector<Value>* target_vec) -> Status {
          for (const Value& v : *target_vec) {
            final_types[w].Observe(v);
          }
          auto& oc = outputs[w];
          if (!oc.is_fixed) {
            return Status::kSuccess;
          }
          if (!final_types[w].mixed && (!final_types[w].seen_non_null ||
                                        final_types[w].type == oc.fixed_type)) {
            for (size_t r = 0; r < n; ++r) {
              oc.StoreAt(r, std::move(scratch_out[r]));
            }
            return Status::kSuccess;
          }
          std::vector<int64_t>().swap(oc.ints);
          std::vector<double>().swap(oc.doubles);
          std::vector<uint8_t>().swap(oc.nulls);
          if (n > 0) {
            size_t full_bytes = 0;
            if (!CheckedMulBytes(n, sizeof(Value), &full_bytes)) {
              return StatusError(StatusCode::kMemoryLimitExceeded,
                                 "window output values exceeded memory budget");
            }
            RETURN_IF_FAIL(AdjustWindowMemoryCharge(
                output_charge, oc.charged_bytes, full_bytes));
            oc.charged_bytes = full_bytes;
          }
          oc.is_fixed = false;
          oc.values = std::move(scratch_out);
          scratch_out.clear();
          scratch_out.shrink_to_fit();
          return Status::kSuccess;
        }));
  }

  std::vector<Row>().swap(eval_rows);
  layouts.clear();
  working_charge.ReleaseAll();

  const size_t kept_width = kept_slots.size();
  std::vector<Column> extended_columns =
      BuildExtendedWindowColumns(base_schema, kept_slots, win_names);
  bool propagated_uniform = input.uniform_cell_types;
  FinalizeWindowTypeSummaries(
      final_types, std::span<Column>(extended_columns).subspan(kept_width),
      &propagated_uniform);

  Relation out;
  RETURN_IF_FAIL(AssembleColumnarWindowOutput(
      std::move(input), kept_slots, std::move(extended_columns),
      propagated_uniform,
      [&](size_t /*ci*/, size_t row_off, size_t chunk_rows,
          ColumnarChunk* dst_chunk) {
        WriteColumnarWindowChunk(kept_width, row_off, chunk_rows, final_types,
                                 outputs, dst_chunk);
      },
      &out, &output_charge));
  return out;
}

StatusOr<Relation> ExtendColumnarRelationWithWindowsImpl(
    TransactionContext& context, Relation&& input,
    std::span<const WindowFunctionCallExpression* const> win_nodes,
    std::span<const std::string> win_names, const Scope* outer,
    const CteMap& ctes, std::optional<std::span<const size_t>> keep_base_slots,
    bool record_window_timer) {
  double* window_ms = nullptr;
  if (record_window_timer && context.execution_runtime() != nullptr) {
    auto* stats = context.execution_runtime();
    window_ms = &stats->window_ms;
    stats->window_input_rows +=
        input.HasColumnarOnly() ? input.columnar->total_rows : 0;
  }
  PhaseTimer window_timer(window_ms);

  const Schema& base_schema = input.schema;
  std::vector<size_t> default_slots;
  std::span<const size_t> kept_slots;
  if (keep_base_slots) {
    kept_slots = *keep_base_slots;
  } else {
    default_slots.resize(base_schema.ColumnCount());
    std::iota(default_slots.begin(), default_slots.end(), 0);
    kept_slots = default_slots;
  }

  RETURN_IF_FAIL(input.FinishSpill());
  RETURN_IF_FAIL(input.GetStatus());
  if (!input.HasColumnarOnly()) {
    Relation empty(context.execution_runtime());
    empty.schema =
        Schema(base_schema.Name(),
               BuildExtendedWindowColumns(base_schema, kept_slots, win_names));
    CopyExecutionStats(&empty, input);
    return empty;
  }

  return RunGeneralColumnarWindows(context, std::move(input), win_nodes,
                                   win_names, outer, ctes, kept_slots);
}

}  // namespace

StatusOr<Relation> ExtendColumnarRelationWithWindows(
    TransactionContext& context, Relation&& input,
    std::span<const WindowFunctionCallExpression* const> win_nodes,
    std::span<const std::string> win_names, const Scope* outer,
    const CteMap& ctes,
    std::optional<std::span<const size_t>> keep_base_slots) {
  return ExtendColumnarRelationWithWindowsImpl(
      context, std::move(input), win_nodes, win_names, outer, ctes,
      keep_base_slots, /*record_window_timer=*/true);
}

}  // namespace tinylamb::relational_detail
