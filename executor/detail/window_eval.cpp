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
#include <iostream>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <numeric>
#include <optional>
#include <ranges>
#include <span>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/hash.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/extended_float.hpp"
#include "common/platform/int128_conversion.hpp"
#include "common/platform/process.hpp"
#include "common/query_grant.hpp"
#include "common/query_parallelism.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "common/value_type.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/flat_int_key_map.hpp"
#include "executor/detail/query_memory.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/relational_sort_limit.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/detail/window_eval_internal.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/exact_sum.hpp"
#include "expression/expression.hpp"
#include "expression/interval_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/rewrite.hpp"
#include "expression/statement.hpp"
#include "expression/window_function_expression.hpp"
#include "type/collation.hpp"
#include "type/column.hpp"
#include "type/date.hpp"
#include "type/interval.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"

namespace tinylamb::relational_detail {

namespace {

namespace R = std::ranges;
using VT = ValueType;
using WFBT = WindowFrameBoundType;
using WFE = WindowFrameExclusion;
using WFU = WindowFrameUnit;
using WExpr = WindowFunctionCallExpression;
using I128 = platform::Int128;
using ExtF = platform::ExtendedFloat;
using WLayout = WindowOrderLayout;
using WPart = WindowPartitionLayout;
using std::optional;
using std::span;
using std::string;
using std::vector;

enum class PrefixFrameMode { kWholePartition, kRows, kPeer };
enum class PrefixOp { kCount, kSum, kAvg, kMin, kMax };

constexpr auto kRelaxed = std::memory_order_relaxed;
constexpr int64_t kMaxI64 = std::numeric_limits<int64_t>::max();
constexpr int64_t kMinI64 = std::numeric_limits<int64_t>::min();

inline Status CheckTimeout() {
  return Transaction::CheckThreadStatementTimeout();
}
inline uint64_t U64(int64_t v) { return static_cast<uint64_t>(v); }
inline bool TimedOut() { return CheckTimeout() != Status::kSuccess; }

inline WindowRuntime MakeRuntime(TransactionContext& ctx, const Scope* outer,
                                 const CteMap& ctes, const Schema& schema,
                                 bool uniform = false) {
  return {.context = ctx,
          .outer = outer,
          .ctes = &ctes,
          .schema = &schema,
          .uniform_cell_types = uniform};
}

inline size_t RowWorkers(size_t n) {
  return n >= 4096 ? ParallelWorkerCount(n / 2048) : 1;
}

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
size_t WindowPartitionKeyHash(const vector<Value>& key) {
  uint64_t hash = 0x9e3779b97f4a7c15ULL;
  // Partition equality ignores the tag itself (binary vs untagged). Hash every
  // non-interval VARCHAR (including nested STRUCT/ARRAY fields) with
  // HashWindowValue so equal tuples always land in the same bucket.
  for (const Value& value : key) {
    hash = HashCombine64(hash, HashWindowValue(value));
  }
  return static_cast<size_t>(hash);
}

const vector<Expression>* FindSharedPartitionKey(
    span<const WindowFunctionCallExpression* const> calls) {
  const vector<Expression>* shared = nullptr;
  for (const WindowFunctionCallExpression* call : calls) {
    if (call == nullptr) {
      return nullptr;
    }
    const vector<Expression>& partition_by = call->partition_by;
    if (shared == nullptr) {
      shared = &partition_by;
      continue;
    }
    if (partition_by.size() != shared->size()) {
      return nullptr;
    }
    for (size_t i = 0; i < partition_by.size(); ++i) {
      const string left =
          partition_by[i] == nullptr ? string() : partition_by[i]->ToString();
      const string right =
          (*shared)[i] == nullptr ? string() : (*shared)[i]->ToString();
      if (left != right) {
        return nullptr;
      }
    }
  }
  return shared;
}

namespace {

using FrameBounds = std::pair<size_t, size_t>;
using WindowNodeMap = std::map<const WExpr*, size_t>;
using ReplacementMap = std::unordered_map<const WExpr*, Expression>;

Status InvalidArg(const string& msg) {
  return StatusError(StatusCode::kInvalidArgument, msg);
}

Status InfError(const string& msg) {
  return StatusError(StatusCode::kIsInfinity, msg);
}

Expression WalkWindowExpr(const Expression& expr, const ReplacementMap* map,
                          WindowNodeMap* found) {
  if (!expr) {
    return expr;
  }
  if (expr->Type() == TypeTag::kWindowFunctionExp) {
    const auto* w =
        dynamic_cast<const WindowFunctionCallExpression*>(expr.get());
    if (found != nullptr && w != nullptr) {
      found->try_emplace(w, found->size());
    }
    if (map != nullptr && w != nullptr) {
      if (const auto it = map->find(w); it != map->end()) {
        return it->second;
      }
    }
    return expr;
  }
  const TypeTag tag = expr->Type();
  if (tag != TypeTag::kBinaryExp && tag != TypeTag::kUnaryExp &&
      tag != TypeTag::kCaseExp && tag != TypeTag::kInExp &&
      tag != TypeTag::kFunctionCallExp && tag != TypeTag::kArrayExp &&
      tag != TypeTag::kCastExp) {
    return expr;
  }
  vector<Expression> ch = ExpressionChildren(expr);
  bool changed = false;
  for (Expression& c : ch) {
    Expression m = WalkWindowExpr(c, map, found);
    if (m != c) {
      changed = true;
      c = std::move(m);
    }
  }
  return (map != nullptr && changed)
             ? WithExpressionChildren(expr, std::move(ch))
             : expr;
}

void CollectWindows(const Expression& e, WindowNodeMap* out) {
  WalkWindowExpr(e, nullptr, out);
}
bool ContainsWindow(const Expression& e) {
  WindowNodeMap found;
  CollectWindows(e, &found);
  return !found.empty();
}

// STRUCT/ARRAY keys keep the collation tags of their nested text, which
// Value's own operators ignore; order and compare them by the peer rule.
bool IsContainerPair(const Value& a, const Value& b) {
  return a.type == b.type && (a.type == VT::kStruct || a.type == VT::kArray);
}

bool ValueLess(const Value& a, const Value& b, bool ascending,
               const optional<bool>& nulls_first = std::nullopt) {
  const bool nf = nulls_first.value_or(ascending);
  if (a.IsNull() || b.IsNull()) {
    return a.IsNull() && !b.IsNull() ? nf : (!a.IsNull() && b.IsNull() && !nf);
  }
  const bool a_nan = a.type == VT::kDouble && std::isnan(a.value.double_value);
  const bool b_nan = b.type == VT::kDouble && std::isnan(b.value.double_value);
  if (a_nan || b_nan) {
    return (a_nan != b_nan) && (ascending ? a_nan : b_nan);
  }
  if (IsContainerPair(a, b)) {
    const int c = CompareWithCollation(a, b);
    return ascending ? c < 0 : c > 0;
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
  if (a.type == VT::kVarChar && b.type == VT::kVarChar) {
    const int cmp = CompareWithCollation(a, b);
    return term.ascending ? cmp < 0 : cmp > 0;
  }
  return ValueLess(a, b, term.ascending, term.nulls_first);
}

bool ValuesEqual(const Value& a, const Value& b) {
  if (a.IsNull() || b.IsNull()) {
    return a.IsNull() && b.IsNull();
  }
  if (a.type == VT::kDouble && b.type == VT::kDouble &&
      std::isnan(a.value.double_value) && std::isnan(b.value.double_value)) {
    return true;
  }
  if (IsContainerPair(a, b)) {
    return EqualUnderCollation(a, b);
  }
  try {
    return a == b;
  } catch (...) {
    return false;
  }
}

struct PartitionKeyHash {
  size_t operator()(const vector<Value>& key) const {
    return WindowPartitionKeyHash(key);
  }
};

// Keys went through ApplyKeyCollation, so each text is already folded by its
// own collation. Folding again here would make untagged 'X' equal to an und:ci
// 'x' that GROUP BY, DISTINCT and the direct-column path keep apart.
struct PartitionKeyEq {
  bool operator()(const vector<Value>& a, const vector<Value>& b) const {
    return a.size() == b.size() &&
           std::equal(a.begin(), a.end(), b.begin(), ValuesEqual);
  }
};

// Whether `cand` replaces `best` in MIN / MAX. STRUCT pairs use TryLess so a
// collation conflict fails here just as in the streaming accumulators.
StatusOr<bool> ImprovesExtreme(const Value& cand, const Value& best,
                               bool is_min) {
  const Value& low = is_min ? cand : best;
  const Value& high = is_min ? best : cand;
  if (IsContainerPair(low, high)) {
    return low.TryLess(high);
  }
  return ValueLess(low, high, true);
}

double NumericOf(const Value& value) {
  if (value.type == VT::kDouble) {
    return value.value.double_value;
  }
  if (value.type == VT::kNumeric) {
    return value.value.numeric_value.ToDouble();
  }
  return value.type == VT::kInt64 ? static_cast<double>(value.value.int_value)
                                  : std::numeric_limits<double>::quiet_NaN();
}

ExtF ExtFloatOf(const Value& value) {
  if (value.type == VT::kInt64) {
    return value.IsUnsigned()
               ? static_cast<ExtF>(static_cast<uint64_t>(value.value.int_value))
               : static_cast<ExtF>(value.value.int_value);
  }
  return static_cast<ExtF>(NumericOf(value));
}

size_t ParallelPartitionWorkers(size_t n, size_t parts) {
  return (n < 1024 || parts <= 1) ? 1
                                  : ParallelWorkerCount(std::min(
                                        parts, std::max<size_t>(2, n / 1024)));
}

string ElementSqlTypeOf(const Value& value) {
  switch (value.type) {
    case VT::kInt64:
      return value.IsUnsigned() ? "UINT64" : "INT64";
    case VT::kVarChar:
      return "STRING";
    case VT::kArray:
      return "ARRAY<" + value.ArrayElementSqlType() + ">";
    default:
      return string(ElementSqlTypeName(value.type));
  }
}

string FirstNonNullSqlType(span<const Value> vals, std::string_view fallback) {
  for (const Value& v : vals) {
    if (!v.IsNull()) {
      return ElementSqlTypeOf(v);
    }
  }
  return string(fallback);
}

string CanonicalWindowArrayElementType(std::string_view type) {
  string upper = AsciiToUpper(type);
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
      return R::all_of(ExpressionChildren(expr), IsConstantOffsetExpr);
    default:
      return false;
  }
}

optional<Value> TryEvaluateConstantOffset(const Expression& expr) {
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
  if (val.type != VT::kInt64 && (!allow_numeric || val.type != VT::kDouble)) {
    return InvalidArg(type_msg);
  }
  if (!allow_unsigned && val.type == VT::kInt64 && val.IsUnsigned()) {
    return InvalidArg(type_msg);
  }
  if (val.type == VT::kDouble && std::isnan(val.value.double_value)) {
    return InvalidArg(
        "Window frame offset for PRECEDING or FOLLOWING cannot be NaN");
  }
  const bool neg =
      val.type == VT::kInt64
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

optional<size_t> ResolvePhysicalRowsBound(size_t pos, size_t m,
                                          WindowFrameBoundType type,
                                          int64_t off, bool is_start) {
  const auto uoff = static_cast<size_t>(off);
  switch (type) {
    case WFBT::kUnboundedPreceding:
      return size_t{0};
    case WFBT::kUnboundedFollowing:
      return m - 1;
    case WFBT::kCurrentRow:
      return pos;
    case WFBT::kOffsetPreceding:
      return uoff <= pos
                 ? optional<size_t>(pos - uoff)
                 : (is_start ? optional<size_t>(size_t{0}) : std::nullopt);
    case WFBT::kOffsetFollowing:
      return uoff <= (m - 1) - pos
                 ? optional<size_t>(pos + uoff)
                 : (is_start ? std::nullopt : optional<size_t>(m - 1));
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
  if (val.type == VT::kInt64) {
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
  ExtF numeric{0};
  bool is_interval{false};
  IntervalValue interval;
};

optional<RangeBoundSpec> ParseRangeBound(const WindowFrameBound& bound,
                                         size_t order_cols, Status* err) {
  if (order_cols != 1 || !bound.offset) {
    *err = InvalidArg("RANGE offset requires one constant key");
    return std::nullopt;
  }
  auto check_interval =
      [&](const IntervalValue& iv) -> optional<RangeBoundSpec> {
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
  const optional<Value> evaluated = TryEvaluateConstantOffset(bound.offset);
  if (!evaluated) {
    *err = InvalidArg("RANGE offset requires one constant key");
    return std::nullopt;
  }
  const Value& off_val = *evaluated;
  if (off_val.type == VT::kInterval) {
    return check_interval(off_val.AsInterval());
  }
  if (off_val.type == VT::kVarChar) {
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

optional<int64_t> IntervalBoundaryDays(const Value& key, int sign,
                                       const IntervalValue& interval,
                                       Status* err) {
  if (key.type != VT::kDate) {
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

StatusOr<int64_t> ParsePositiveIntArg(const Expression& expr, const Row& row,
                                      const WindowRuntime& runtime,
                                      bool allow_dbl, int64_t max_val,
                                      const char* null_msg,
                                      const char* type_msg,
                                      const string& range_msg) {
  ASSIGN_OR_RETURN(
      Value, av,
      (TryEvaluate(
          expr, {.row = &row, .schema = runtime.schema, .outer = runtime.outer},
          nullptr, runtime.context, *runtime.ctes)));
  if (av.IsNull()) {
    return InvalidArg(null_msg);
  }
  int64_t val = -1;
  if (av.type == VT::kInt64) {
    val = av.value.int_value;
  } else if (allow_dbl && av.type == VT::kDouble) {
    const double d = av.value.double_value;
    if (std::isnan(d) || d < 1.0 || d > static_cast<double>(max_val)) {
      return InvalidArg(range_msg);
    }
    val = static_cast<int64_t>(d);
  } else {
    return InvalidArg(type_msg);
  }
  if (val <= 0 || val > max_val) {
    return InvalidArg(range_msg);
  }
  return val;
}

void DeduplicateDistinctValues(vector<Value>& values,
                               vector<vector<Value>>* order_keys) {
  vector<Value> unique;
  vector<Value> unique_canonical;
  vector<vector<Value>> unique_keys;
  unique.reserve(values.size());
  unique_canonical.reserve(values.size());
  if (order_keys != nullptr && !order_keys->empty()) {
    unique_keys.reserve(values.size());
  }
  for (size_t i = 0; i < values.size(); ++i) {
    Value canonical = CanonicalDistinctValue(values[i]);
    if (!R::any_of(unique_canonical, [&](const Value& kept) {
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

Status NumericAddValue(Numeric128& acc, const Value& value) {
  const Numeric128 input_num =
      value.type == VT::kNumeric
          ? value.value.numeric_value
          : (value.IsUnsigned()
                 ? Numeric128::FromUint64(
                       static_cast<uint64_t>(value.value.int_value), 0)
                 : Numeric128::FromInt64(value.value.int_value, 0));
  ASSIGN_OR_RETURN(Numeric128, updated, Numeric128::Add(acc, input_num));
  acc = updated;
  return Status::kSuccess;
}

optional<double> ParseExactDoubleString(std::string_view sv) {
  try {
    const string text(sv);
    size_t consumed = 0;
    const double candidate = std::stod(text, &consumed);
    return consumed == text.size() ? optional<double>(candidate) : std::nullopt;
  } catch (const std::invalid_argument&) {
    return std::nullopt;
  } catch (const std::out_of_range&) {
    return std::nullopt;
  }
}

StatusOr<Value> ComputeWindowNumericSumOrAvg(const string& fn,
                                             const vector<Value>& non_null) {
  const bool is_avg = fn == "AVG";
  ExactF64Sum dacc;
  Numeric128 num = Numeric128::Zero(0);
  I128 i128 = 0;
  uint64_t u_tot = 0;
  I128 i_tot = 0;
  bool sum_u64 = false, is_dbl = false, is_num = false, all_int = true,
       saw_int = false;
  size_t seen = 0;
  auto as_i128 = [](const Value& v) {
    return v.IsUnsigned() ? static_cast<I128>(U64(v.value.int_value))
                          : static_cast<I128>(v.value.int_value);
  };
  for (const Value& v : non_null) {
    if (v.type != VT::kInt64 && v.type != VT::kDouble &&
        v.type != VT::kNumeric) {
      return InvalidArg(fn + " requires a numeric argument");
    }
    if (v.type == VT::kNumeric) {
      if (is_dbl) {
        dacc.Add(v.value.numeric_value.ToDouble());
      } else {
        if (!is_num) {
          all_int = false;
          if (seen > 0 && is_avg) {
            if (auto prior = WindowInt128ToNumeric(i128); prior.HasValue()) {
              num = prior.Value();
              is_num = true;
            } else {
              dacc.Add(static_cast<double>(i128));
              dacc.Add(v.value.numeric_value.ToDouble());
              is_dbl = true;
            }
          } else {
            if (seen > 0) {
              ASSIGN_OR_RETURN(Numeric128, prior,
                               WindowInt128ToNumeric(
                                   sum_u64 ? static_cast<I128>(u_tot) : i_tot));
              num = prior;
              i_tot = 0;
              u_tot = 0;
              sum_u64 = false;
            }
            is_num = true;
          }
        }
        if (is_num) {
          RETURN_IF_FAIL(NumericAddValue(num, v));
        }
      }
    } else if (v.type == VT::kDouble) {
      if (is_num) {
        dacc.Add(num.ToDouble());
        num = Numeric128::Zero(0);
        is_num = false;
      } else if (is_avg && all_int && seen > 0) {
        AddInt128ToExactSum(dacc, i128);
      }
      all_int = false;
      dacc.Add(v.value.double_value);
      is_dbl = true;
    } else if (is_num) {
      RETURN_IF_FAIL(NumericAddValue(num, v));
    } else if (is_dbl) {
      if (is_avg && !v.IsUnsigned())
        AddInt128ToExactSum(dacc, v.value.int_value);
      else
        dacc.Add(static_cast<double>(ExtFloatOf(v)));
    } else if (is_avg) {
      i128 += as_i128(v);
    } else if (sum_u64 || v.IsUnsigned()) {
      const I128 next =
          (sum_u64 ? static_cast<I128>(u_tot) : static_cast<I128>(i_tot)) +
          as_i128(v);
      constexpr I128 kMaxU64 =
          static_cast<I128>(std::numeric_limits<uint64_t>::max());
      if (next < 0 || next > kMaxU64) {
        return InfError("uint64 overflow in SUM");
      }
      sum_u64 = true;
      saw_int = true;
      u_tot = static_cast<uint64_t>(next);
      i_tot = 0;
    } else {
      saw_int = true;
      i_tot += v.value.int_value;
    }
    ++seen;
  }
  const auto n = static_cast<int64_t>(non_null.size());
  if (is_num) {
    if (!is_avg) {
      return Value::Numeric(num);
    }
    ASSIGN_OR_RETURN(Numeric128, avg,
                     Numeric128::Divide(num, Numeric128::FromInt64(n, 0)));
    return Value::Numeric(avg);
  }
  if (is_avg) {
    return all_int ? Value(FinalizeInt128Avg(i128, n))
                   : Value(dacc.Round() / static_cast<double>(n));
  }
  if (!is_dbl) {
    if (sum_u64) return Value(static_cast<int64_t>(u_tot)).WithUnsigned();
    return FinalizeInt64Sum(i_tot);
  }
  if (!saw_int) return Value(dacc.Round());
  return Value(dacc.RoundWith(sum_u64 ? static_cast<double>(u_tot)
                                      : static_cast<double>(i_tot)));
}

StatusOr<Value> ComputeWindowPairAggregate(const string& fn, const WExpr& win,
                                           const vector<Row>& rows,
                                           span<const size_t> ordered,
                                           const vector<size_t>& survivors,
                                           const WindowRuntime& runtime) {
  auto num = [&](const Value& v) -> StatusOr<double> {
    if (v.type != VT::kDouble && v.type != VT::kInt64) {
      return InvalidArg(fn + " requires numeric arguments");
    }
    return static_cast<double>(ExtFloatOf(v));
  };
  vector<std::pair<double, double>> pairs;
  vector<Value> seen_distinct;
  pairs.reserve(survivors.size());
  for (const size_t r : survivors) {
    const size_t row = ordered[r];
    ASSIGN_OR_RETURN(Value, x, runtime.EvalAt(win.args[0], rows, row));
    if (x.IsNull()) {
      continue;
    }
    ASSIGN_OR_RETURN(double, xv, num(x));
    double yv = xv;
    if (win.args.size() > 1) {
      ASSIGN_OR_RETURN(Value, y, runtime.EvalAt(win.args[1], rows, row));
      if (y.IsNull()) {
        continue;
      }
      ASSIGN_OR_RETURN(double, py, num(y));
      yv = py;
    }
    if (win.distinct) {
      Value canon = CanonicalDistinctValue(x);
      if (R::any_of(seen_distinct, [&](const Value& k) {
            return DistinctValueEqual{}(k, canon);
          })) {
        continue;
      }
      seen_distinct.push_back(std::move(canon));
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
  ExtF sx = 0, sy = 0, cxy = 0, cxx = 0, cyy = 0;
  for (const auto& [xv, yv] : pairs) {
    sx += static_cast<ExtF>(xv);
    sy += static_cast<ExtF>(yv);
  }
  const auto nf = static_cast<ExtF>(n);
  const ExtF mx = sx / nf, my = sy / nf;
  for (const auto& [xv, yv] : pairs) {
    const auto dx = static_cast<ExtF>(xv) - mx;
    const auto dy = static_cast<ExtF>(yv) - my;
    cxy += dx * dy;
    cxx += dx * dx;
    cyy += dy * dy;
  }
  const auto cov_p = static_cast<double>(cxy / nf),
             vy = static_cast<double>(cxx / nf),
             vx = static_cast<double>(cyy / nf), sxy = static_cast<double>(cxy),
             sxx = static_cast<double>(cyy), syy = static_cast<double>(cxx);
  const std::array<std::pair<const char*, double>, 8> kDirect{{
      {"COVAR_POP", cov_p},
      {"COVAR_SAMP",
       cov_p * static_cast<double>(n) / static_cast<double>(n - 1)},
      {"CORR", (vy <= 0.0 || vx <= 0.0)
                   ? std::numeric_limits<double>::quiet_NaN()
                   : (cov_p / std::sqrt(vy * vx))},
      {"REGR_SXX", sxx},
      {"REGR_SYY", syy},
      {"REGR_SXY", sxy},
      {"REGR_AVGX", static_cast<double>(my)},
      {"REGR_AVGY", static_cast<double>(mx)},
  }};
  for (const auto& [name, val] : kDirect) {
    if (fn == name) {
      return Value(val);
    }
  }
  if (vx <= 0.0) {
    return Value();
  }
  const double slope = sxy / sxx;
  if (fn == "REGR_SLOPE") {
    return Value(slope);
  }
  if (fn == "REGR_INTERCEPT") {
    return Value(static_cast<double>(mx) - (slope * static_cast<double>(my)));
  }
  return vy <= 0.0 ? Value() : Value((sxy * sxy) / (sxx * syy));
}

bool OrderRowEqual(span<const Value> a, span<const Value> b) {
  return a.size() == b.size() && R::equal(a, b, ValuesEqual);
}

bool IsFrameRowExcluded(WFE exclusion, bool has_order_by,
                        const WindowOrderValues& order_values, size_t current,
                        size_t candidate) {
  if (exclusion == WFE::kNone) {
    return false;
  }
  if (exclusion == WFE::kCurrentRow) {
    return candidate == current;
  }
  const bool is_group = exclusion == WFE::kGroup;
  if (!has_order_by) {
    return is_group ? true : candidate != current;
  }
  if (order_values.empty() || current >= order_values.row_count ||
      candidate >= order_values.row_count || order_values[current].empty()) {
    return is_group ? candidate == current : false;
  }
  const bool peer =
      OrderRowEqual(order_values[candidate], order_values[current]);
  return is_group ? peer : (peer && candidate != current);
}

StatusOr<int64_t> ParsePositiveNthArg(const Expression& expr,
                                      const vector<Row>& rows, size_t row_idx,
                                      const WindowRuntime& runtime) {
  return ParsePositiveIntArg(
      expr, rows[row_idx], runtime, false, std::numeric_limits<int64_t>::max(),
      "The N value for the NthValue function must not be NULL",
      "The N value for the NthValue function must be an integer",
      "The N value for the NthValue function must be positive");
}

template <typename Fn>
Status ForEachPartitionParallel(size_t workers, size_t partition_count,
                                Fn&& fn) {
  if (workers <= 1) {
    for (size_t p = 0; p < partition_count; ++p) {
      RETURN_IF_FAIL(CheckTimeout());
      if (!fn(size_t{0}, p)) {
        return CheckTimeout();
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
      if (CheckTimeout() != Status::kSuccess) {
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
  return timed_out.load(std::memory_order_relaxed) ? CheckTimeout()
                                                   : Status::kSuccess;
}

StatusOr<Value> EvalWindowPercentile(const string& fn, const WExpr& win,
                                     const vector<Row>& rows,
                                     span<const size_t> ordered, size_t lo,
                                     vector<Value>&& non_null, size_t total,
                                     const WindowRuntime& runtime) {
  vector<Value> fv = std::move(non_null);
  if (win.respect_nulls) {
    fv.resize(total);
  }
  if (fv.empty() || win.args.size() < 2) {
    return Value();
  }
  ASSIGN_OR_RETURN(Value, pv, runtime.EvalAt(win.args[1], rows, ordered[lo]));
  if (pv.IsNull()) {
    return Value();
  }
  double p = 0.0;
  if (pv.type == VT::kVarChar) {
    const auto parsed = ParseExactDoubleString(pv.AsStringView());
    if (!parsed) {
      return Value();
    }
    p = *parsed;
  } else if (pv.type == VT::kInt64 || pv.type == VT::kDouble ||
             pv.type == VT::kNumeric) {
    p = NumericOf(pv);
  } else {
    return InvalidArg("PERCENTILE argument must be numeric");
  }
  if (!std::isfinite(p) || p < 0.0 || p > 1.0) {
    return InvalidArg("PERCENTILE argument must be between 0 and 1");
  }
  struct Entry {
    Value value;
    optional<double> parsed;
  };
  vector<Entry> sorted;
  sorted.reserve(fv.size());
  for (Value& v : fv) {
    optional<double> parsed;
    if (v.type == VT::kVarChar) {
      parsed = ParseExactDoubleString(v.AsStringView());
    }
    if (fn == "PERCENTILE_CONT" && !v.IsNull() && v.type != VT::kInt64 &&
        v.type != VT::kDouble && v.type != VT::kNumeric && !parsed) {
      return InvalidArg("numeric value required");
    }
    sorted.push_back({std::move(v), parsed});
  }
  R::sort(sorted, [](const Entry& a, const Entry& b) {
    const Value ak = a.parsed ? Value(*a.parsed) : a.value;
    const Value bk = b.parsed ? Value(*b.parsed) : b.value;
    if (ak.IsNull() || bk.IsNull()) {
      return ak.IsNull() && !bk.IsNull();
    }
    const bool an = ak.type == VT::kDouble && std::isnan(ak.value.double_value);
    const bool bn = bk.type == VT::kDouble && std::isnan(bk.value.double_value);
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
  const auto lo_idx = static_cast<size_t>(std::floor(rank)),
             hi_idx = static_cast<size_t>(std::ceil(rank));
  auto val_at = [&](size_t idx) {
    return sorted[idx].parsed.value_or(NumericOf(sorted[idx].value));
  };
  if (lo_idx == hi_idx) {
    const Value& hit = sorted[lo_idx].value;
    if (hit.IsNull()) {
      return Value();
    }
    return (hit.type == VT::kInt64 || hit.type == VT::kDouble ||
            hit.type == VT::kNumeric)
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

StatusOr<Value> EvalElementwiseArrayWindow(const string& fn,
                                           const vector<Value>& non_null) {
  const bool is_avg = fn == "ELEMENTWISE_AVG";
  bool saw_array = false, any_pos_dbl = false;
  size_t width = 0;
  string input_elem_type;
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
  vector<Value> out;
  out.reserve(width);
  for (size_t pos = 0; pos < width; ++pos) {
    bool any_dbl = false;
    bool any_int = false;
    int64_t int_sum = 0, seen = 0;
    I128 avg_i128 = 0;
    ExactF64Sum dacc;
    for (const Value& v : non_null) {
      if (v.IsNull() || !v.IsArray() || pos >= v.ArrayElements().size() ||
          v.ArrayElements()[pos].IsNull()) {
        continue;
      }
      const Value& el = v.ArrayElements()[pos];
      ++seen;
      if (el.type == VT::kDouble) {
        any_dbl = true;
        dacc.Add(el.value.double_value);
      } else if (el.type == VT::kInt64 || el.type == VT::kDate) {
        any_int = true;
        if (is_avg) {
          avg_i128 += static_cast<I128>(el.value.int_value);
        } else if (__builtin_add_overflow(int_sum, el.value.int_value,
                                          &int_sum)) {
          if (!any_dbl) {
            return InfError("integer overflow in ELEMENTWISE_SUM");
          }
          dacc.Add(static_cast<double>(el.value.int_value));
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
        out.emplace_back(FinalizeInt128Avg(avg_i128, seen));
      } else {
        const double s = any_int ? dacc.RoundWith(static_cast<double>(avg_i128))
                                 : dacc.Round();
        out.emplace_back(s / static_cast<double>(seen));
      }
    } else if (any_dbl) {
      out.emplace_back(any_int ? dacc.RoundWith(static_cast<double>(int_sum))
                               : dacc.Round());
    } else {
      out.emplace_back(Value(int_sum));  // NOLINT(modernize-use-emplace)
    }
  }
  const string upper = AsciiToUpper(input_elem_type);
  const string etype =
      (is_avg || any_pos_dbl || upper.find("DOUBLE") != string::npos ||
       upper.find("FLOAT") != string::npos)
          ? "DOUBLE"
          : (upper.find("UINT") != string::npos ? "UINT64" : "INT64");
  return Value::Array(std::move(out), etype);
}

optional<size_t> ResolveGroupsFrameBound(const WindowFrameBound& bound,
                                         span<const size_t> ends,
                                         size_t current_group, size_t m,
                                         bool is_start, Status* err) {
  auto gfirst = [&](size_t g) { return g == 0 ? size_t{0} : ends[g - 1] + 1; };
  const size_t ngrp = ends.size();
  switch (bound.type) {
    case WFBT::kUnboundedPreceding:
      if (!is_start) {
        *err = InvalidArg("Window frame end cannot be UNBOUNDED PRECEDING");
        return std::nullopt;
      }
      return size_t{0};
    case WFBT::kUnboundedFollowing:
      if (is_start) {
        *err = InvalidArg("Window frame start cannot be UNBOUNDED FOLLOWING");
        return std::nullopt;
      }
      return m - 1;
    case WFBT::kCurrentRow:
      return is_start ? gfirst(current_group) : ends[current_group];
    case WFBT::kOffsetPreceding: {
      const size_t off = ParseGroupsOffset(bound, ngrp, err);
      if (!is_start && off > current_group) {
        return std::nullopt;
      }
      const size_t g = off > current_group ? size_t{0} : current_group - off;
      return is_start ? gfirst(g) : ends[g];
    }
    case WFBT::kOffsetFollowing: {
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

// Verify the order in the same comparison domain as the boundary search.
// ORDER BY may use a different representation for mixed numeric cells.
// A failed proof keeps the original first/last matching row semantics.
StatusOr<bool> RangeOrderMonotone(const WExpr& window,
                                  const WindowOrderValues& ov) {
  auto offset = [](const WindowFrameBound& bound) {
    return bound.type == WFBT::kOffsetPreceding ||
           bound.type == WFBT::kOffsetFollowing;
  };
  if (!window.has_frame || window.frame_unit != WFU::kRange ||
      window.order_by.size() != 1 || ov.width != 1 ||
      (!offset(window.frame_start) && !offset(window.frame_end)))
    return false;
  const bool asc = window.order_by.front().ascending;
  const bool nf = window.order_by.front().nulls_first.value_or(asc);
  const Value* previous = nullptr;
  int last_rank = -2;
  for (size_t i = 0; i < ov.row_count; ++i) {
    if ((i & 4095U) == 0) RETURN_IF_FAIL(CheckTimeout());
    const auto& key = ov[i][0];
    // NULL is outermost. NaN precedes all numbers in ascending order.
    const bool nan =
        key.type == VT::kDouble && std::isnan(key.value.double_value);
    const int rank = key.IsNull() ? (nf ? -2 : 2) : nan ? (asc ? -1 : 1) : 0;
    if (rank < last_rank) return false;
    const bool compare = last_rank == 0 && rank == 0;
    last_rank = rank;
    if (key.IsNull()) continue;
    const bool date = key.type == VT::kDate;
    if (!date && key.type != VT::kInt64 && key.type != VT::kDouble)
      return false;
    if (previous && date != (previous->type == VT::kDate)) return false;
    if (compare) {
      const auto& a = asc ? *previous : key;
      const auto& b = asc ? key : *previous;
      if (date ? a.value.int_value > b.value.int_value
               : ExtFloatOf(a) > ExtFloatOf(b))
        return false;
    }
    previous = &key;
  }
  return true;
}

optional<size_t> ResolveRangeFrameBound(
    const WindowFunctionCallExpression& window, const WindowFrameBound& bound,
    const WindowOrderValues& order_values, const vector<size_t>& peer_end,
    size_t pos, size_t m, bool is_start, bool monotone, Status* err) {
  auto first_peer = [&](size_t idx) {
    if (idx == 0 || peer_end[idx - 1] < idx) return idx;
    // Inclusive group ends are nondecreasing, even for NULL/NaN groups.
    return static_cast<size_t>(R::lower_bound(peer_end, idx) -
                               peer_end.begin());
  };
  if (bound.type == WFBT::kUnboundedPreceding) {
    return size_t{0};
  }
  if (bound.type == WFBT::kUnboundedFollowing) {
    return m - 1;
  }
  if (bound.type == WFBT::kCurrentRow) {
    return is_start ? first_peer(pos) : peer_end[pos];
  }
  const auto spec = ParseRangeBound(bound, window.order_by.size(), err);
  if (!spec) {
    return std::nullopt;
  }
  const Value& key = order_values[pos][0];
  if (key.IsNull() ||
      (key.type == VT::kDouble && std::isnan(key.value.double_value))) {
    return is_start ? first_peer(pos) : peer_end[pos];
  }
  const bool asc = window.order_by[0].ascending;
  const bool nf = window.order_by[0].nulls_first.value_or(asc);
  const bool is_prec = bound.type == WFBT::kOffsetPreceding;
  const int sign = (is_prec == asc) ? -1 : 1;
  auto find_bound = [&](auto&& pred) -> optional<size_t> {
    if (monotone) {
      // Starts skip a false prefix. Ends include the last true prefix row.
      const auto rows = std::views::iota(size_t{0}, m);
      const auto cut = R::partition_point(
          rows, [&](size_t j) { return pred(order_values[j][0]) != is_start; });
      if (is_start)
        return cut == rows.end() ? std::nullopt : optional<size_t>{*cut};
      if (cut == rows.begin()) return std::nullopt;
      return *(cut - 1);
    }
    optional<size_t> reached;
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
    return find_bound([&](const Value& c) {
      return c.IsNull() ? (is_start ? !nf : nf)
                        : ((is_start == asc) ? (c.value.int_value >= *bdays)
                                             : (c.value.int_value <= *bdays));
    });
  }
  const ExtF off = spec->numeric;
  if (key.type != VT::kInt64 && key.type != VT::kDouble) {
    *err = InvalidArg("RANGE numeric offset requires a numeric order key");
    return std::nullopt;
  }
  if (!is_start && is_prec && off == static_cast<ExtF>(0)) {
    return peer_end[pos];
  }
  const ExtF limit = sign < 0 ? ExtFloatOf(key) - off : ExtFloatOf(key) + off;
  if (platform::IsNaN(limit)) {
    *err = InvalidArg("RANGE offset arithmetic resulted in NaN");
    return std::nullopt;
  }
  return find_bound([&](const Value& c) {
    if (c.IsNull()) {
      return is_start ? !nf : nf;
    }
    if (c.type == VT::kDouble && std::isnan(c.value.double_value)) {
      return is_start ? !asc : asc;
    }
    const ExtF cv = ExtFloatOf(c);
    return (is_start == asc) ? (cv >= limit) : (cv <= limit);
  });
}

}  // namespace

// Resolves [lo, hi] (inclusive) frame bounds within the ordered partition.
StatusOr<std::pair<size_t, size_t>> WindowRuntime::ResolveFrame(
    const WindowFunctionCallExpression& window, const vector<Row>& /*rows*/,
    span<const size_t> ordered, const WindowOrderValues& order_values,
    size_t position, const vector<size_t>& peer_end,
    const vector<size_t>& group_ends, bool range_monotone) {
  const size_t m = ordered.size();
  if (!window.has_frame) {
    return std::pair<size_t, size_t>{
        0, window.order_by.empty() ? (m - 1) : peer_end[position]};
  }
  Status err = Status::kSuccess;
  optional<size_t> lo, hi;
  if (window.frame_unit == WFU::kRows) {
    auto res = [&](const WindowFrameBound& b, bool is_start) {
      const int64_t off =
          (b.type == WFBT::kOffsetPreceding || b.type == WFBT::kOffsetFollowing)
              ? ParseRowsOffset(b, &err)
              : 0;
      return ResolvePhysicalRowsBound(position, m, b.type, off, is_start);
    };
    lo = res(window.frame_start, true);
    hi = res(window.frame_end, false);
  } else if (window.frame_unit == WFU::kGroups) {
    if (window.order_by.empty()) {
      return InvalidArg("GROUPS frame requires an ORDER BY key");
    }
    vector<size_t> fallback_ends;
    const vector<size_t>* ends = &group_ends;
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
                                peer_end, position, m, true, range_monotone,
                                &err);
    hi =
        ResolveRangeFrameBound(window, window.frame_end, order_values, peer_end,
                               position, m, false, range_monotone, &err);
  }
  RETURN_IF_FAIL(err);
  return (!lo || !hi || *lo > *hi) ? std::pair<size_t, size_t>{1, 0}
                                   : std::pair<size_t, size_t>{*lo, *hi};
}

// Frame rows (positions within [lo, hi] of the ordered partition) that
// survive the frame EXCLUDE clause and the aggregate WHERE filter, in
// frame order.
StatusOr<vector<size_t>> WindowRuntime::FrameSurvivors(
    const WindowFunctionCallExpression& window, const vector<Row>& rows,
    span<const size_t> ordered, const WindowOrderValues& order_values,
    size_t current, size_t lo, size_t hi) const {
  vector<size_t> survivors;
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
    const WExpr& window, const vector<Row>& rows, span<const size_t> ordered,
    const WindowOrderValues& order_values, size_t current, size_t lo,
    size_t hi) const {
  const string& fn = window.function;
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
      vector<size_t>, survivors,
      FrameSurvivors(window, rows, ordered, order_values, current, lo, hi));
  auto eval_inner = [&](size_t p, vector<Value>& ks) -> Status {
    ks.reserve(window.inner_order_by.size());
    for (const WindowOrderTerm& term : window.inner_order_by) {
      ASSIGN_OR_RETURN(Value, k, EvalAt(term.expression, rows, ordered[p]));
      ks.push_back(std::move(k));
    }
    return Status::kSuccess;
  };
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
    for (const size_t p : survivors) {
      AggregateInput in;
      ASSIGN_OR_RETURN(Value, v, EvalAt(agg.Child(), rows, ordered[p]));
      in.value = std::move(v);
      if (agg.SecondaryArg()) {
        ASSIGN_OR_RETURN(Value, d,
                         EvalAt(agg.SecondaryArg(), rows, ordered[p]));
        in.auxiliary = std::move(d);
      }
      RETURN_IF_FAIL(eval_inner(p, in.order_keys));
      RETURN_IF_FAIL(acc.Add(std::move(in)));
    }
    return acc.TryFinish();
  }
  if (fn == "APPROX_TOP_COUNT" || fn == "APPROX_TOP_SUM") {
    const bool top_sum = fn == "APPROX_TOP_SUM";
    if (survivors.empty() || window.args.empty()) {
      return Value();
    }
    int64_t k = 1;
    if (const size_t n_arg = top_sum ? 2 : 1; window.args.size() > n_arg) {
      ASSIGN_OR_RETURN(
          int64_t, pk,
          ParsePositiveIntArg(window.args[n_arg], rows[ordered[lo]], *this,
                              true, 100000, "Null top-k count is not supported",
                              (fn + " requires an integer count").c_str(),
                              "Invalid top-k count"));
      k = pk;
    }
    const AggregateExpression agg(top_sum ? AggregationType::kApproxTopSum
                                          : AggregationType::kApproxTopCount,
                                  window.args[0]);
    AggregateAccumulator acc(&agg);
    string elem_type;
    bool floating_w = false;
    for (const size_t p : survivors) {
      ASSIGN_OR_RETURN(Value, val, EvalAt(window.args[0], rows, ordered[p]));
      if (elem_type.empty()) {
        elem_type = ElementSqlTypeOf(val);
      }
      AggregateInput in;
      in.value = std::move(val);
      if (top_sum) {
        Value w(1);
        if (window.args.size() > 1) {
          ASSIGN_OR_RETURN(Value, wv, EvalAt(window.args[1], rows, ordered[p]));
          w = std::move(wv);
        }
        if (w.IsUnsigned() && w.value.int_value < 0) {
          w = Value(
              static_cast<double>(static_cast<uint64_t>(w.value.int_value)));
        }
        floating_w |= w.type == VT::kDouble;
        in.trailing_values.push_back(std::move(w));
      }
      in.trailing_values.emplace_back(k);
      RETURN_IF_FAIL(acc.Add(std::move(in)));
    }
    ASSIGN_OR_RETURN(Value, result, acc.TryFinish());
    if (!result.IsArray()) {
      return result;
    }
    return Value::Array(
        result.ArrayElements(),
        "STRUCT<value " + (elem_type.empty() ? string("STRING") : elem_type) +
            ", " +
            (top_sum ? (floating_w ? "sum FLOAT64" : "sum INT64")
                     : "count INT64") +
            ">");
  }

  const auto row_count = static_cast<int64_t>(survivors.size());
  const bool need_keys = fn == "ARRAY_AGG" && !window.inner_order_by.empty();
  vector<Value> values;
  vector<vector<Value>> order_keys;
  if (!count_star && !window.args.empty()) {
    values.reserve(survivors.size());
    if (need_keys) {
      order_keys.reserve(survivors.size());
    }
    for (const size_t p : survivors) {
      ASSIGN_OR_RETURN(Value, v, EvalAt(window.args[0], rows, ordered[p]));
      values.push_back(std::move(v));
      if (need_keys) {
        RETURN_IF_FAIL(eval_inner(p, order_keys.emplace_back()));
      }
    }
  }
  if (window.distinct) {
    DeduplicateDistinctValues(values, &order_keys);
  }
  if (!order_keys.empty()) {
    vector<size_t> perm(values.size());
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
    vector<Value> sorted;
    sorted.reserve(values.size());
    for (const size_t i : perm) {
      sorted.push_back(std::move(values[i]));
    }
    values = std::move(sorted);
  }
  vector<Value> non_null;
  non_null.reserve(values.size());
  const bool keep_all_nn = fn == "APPROX_QUANTILES" && window.respect_nulls;
  const bool filter_nn = fn != "ARRAY_AGG" || window.ignore_nulls;
  for (Value& v : values) {
    if (keep_all_nn || (filter_nn && !v.IsNull())) {
      non_null.push_back(std::move(v));
    }
  }
  if (fn == "COUNT") {
    return Value(count_star ? row_count
                            : static_cast<int64_t>(non_null.size()));
  }
  if (fn == "APPROX_COUNT_DISTINCT") {
    vector<Value> unique = non_null;
    DeduplicateDistinctValues(unique, nullptr);
    return Value(static_cast<int64_t>(unique.size()));
  }
  if (fn == "ARRAY_CONCAT_AGG") {
    vector<Value> merged;
    string elem_type, canon_type;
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
      string at = arr.ArrayElementSqlType();
      if (at.empty()) {
        at = FirstNonNullSqlType(els, "");
      }
      if (!els.empty() && !at.empty()) {
        string ac = CanonicalWindowArrayElementType(at);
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
    ASSIGN_OR_RETURN(
        int64_t, num,
        ParsePositiveIntArg(window.args[1], rows[ordered[lo]], *this, true,
                            100000, "Null number of quantiles is not supported",
                            "APPROX_QUANTILES requires an integer count",
                            "Invalid number of quantiles"));
    R::sort(non_null, [](const Value& a, const Value& b) {
      return CompareForOrderBy(a, b) < 0;
    });
    vector<Value> q;
    q.reserve(static_cast<size_t>(num) + 1);
    for (int64_t i = 0; i <= num; ++i) {
      q.push_back(non_null[static_cast<size_t>(
          static_cast<I128>(i) * static_cast<I128>(non_null.size() - 1) /
          static_cast<I128>(num))]);
    }
    return Value::Array(std::move(q), FirstNonNullSqlType(non_null, "INT64"));
  }
  if (fn == "COUNTIF") {
    return Value(static_cast<int64_t>(R::count_if(non_null, Truthy)));
  }
  if (non_null.empty() && fn != "ARRAY_AGG") {
    return Value();
  }
  if (fn == "SUM" || fn == "AVG") {
    return ComputeWindowNumericSumOrAvg(fn, non_null);
  }
  if (fn == "MIN" || fn == "MAX") {
    const Value* best = non_null.data();
    const bool is_min = fn == "MIN";
    for (const Value& v : non_null) {
      if (v.IsArray()) {
        return InvalidArg(fn + " does not support ARRAY arguments");
      }
      if (v.type == VT::kDouble && std::isnan(v.value.double_value)) {
        return v;
      }
      ASSIGN_OR_RETURN(bool, improves, ImprovesExtreme(v, *best, is_min));
      if (improves) {
        best = &v;
      }
    }
    return *best;
  }
  if (fn == "ARRAY_AGG") {
    vector<Value> fv =
        window.ignore_nulls ? std::move(non_null) : std::move(values);
    if (window.inner_limit && fv.size() > *window.inner_limit) {
      fv.resize(*window.inner_limit);
    }
    if (fv.empty()) {
      return Value();
    }
    static const Schema kEmpty;
    auto elem_type = ArrayAggElementSqlType(
        window.args.empty() ? Expression{} : window.args[0],
        schema != nullptr ? *schema : kEmpty, fv);
    return Value::Array(std::move(fv), std::move(elem_type));
  }
  if (fn == "LOGICAL_AND" || fn == "LOGICAL_OR") {
    const bool ok = fn == "LOGICAL_AND" ? R::all_of(non_null, Truthy)
                                        : R::any_of(non_null, Truthy);
    return Value(static_cast<int64_t>(ok ? 1 : 0));
  }
  if (fn == "BIT_AND" || fn == "BIT_OR" || fn == "BIT_XOR") {
    bool is_u64 = false;
    int64_t acc = non_null[0].value.int_value;
    for (size_t i = 0; i < non_null.size(); ++i) {
      if (non_null[i].type != VT::kInt64) {
        return InvalidArg(fn + " requires an integer argument");
      }
      is_u64 |= non_null[i].IsUnsigned();
      if (i > 0) {
        const int64_t nx = non_null[i].value.int_value;
        acc = fn == "BIT_AND" ? (acc & nx)
                              : (fn == "BIT_OR" ? (acc | nx) : (acc ^ nx));
      }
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
    ExtF mean = 0, ss = 0;
    for (const Value& v : non_null) {
      if (v.type != VT::kDouble && v.type != VT::kInt64) {
        return InvalidArg(fn + " requires numeric arguments");
      }
      mean += ExtFloatOf(v);
    }
    mean /= static_cast<ExtF>(n);
    for (const Value& v : non_null) {
      const ExtF d = ExtFloatOf(v) - mean;
      ss += d * d;
    }
    const ExtF var = ss / static_cast<ExtF>(samp ? (n - 1) : n);
    return Value(static_cast<double>(
        fn.starts_with("STDDEV") ? platform::Sqrt(var) : var));
  }
  if (fn == "ANY_VALUE") {
    return non_null[0];
  }
  if (fn.starts_with("COVAR_") || fn == "CORR" || fn.starts_with("REGR_")) {
    return ComputeWindowPairAggregate(fn, window, rows, ordered, survivors,
                                      *this);
  }
  if (fn == "MODE") {
    std::unordered_map<Value, int64_t, DistinctValueHash, DistinctValueEqual>
        counts;
    counts.reserve(non_null.size());
    Value best;
    int64_t best_count = -1;
    for (const Value& v : non_null) {
      if (const int64_t s = ++counts[CanonicalDistinctValue(v)];
          s > best_count) {
        best_count = s;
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

string WindowLayoutKey(const WExpr& window) {
  string key = "P:";
  key.reserve(128);
  for (const Expression& e : window.partition_by) {
    key.append(e ? e->ToString() : "(null)").push_back('|');
  }
  key.append("O:");
  for (const WindowOrderTerm& term : window.order_by) {
    key.append(term.expression ? term.expression->ToString() : "(null)");
    key.push_back(term.ascending ? 'A' : 'D');
    key.push_back(term.nulls_first ? (*term.nulls_first ? 'F' : 'L') : 'D');
    key.push_back('|');
  }
  return key;
}

bool WindowLayoutNeedsOrderValues(const WExpr& window, bool* need_peer_end) {
  if (window.function == "ROW_NUMBER") {
    *need_peer_end = false;
    return false;
  }
  if (window.function == "RANK" || window.function == "DENSE_RANK" ||
      window.function == "PERCENT_RANK" || window.function == "CUME_DIST") {
    *need_peer_end = true;
    return true;
  }
  const bool pure_rows = window.has_frame && window.frame_unit == WFU::kRows &&
                         !window.distinct && !window.where_filter &&
                         window.inner_order_by.empty() && !window.inner_limit &&
                         window.exclusion == WFE::kNone &&
                         !window.frame_start.offset && !window.frame_end.offset;
  *need_peer_end = !pure_rows;
  return !pure_rows;
}

// A total order (including the input ordinal) gives identical peer order
// for serial sorting and for any run count. Merge adjacent runs in disjoint
// output ranges, including the last level with just one pair of runs.
template <class Less>
Status SortWindowIndices(span<size_t> order, bool split, Less less) {
  const size_t n = order.size();
  const size_t tasks = split ? RowWorkers(n) : 1;
  auto* scope = OocQueryScope::CurrentScope();
  auto* grant = scope ? scope->Grant() : nullptr;
  QueryMemoryGrant::LocalBatchCache charge(grant, 0);
  if (tasks <= 1 || !grant || grant->SpillRequested() ||
      ProcessMemoryBudget::Global().AlwaysSpillEnabled() ||
      !charge.Reserve(n * sizeof(size_t))) {
    R::sort(order, less);
    return CheckTimeout();
  }
  vector<size_t> scratch;
  try {
    scratch.resize(n);
  } catch (const std::bad_alloc&) {
    return Status::kMemoryLimitExceeded;
  }
  auto boundary = [&](size_t i) {
    return (n / tasks) * i + std::min(i, n % tasks);
  };
  RETURN_IF_FAIL(ForEachPartitionParallel(tasks, tasks, [&](size_t, size_t i) {
    R::sort(order.subspan(boundary(i), boundary(i + 1) - boundary(i)), less);
    return !TimedOut();
  }));
  span<size_t> src = order, dst = scratch;
  for (size_t width = 1; width < tasks; width *= 2) {
    RETURN_IF_FAIL(
        ForEachPartitionParallel(tasks, tasks, [&](size_t, size_t i) {
          const size_t base = i / (2 * width) * (2 * width);
          const size_t first = boundary(base),
                       mid = boundary(std::min(tasks, base + width));
          const size_t end = boundary(std::min(tasks, base + 2 * width));
          auto left = src.subspan(first, mid - first),
               right = src.subspan(mid, end - mid);
          // Number of left-run records in the first k merged outputs.
          auto cut = [&](size_t k) {
            size_t lo = k > right.size() ? k - right.size() : 0;
            size_t hi = std::min(k, left.size());
            while (lo < hi) {
              const size_t a = lo + (hi - lo) / 2;
              if (less(right[k - a - 1], left[a]))
                hi = a;
              else
                lo = a + 1;
            }
            return lo;
          };
          const size_t start = boundary(i) - first,
                       stop = boundary(i + 1) - first;
          const size_t a = cut(start), b = cut(stop);
          R::merge(left.subspan(a, b - a),
                   right.subspan(start - a, (stop - b) - (start - a)),
                   dst.data() + first + start, less);
          return !TimedOut();
        }));
    std::swap(src, dst);
  }
  if (src.data() != order.data()) R::copy(src, order.begin());
  return CheckTimeout();
}

template <class Fn>
Status SortWindowPartitions(size_t workers, size_t parts, Fn sort) {
  if (workers == 1) {
    for (size_t i = 0; i < parts; ++i) {
      RETURN_IF_FAIL(CheckTimeout());
      RETURN_IF_FAIL(sort(i));
    }
    return Status::kSuccess;
  }
  // An existing partition worker sorts locally, without nested dispatch.
  Status error = Status::kSuccess;
  std::mutex error_mutex;
  RETURN_IF_FAIL(
      ForEachPartitionParallel(workers, parts, [&](size_t, size_t i) {
        if (auto status = sort(i); !status.ok()) {
          std::lock_guard lock(error_mutex);
          if (error.ok()) error = std::move(status);
        }
        return true;
      }));
  return error;
}

template <bool kHasNull>
Status SortEncodedNumericPartition(WLayout& layout, WPart& part,
                                   vector<Row>& rows,
                                   const vector<uint64_t>& keys,
                                   const vector<uint8_t>& nulls, size_t slot,
                                   bool asc, bool nf, bool need_ov,
                                   bool need_peer, bool split) {
  span<size_t> ordered = layout.MutableOrdered(part);
  const size_t n = ordered.size();
  if (n <= 1) {
    if (need_ov && n == 1) {
      part.order_values = WindowOrderValues(rows, ordered, slot);
    }
    if (need_peer && n == 1) {
      part.peer_end.assign(1, 0);
    }
    return Status::kSuccess;
  }
  auto same_rank = [&](size_t a, size_t b) {
    if constexpr (kHasNull) {
      if (nulls[a] != nulls[b]) return false;
    }
    return keys[a] == keys[b];
  };
  RETURN_IF_FAIL(SortWindowIndices(ordered, split, [&](size_t a, size_t b) {
    if constexpr (kHasNull) {
      if (nulls[a] != nulls[b]) return (nulls[a] != 0) == nf;
    }
    if (keys[a] == keys[b]) return a < b;
    return asc ? keys[a] < keys[b] : keys[a] > keys[b];
  }));
  if (need_ov) {
    part.order_values = WindowOrderValues(rows, ordered, slot);
  }
  if (need_peer) {
    part.peer_end.resize(ordered.size());
    for (size_t first = 0, sz = ordered.size(); first < sz;) {
      size_t end = first + 1;
      while (end < sz && same_rank(ordered[end], ordered[first])) {
        ++end;
      }
      std::fill(part.peer_end.begin() + static_cast<std::ptrdiff_t>(first),
                part.peer_end.begin() + static_cast<std::ptrdiff_t>(end),
                end - 1);
      first = end;
    }
  }
  return Status::kSuccess;
}

void ComputePartitionPeerEnd(WPart& partition, size_t m) {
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

optional<size_t> ResolveSimpleColOffset(const Schema& schema,
                                        const Expression& expr) {
  if (!expr || expr->Type() != TypeTag::kColumnValue) {
    return std::nullopt;
  }
  const auto& name = expr->AsColumnValue().GetColumnName();
  if (name.name.find('.') != string::npos ||
      name.schema.find('.') != string::npos) {
    return std::nullopt;
  }
  auto offset = LocalColumnOffset(schema, name);
  return (offset && schema.GetColumn(*offset).Name().name == name.name)
             ? offset
             : std::nullopt;
}

bool IsSignedIntOrDate(const Column& col) {
  return !col.IsUnsigned() &&
         (col.Type() == VT::kInt64 || col.Type() == VT::kDate ||
          col.Type() == VT::kTime);
}

bool IsDirectOrderValueType(ValueType vt) {
  return vt == VT::kNull || vt == VT::kInt64 || vt == VT::kDate ||
         vt == VT::kDouble || vt == VT::kTime || vt == VT::kTimestamp ||
         vt == VT::kDatetime || vt == VT::kInterval;
}

struct WindowLayoutProof {
  vector<optional<size_t>> partition_offsets, order_offsets;
  vector<size_t> direct_partition_columns;
  vector<Collation> partition_collations;
  bool integer_partition{false}, use_dense_partition{false},
      direct_partition{false}, direct_order{false}, integer_order{false},
      double_order{false};
  size_t integer_column{0};
  int64_t dense_partition_lo{0}, partition_max{0};
  optional<size_t> integer_order_slot;
};

StatusOr<WindowLayoutProof> AnalyzeWindowLayout(const WExpr& window,
                                                const vector<Row>& rows,
                                                const Schema& schema,
                                                bool uniform_cell_types) {
  WindowLayoutProof p;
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
  bool prove_do = !window.order_by.empty();
  for (const auto& term : window.order_by) {
    const auto off = ResolveSimpleColOffset(schema, term.expression);
    p.order_offsets.push_back(off);
    prove_do &= off.has_value();
  }
  const auto single_part = p.partition_offsets.size() == 1
                               ? p.partition_offsets.front()
                               : std::nullopt;
  p.integer_column = single_part.value_or(0);
  const VT part_type =
      single_part ? schema.GetColumn(p.integer_column).Type() : VT::kNull;
  bool prove_ip =
      single_part && IsSignedIntOrDate(schema.GetColumn(p.integer_column));
  p.integer_order_slot = prove_do && p.order_offsets.size() == 1
                             ? p.order_offsets.front()
                             : std::nullopt;
  const VT ord_type = p.integer_order_slot
                          ? schema.GetColumn(*p.integer_order_slot).Type()
                          : VT::kNull;
  bool prove_io = p.integer_order_slot &&
                  IsSignedIntOrDate(schema.GetColumn(*p.integer_order_slot));
  bool prove_dbl = p.integer_order_slot.has_value();
  if ((prove_io || prove_dbl || prove_do) && uniform_cell_types) {
    prove_do = R::all_of(p.order_offsets, [&](const auto& o) {
      return o && IsDirectOrderValueType(schema.GetColumn(*o).Type());
    });
    if (p.integer_order_slot) {
      const auto& col = schema.GetColumn(*p.integer_order_slot);
      prove_io = prove_do && IsSignedIntOrDate(col);
      prove_dbl = prove_do && !prove_io &&
                  (col.Type() == VT::kDouble || col.Type() == VT::kNull);
    }
  }
  const bool scan_ord = !uniform_cell_types && prove_do;
  int64_t pmin = 0, pmax = 0;
  bool saw_part = false;
  if (prove_ip || scan_ord) {
    struct State {
      bool ip{false}, do_{false}, io{false}, dbl{false}, saw{false};
      int64_t lo{kMaxI64}, hi{kMinI64};
    };
    auto prove_range = [&](size_t begin, size_t end) {
      State s{.ip = prove_ip,
              .do_ = scan_ord,
              .io = scan_ord && prove_io,
              .dbl = scan_ord && prove_dbl};
      for (size_t idx = begin; idx < end && (s.ip || s.do_ || s.io || s.dbl);
           ++idx) {
        const Row& row = rows[idx];
        if (s.ip) {
          if (const Value& v = row[p.integer_column]; !v.IsNull()) {
            if (!uniform_cell_types &&
                (v.type != part_type || v.IsUnsigned())) {
              s.ip = false;
            } else {
              s.lo =
                  s.saw ? std::min(s.lo, v.value.int_value) : v.value.int_value;
              s.hi =
                  s.saw ? std::max(s.hi, v.value.int_value) : v.value.int_value;
              s.saw = true;
            }
          }
        }
        if (s.do_ && !R::all_of(p.order_offsets, [&](const auto& o) {
              return IsDirectOrderValueType(row[*o].type);
            })) {
          s.do_ = s.io = s.dbl = false;
        }
        if (s.io) {
          const Value& v = row[*p.integer_order_slot];
          s.io = v.IsNull() || (v.type == ord_type && !v.IsUnsigned());
        }
        if (s.dbl) {
          const Value& v = row[*p.integer_order_slot];
          s.dbl = v.IsNull() || v.type == VT::kDouble;
        }
      }
      return s;
    };
    const size_t workers = RowWorkers(rows.size());
    vector<State> states(workers);
    if (workers > 1) {
      RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t w) {
        states[w] = prove_range((rows.size() * w) / workers,
                                (rows.size() * (w + 1)) / workers);
      }));
    } else {
      states[0] = prove_range(0, rows.size());
    }
    for (const State& s : states) {
      prove_ip &= s.ip;
      if (scan_ord) {
        prove_do &= s.do_;
        prove_io &= s.io;
        prove_dbl &= s.dbl;
      }
      if (s.saw) {
        pmin = saw_part ? std::min(pmin, s.lo) : s.lo;
        pmax = saw_part ? std::max(pmax, s.hi) : s.hi;
        saw_part = true;
      }
    }
  }
  p.integer_partition = prove_ip;
  p.dense_partition_lo = pmin;
  p.partition_max = pmax;
  if (p.integer_partition && saw_part && pmax >= pmin) {
    const uint64_t span = U64(pmax) - U64(pmin);
    p.use_dense_partition =
        span <= 1000000 &&
        (rows.empty() || span <= rows.size() * 4 || span <= 65536);
  }
  p.direct_order = prove_do;
  p.integer_order = prove_io && p.direct_order;
  p.double_order = prove_dbl && p.direct_order && !p.integer_order;
  return p;
}

template <typename TouchNewFn>
uint32_t AssignIntegerPartitionSlot(const Row& row, const WindowLayoutProof& p,
                                    uint32_t& null_slot,
                                    vector<uint32_t>& dense_slots,
                                    FlatIntKeyMap<uint32_t>& int_map,
                                    size_t dense_shift, TouchNewFn&& touch) {
  const Value& v = row[p.integer_column];
  if (v.IsNull()) {
    return null_slot != UINT32_MAX ? null_slot : (null_slot = touch());
  }
  if (p.use_dense_partition) {
    const auto idx = static_cast<size_t>(
        (U64(v.value.int_value) - U64(p.dense_partition_lo)) >> dense_shift);
    uint32_t& slot = dense_slots[idx];
    return slot != UINT32_MAX ? slot : (slot = touch());
  }
  bool ins = false;
  auto* slot = int_map.TryEmplace(v.value.int_value, &ins);
  if (ins) {
    *slot = touch();
  }
  return *slot;
}

template <typename HashDirect, typename EqDirect>
Status RunParallelBucketPartition(const vector<Row>& rows,
                                  const WindowLayoutProof& p, size_t workers,
                                  const HashDirect& hash_direct,
                                  const EqDirect& eq_direct, WLayout& layout) {
  constexpr size_t kBuckets = 64;
  vector<std::array<vector<size_t>, kBuckets>> worker_buckets(workers);
  const size_t approx =
      std::max<size_t>(4, ((rows.size() / workers) / kBuckets) + 4);
  for (auto& buckets : worker_buckets) {
    for (auto& vec : buckets) {
      vec.reserve(approx);
    }
  }
  RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t w) {
    const size_t begin = (rows.size() * w) / workers;
    const size_t end = (rows.size() * (w + 1)) / workers;
    for (size_t i = begin; i < end; ++i) {
      size_t b = 0;
      if (p.integer_partition) {
        if (const Value& v = rows[i][p.integer_column]; !v.IsNull()) {
          const uint64_t uv = U64(v.value.int_value);
          b = p.use_dense_partition
                  ? static_cast<size_t>((uv - U64(p.dense_partition_lo)) &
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
    for (size_t tw = 0; tw < workers; ++tw) {
      total_flat += worker_buckets[tw][b].size();
    }
  }
  layout.flat_ordered.resize(total_flat);

  std::array<vector<WPart>, kBuckets> bucket_parts;
  struct LocalGrp {
    size_t count{0}, cursor{0}, first_row{0};
  };
  const size_t dense_slots =
      p.use_dense_partition
          ? static_cast<size_t>(
                (U64(p.partition_max) - U64(p.dense_partition_lo)) >> 6) +
                1
          : 0;
  RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t w) {
    vector<LocalGrp> lgroups;
    vector<uint32_t> elem_group, slot_of(dense_slots, UINT32_MAX);
    FlatIntKeyMap<uint32_t> local_int;
    std::unordered_map<size_t, uint32_t, HashDirect, EqDirect> local_direct(
        0, hash_direct, eq_direct);
    for (size_t b = w; b < kBuckets; b += workers) {
      size_t total_b = 0;
      for (size_t tw = 0; tw < workers; ++tw) {
        total_b += worker_buckets[tw][b].size();
      }
      if (total_b == 0) {
        continue;
      }
      lgroups.clear();
      elem_group.clear();
      elem_group.reserve(total_b);
      R::fill(slot_of, UINT32_MAX);
      local_int.Clear();
      local_direct.clear();
      uint32_t null_slot = UINT32_MAX;
      for (size_t tw = 0; tw < workers; ++tw) {
        for (size_t i : worker_buckets[tw][b]) {
          uint32_t g = 0;
          if (p.integer_partition) {
            g = AssignIntegerPartitionSlot(
                rows[i], p, null_slot, slot_of, local_int, 6, [&]() {
                  const auto s = static_cast<uint32_t>(lgroups.size());
                  lgroups.push_back({0, 0, i});
                  return s;
                });
          } else {
            const auto [entry, ins] = local_direct.try_emplace(
                i, static_cast<uint32_t>(lgroups.size()));
            if (ins) {
              lgroups.push_back({0, 0, i});
            }
            g = entry->second;
          }
          ++lgroups[g].count;
          elem_group.push_back(g);
        }
      }
      auto& out = bucket_parts[b];
      out.reserve(lgroups.size());
      size_t pos = bucket_base[b];
      for (auto& grp : lgroups) {
        WPart part;
        part.flat_begin = pos;
        part.flat_end = pos + grp.count;
        part.first_row = grp.first_row;
        out.push_back(std::move(part));
        grp.cursor = pos;
        pos += grp.count;
      }
      size_t e = 0;
      for (size_t tw = 0; tw < workers; ++tw) {
        for (size_t i : worker_buckets[tw][b]) {
          layout.flat_ordered[lgroups[elem_group[e++]].cursor++] = i;
        }
        vector<size_t>().swap(worker_buckets[tw][b]);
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
    R::sort(layout.partitions, [](const WPart& a, const WPart& b) {
      return a.first_row < b.first_row;
    });
  }
  return Status::kSuccess;
}

Status PartitionWindowRows(const WExpr& window, const vector<Row>& rows,
                           const WindowRuntime& runtime,
                           const WindowLayoutProof& p, WLayout& layout) {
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
      const Value &va = rows[a][col_idx], &vb = rows[b][col_idx];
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
      (p.integer_partition || p.direct_partition) ? RowWorkers(rows.size()) : 1;
  if (part_workers > 1) {
    return RunParallelBucketPartition(rows, p, part_workers, hash_direct,
                                      eq_direct, layout);
  }

  std::unordered_map<vector<Value>, size_t, PartitionKeyHash, PartitionKeyEq>
      groups;
  std::unordered_map<size_t, size_t, decltype(hash_direct), decltype(eq_direct)>
      direct_groups(0, hash_direct, eq_direct);
  FlatIntKeyMap<uint32_t> integer_groups;
  uint32_t null_part = UINT32_MAX;
  const uint64_t dense_span =
      p.use_dense_partition ? (U64(p.partition_max) - U64(p.dense_partition_lo))
                            : 0;
  vector<uint32_t> dense_part(
      p.use_dense_partition ? static_cast<size_t>(dense_span) + 1 : 0,
      UINT32_MAX);
  for (size_t i = 0; i < rows.size(); ++i) {
    size_t group = 0;
    if (p.integer_partition) {
      group = AssignIntegerPartitionSlot(
          rows[i], p, null_part, dense_part, integer_groups, 0, [&]() {
            const auto s = static_cast<uint32_t>(layout.partitions.size());
            layout.partitions.emplace_back();
            return s;
          });
    } else if (p.direct_partition) {
      const auto [entry, ins] =
          direct_groups.try_emplace(i, layout.partitions.size());
      if (ins) {
        layout.partitions.emplace_back();
      }
      group = entry->second;
    } else {
      vector<Value> keys;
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

StatusOr<bool> TrySortNumericEncodedOrder(const WExpr& window,
                                          vector<Row>& rows,
                                          const WindowLayoutProof& p,
                                          bool need_ov, bool need_peer,
                                          WLayout& layout) {
  if ((!p.integer_order && !p.double_order) ||
      rows.size() > SIZE_MAX / (sizeof(uint64_t) + sizeof(uint8_t))) {
    return false;
  }
  auto charge =
      TryReserveQueryMemory(rows.size() * (sizeof(uint64_t) + sizeof(uint8_t)));
  if (!charge) {
    return false;
  }
  vector<uint64_t> num_keys(rows.size());
  vector<uint8_t> num_nulls(rows.size());
  constexpr uint64_t kSign = uint64_t{1} << 63;
  const size_t enc_workers = RowWorkers(rows.size());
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
  std::atomic<bool> has_null{false};
  if (enc_workers > 1) {
    RETURN_IF_FAIL(RunParallelTasks(enc_workers, [&](size_t w) {
      bool hn = false;
      encode_range((rows.size() * w) / enc_workers,
                   (rows.size() * (w + 1)) / enc_workers, &hn);
      if (hn) {
        has_null.store(true, kRelaxed);
      }
    }));
  } else {
    bool hn = false;
    encode_range(0, rows.size(), &hn);
    has_null.store(hn, kRelaxed);
  }
  const bool asc = window.order_by[0].ascending;
  const bool nf = window.order_by[0].nulls_first.value_or(asc);
  const size_t workers =
      ParallelPartitionWorkers(rows.size(), layout.partitions.size());
  auto sorter = has_null.load(kRelaxed) ? &SortEncodedNumericPartition<true>
                                        : &SortEncodedNumericPartition<false>;
  RETURN_IF_FAIL(SortWindowPartitions(
      workers, layout.partitions.size(), [&](size_t part_i) {
        return sorter(layout, layout.partitions[part_i], rows, num_keys,
                      num_nulls, *p.integer_order_slot, asc, nf, need_ov,
                      need_peer, workers == 1);
      }));
  return true;
}

void FillPartitionOrderValues(const WExpr& window, const vector<Row>& rows,
                              span<const size_t> ordered,
                              const vector<optional<size_t>>& offsets,
                              WPart& part) {
  part.order_values = WindowOrderValues(ordered.size(), window.order_by.size());
  for (size_t k = 0; k < ordered.size(); ++k) {
    auto values = part.order_values[k];
    for (size_t t = 0; t < window.order_by.size(); ++t) {
      values[t] = ApplyKeyCollation(
          rows[ordered[k]][offsets[t].value_or(0)],
          CollationOfExpression(window.order_by[t].expression));
    }
  }
}

StatusOr<WLayout> BuildWindowOrderLayout(const WExpr& window, vector<Row>& rows,
                                         const WindowRuntime& runtime,
                                         bool need_order_values,
                                         bool need_peer_end) {
  double* layout_ms =
      runtime.context.execution_runtime() != nullptr
          ? &runtime.context.execution_runtime()->window_layout_ms
          : nullptr;
  PhaseTimer layout_timer(layout_ms);
  WLayout layout;
  ASSIGN_OR_RETURN(WindowLayoutProof, p,
                   AnalyzeWindowLayout(window, rows, *runtime.schema,
                                       runtime.uniform_cell_types));

  const auto part_started = std::chrono::steady_clock::now();
  RETURN_IF_FAIL(PartitionWindowRows(window, rows, runtime, p, layout));
  if (platform::EnvTruthy("TINYLAMB_GROUP_PHASES") && rows.size() >= 100000) {
    const double ms = std::chrono::duration<double, std::milli>(
                          std::chrono::steady_clock::now() - part_started)
                          .count();
    std::cerr << "[window] partition rows=" << rows.size()
              << " parts=" << layout.partitions.size() << " ms=" << ms << "\n";
  }

  ASSIGN_OR_RETURN(
      bool, encoded_done,
      TrySortNumericEncodedOrder(window, rows, p, need_order_values,
                                 need_peer_end, layout));
  if (encoded_done) {
    return layout;
  }

  auto finish_peers = [&](WPart& part, size_t m, bool built_ov) {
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
    RETURN_IF_FAIL(SortWindowPartitions(
        workers, layout.partitions.size(), [&](size_t part_i) -> Status {
          auto& part = layout.partitions[part_i];
          span<size_t> ordered = layout.MutableOrdered(part);
          if (p.direct_order) {
            RETURN_IF_FAIL(SortWindowIndices(
                ordered, workers == 1, [&](size_t a, size_t b) {
                  for (size_t t = 0; t < p.order_offsets.size(); ++t) {
                    const auto &lhs = rows[a][*p.order_offsets[t]],
                               &rhs = rows[b][*p.order_offsets[t]];
                    if (!ValuesEqual(lhs, rhs)) {
                      return WindowOrderLess(lhs, rhs, window.order_by[t]);
                    }
                  }
                  return a < b;
                }));
          }
          const bool build_ov =
              need_order_values || (need_peer_end && !window.order_by.empty());
          if (build_ov) {
            if (p.integer_order || p.double_order) {
              part.order_values =
                  WindowOrderValues(rows, ordered, *p.integer_order_slot);
            } else {
              FillPartitionOrderValues(window, rows, ordered, p.order_offsets,
                                       part);
            }
          }
          finish_peers(part, ordered.size(), build_ov);
          return Status::kSuccess;
        }));
    return layout;
  }

  vector<SortKeyOrder> order_domains;
  order_domains.reserve(window.order_by.size());
  for (const auto& term : window.order_by) {
    order_domains.emplace_back(term.ascending, std::nullopt,
                               CollationOfExpression(term.expression));
  }
  for (WPart& part : layout.partitions) {
    RETURN_IF_FAIL(CheckTimeout());
    span<size_t> ordered = layout.MutableOrdered(part);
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
          ASSIGN_OR_RETURN(Value, ev,
                           runtime.EvalAt(term.expression, rows, ordered[k]));
          key = std::move(ev);
        }
        RETURN_IF_FAIL(order_domains[t].Observe(key));
        values[t] =
            ApplyKeyCollation(key, CollationOfExpression(term.expression));
      }
    }
    vector<size_t> pos(ordered.size());
    std::iota(pos.begin(), pos.end(), 0);
    RETURN_IF_FAIL(SortWindowIndices(pos, true, [&](size_t a, size_t b) {
      for (size_t t = 0; t < window.order_by.size(); ++t) {
        if (!ValuesEqual(part.order_values[a][t], part.order_values[b][t])) {
          const auto& x = part.order_values[a][t];
          const auto& y = part.order_values[b][t];
          if (WindowOrderLess(x, y, window.order_by[t])) return true;
          if (WindowOrderLess(y, x, window.order_by[t])) return false;
          return a < b;
        }
      }
      return a < b;
    }));
    vector<size_t> sorted_members(ordered.size());
    WindowOrderValues sorted_values(ordered.size(), window.order_by.size());
    for (size_t k = 0; k < pos.size(); ++k) {
      sorted_members[k] = ordered[pos[k]];
      R::move(part.order_values[pos[k]], sorted_values[k].begin());
    }
    R::copy(sorted_members, ordered.begin());
    part.order_values = std::move(sorted_values);
    finish_peers(part, ordered.size(), /*built_ov=*/true);
  }
  return layout;
}

bool IsPlainPrefixOp(std::string_view fn) {
  return fn == "SUM" || fn == "AVG" || fn == "MIN" || fn == "MAX" ||
         fn == "COUNT";
}

bool HasNoInnerModifiers(const WExpr& w) {
  return !w.where_filter && w.inner_order_by.empty() && !w.inner_limit;
}

bool IsPlainWindowMeta(const WExpr& w) {
  return HasNoInnerModifiers(w) && !w.distinct && w.exclusion == WFE::kNone;
}

bool HasPrefixWindowShape(const WExpr& w) {
  if (!IsPlainWindowMeta(w) ||
      (w.frame_unit == WFU::kGroups && w.order_by.empty())) {
    return false;
  }
  return (!w.has_frame && w.order_by.empty()) || !w.has_frame ||
         (w.frame_start.type == WFBT::kUnboundedPreceding &&
          w.frame_end.type == WFBT::kCurrentRow && !w.frame_start.offset &&
          !w.frame_end.offset);
}

bool IsPrefixWindowEligible(const WExpr& w, const Schema& schema,
                            optional<size_t>* slot_out) {
  if (!IsPlainPrefixOp(w.function) || !HasPrefixWindowShape(w) ||
      w.args.size() != 1 || !w.args[0] ||
      w.args[0]->Type() != TypeTag::kColumnValue) {
    return false;
  }
  *slot_out =
      LocalColumnOffset(schema, w.args[0]->AsColumnValue().GetColumnName());
  return slot_out->has_value();
}

PrefixFrameMode ClassifyPrefixFrame(const WExpr& w) {
  if (!w.has_frame && w.order_by.empty()) {
    return PrefixFrameMode::kWholePartition;
  }
  return (w.has_frame && w.frame_unit == WFU::kRows) ? PrefixFrameMode::kRows
                                                     : PrefixFrameMode::kPeer;
}

PrefixOp ClassifyPrefixOp(const string& fn) {
  if (fn == "COUNT") {
    return PrefixOp::kCount;
  }
  if (fn == "SUM") {
    return PrefixOp::kSum;
  }
  if (fn == "AVG") {
    return PrefixOp::kAvg;
  }
  return fn == "MIN" ? PrefixOp::kMin : PrefixOp::kMax;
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

bool ParseSlidingRowsBounds(const WindowFunctionCallExpression& window,
                            int64_t* start_off, int64_t* end_off) {
  auto parse_side = [&](const WindowFrameBound& bound, int64_t* out) {
    if (bound.type == WFBT::kUnboundedPreceding ||
        bound.type == WFBT::kUnboundedFollowing ||
        bound.type == WFBT::kCurrentRow) {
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
StatusOr<bool> RunPrefixFrameLoop(span<const size_t> ordered,
                                  const vector<size_t>& peer_end,
                                  PrefixFrameMode mode, AdvanceFn&& advance,
                                  ResultFn&& result, EmitFn&& emit) {
  const size_t m = ordered.size();
  switch (mode) {
    case PrefixFrameMode::kWholePartition:
      for (size_t k = 0; k < m; ++k) {
        if (!advance(ordered[k])) {
          return false;
        }
      }
      {
        ASSIGN_OR_RETURN(Value, total, result());
        for (size_t k = 0; k < m; ++k) {
          emit(ordered[k], Value(total));
        }
      }
      return true;
    case PrefixFrameMode::kRows:
      for (size_t k = 0; k < m; ++k) {
        if (!advance(ordered[k])) {
          return false;
        }
        ASSIGN_OR_RETURN(Value, value, result());
        emit(ordered[k], std::move(value));
      }
      return true;
    case PrefixFrameMode::kPeer: {
      size_t consumed = 0;
      for (size_t k = 0; k < m;) {
        const size_t end = peer_end[k];
        while (consumed <= end) {
          if (!advance(ordered[consumed])) {
            return false;
          }
          ++consumed;
        }
        ASSIGN_OR_RETURN(Value, val, result());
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

template <typename ValueT, PrefixOp kOp, bool kUniform, typename EmitFn>
StatusOr<bool> ComputeTypedScalarPrefix(const vector<Row>& rows, size_t slot,
                                        span<const size_t> ordered,
                                        const vector<size_t>& peer_end,
                                        PrefixFrameMode mode, EmitFn&& emit) {
  constexpr bool kIsDbl = std::is_same_v<ValueT, double>;
  constexpr VT kExp = kIsDbl ? VT::kDouble : VT::kInt64;
  constexpr bool kSumAvg = kOp == PrefixOp::kSum || kOp == PrefixOp::kAvg;
  ExactF64Sum dsum;
  int64_t count = 0;
  I128 isum = 0;
  ValueT best{};
  bool has_best = false, best_nan = false;
  auto adv = [&](size_t row_idx) {
    const Value& v = rows[row_idx][slot];
    if (v.IsNull()) {
      return true;
    }
    if constexpr (!kUniform) {
      if (v.type != kExp || ((kSumAvg || !kIsDbl) && v.IsUnsigned())) {
        return false;
      }
    }
    if constexpr (kSumAvg) {
      if constexpr (kIsDbl) {
        dsum.Add(v.value.double_value);
      } else {
        isum += v.value.int_value;
      }
      ++count;
    } else if constexpr (kIsDbl) {
      UpdateDoubleExtreme(kOp == PrefixOp::kMin, has_best, best_nan, best,
                          v.value.double_value);
    } else if (const int64_t cur = v.value.int_value;
               !has_best ||
               (kOp == PrefixOp::kMin ? (cur < best) : (cur > best))) {
      has_best = true;
      best = cur;
    }
    return true;
  };
  auto res = [&]() -> StatusOr<Value> {
    if constexpr (!kSumAvg) {
      return has_best ? Value(best) : Value();
    } else if (count == 0) {
      return Value();
    } else if constexpr (kIsDbl) {
      return Value(kOp == PrefixOp::kAvg
                       ? dsum.Round() / static_cast<double>(count)
                       : dsum.Round());
    } else {
      if constexpr (kOp == PrefixOp::kAvg)
        return Value(FinalizeInt128Avg(isum, count));
      return FinalizeInt64Sum(isum);
    }
  };
  return RunPrefixFrameLoop(ordered, peer_end, mode, adv, res, emit);
}

template <PrefixOp kOp, bool kUniform, typename EmitFn>
StatusOr<bool> ComputeNumericPrefix(const vector<Row>& rows, size_t slot,
                                    span<const size_t> ordered,
                                    const vector<size_t>& peer_end,
                                    PrefixFrameMode mode, EmitFn&& emit) {
  constexpr bool kSumAvg = kOp == PrefixOp::kSum || kOp == PrefixOp::kAvg;
  constexpr bool kIsMin = kOp == PrefixOp::kMin;
  Numeric128 acc = Numeric128::Zero(0);
  int64_t count = 0;
  bool has_best = false;
  size_t steps = 0;
  Status err = Status::kSuccess;
  auto adv = [&](size_t row_idx) {
    if (!err.ok()) {
      return true;
    }
    if ((steps++ & 4095U) == 0) {
      if (const Status st = CheckTimeout(); !st.ok()) {
        err = st;
        return true;
      }
    }
    const Value& v = rows[row_idx][slot];
    if (v.IsNull()) {
      return true;
    }
    if constexpr (!kUniform) {
      if (v.type != VT::kNumeric) {
        return false;
      }
    }
    const Numeric128& nv = v.value.numeric_value;
    if constexpr (kSumAvg) {
      if (count == 0) {
        acc = nv;
      } else {
        auto next = AddNumericFast(acc, nv);
        if (!next.HasValue()) {
          err = next.GetStatus();
          return true;
        }
        acc = next.Value();
      }
      ++count;
    } else if (!has_best || (kIsMin ? (CompareNumericFast(nv, acc) < 0)
                                    : (CompareNumericFast(nv, acc) > 0))) {
      has_best = true;
      acc = nv;
    }
    return true;
  };
  auto res = [&]() -> StatusOr<Value> {
    if (!err.ok()) {
      return err;
    }
    if constexpr (!kSumAvg) {
      return has_best ? Value::Numeric(acc) : Value();
    } else if (count == 0) {
      return Value();
    } else if constexpr (kOp == PrefixOp::kSum) {
      return Value::Numeric(acc);
    } else {
      ASSIGN_OR_RETURN(
          Numeric128, avg,
          Numeric128::Divide(acc, Numeric128::FromInt64(count, 0)));
      return Value::Numeric(avg);
    }
  };
  return RunPrefixFrameLoop(ordered, peer_end, mode, adv, res, emit);
}

template <typename EmitFn>
StatusOr<bool> TryComputeColumnPrefixImpl(
    const WExpr& window, const vector<Row>& rows, size_t slot,
    span<const size_t> ordered, const vector<size_t>& peer_end,
    const Schema& schema, bool uniform_cell_types, EmitFn&& emit) {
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
        [&](size_t r) {
          count += !rows[r][slot].IsNull();
          return true;
        },
        [&]() { return Value(count); }, emit);
  }
  const Column& col = schema.GetColumn(slot);
  VT col_type = col.Type();
  const bool numeric = op == PrefixOp::kSum || op == PrefixOp::kAvg;
  if (numeric && col_type == VT::kNull) {
    for (size_t k = 0; k < m; ++k) {
      if (const Value& v = rows[ordered[k]][slot]; !v.IsNull()) {
        if (v.IsUnsigned() || (v.type != VT::kInt64 && v.type != VT::kDouble &&
                               v.type != VT::kNumeric)) {
          return false;
        }
        col_type = v.type;
        break;
      }
    }
    if (col_type == VT::kNull) {
      for (size_t k = 0; k < m; ++k) {
        emit(ordered[k], Value());
      }
      return true;
    }
  }
  auto dispatch = [&]<typename ValueT>(bool uni) -> StatusOr<bool> {
    auto call = [&]<PrefixOp kOp>() {
      return uni ? ComputeTypedScalarPrefix<ValueT, kOp, true>(
                       rows, slot, ordered, peer_end, mode, emit)
                 : ComputeTypedScalarPrefix<ValueT, kOp, false>(
                       rows, slot, ordered, peer_end, mode, emit);
    };
    switch (op) {
      case PrefixOp::kSum:
        return call.template operator()<PrefixOp::kSum>();
      case PrefixOp::kAvg:
        return call.template operator()<PrefixOp::kAvg>();
      case PrefixOp::kMin:
        return call.template operator()<PrefixOp::kMin>();
      case PrefixOp::kMax:
        return call.template operator()<PrefixOp::kMax>();
      default:
        return false;
    }
  };
  if (!col.IsUnsigned() &&
      (col_type == VT::kDouble || col_type == VT::kInt64)) {
    const bool uni = uniform_cell_types && col.Type() != VT::kNull;
    return col_type == VT::kDouble ? dispatch.template operator()<double>(uni)
                                   : dispatch.template operator()<int64_t>(uni);
  }
  if (col_type == VT::kNumeric) {
    const bool uni = uniform_cell_types && col.Type() != VT::kNull;
    auto call = [&]<PrefixOp kOp>() {
      return uni ? ComputeNumericPrefix<kOp, true>(rows, slot, ordered,
                                                   peer_end, mode, emit)
                 : ComputeNumericPrefix<kOp, false>(rows, slot, ordered,
                                                    peer_end, mode, emit);
    };
    switch (op) {
      case PrefixOp::kSum:
        return call.template operator()<PrefixOp::kSum>();
      case PrefixOp::kAvg:
        return call.template operator()<PrefixOp::kAvg>();
      case PrefixOp::kMin:
        return call.template operator()<PrefixOp::kMin>();
      case PrefixOp::kMax:
        return call.template operator()<PrefixOp::kMax>();
      default:
        return false;
    }
  }
  if (numeric) {
    return false;
  }
  const bool is_min = op == PrefixOp::kMin;
  VT seen_type = VT::kNull;
  bool has_best_dbl = false, best_dbl_nan = false;
  double best_dbl = 0.0;
  Value best;
  auto advance = [&](size_t r) {
    const Value& v = rows[r][slot];
    if (v.IsNull()) {
      return true;
    }
    if ((v.type != VT::kInt64 && v.type != VT::kDouble && v.type != VT::kDate &&
         v.type != VT::kVarChar && v.type != VT::kTime &&
         v.type != VT::kTimestamp && v.type != VT::kDatetime &&
         v.type != VT::kInterval && v.type != VT::kNumeric) ||
        (seen_type != VT::kNull && seen_type != v.type)) {
      return false;
    }
    seen_type = v.type;
    if (seen_type == VT::kDouble) {
      UpdateDoubleExtreme(is_min, has_best_dbl, best_dbl_nan, best_dbl,
                          v.value.double_value);
    } else if (seen_type == VT::kNumeric) {
      if (best.IsNull() ||
          (is_min ? (CompareNumericFast(v.value.numeric_value,
                                        best.value.numeric_value) < 0)
                  : (CompareNumericFast(v.value.numeric_value,
                                        best.value.numeric_value) > 0))) {
        best = v;
      }
    } else if (best.IsNull() ||
               (((seen_type == VT::kInt64 || seen_type == VT::kDate ||
                  seen_type == VT::kTime) &&
                 !v.IsUnsigned() && !best.IsUnsigned())
                    ? (is_min ? (v.value.int_value < best.value.int_value)
                              : (v.value.int_value > best.value.int_value))
                    : (is_min ? ValueLess(v, best, true)
                              : ValueLess(best, v, true)))) {
      best = v;
    }
    return true;
  };
  return RunPrefixFrameLoop(
      ordered, peer_end, mode, advance,
      [&]() { return has_best_dbl ? Value(best_dbl) : Value(best); }, emit);
}

StatusOr<bool> TryComputeColumnPrefix(
    const WExpr& window, const vector<Row>& rows, optional<size_t> prefix_slot,
    span<const size_t> ordered, const vector<size_t>& peer_end,
    const Schema& schema, bool uniform_cell_types, vector<Value>* out) {
  optional<size_t> checked_slot;
  if (!prefix_slot || !IsPrefixWindowEligible(window, schema, &checked_slot)) {
    return false;
  }
  return TryComputeColumnPrefixImpl(
      window, rows, *prefix_slot, ordered, peer_end, schema, uniform_cell_types,
      [out](size_t r, Value&& val) { (*out)[r] = std::move(val); });
}

StatusOr<bool> TryComputeSlidingFrame(
    const WExpr& window, const vector<Row>& rows, span<const size_t> ordered,
    const WindowRuntime& runtime, const WindowOrderValues& order_values,
    const vector<size_t>& peer_end, const vector<size_t>& group_ends,
    bool range_monotone, vector<Value>* out) {
  if (!IsPlainPrefixOp(window.function) || !HasNoInnerModifiers(window) ||
      window.distinct || !window.has_frame)
    return false;
  const bool physical = window.frame_unit == WFU::kRows;
  const PrefixOp op = ClassifyPrefixOp(window.function);
  const bool is_cnt = op == PrefixOp::kCount, is_sum = op == PrefixOp::kSum,
             is_avg = op == PrefixOp::kAvg,
             is_ext = op == PrefixOp::kMin || op == PrefixOp::kMax;
  const bool is_cnt_star = IsCountStarWindow(window);
  int64_t soff = 0, eoff = 0;
  if (physical && !ParseSlidingRowsBounds(window, &soff, &eoff)) return false;
  const size_t m = ordered.size();
  if (!m) return true;
  if (m > INT64_MAX) return Status::kTooBigData;
  const auto exclude = window.exclusion;
  const bool peers = exclude == WFE::kGroup || exclude == WFE::kTies;
  if (peers && !window.order_by.empty() &&
      (peer_end.size() != m || order_values.empty()))
    return false;
  optional<size_t> slot;
  const Value* literal = nullptr;
  if (!is_cnt_star) {
    if (window.args.size() != 1 || !window.args.front()) return false;
    const auto& arg = window.args.front();
    if (arg->Type() == TypeTag::kConstantValue &&
        dynamic_cast<const ParameterSlot*>(arg.get()) == nullptr) {
      literal = &arg->AsConstantValue().GetValue();
    } else if (arg->Type() == TypeTag::kColumnValue) {
      const auto& name = arg->AsColumnValue().GetColumnName();
      if (name.name == "*") return false;
      slot = LocalColumnOffset(*runtime.schema, name);
      if (!slot) return false;
    } else
      return false;
  }
  // Borrow immutable arguments from the partition. Validate the domain
  // before any worker can publish a result or read a raw integer.
  auto at = [&](size_t k) -> const Value& {
    return literal ? *literal : rows[ordered[k]][*slot];
  };
  VT type = VT::kNull;
  bool num_seen = false;
  uint8_t num_scale = 0;
  platform::UInt128 num_abs_sum = 0;
  if (!is_cnt_star) {
    for (size_t k = 0; k < m; ++k) {
      if ((k & 1023U) == 0) RETURN_IF_FAIL(CheckTimeout());
      if (slot && *slot >= rows[ordered[k]].Size()) return false;
      const auto& v = at(k);
      if (is_cnt || v.IsNull()) continue;
      if (v.IsUnsigned() ||
          (v.type != VT::kInt64 && v.type != VT::kNumeric &&
           !(is_ext && (v.type == VT::kDate || v.type == VT::kTime))) ||
          (type != VT::kNull && v.type != type))
        return false;
      if (v.type == VT::kNumeric) {
        const Numeric128& nv = v.value.numeric_value;
        if (!num_seen) {
          num_scale = nv.Scale();
          num_seen = true;
        } else if (nv.Scale() != num_scale) {
          return false;
        }
        if (is_sum || is_avg) {
          // Requiring sum(|v|) < 10^38 guarantees no subrange, prefix, or
          // sliding add/sub can overflow Numeric128 or diverge from
          // left-to-right Numeric128::Add; near-10^38 partitions fail closed.
          const platform::UInt128 mag =
              NumericAbsUInt128(nv.RawHi(), nv.RawLo());
          if (mag >= kWindowNumericMaxBound - num_abs_sum) {
            return false;
          }
          num_abs_sum += mag;
        }
      }
      type = v.type;
    }
  }
  struct Summary {
    I128 value{};
    int64_t count{};
  };
  auto merge = [&](Summary& dst, const Summary& src) {
    if (!src.count) return;
    if (is_ext) {
      if (!dst.count || (op == PrefixOp::kMin ? src.value < dst.value
                                              : src.value > dst.value))
        dst.value = src.value;
    } else
      dst.value += src.value;
    dst.count += src.count;
  };
  auto one = [&](size_t i) -> Summary {
    const auto& v = at(i);
    if (v.IsNull()) return {};
    if (is_cnt) return {0, 1};
    return {type == VT::kNumeric ? NumericToInt128(v.value.numeric_value)
                                 : static_cast<I128>(v.value.int_value),
            1};
  };

  // Immutable block leaves and a compact bottom-up tree. A worker seeds
  // its first frame from the tree and only revisits it when an extremum
  // leaves a sliding frame. Without a grant the same range fold reads rows.
  constexpr size_t block = 64;
  const size_t leaves = 1 + (m - 1) / block;
  auto* scope = OocQueryScope::CurrentScope();
  auto* grant = scope ? scope->Grant() : nullptr;
  QueryMemoryGrant::LocalBatchCache charge(grant, 0);
  vector<Summary> tree;
  // ResolveFrame may evaluate ASTs with session-local state (e.g. time
  // zone). Keep those evaluations on the caller, in logical row order.
  auto literal_offset = [](const Expression& offset) {
    return !offset || offset->Type() == TypeTag::kConstantValue ||
           offset->Type() == TypeTag::kIntervalExp;
  };
  const size_t workers = literal_offset(window.frame_start.offset) &&
                                 literal_offset(window.frame_end.offset)
                             ? RowWorkers(m)
                             : 1;
  if (!is_cnt_star && m >= 4096 &&
      (is_ext || workers > 1 || exclude != WFE::kNone) && grant &&
      !grant->SpillRequested() &&
      !ProcessMemoryBudget::Global().AlwaysSpillEnabled() &&
      leaves <= tree.max_size() / 2 &&
      charge.Reserve(2 * leaves * sizeof(Summary))) {
    try {
      tree.resize(2 * leaves);
    } catch (const std::bad_alloc&) {
      return Status::kMemoryLimitExceeded;
    }
    for (size_t k = 0; k < m; ++k) {
      if ((k & 1023U) == 0) RETURN_IF_FAIL(CheckTimeout());
      merge(tree[leaves + k / block], one(k));
    }
    for (size_t i = leaves; --i;) {
      if ((i & 1023U) == 0) RETURN_IF_FAIL(CheckTimeout());
      merge(tree[i], tree[2 * i]);
      merge(tree[i], tree[2 * i + 1]);
    }
  }
  auto fold = [&](Summary& dst, size_t l, size_t r) {
    if (l >= r) return true;
    if (is_cnt_star) {
      dst.count += static_cast<int64_t>(r - l);
      return true;
    }
    if (!tree.empty()) {
      while (l < r && l % block) merge(dst, one(l++));
      while (l < r && r % block) merge(dst, one(--r));
      l = leaves + l / block;
      r = leaves + r / block;
      while (l < r) {
        if (l & 1) merge(dst, tree[l++]);
        if (r & 1) merge(dst, tree[--r]);
        l /= 2;
        r /= 2;
      }
    } else {
      for (; l < r; ++l) {
        if ((l & 1023U) == 0 && TimedOut()) return false;
        merge(dst, one(l));
      }
    }
    return true;
  };
  // Each worker owns disjoint output rows in the partition permutation.
  // Frame endpoints for ROWS are monotone. Empty frames break the run.
  const size_t tasks = tree.empty() && !is_cnt_star ? 1 : workers;
  // Only errors synchronize. Different ranges can fail for different
  // reasons, so preserve the first error in logical output order.
  std::mutex error_mutex;
  size_t failed_at = m;
  Status error = Status::kSuccess;
  auto record_error = [&](size_t k, const Status& status) {
    std::lock_guard lock(error_mutex);
    if (k < failed_at) {
      failed_at = k;
      error = status;
    }
  };
  RETURN_IF_FAIL(
      ForEachPartitionParallel(tasks, tasks, [&](size_t, size_t part) {
        auto boundary = [&](size_t i) {
          return (m / tasks) * i + std::min(i, m % tasks);
        };
        const size_t end = boundary(part + 1);
        Summary acc;
        size_t left = 0, right = 0;
        for (size_t k = boundary(part); k < end; ++k) {
          if ((k & 1023U) == 0 && TimedOut()) return false;
          FrameBounds bounds;
          if (physical) {
            bounds =
                ComputePhysicalRowsBounds(k, m, window.frame_start.type, soff,
                                          window.frame_end.type, eoff);
          } else {
            auto frame = WindowRuntime::ResolveFrame(
                window, rows, ordered, order_values, k, peer_end, group_ends,
                range_monotone);
            if (!frame.HasValue()) {
              record_error(k, frame.GetStatus());
              break;
            }
            bounds = frame.Value();
          }
          const auto [lo, hi] = bounds;
          auto& result = (*out)[ordered[k]];
          if (lo > hi) {
            acc = {};
            left = right = 0;
          } else if (exclude != WFE::kNone) {
            // EXCLUDE splits a frame around the current row or its peer
            // group. Clip both halves: the current row can be outside the
            // frame even when some of its peers are inside it.
            size_t first = k, after = k + 1;
            if (peers) {
              if (window.order_by.empty()) {
                first = 0;
                after = m;
              } else {
                first = static_cast<size_t>(R::lower_bound(peer_end, k) -
                                            peer_end.begin());
                after = peer_end[k] + 1;
              }
            }
            acc = {};
            for (auto [piece_begin, piece_end] :
                 WindowFramePieces(lo, hi + 1, first, after, k, exclude))
              if (!fold(acc, piece_begin, piece_end)) return false;
          } else if (is_cnt_star) {
            acc.count = static_cast<int64_t>(hi - lo + 1);
          } else {
            // RANGE offset arithmetic need not preserve monotonicity.
            bool restart = right <= lo || lo < left || hi + 1 < right;
            while (!restart && left < lo) {
              if ((left & 1023U) == 0 && TimedOut()) return false;
              const auto old = one(left++);
              if (!old.count) continue;
              if (is_ext)
                restart = acc.value == old.value;
              else
                // Both operands were widened before subtraction. The departing
                // row belongs to the old frame, including for INT64_MIN.
                // TinylambOpt/Execution/WideIntegerAggregate.lean (evict_bits)
                acc.value -= old.value;
              --acc.count;
            }
            if (restart) {
              acc = {};
              left = right = lo;
            }
            if (!fold(acc, right, hi + 1)) return false;
            right = hi + 1;
          }
          if (is_cnt)
            result = Value(acc.count);
          else if (!acc.count)
            result = Value();
          else if (type == VT::kNumeric) {
            const Numeric128 num = NumericFromInt128(acc.value, num_scale);
            if (is_avg) {
              auto avg =
                  Numeric128::Divide(num, Numeric128::FromInt64(acc.count, 0));
              if (!avg.HasValue()) {
                record_error(k, avg.GetStatus());
                break;
              }
              result = Value::Numeric(avg.MoveValue());
            } else {
              result = Value::Numeric(num);
            }
          } else if (is_sum) {
            auto checked = FinalizeInt64Sum(acc.value);
            if (!checked.HasValue()) {
              record_error(k, checked.GetStatus());
              break;
            }
            result = checked.MoveValue();
          } else if (is_avg)
            result = Value(FinalizeInt128Avg(acc.value, acc.count));
          else
            result = type == VT::kDate
                         ? Value::DateFromDays(static_cast<int64_t>(acc.value))
                     : type == VT::kTime
                         ? Value::TimeFromNanos(static_cast<int64_t>(acc.value))
                         : Value(static_cast<int64_t>(acc.value));
        }
        return true;
      }));
  RETURN_IF_FAIL(error);
  return true;
}

StatusOr<Value> EvalFrameNavigationAt(const WExpr& window,
                                      const vector<Row>& rows,
                                      span<const size_t> ordered,
                                      const WindowOrderValues& order_values,
                                      const WindowRuntime& runtime, size_t k,
                                      size_t lo, size_t hi) {
  if (hi < lo || lo >= ordered.size()) {
    return Value();
  }
  const size_t safe_hi = std::min(hi, ordered.size() - 1);
  const string& fn = window.function;
  size_t target = lo;
  bool found = false;
  Value selected;
  auto try_accept = [&](size_t c) -> StatusOr<bool> {
    if (IsFrameRowExcluded(window.exclusion, !window.order_by.empty(),
                           order_values, k, c)) {
      return false;
    }
    if (window.where_filter) {
      ASSIGN_OR_RETURN(Value, keep,
                       (runtime.EvalAt(window.where_filter, rows, ordered[c])));
      if (!Truthy(keep)) {
        return false;
      }
    }
    if (window.ignore_nulls) {
      ASSIGN_OR_RETURN(Value, val,
                       (runtime.EvalAt(window.args[0], rows, ordered[c])));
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

Status EvalNtilePartition(const WExpr& window, const vector<Row>& rows,
                          span<const size_t> ordered,
                          const WindowRuntime& runtime, vector<Value>* out) {
  if (window.args.empty()) {
    return InvalidArg("NTILE requires an argument");
  }
  ASSIGN_OR_RETURN(
      int64_t, buckets,
      ParsePositiveIntArg(window.args[0], rows[ordered[0]], runtime, false,
                          kMaxI64,
                          "The N value (number of buckets) for the NTILE "
                          "function must not be NULL",
                          "NTILE requires an integer bucket count",
                          "The N value (number of buckets) for the NTILE "
                          "function must be positive"));
  const size_t m = ordered.size();
  const int64_t base = static_cast<int64_t>(m) / buckets,
                extra = static_cast<int64_t>(m) % buckets;
  size_t cursor = 0;
  for (int64_t b = 0; b < buckets && cursor < m; ++b) {
    if ((b & 4095) == 0) {
      RETURN_IF_FAIL(CheckTimeout());
    }
    const int64_t sz = base + (b < extra ? 1 : 0);
    for (int64_t r = 0; r < sz && cursor < m; ++r) {
      if ((cursor & 4095U) == 0) {
        RETURN_IF_FAIL(CheckTimeout());
      }
      (*out)[ordered[cursor++]] = Value(b + 1);
    }
  }
  return Status::kSuccess;
}

Status EvalLagLeadPartition(const WExpr& window, const vector<Row>& rows,
                            span<const size_t> ordered,
                            const WindowRuntime& runtime, vector<Value>* out) {
  const string& fn = window.function;
  if (window.args.empty()) {
    return InvalidArg(fn + " requires at least one argument");
  }
  const size_t m = ordered.size();
  for (size_t k = 0; k < m; ++k) {
    if ((k & 4095U) == 0) {
      RETURN_IF_FAIL(CheckTimeout());
    }
    int64_t offset = 1;
    if (window.args.size() > 1) {
      ASSIGN_OR_RETURN(Value, ov,
                       runtime.EvalAt(window.args[1], rows, ordered[k]));
      const string pfx = "The offset to the function " + fn;
      if (ov.IsNull()) {
        return InvalidArg(pfx + " must not be NULL");
      }
      if (ov.type != VT::kInt64) {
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
      target = kMaxI64;
    }
    if (target < 0 || std::cmp_greater_equal(target, m)) {
      if (window.args.size() > 2) {
        ASSIGN_OR_RETURN(Value, dv,
                         runtime.EvalAt(window.args[2], rows, ordered[k]));
        (*out)[ordered[k]] = std::move(dv);
      }
      continue;
    }
    ASSIGN_OR_RETURN(Value, lv,
                     runtime.EvalAt(window.args[0], rows,
                                    ordered[static_cast<size_t>(target)]));
    (*out)[ordered[k]] = std::move(lv);
  }
  return Status::kSuccess;
}

Status EvalRankFamilyPartition(const string& fn, span<const size_t> peer_end,
                               span<const size_t> ordered, vector<Value>* out) {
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
        RETURN_IF_FAIL(CheckTimeout());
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
    if (window.frame_start.type == WFBT::kUnboundedFollowing) {
      return InvalidArg("Window frame start cannot be UNBOUNDED FOLLOWING");
    }
    if (window.frame_end.type == WFBT::kUnboundedPreceding) {
      return InvalidArg("Window frame end cannot be UNBOUNDED PRECEDING");
    }
    if (window.frame_start.type == WFBT::kCurrentRow &&
        window.frame_end.type == WFBT::kOffsetPreceding) {
      return InvalidArg(
          "Window frame start CURRENT ROW cannot precede PRECEDING end bound");
    }
    if (window.frame_start.type == WFBT::kOffsetFollowing &&
        (window.frame_end.type == WFBT::kOffsetPreceding ||
         window.frame_end.type == WFBT::kCurrentRow)) {
      return InvalidArg(
          "Window frame start FOLLOWING cannot precede PRECEDING or CURRENT "
          "ROW end bound");
    }
  }
  const string& fn = window.function;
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

template <typename EmitFn>
Status RunParallelPrefixWindows(span<const WExpr* const> win_nodes,
                                span<const size_t> prefix_slots,
                                const WLayout& layout, const vector<Row>& rows,
                                const Schema& schema, bool uniform_cell_types,
                                size_t workers, EmitFn&& emit_at,
                                bool* all_handled) {
  *all_handled = false;
  const size_t wc = win_nodes.size();
  vector<vector<Status>> errors(wc, vector<Status>(workers, Status::kSuccess));
  vector<vector<size_t>> err_parts(wc, vector<size_t>(workers, SIZE_MAX));
  alignas(64) std::atomic<bool> unhandled{false};
  RETURN_IF_FAIL(ForEachPartitionParallel(
      workers, layout.partitions.size(), [&](size_t worker, size_t p) {
        const auto& part = layout.partitions[p];
        const span<const size_t> ordered = layout.Ordered(part);
        for (size_t w = 0; w < wc; ++w) {
          const auto res = TryComputeColumnPrefixImpl(
              *win_nodes[w], rows, prefix_slots[w], ordered, part.peer_end,
              schema, uniform_cell_types, [&](size_t r, Value&& val) {
                emit_at(worker, w, r, std::move(val));
              });
          if (!res.HasValue()) {
            if (p < err_parts[w][worker]) {
              errors[w][worker] = res.GetStatus();
              err_parts[w][worker] = p;
            }
            break;
          }
          if (!res.Value()) {
            unhandled.store(true, kRelaxed);
            break;
          }
        }
        return true;
      }));
  if (unhandled.load(kRelaxed)) {
    return Status::kSuccess;
  }
  for (size_t w = 0; w < wc; ++w) {
    const auto first = R::min_element(err_parts[w]);
    if (*first != SIZE_MAX) {
      return errors[w][static_cast<size_t>(first - err_parts[w].begin())];
    }
  }
  *all_handled = true;
  return Status::kSuccess;
}

Status ComputeOneWindowImpl(TransactionContext& context, const WExpr& window,
                            vector<Row>& rows, const Schema& schema,
                            const Scope* outer, const CteMap& ctes,
                            vector<Value>* out, const WLayout* cached_layout,
                            bool uniform_cell_types) {
  RETURN_IF_FAIL(ValidateWindowFunctionCall(window));
  const size_t n = rows.size();
  out->assign(n, Value());
  if (n == 0) {
    return Status::kSuccess;
  }
  const WindowRuntime runtime =
      MakeRuntime(context, outer, ctes, schema, uniform_cell_types);
  WLayout local_layout;
  const WLayout* layout = cached_layout;
  if (layout == nullptr) {
    bool need_peer = true;
    const bool need_ov = WindowLayoutNeedsOrderValues(window, &need_peer);
    ASSIGN_OR_RETURN(
        WLayout, built,
        BuildWindowOrderLayout(window, rows, runtime, need_ov, need_peer));
    local_layout = std::move(built);
    layout = &local_layout;
  }
  const string& fn = window.function;
  optional<size_t> prefix_slot;
  if (IsPrefixWindowEligible(window, schema, &prefix_slot) &&
      prefix_slot.has_value()) {
    if (const size_t workers =
            ParallelPartitionWorkers(n, layout->partitions.size());
        workers > 1) {
      bool handled = false;
      const WExpr* wptr = &window;
      RETURN_IF_FAIL(RunParallelPrefixWindows(
          span(&wptr, 1), span(&*prefix_slot, 1), *layout, rows, schema,
          uniform_cell_types, workers,
          [out](size_t /*w*/, size_t /*i*/, size_t r, Value&& val) {
            (*out)[r] = std::move(val);
          },
          &handled));
      if (handled) {
        return Status::kSuccess;
      }
    }
  }
  const bool frame_ignoring =
      fn == "PERCENTILE_CONT" || fn == "PERCENTILE_DISC";
  const bool whole_fast_ok =
      !window.where_filter && window.exclusion == WFE::kNone &&
      R::all_of(window.args,
                [](const Expression& arg) {
                  return arg && (arg->Type() == TypeTag::kColumnValue ||
                                 arg->Type() == TypeTag::kConstantValue);
                }) &&
      (frame_ignoring ||
       (window.order_by.empty() && window.frame_unit != WFU::kRows &&
        window.frame_unit != WFU::kGroups &&
        window.frame_start.type == WFBT::kUnboundedPreceding &&
        !window.frame_start.offset &&
        window.frame_end.type == WFBT::kCurrentRow &&
        !window.frame_end.offset));

  for (const WPart& part : layout->partitions) {
    RETURN_IF_FAIL(CheckTimeout());
    span<const size_t> ordered = layout->Ordered(part);
    const auto& ov = part.order_values;
    const auto& peer_end = part.peer_end;
    const size_t m = ordered.size();
    vector<size_t> group_ends;
    if (window.frame_unit == WFU::kGroups) {
      group_ends.reserve(m);
      for (size_t i = 0; i < m && i < peer_end.size(); i = peer_end[i] + 1) {
        group_ends.push_back(peer_end[i]);
      }
    }
    if (fn == "ROW_NUMBER") {
      for (size_t k = 0; k < m; ++k) {
        if ((k & 4095U) == 0) {
          RETURN_IF_FAIL(CheckTimeout());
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
    ASSIGN_OR_RETURN(bool, range_monotone, RangeOrderMonotone(window, ov));
    const bool is_nav =
        fn == "FIRST_VALUE" || fn == "LAST_VALUE" || fn == "NTH_VALUE";
    if (is_nav) {
      if (window.args.empty()) {
        return InvalidArg(fn + " requires at least one argument");
      }
    } else {
      ASSIGN_OR_RETURN(
          bool, prefix_done,
          TryComputeColumnPrefix(window, rows, prefix_slot, ordered, peer_end,
                                 schema, uniform_cell_types, out));
      if (prefix_done) {
        continue;
      }
      ASSIGN_OR_RETURN(
          bool, sliding_done,
          TryComputeSlidingFrame(window, rows, ordered, runtime, ov, peer_end,
                                 group_ends, range_monotone, out));
      if (sliding_done) {
        continue;
      }
      if (whole_fast_ok) {
        ASSIGN_OR_RETURN(
            Value, agg_value,
            runtime.AggregateOverFrame(window, rows, ordered, ov, 0, 0, m - 1));
        for (size_t k = 0; k < m; ++k) {
          (*out)[ordered[k]] = agg_value;
        }
        continue;
      }
    }
    for (size_t k = 0; k < m; ++k) {
      if ((k & 1023U) == 0) {
        RETURN_IF_FAIL(CheckTimeout());
      }
      FrameBounds fb{0, m - 1};
      if (is_nav || !frame_ignoring) {
        ASSIGN_OR_RETURN(
            FrameBounds, rfb,
            WindowRuntime::ResolveFrame(window, rows, ordered, ov, k, peer_end,
                                        group_ends, range_monotone));
        fb = rfb;
      }
      ASSIGN_OR_RETURN(
          Value, val,
          is_nav ? EvalFrameNavigationAt(window, rows, ordered, ov, runtime, k,
                                         fb.first, fb.second)
                 : runtime.AggregateOverFrame(window, rows, ordered, ov, k,
                                              fb.first, fb.second));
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
  return R::any_of(statement.OrderBy(),
                   [](const SelectStatement::OrderByTerm& term) {
                     return ContainsWindow(term.expression);
                   });
}

namespace {

template <typename Range>
void CollectLayoutRequirements(const Range& windows, std::string_view key,
                               bool* need_ov, bool* need_peer) {
  for (const auto* w : windows) {
    if (WindowLayoutKey(*w) == key) {
      bool wp = true;
      *need_ov |= WindowLayoutNeedsOrderValues(*w, &wp);
      *need_peer |= wp;
    }
  }
}

}  // namespace

// Single-window entry point for the Cascades WindowExecutor, which plans
// each call through the memo instead of the statement-level ApplyWindows
// above. Layout caching stays internal (pass-through null).
Status ComputeOneWindow(TransactionContext& context,
                        const WindowFunctionCallExpression& window,
                        vector<Row>& rows, const Schema& schema,
                        const Scope* outer, const CteMap& ctes,
                        vector<Value>* out) {
  return ComputeOneWindowImpl(context, window, rows, schema, outer, ctes, out,
                              nullptr, false);
}

StatusOr<Value> ComputeWindowSingleRowFrame(
    TransactionContext& context, const WindowFunctionCallExpression& window,
    const vector<Row>& rows, const Schema& schema, size_t lo, size_t hi,
    size_t current_rel) {
  const string& fn = window.function;
  if (rows.empty() || hi < lo || hi >= rows.size() ||
      current_rel >= rows.size()) {
    if (fn == "COUNT" || fn == "COUNTIF") {
      return Value(int64_t{0});
    }
    return Value();
  }
  static const CteMap kEmptyCtes;
  const WindowRuntime runtime =
      MakeRuntime(context, nullptr, kEmptyCtes, schema);
  vector<size_t> ordered(rows.size());
  for (size_t i = 0; i < rows.size(); ++i) {
    ordered[i] = i;
  }
  WindowOrderValues order_values;
  if ((window.exclusion == WFE::kGroup || window.exclusion == WFE::kTies) &&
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

string WindowPartitionOnlyKey(const WExpr& window) {
  string key = "P:";
  key.reserve(64);
  for (const Expression& expr : window.partition_by) {
    const string s = expr ? expr->ToString() : "(null)";
    key.append(std::to_string(s.size())).push_back(':');
    key.append(s).push_back('|');
  }
  return key;
}

bool IsFoldableWholePartitionAgg(const WExpr& window) {
  return window.order_by.empty() && !window.has_frame &&
         IsPlainWindowMeta(window) && IsPlainPrefixOp(window.function);
}

enum class CoEvalOp : uint8_t {
  kRowNumber,
  kRank,
  kDenseRank,
  kPercentRank,
  kCumeDist,
  kCountStar,
  kCountCol,
  kSum,
  kAvg,
  kMin,
  kMax,
};

struct CoEvalTask {
  size_t output_idx{0};
  CoEvalOp op{CoEvalOp::kRowNumber};
  PrefixFrameMode mode{PrefixFrameMode::kRows};
  bool is_double{false};
  size_t col_slot{0};
  CoEvalTask(size_t oi, CoEvalOp o, PrefixFrameMode m, bool d, size_t c)
      : output_idx(oi), op(o), mode(m), is_double(d), col_slot(c) {}
};

struct CoEvalState {
  int64_t count{0}, int_acc{0};
  I128 int128_acc{0};
  ExactF64Sum dbl_acc;
  double extreme{};
  bool has_best{false}, best_nan{false};
};

optional<CoEvalTask> TryClassifyCoEvalTask(const WExpr& window,
                                           const Schema& schema,
                                           size_t output_idx,
                                           bool folded_unordered) {
  const string& fn = window.function;
  if (!folded_unordered && IsPlainWindowMeta(window)) {
    static constexpr std::array<
        std::tuple<const char*, CoEvalOp, PrefixFrameMode>, 5>
        kRanks{
            {{"ROW_NUMBER", CoEvalOp::kRowNumber, PrefixFrameMode::kRows},
             {"RANK", CoEvalOp::kRank, PrefixFrameMode::kPeer},
             {"DENSE_RANK", CoEvalOp::kDenseRank, PrefixFrameMode::kPeer},
             {"PERCENT_RANK", CoEvalOp::kPercentRank, PrefixFrameMode::kPeer},
             {"CUME_DIST", CoEvalOp::kCumeDist, PrefixFrameMode::kPeer}}};
    for (const auto& [name, op, mode] : kRanks) {
      if (fn == name) {
        return CoEvalTask{output_idx, op, mode, false, 0};
      }
    }
  }
  if (IsCountStarWindow(window) && HasPrefixWindowShape(window)) {
    return CoEvalTask{output_idx, CoEvalOp::kCountStar,
                      ClassifyPrefixFrame(window), false, 0};
  }
  optional<size_t> slot;
  if (!IsPrefixWindowEligible(window, schema, &slot) || !slot) {
    return std::nullopt;
  }
  const PrefixFrameMode mode = ClassifyPrefixFrame(window);
  const PrefixOp op = ClassifyPrefixOp(fn);
  if (op == PrefixOp::kCount) {
    return CoEvalTask{output_idx, CoEvalOp::kCountCol, mode, false, *slot};
  }
  const Column& col = schema.GetColumn(*slot);
  if (col.IsUnsigned() ||
      (col.Type() != VT::kInt64 && col.Type() != VT::kDouble)) {
    return std::nullopt;
  }
  static constexpr std::array<CoEvalOp, 5> kOps{CoEvalOp::kCountCol,
                                                CoEvalOp::kSum, CoEvalOp::kAvg,
                                                CoEvalOp::kMin, CoEvalOp::kMax};
  return CoEvalTask{output_idx, kOps[static_cast<size_t>(op)], mode,
                    col.Type() == VT::kDouble, *slot};
}

inline bool AdvanceCoEvalAgg(const CoEvalTask& task, CoEvalState& st,
                             const Row& row) {
  if (task.op == CoEvalOp::kCountStar) {
    ++st.count;
    return true;
  }
  const Value& v = row[task.col_slot];
  if (task.op == CoEvalOp::kCountCol) {
    st.count += static_cast<int64_t>(!v.IsNull());
    return true;
  }
  if (v.IsNull()) {
    return true;
  }
  if (!task.is_double) {
    if (v.type != VT::kInt64 || v.IsUnsigned()) {
      return false;
    }
    const int64_t iv = v.value.int_value;
    if (task.op == CoEvalOp::kSum || task.op == CoEvalOp::kAvg) {
      st.int128_acc += static_cast<I128>(iv);
      ++st.count;
    } else if (!st.has_best || (task.op == CoEvalOp::kMin ? iv < st.int_acc
                                                          : iv > st.int_acc)) {
      st.has_best = true;
      st.int_acc = iv;
    }
    return true;
  }
  if (v.type != VT::kDouble) {
    return false;
  }
  if (task.op == CoEvalOp::kSum || task.op == CoEvalOp::kAvg) {
    if (v.IsUnsigned()) {
      return false;
    }
    st.dbl_acc.Add(v.value.double_value);
    ++st.count;
  } else {
    UpdateDoubleExtreme(task.op == CoEvalOp::kMin, st.has_best, st.best_nan,
                        st.extreme, v.value.double_value);
  }
  return true;
}

inline StatusOr<Value> FinalizeCoEvalAgg(const CoEvalTask& task,
                                         const CoEvalState& st) {
  if (task.op == CoEvalOp::kCountStar || task.op == CoEvalOp::kCountCol) {
    return Value(st.count);
  }
  if (task.op == CoEvalOp::kMin || task.op == CoEvalOp::kMax) {
    return !st.has_best
               ? Value()
               : (task.is_double ? Value(st.extreme) : Value(st.int_acc));
  }
  if (st.count == 0) {
    return Value();
  }
  if (!task.is_double) {
    if (task.op == CoEvalOp::kAvg)
      return Value(FinalizeInt128Avg(st.int128_acc, st.count));
    return FinalizeInt64Sum(st.int128_acc);
  }
  return Value(task.op == CoEvalOp::kAvg
                   ? st.dbl_acc.Round() / static_cast<double>(st.count)
                   : st.dbl_acc.Round());
}

struct CoEvalGroup {
  const WExpr* representative{nullptr};
  bool need_order_values{false}, need_peer_end{false};
  vector<size_t> member_indices;
  vector<bool> folded_unordered;
  explicit CoEvalGroup(const WExpr* r) : representative(r) {}
};

Status RunCoEvalGroupTasks(const WLayout& layout, span<const CoEvalTask> tasks,
                           const vector<Row>& rows,
                           vector<vector<Value>>* outputs,
                           vector<size_t>& fallback_indices) {
  const size_t n = rows.size(), num_tasks = tasks.size();
  bool any_whole = false, any_peer = false;
  for (const CoEvalTask& task : tasks) {
    (*outputs)[task.output_idx].assign(n, Value());
    any_whole |= (task.mode == PrefixFrameMode::kWholePartition);
    any_peer |= (task.mode == PrefixFrameMode::kPeer);
  }
  vector<PaddedAtomicBool> task_failed(num_tasks);
  const size_t workers = ParallelPartitionWorkers(n, layout.partitions.size());
  vector<vector<CoEvalState>> worker_states(workers,
                                            vector<CoEvalState>(num_tasks));
  vector<vector<uint8_t>> worker_failed(workers, vector<uint8_t>(num_tasks, 0));

  RETURN_IF_FAIL(ForEachPartitionParallel(
      workers, layout.partitions.size(), [&](size_t worker, size_t p) -> bool {
        auto& states = worker_states[worker];
        auto& lfailed = worker_failed[worker];
        const auto& part = layout.partitions[p];
        const span<const size_t> ordered = layout.Ordered(part);
        const size_t m = ordered.size();
        if (m == 0) {
          return true;
        }
        const auto& peer_end = part.peer_end;
        const bool has_peers = any_peer && peer_end.size() == m;
        for (size_t t = 0; t < num_tasks; ++t) {
          states[t] = CoEvalState{};
          if (lfailed[t] == 0 && task_failed[t].value.load(kRelaxed)) {
            lfailed[t] = 1;
          }
        }
        size_t peer_start = 0, cur_peer_end = 0;
        int64_t dense_rank = 0;
        const double denom = m > 1 ? static_cast<double>(m - 1) : 1.0;
        const auto psize = static_cast<double>(m);
        for (size_t k = 0; k < m; ++k) {
          if ((k & 4095U) == 0 && TimedOut()) {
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
            switch (task.op) {
              case CoEvalOp::kRowNumber:
                (*outputs)[task.output_idx][row_idx] =
                    Value(static_cast<int64_t>(k + 1));
                break;
              case CoEvalOp::kRank:
                (*outputs)[task.output_idx][row_idx] =
                    Value(static_cast<int64_t>(peer_start + 1));
                break;
              case CoEvalOp::kDenseRank:
                (*outputs)[task.output_idx][row_idx] = Value(dense_rank);
                break;
              case CoEvalOp::kPercentRank:
                (*outputs)[task.output_idx][row_idx] =
                    Value(static_cast<double>(peer_start) / denom);
                break;
              case CoEvalOp::kCumeDist:
                (*outputs)[task.output_idx][row_idx] =
                    Value(static_cast<double>(cur_peer_end + 1) / psize);
                break;
              default:
                if (!AdvanceCoEvalAgg(task, states[t], row)) {
                  lfailed[t] = 1;
                  task_failed[t].value.store(true, kRelaxed);
                  break;
                }
                if (task.mode == PrefixFrameMode::kRows ||
                    (task.mode == PrefixFrameMode::kPeer && at_peer_end)) {
                  auto val = FinalizeCoEvalAgg(task, states[t]);
                  if (!val.HasValue()) {
                    // Replay the failed task in normal window evaluation order.
                    lfailed[t] = 1;
                    task_failed[t].value.store(true, kRelaxed);
                    break;
                  }
                  auto& out_col = (*outputs)[task.output_idx];
                  if (task.mode == PrefixFrameMode::kRows)
                    out_col[row_idx] = val.MoveValue();
                  else
                    for (size_t q = peer_start; q <= cur_peer_end; ++q)
                      out_col[ordered[q]] = val.Value();
                }
                break;
            }
          }
        }
        if (any_whole) {
          for (size_t t = 0; t < num_tasks; ++t) {
            const CoEvalTask& task = tasks[t];
            if (task.mode != PrefixFrameMode::kWholePartition ||
                lfailed[t] != 0 || task_failed[t].value.load(kRelaxed)) {
              continue;
            }
            auto val = FinalizeCoEvalAgg(task, states[t]);
            if (!val.HasValue()) {
              task_failed[t].value.store(true, kRelaxed);
              continue;
            }
            auto& out_col = (*outputs)[task.output_idx];
            for (size_t k = 0; k < m; ++k) {
              if ((k & 4095U) == 0 && TimedOut()) {
                return false;
              }
              out_col[ordered[k]] = val.Value();
            }
          }
        }
        return true;
      }));
  for (size_t t = 0; t < num_tasks; ++t) {
    if (task_failed[t].value.load(kRelaxed)) {
      fallback_indices.push_back(tasks[t].output_idx);
    }
  }
  return Status::kSuccess;
}

Status RunLayoutCachedFallbackWindows(
    TransactionContext& context, span<const WExpr* const> win_nodes,
    vector<Row>& rows, const Schema& base_schema, const Scope* outer,
    const CteMap& ctes, bool uniform_cell_types,
    std::unordered_map<string, WLayout>& layouts,
    vector<vector<Value>>* computed, bool split_by_reqs = false) {
  computed->resize(win_nodes.size());
  const WindowRuntime runtime =
      MakeRuntime(context, outer, ctes, base_schema, uniform_cell_types);
  for (size_t w = 0; w < win_nodes.size(); ++w) {
    const WExpr* wn = win_nodes[w];
    bool need_peer = split_by_reqs;
    const bool split_vals =
        split_by_reqs ? WindowLayoutNeedsOrderValues(*wn, &need_peer) : false;
    const string base_key = WindowLayoutKey(*wn);
    const string lkey = split_by_reqs ? (base_key + (split_vals ? "|V" : "|v") +
                                         (need_peer ? "|P" : "|p"))
                                      : base_key;
    auto [lit, ins] = layouts.try_emplace(lkey);
    if (ins) {
      bool need_vals = split_vals;
      if (!split_by_reqs) {
        need_peer = false;
        CollectLayoutRequirements(win_nodes, base_key, &need_vals, &need_peer);
      }
      ASSIGN_OR_RETURN(
          WLayout, built,
          BuildWindowOrderLayout(*wn, rows, runtime, need_vals, need_peer));
      lit->second = std::move(built);
    }
    RETURN_IF_FAIL(ComputeOneWindowImpl(context, *wn, rows, base_schema, outer,
                                        ctes, &(*computed)[w], &lit->second,
                                        uniform_cell_types));
  }
  return Status::kSuccess;
}

}  // namespace

Status ComputeWindowColumns(
    TransactionContext& context,
    const vector<const WindowFunctionCallExpression*>& windows,
    vector<Row>& rows, const Schema& schema, const Scope* outer,
    const CteMap& ctes, vector<vector<Value>>* outputs, bool enable_coeval) {
  outputs->assign(windows.size(), {});
  if (windows.empty() || rows.empty()) {
    return Status::kSuccess;
  }
  if (!enable_coeval) {
    std::unordered_map<string, WLayout> layouts;
    return RunLayoutCachedFallbackWindows(context, windows, rows, schema, outer,
                                          ctes, false, layouts, outputs,
                                          /*split_by_reqs=*/true);
  }
  const WindowRuntime runtime = MakeRuntime(context, outer, ctes, schema);
  for (const auto* w : windows) {
    RETURN_IF_FAIL(ValidateWindowFunctionCall(*w));
  }
  vector<CoEvalGroup> groups;
  std::unordered_map<string, size_t> lkey_map, pkey_map;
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
  auto assign_group = [&](size_t i, const WExpr* w, bool record_pkey) {
    auto [it, ins] = lkey_map.emplace(WindowLayoutKey(*w), groups.size());
    if (ins) {
      groups.emplace_back(w);
      if (record_pkey) {
        pkey_map.try_emplace(WindowPartitionOnlyKey(*w), it->second);
      }
    }
    add_to_grp(i, it->second, false, true);
  };
  for (bool pass_ordered : {true, false}) {
    for (size_t i = 0; i < windows.size(); ++i) {
      const auto* w = windows[i];
      if (w->order_by.empty() == pass_ordered) {
        continue;
      }
      if (!pass_ordered && IsFoldableWholePartitionAgg(*w)) {
        if (const auto pit = pkey_map.find(WindowPartitionOnlyKey(*w));
            pit != pkey_map.end()) {
          add_to_grp(i, pit->second, true, false);
          continue;
        }
      }
      assign_group(i, w, pass_ordered);
    }
  }
  for (const CoEvalGroup& grp : groups) {
    ASSIGN_OR_RETURN(
        WLayout, layout,
        BuildWindowOrderLayout(*grp.representative, rows, runtime,
                               grp.need_order_values, grp.need_peer_end));
    vector<CoEvalTask> tasks;
    vector<size_t> fallback_indices;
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
    R::sort(fallback_indices);
    for (size_t idx : fallback_indices) {
      RETURN_IF_FAIL(ComputeOneWindowImpl(context, *windows[idx], rows, schema,
                                          outer, ctes, &(*outputs)[idx],
                                          &layout, false));
    }
  }
  return Status::kSuccess;
}

namespace {}  // namespace

}  // namespace tinylamb::relational_detail
