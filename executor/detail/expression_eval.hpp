/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_EXPRESSION_EVAL_HPP
#define TINYLAMB_EXECUTOR_DETAIL_EXPRESSION_EVAL_HPP

#include <array>
#include <cmath>
#include <cstdint>
#include <limits>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "common/constants.hpp"
#include "common/exc_shim.hpp"
#include "common/platform/extended_float.hpp"
#include "common/platform/int128_conversion.hpp"
#include "common/status_or.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/exact_sum.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/statement.hpp"
#include "type/column_name.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
class TransactionContext;
}

namespace tinylamb::relational_detail {

bool Truthy(const Value& value);
StatusOr<int> ThreeValuedEquals(const Value& left, const Value& right);
StatusOr<Value> TryLookup(const ColumnName& name, const Scope& scope);
Status ValidateExpressionColumnsInScope(const Expression& expression,
                                        const Schema& schema,
                                        const Scope* outer);

bool Like(std::string_view value, std::string_view pattern);
StatusOr<Value> TryBinary(BinaryOperation operation, const Value& left,
                          const Value& right);

bool ContainsAggregate(const Expression& expression);

void CollectAggregates(const Expression& expression,
                       std::vector<const AggregateExpression*>* aggregates,
                       std::unordered_set<const AggregateExpression*>* seen);

struct AggregateInput {
  Value value;
  std::vector<Value> order_keys;
  Value condition;
  Value auxiliary;  // STRING_AGG delimiter
  std::vector<Value> trailing_values;
};

struct DistinctValueHash {
  size_t operator()(const Value& value) const;
};
struct DistinctValueEqual {
  bool operator()(const Value& left, const Value& right) const;
};
using DistinctValueSet =
    std::unordered_set<Value, DistinctValueHash, DistinctValueEqual>;

// Collapses all NaNs and folds -0.0 to +0.0 for DISTINCT/GROUP BY keys.
[[nodiscard]] Value CanonicalDistinctValue(const Value& value);

// Returns true if `value` is NULL, NaN, or recursively contains NULL/NaN
// inside a STRUCT or ARRAY (so SQL `=` can never evaluate to TRUE).
[[nodiscard]] bool ValueContainsUnmatchable(const Value& value,
                                            size_t depth = 0);

struct GroupKeyEqual {
  bool operator()(const Row& a, const Row& b) const;
};

struct GroupKeyTransparentHash {
  using is_transparent = void;
  size_t operator()(const Row& row) const { return std::hash<Row>{}(row); }
  size_t operator()(const std::vector<Value>& values) const;
};

struct GroupKeyTransparentEqual {
  using is_transparent = void;
  bool operator()(const Row& a, const Row& b) const;
  bool operator()(const std::vector<Value>& a, const Row& b) const;
  bool operator()(const Row& a, const std::vector<Value>& b) const;
};

using GroupKeyMap = std::unordered_map<Row, size_t, GroupKeyTransparentHash,
                                       GroupKeyTransparentEqual>;

// Narrow only once a complete group or window frame is observable.
[[nodiscard]] inline StatusOr<Value> FinalizeInt64Sum(platform::Int128 total) {
  if (total < INT64_MIN || total > INT64_MAX)
    return StatusError(StatusCode::kIsInfinity, "integer overflow in SUM");
  return Value(static_cast<int64_t>(total));
}

// The caller handles empty groups. Count is strictly positive.
[[nodiscard]] double FinalizeInt128Avg(platform::Int128 total,
                                       int64_t count) noexcept;
void AddInt128ToExactSum(ExactF64Sum& dst, platform::Int128 total);

inline StatusOr<double> CheckedDoubleSumAdd(double lhs, double rhs) {
  const double result = lhs + rhs;
  if (std::isinf(result) && std::isfinite(lhs) && std::isfinite(rhs)) {
    return StatusError(StatusCode::kIsInfinity,
                       "SUM overflow: result is infinite");
  }
  return result;
}

// Bounded-memory HyperLogLog++ sketch for APPROX_COUNT_DISTINCT.
struct ApproxDistinctHll {
  static constexpr uint8_t kPrecision = 14;
  static constexpr size_t kNumRegisters = size_t{1} << kPrecision;
  static constexpr size_t kSparseCap = 256;

  void Add(const Value& value);
  void Merge(const ApproxDistinctHll& other);
  [[nodiscard]] int64_t Estimate() const noexcept;
  [[nodiscard]] size_t RetainedBytes() const noexcept;

  bool dense{false};
  DistinctValueSet sparse;
  std::vector<uint8_t> registers;
};

// Bounded-memory KLL compactor sketch for APPROX_QUANTILES.
struct ApproxQuantilesKll {
  static constexpr size_t kBaseK = 512;

  void Add(const Value& value);
  void Merge(const ApproxQuantilesKll& other);
  [[nodiscard]] bool Empty() const noexcept { return total_count == 0; }
  [[nodiscard]] size_t RetainedItems() const noexcept;
  [[nodiscard]] std::vector<Value> ExtractQuantiles(
      int64_t num_quantiles) const;
  [[nodiscard]] std::string InferElementTypeName() const;

  void CompactLevel(size_t level);

  uint64_t total_count{0};
  Value min_val;
  Value max_val;
  bool has_endpoints{false};
  bool saw_non_null{false};
  bool all_bool_text{true};
  ValueType first_non_null_type{ValueType::kNull};
  std::vector<std::vector<Value>> levels;
  std::vector<uint8_t> level_parity;
};

// Window frames can supply runtime values. An empty span resolves the
// declared type alone for binding a group accumulator.
std::string ArrayAggElementSqlType(const Expression& arg, const Schema& schema,
                                   std::span<const Value> values = {});

// Exact signed 384-bit decimal accumulator shared by AggregateAccumulator and
// CompactState on the cold >10^38 / mixed-scale overflow path.
struct WideNumericSum {
  std::array<uint64_t, 6> limbs{};
  uint8_t scale{0};
  bool neg{false};

  [[nodiscard]] bool IsZero() const noexcept;
  [[nodiscard]] static WideNumericSum FromRaw(int64_t hi, uint64_t lo,
                                              uint8_t sc) noexcept;
  [[nodiscard]] static WideNumericSum FromNumeric(const Numeric128& v) noexcept;
  [[nodiscard]] static WideNumericSum FromInt128(platform::Int128 v) noexcept;
  [[nodiscard]] bool MulU64(uint64_t factor) noexcept;
  [[nodiscard]] bool MulPow10(uint8_t exp) noexcept;
  [[nodiscard]] static int CompareMag(const WideNumericSum& a,
                                      const WideNumericSum& b) noexcept;
  [[nodiscard]] Status Add(WideNumericSum rhs);
  [[nodiscard]] StatusOr<Numeric128> ToNumeric128() const;
  [[nodiscard]] double ToDouble() const noexcept;
};

[[nodiscard]] constexpr bool IsVarianceAggregate(
    AggregationType type) noexcept {
  return type == AggregationType::kVarPop ||
         type == AggregationType::kVarSamp ||
         type == AggregationType::kStddevPop ||
         type == AggregationType::kStddevSamp;
}

// Shared shifted Welford / Chan parallel moment state for VAR_*/STDDEV_* (the
// non-null count is stored alongside it by the caller). Anchoring `origin` at
// the first finite sample keeps `mean` (offset from `origin`) centered near
// zero for tightly clustered large inputs (e.g. INT64_MAX - {0..4}, where 1 ULP
// of an unshifted 64-bit-significand ExtendedFloat is 0.5).
struct WelfordState {
  static constexpr size_t kPartialEncodedBytes =
      sizeof(int64_t) + 3 * platform::kExtendedFloatEncodedBytes;

  platform::ExtendedFloat origin{0};
  platform::ExtendedFloat mean{0};  // mean of (x - origin)
  platform::ExtendedFloat m2{0};    // sum of ((x - origin) - mean)^2

  [[nodiscard]] static bool IsNonFinite(platform::ExtendedFloat x) noexcept {
    return platform::IsNaN(x) || platform::IsInf(x);
  }

  static void PoisonNaN(WelfordState* ws) noexcept {
    const platform::ExtendedFloat nan{std::numeric_limits<double>::quiet_NaN()};
    ws->origin = platform::ExtendedFloat{0};
    ws->mean = nan;
    ws->m2 = nan;
  }

  void Add(int64_t* count, platform::ExtendedFloat x) {
    const int64_t prev = *count;
    const int64_t n = prev + 1;
    *count = n;
    if (IsNonFinite(x)) {
      PoisonNaN(this);
      return;
    }
    if (prev == 0) {
      origin = x;
      mean = platform::ExtendedFloat{0};
      m2 = platform::ExtendedFloat{0};
      return;
    }
    if (IsNonFinite(origin) || IsNonFinite(mean) || IsNonFinite(m2)) {
      PoisonNaN(this);
      return;
    }
    const platform::ExtendedFloat shifted = x - origin;
    const platform::ExtendedFloat delta = shifted - mean;
    if (IsNonFinite(shifted) || IsNonFinite(delta)) {
      PoisonNaN(this);
      return;
    }
    mean += delta / static_cast<platform::ExtendedFloat>(n);
    m2 += delta * (shifted - mean);
  }

  // Caller must ensure *count <= INT64_MAX - weight.
  void AddRepeated(int64_t* count, uint32_t weight, platform::ExtendedFloat x) {
    if (weight == 0) return;
    if (weight == 1) {
      Add(count, x);
      return;
    }
    WelfordState single{};
    int64_t single_cnt = 0;
    single.Add(&single_cnt, x);
    Merge(count, static_cast<int64_t>(weight), single);
  }

  // Caller must ensure *dst_count <= INT64_MAX - src_count.
  void Merge(int64_t* dst_count, int64_t src_count, const WelfordState& src) {
    if (src_count <= 0) return;
    if (*dst_count == 0) {
      *this = src;
      *dst_count = src_count;
      return;
    }
    const int64_t total = *dst_count + src_count;
    if (IsNonFinite(origin) || IsNonFinite(mean) || IsNonFinite(m2) ||
        IsNonFinite(src.origin) || IsNonFinite(src.mean) ||
        IsNonFinite(src.m2)) {
      PoisonNaN(this);
      *dst_count = total;
      return;
    }
    const platform::ExtendedFloat delta =
        (src.origin - origin) + (src.mean - mean);
    if (IsNonFinite(delta)) {
      PoisonNaN(this);
      *dst_count = total;
      return;
    }
    const auto n_a = static_cast<platform::ExtendedFloat>(*dst_count);
    const auto n_b = static_cast<platform::ExtendedFloat>(src_count);
    const auto n = static_cast<platform::ExtendedFloat>(total);
    const platform::ExtendedFloat weight = (n_a * n_b) / n;
    mean += delta * (n_b / n);
    m2 += src.m2 + delta * delta * weight;
    *dst_count = total;
  }
};

[[nodiscard]] inline bool FinishVarianceDouble(AggregationType type, int64_t n,
                                               const WelfordState& w,
                                               double* out) {
  const bool samp =
      type == AggregationType::kVarSamp || type == AggregationType::kStddevSamp;
  if (n < (samp ? 2 : 1)) {
    return false;
  }
  const platform::ExtendedFloat clamped =
      w.m2 < platform::ExtendedFloat{0} ? platform::ExtendedFloat{0} : w.m2;
  const platform::ExtendedFloat var =
      clamped / static_cast<platform::ExtendedFloat>(samp ? (n - 1) : n);
  const bool take_sqrt = type == AggregationType::kStddevPop ||
                         type == AggregationType::kStddevSamp;
  *out = static_cast<double>(take_sqrt ? platform::Sqrt(var) : var);
  return true;
}

[[nodiscard]] inline Value FinishVarianceValue(AggregationType type, int64_t n,
                                               const WelfordState& w) {
  double out = 0.0;
  return FinishVarianceDouble(type, n, w, &out) ? Value(out) : Value();
}

[[nodiscard]] Status SerializeWelfordPartial(int64_t count,
                                             const WelfordState& w,
                                             std::string* dst);
[[nodiscard]] Status DeserializeWelfordPartial(std::string_view* src,
                                               int64_t* count_out,
                                               WelfordState* w_out);

struct AggregateAccumulator {
  struct Shape {
    bool distinct_mode{false};
    bool sum_is_uint64{false};
    bool needs_buffer{false};
    std::string resolved_element_type;
  };
  static Shape AnalyzeShape(const AggregateExpression* aggregate,
                            const Schema* input_schema);
  explicit AggregateAccumulator(const AggregateExpression* aggregate,
                                const Schema* input_schema = nullptr)
      : AggregateAccumulator(aggregate, AnalyzeShape(aggregate, input_schema)) {
  }
  AggregateAccumulator(const AggregateExpression* aggregate,
                       const Shape& shape);
  ~AggregateAccumulator();
  AggregateAccumulator(const AggregateAccumulator&) = delete;
  AggregateAccumulator& operator=(const AggregateAccumulator&) = delete;
  AggregateAccumulator(AggregateAccumulator&&) noexcept;
  AggregateAccumulator& operator=(AggregateAccumulator&&) noexcept;
  [[nodiscard]] bool DistinctMode() const { return distinct_mode_; }
  [[nodiscard]] PartialAggMode PartialMode() const noexcept {
    return expression != nullptr ? expression->GetPartialMode()
                                 : PartialAggMode::kNone;
  }

  Status Add(const Value& value);
  [[nodiscard]] bool CanMerge() const;
  Status Merge(const AggregateAccumulator& other);
  [[nodiscard]] bool CanSerializePartial() const noexcept;
  [[nodiscard]] Status SerializePartialState(std::string* dst) const;
  [[nodiscard]] Status MergeSerializedPartialState(std::string_view* src);
  [[nodiscard]] Status MergeSerializedPartialState(std::string_view* src,
                                                   const Shape& shape);
  [[nodiscard]] size_t DistinctIntCount() const;
  bool InsertDistinctInt(int64_t raw);
  void AddDistinctIntBatch(const int64_t* values, size_t n,
                           std::span<const uint64_t> nulls, bool has_nulls,
                           std::span<const uint32_t> selected);
  [[nodiscard]] size_t DistinctDoubleCount() const;
  bool InsertDistinctDouble(double raw);
  void AddDistinctDoubleBatch(const void* values, size_t n,
                              std::span<const uint64_t> nulls, bool has_nulls,
                              std::span<const uint32_t> selected);
  [[nodiscard]] size_t DistinctValueCount() const;
  [[nodiscard]] size_t DistinctRetainedBytes() const;
  bool InsertDistinctValue(Value canonical);
  Status Add(AggregateInput input);
  StatusOr<Value> TryFinish();
  // SUM and AVG can read the same merged transition in either output order.
  [[nodiscard]] StatusOr<Value> TryFinishTotal(AggregationType output) const;
  void SetWideNumeric(const WideNumericSum& w);
  [[nodiscard]] Status SetWelford(int64_t n, const WelfordState& w);
  [[nodiscard]] bool IsDone() const;

  [[nodiscard]] size_t ApproxDistinctRetainedBytesForTest() const noexcept;
  [[nodiscard]] size_t ApproxQuantilesRetainedItemsForTest() const noexcept;

  // Small-cardinality DISTINCT sets stay inline to avoid per-group heap allocs.
  static constexpr size_t kInlineDistinctIntCapacity = 8;
  static_assert(kInlineDistinctIntCapacity <= 255U,
                "inline_distinct_int_count is uint8_t");
  static constexpr size_t kInlineDistinctValueCapacity = 4;

  // Cache line 0 (bytes 0..63): hot fields for COUNT/SUM/AVG and cold-state
  // guards.
  const AggregateExpression* expression;
  AggregationType core_type_{AggregationType::kCount};
  bool total_is_double = false;
  bool total_is_numeric = false;
  bool sum_is_uint64 = false;
  bool saw_nan_{false};
  bool sum_saw_infinite_input_ = false;
  uint8_t inline_distinct_int_count{0};

 private:
  bool distinct_mode_{false};

 public:
  int64_t count = 0;
  std::unique_ptr<ExactF64Sum> total;
  ExactF64Sum& Floating() {
    if (!total) total = std::make_unique<ExactF64Sum>();
    return *total;
  }
  double Rounded() const { return total ? total->Round() : 0.0; }
  // One signed 128-bit total also represents the checked UINT64 domain.
  // At most INT64_MAX non-null INT64 terms fit without intermediate overflow.
  platform::Int128 int_total = 0;
  [[nodiscard]] Status AddSignedSum(platform::Int128 delta, int64_t n = 1) {
    if (n < 0 || count > INT64_MAX - n)
      return StatusError(StatusCode::kIsInfinity, "aggregate count overflow");
    int_total += delta;
    count += n;
    return Status::kSuccess;
  }

 private:
  struct DistinctValueState;
  struct ColdState;
  std::unique_ptr<DistinctValueState> distinct_values_;
  std::unique_ptr<ColdState> cold_;

 public:
  // Cache line 1 (bytes 64..127): MIN/MAX, NUMERIC, and overflow DISTINCT ints.
  Value extreme;
  Numeric128 numeric_total = Numeric128::Zero(0);
  std::unique_ptr<std::unordered_set<int64_t>> distinct_ints;
  // Cache line 2 (bytes 128..191): inline DISTINCT int64/date buffer.
  std::array<int64_t, kInlineDistinctIntCapacity> inline_distinct_ints{};

 private:
  ColdState& EnsureCold();
  Status AddNumericValue(const Numeric128& nv);
  void FlushNumericToDouble();
  [[nodiscard]] StatusOr<Numeric128> FinishNumericTotal() const;
  Status ApplySumAvg(bool is_avg, const Value& value);
  Status MergeSumAvg(const AggregateAccumulator& other, bool is_avg);
  Status TryApplyCore(const Value& value,
                      const std::vector<Value>& trailing_values = {},
                      const std::vector<Value>& order_keys = {});
  Status TryRecordQuantileParam(const std::vector<Value>& trailing_values);
  Status TryRecordLimitParam(const std::vector<Value>& trailing_values);
  Status SketchAdd(const Value& value,
                   const std::vector<Value>& trailing_values);
  Status TrySketchMerge(const Value& sketch_bytes);
  [[nodiscard]] Value FinishSketch(bool extract_count) const;
  Status TryElementwiseApply(const Value& array);
};

// Keep AggregateAccumulator compact (<= 192 B, 3 cache lines) for std::deque.
static_assert(sizeof(AggregateAccumulator) <= 192,
              "AggregateAccumulator regressed above 192 bytes; move rare "
              "fields into AggregateAccumulator::ColdState");

[[nodiscard]] inline bool IsCountStar(const AggregateExpression& aggregate) {
  return aggregate.GetType() == AggregationType::kCount &&
         (!aggregate.Child() ||
          (aggregate.Child()->Type() == TypeTag::kColumnValue &&
           aggregate.Child()->AsColumnValue().GetColumnName().name == "*"));
}

TypeTag ResolveTypeTagInScope(const ExpressionBase& expr, const Scope& scope);
TypeTag PromotedBranchType(const Scope& scope,
                           const std::vector<Expression>& exprs);
Value NormalizeBranchValue(Value value, TypeTag target);

bool DecodeSketch(std::string_view bytes, int* typecode, int64_t* precision,
                  std::vector<std::string>* entries);

std::string SketchBytesOf(const Value& sketch);

StatusOr<Value> TryExtractSketchQuantilesStatic(const Value& sketch,
                                                int64_t number);

using AggregateResultMap =
    std::unordered_map<const AggregateExpression*, Value>;

StatusOr<Value> TryEvaluateFunction(const FunctionCallExpression& call,
                                    const Scope& scope,
                                    const AggregateResultMap* aggregates,
                                    TransactionContext& context,
                                    const CteMap& ctes);

StatusOr<Value> TryEvaluate(const Expression& expression, const Scope& scope,
                            const AggregateResultMap* aggregates,
                            TransactionContext& context, const CteMap& ctes);

// Throwing wrapper retained for callers using the throwing API.
inline Value Evaluate(const Expression& expression, const Scope& scope,
                      const AggregateResultMap* aggregates,
                      TransactionContext& context, const CteMap& ctes) {
  return ExcShimUnwrap(
      TryEvaluate(expression, scope, aggregates, context, ctes), "Evaluate");
}

Schema QualifySchema(const Schema& schema, std::string_view qualifier);

void CollectExpressionColumns(const Expression& expression,
                              std::unordered_set<ColumnName>* columns);

void CollectStatementColumns(const SelectStatement& statement,
                             std::unordered_set<ColumnName>* columns);

std::vector<slot_t> RequiredColumns(const SelectStatement& statement,
                                    const Schema& schema,
                                    bool ignore_star = false);

Schema ProjectSchema(const Schema& schema,
                     const std::vector<slot_t>& projection);

std::string BaseRelationCacheKey(std::string_view table,
                                 const std::vector<slot_t>* projection);

bool ReusesBaseRelation(TransactionContext& context,
                        const SelectSource& source);

std::string ProjectionName(const NamedExpression& projection, size_t index);

ValueType ValueTypeOf(const Value& value);

}  // namespace tinylamb::relational_detail

#endif  // TINYLAMB_EXECUTOR_DETAIL_EXPRESSION_EVAL_HPP
