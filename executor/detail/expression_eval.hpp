/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_EXPRESSION_EVAL_HPP
#define TINYLAMB_EXECUTOR_DETAIL_EXPRESSION_EVAL_HPP

#include <array>
#include <cmath>
#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "common/constants.hpp"
#include "common/exc_shim.hpp"
#include "common/platform/extended_float.hpp"
#include "common/status_or.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "query/statement.hpp"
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

// Throwing wrapper retained for callers using the throwing API.
inline Value Lookup(const ColumnName& name, const Scope& scope) {
  return ExcShimUnwrap(TryLookup(name, scope), "Lookup");
}
bool Like(std::string_view value, std::string_view pattern);
StatusOr<Value> TryBinary(BinaryOperation operation, const Value& left,
                          const Value& right);

// Throwing wrapper retained for callers using the throwing API.
inline Value Binary(BinaryOperation operation, const Value& left,
                    const Value& right) {
  return ExcShimUnwrap(TryBinary(operation, left, right), "Binary");
}

bool ContainsAggregate(const Expression& expression);

void CollectAggregates(const Expression& expression,
                       std::vector<const AggregateExpression*>* aggregates,
                       std::unordered_set<const AggregateExpression*>* seen);

// One row fed into an aggregate.  `order_keys` carries the evaluated inner
// ORDER BY terms and `condition` the HAVING MAX/MIN condition value; both are
// only populated when the aggregate declares them.  `trailing_values` carries
// evaluated trailing arguments (COVAR's second input, sketch precision /
// count parameters).
struct AggregateInput {
  Value value;
  std::vector<Value> order_keys;
  Value condition;
  Value auxiliary;  // STRING_AGG delimiter
  std::vector<Value> trailing_values;
};

// DISTINCT semantics: all NaNs collapse to one entry and -0 folds to +0.
struct DistinctValueHash {
  size_t operator()(const Value& value) const;
};
struct DistinctValueEqual {
  bool operator()(const Value& left, const Value& right) const;
};
using DistinctValueSet =
    std::unordered_set<Value, DistinctValueHash, DistinctValueEqual>;

// DISTINCT/GROUP-BY key normalization: every NaN collapses to one canonical
// bit pattern and negative zero folds to +0, matching SQL equality semantics
// where raw IEEE bit patterns would otherwise count NaNs as distinct.
[[nodiscard]] Value CanonicalDistinctValue(const Value& value);

// SQL equality for group keys: NaN equals NaN and -0 equals +0 — the same
// canonicalization Value::operator== already applies to kDouble cells; the
// explicit branch keeps the intent visible next to CanonicalDistinctValue.
// NULL equals NULL (a NULL group key is one group), and two keys of
// different arity never match.
struct GroupKeyEqual {
  bool operator()(const Row& a, const Row& b) const;
};

// Transparent hash/equal pair: lets a grouped-aggregation index probe with the
// scratch key vector directly, avoiding a Row construction per probe. The
// vector overload reproduces std::hash<Row> bit-for-bit.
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

// The one grouped-aggregation index: canonicalized group key -> group slot.
// Shared by the relational path's grouping loop and the physical grouped
// aggregation shapes (executor/grouped_aggregate.hpp) so both agree on what
// "the same group" means.
using GroupKeyMap = std::unordered_map<Row, size_t, GroupKeyTransparentHash,
                                       GroupKeyTransparentEqual>;

inline StatusOr<double> CheckedDoubleSumAdd(double lhs, double rhs) {
  const double result = lhs + rhs;
  if (std::isinf(result) && std::isfinite(lhs) && std::isfinite(rhs)) {
    return StatusError(StatusCode::kIsInfinity,
                       "SUM overflow: result is infinite");
  }
  return result;
}

// Bounded-memory HyperLogLog++ sketch for APPROX_COUNT_DISTINCT (AGG-05).
// Uses an exact sparse set up to `kSparseCap` canonical distinct values and
// promotes seamlessly to a fixed 16 KiB (p=14, 16384 registers) HLL++ table.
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

// Bounded-memory generic KLL compactor sketch for APPROX_QUANTILES (AGG-05).
// Retains exact endpoints (`min_val`, `max_val`) and stays exact up to
// `2 * kBaseK` inputs before compacting with deterministic alternating parity.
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
  bool saw_timestamp_text{false};
  ValueType first_non_null_type{ValueType::kNull};
  std::vector<std::vector<Value>> levels;
  std::vector<uint8_t> level_parity;
};

// The layout mirrors the per-stat switch structure for readability.
// NOLINTNEXTLINE(clang-analyzer-optin.performance.Padding)
struct AggregateAccumulator {
  // Per-aggregate classification hoisted out of the per-group constructor.
  // The string scans here (array element type, SUM column-name lowering,
  // buffer need) are identical for every group of one aggregate, so
  // multi-million-group builds compute them once and construct from the
  // shared Shape instead of re-deriving it per group.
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
  // Distinct-set handle: the hash set is allocated lazily.  COUNT/SUM
  // (DISTINCT) over INT64/DATE values never touch it (they use the inline
  // int array below), and materializing one per group cost a heap
  // allocation per group on multi-million-group aggregations.
  [[nodiscard]] bool DistinctMode() const { return distinct_mode_; }
  DistinctValueSet& EnsureDistinctSet();

  // Row-at-a-time accumulation for streaming aggregates.
  Status Add(const Value& value);
  // Parallel-build reduction: true when the accumulator keeps only streaming
  // scalar state (no DISTINCT set, no buffered rows) and Merge is allowed.
  [[nodiscard]] bool CanMerge() const;
  // Merges `other`'s streaming state into this accumulator.  Both sides must
  // satisfy CanMerge().  Double totals may associate differently than a
  // serial pass (parallel aggregation semantics); integer overflow and SUM
  // infinity still raise exactly like Add.
  Status Merge(const AggregateAccumulator& other);
  // Serializes/merges partial state for OOC partitioned aggregation (only true
  // for non-DISTINCT scalar/associative aggregates without buffered clauses).
  [[nodiscard]] bool CanSerializePartial() const noexcept;
  [[nodiscard]] Status SerializePartialState(std::string* dst) const;
  [[nodiscard]] Status MergeSerializedPartialState(std::string_view* src);
  // Overload used by OOC sinks that already computed the per-aggregate Shape
  // once: avoids re-running AnalyzeShape (string scans) on every partial-state
  // merge.
  [[nodiscard]] Status MergeSerializedPartialState(std::string_view* src,
                                                   const Shape& shape);
  // Total distinct int64/date values tracked (inline array + overflow set).
  [[nodiscard]] size_t DistinctIntCount() const;
  // Inserts one int64/date distinct value; false when it was already present.
  bool InsertDistinctInt(int64_t raw);
  // Total distinct non-integer values tracked (inline array + overflow set).
  [[nodiscard]] size_t DistinctValueCount() const;
  // Conservative retained bytes of the live DISTINCT sets (hash-node overhead
  // plus each value's footprint; VARCHAR/ARRAY payloads are charged by
  // EstimateValueMemoryBytes). Used by the OOC skew path to charge real group
  // memory rather than a flat per-entry floor.
  [[nodiscard]] size_t DistinctRetainedBytes() const;
  // Inserts one canonicalized non-integer distinct value
  // (CanonicalDistinctValue already applied); false when already present.
  bool InsertDistinctValue(Value canonical);
  // Full-input accumulation: buffers rows for aggregates that need whole-group
  // context (HAVING modifier, inner ORDER BY/LIMIT, ARRAY_AGG, STRING_AGG).
  Status Add(AggregateInput input);
  // Finalization may replay buffered input and sort group-local storage.
  StatusOr<Value> TryFinish();
  [[nodiscard]] bool IsDone() const;

  // Observability helpers for bounded-memory APPROX_* sketch tests (AGG-05).
  [[nodiscard]] size_t ApproxDistinctRetainedBytesForTest() const noexcept;
  [[nodiscard]] size_t ApproxQuantilesRetainedItemsForTest() const noexcept;

  // COUNT(DISTINCT int64/date) state.  Most groups hold only a handful of
  // distinct values (TPC-H Q21: ~3.4 per l_orderkey group across 2.9M
  // groups), so small cardinalities live in an inline array scanned linearly
  // and only overflow promotes to a hash set; a per-group unordered_set would
  // otherwise cost several heap allocations per group.
  static constexpr size_t kInlineDistinctIntCapacity = 8;
  static_assert(kInlineDistinctIntCapacity <= 255U,
                "inline_distinct_int_count is uint8_t");
  // Non-integer DISTINCT values use the same inline-then-promote shape inside
  // the lazily allocated DistinctValueState so non-DISTINCT and integer-only
  // accumulators do not carry 144 bytes of inline Value storage per group.
  static constexpr size_t kInlineDistinctValueCapacity = 4;

  // Cache line 0 (bytes 0..63): hot fields for COUNT/SUM/AVG and cold-state
  // guards.
  const AggregateExpression* expression;
  // Cached expression->GetType(): the per-row Add path consulted the virtual
  // two or three times per input row on multi-million-row GROUP BY builds.
  AggregationType core_type_{AggregationType::kCount};
  bool total_is_double = false;
  bool total_is_numeric = false;
  // UINT64 values share the INT64 storage slot; retain the SQL domain for
  // declared UINT64 columns so SUM can detect unsigned overflow instead of
  // summing the signed bit pattern.
  bool sum_is_uint64 = false;
  // GoogleSQL MIN/MAX: a NaN input poisons the result.
  bool saw_nan_{false};
  // SUM over doubles: a finite-input sum that reaches infinity overflows and
  // must raise; infinite inputs themselves are legal and stay inf.
  bool sum_saw_infinite_input_ = false;
  uint8_t inline_distinct_int_count{0};

 private:
  // True when the aggregate carries DISTINCT; `distinct_values_` /
  // `distinct_ints` materialize lazily on first insert.
  bool distinct_mode_{false};

 public:
  int64_t count = 0;
  // Integer sums accumulate exactly here (int64 with overflow checks);
  // `total` only carries double inputs.
  int64_t int_total = 0;
  double total = 0.0;
  uint64_t uint_total = 0;

 private:
  struct DistinctValueState;
  struct ColdState;
  // Lazily allocated on the first non-integer DISTINCT insert (or
  // EnsureDistinctSet()), keeping COUNT/SUM/AVG/MIN/MAX and integer DISTINCT
  // accumulators free of the inline Value array.
  std::unique_ptr<DistinctValueState> distinct_values_;
  // Lazily allocated for rare or buffered aggregates (ARRAY_AGG, STRING_AGG,
  // BIT_*, ARRAY_CONCAT_AGG, ELEMENTWISE_*, stats, APPROX_*, MODE, HLL/KLL,
  // PERCENTILE_*, ANY_VALUE, or buffered inner ORDER BY/LIMIT/HAVING).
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
  Status TryApplyCore(const Value& value,
                      const std::vector<Value>& trailing_values = {},
                      const std::vector<Value>& order_keys = {});
  // Throwing wrapper retained for callers using the throwing API.
  void ApplyCore(const Value& value, const std::vector<Value>& trailing = {},
                 const std::vector<Value>& order = {}) {
    ExcShimCheck("ApplyCore", TryApplyCore(value, trailing, order));
  }

  Status TryRecordQuantileParam(const std::vector<Value>& trailing_values);
  // Throwing wrapper retained for callers using the throwing API.
  void RecordQuantileParam(const std::vector<Value>& t) {
    ExcShimCheck("RecordQuantileParam", TryRecordQuantileParam(t));
  }
  Status TryRecordLimitParam(const std::vector<Value>& trailing_values);
  // Throwing wrapper retained for callers using the throwing API.
  void RecordLimitParam(const std::vector<Value>& t) {
    ExcShimCheck("RecordLimitParam", TryRecordLimitParam(t));
  }
  Status SketchAdd(const Value& value,
                   const std::vector<Value>& trailing_values);
  Status TrySketchMerge(const Value& sketch_bytes);
  // Throwing wrapper retained for callers using the throwing API.
  void SketchMerge(const Value& sketch_bytes) {
    ExcShimCheck("SketchMerge", TrySketchMerge(sketch_bytes));
  }
  // HLL_COUNT.MERGE folds EXTRACT into the aggregate; MERGE_PARTIAL returns
  // the merged sketch bytes instead.
  [[nodiscard]] Value FinishSketch(bool extract_count) const;
  Status TryElementwiseApply(const Value& array);
  // Throwing wrapper retained for callers using the throwing API.
  void ElementwiseApply(const Value& array) {
    ExcShimCheck("ElementwiseApply", TryElementwiseApply(array));
  }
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
