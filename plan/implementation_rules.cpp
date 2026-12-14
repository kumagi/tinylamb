/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/implementation_rules.hpp"

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <limits>
#include <memory>
#include <optional>
#include <ranges>
#include <set>
#include <sstream>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "aggregation_plan.hpp"
#include "apply_plan.hpp"
#include "band_join_plan.hpp"
#include "bitmap_scan_plan.hpp"
#include "common/constants.hpp"
#include "common/join_kind.hpp"
#include "common/log_message.hpp"
#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/set_operation.hpp"
#include "common/status_or.hpp"
#include "distinct_plan.hpp"
#include "empty_plan.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/hash_join_mode.hpp"
#include "expression/binary_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "full_scan_plan.hpp"
#include "incremental_sort_plan.hpp"
#include "index/index.hpp"
#include "index_only_scan_plan.hpp"
#include "index_scan_plan.hpp"
#include "index_skip_scan_plan.hpp"
#include "late_materialization_join_plan.hpp"
#include "limit_plan.hpp"
#include "merge_join_plan.hpp"
#include "minmax_index_plan.hpp"
#include "multi_index_covering_scan_plan.hpp"
#include "plan/cascades.hpp"
#include "plan/parallel_thresholds.hpp"
#include "plan/plan.hpp"
#include "plan/product_plan.hpp"
#include "plan/relation_rename_plan.hpp"
#include "plan/relational_plan.hpp"
#include "projection_plan.hpp"
#include "query/query_data.hpp"
#include "query/statement.hpp"
#include "recursive_cte_plan.hpp"
#include "sample_plan.hpp"
#include "selection_plan.hpp"
#include "set_operation_plan.hpp"
#include "skip_scan_distinct_plan.hpp"
#include "sort_distinct_plan.hpp"
#include "sort_plan.hpp"
#include "table/full_scan_iterator.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "table/tlcs_file.hpp"
#include "topn_plan.hpp"
#include "type/collation.hpp"
#include "type/column_name.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"
#include "unnest_plan.hpp"
#include "values_plan.hpp"
#include "window_plan.hpp"
#include "zigzag_join_plan.hpp"

namespace tinylamb {
namespace {

// Estimates the local cost of a full table scan from projected byte width,
// optional TLCS compression/zone-map block pruning, and parallel worker DOP.
[[nodiscard]] double ComputeFullScanLocalCost(
    const Table& table, const TableStatistics& statistics,
    const FullScanPlan& base_scan, size_t access_rows, bool narrow_scan,
    const cascades::PhysicalProperties& required, size_t scan_limit) {
  const size_t table_bytes =
      std::max<size_t>(1, cascades::EstimateSchemaRowBytes(table.GetSchema(),
                                                           /*floor_bytes=*/0));
  const size_t read_bytes = std::min(
      table_bytes,
      narrow_scan
          ? std::max<size_t>(1, cascades::EstimateSchemaRowBytes(
                                    base_scan.GetSchema(), /*floor_bytes=*/0))
          : table_bytes);
  // Anchor wide-row scaling on a 2-INT64 baseline (32 B) so point/clustered
  // index tradeoffs on narrow tables keep their calibration while wider tables
  // pay proportionally more per scanned row.
  constexpr double kBaselineRowBytes = 32.0;
  const double table_width_scale = std::clamp(
      std::sqrt(static_cast<double>(table_bytes) / kBaselineRowBytes), 1.0,
      4.0);
  const double col_byte_ratio = std::clamp(
      static_cast<double>(read_bytes) / static_cast<double>(table_bytes), 0.1,
      1.0);

  const std::shared_ptr<const TlcsFile> tlcs = table.GetBackingTlcsStore();
  // Columnar TLCS skips untouched columns cleanly; row/PAX scans still walk
  // tuple headers even when unprojected attributes skip deserialization.
  const double projection_factor = tlcs != nullptr
                                       ? (0.15 + 0.85 * col_byte_ratio)
                                       : (0.4 + 0.6 * col_byte_ratio);

  double tlcs_factor = 1.0;
  if (tlcs != nullptr) {
    constexpr double kTlcsCompressionFactor = 0.5;
    double zone_map_factor = 1.0;
    const uint32_t block_count = tlcs->BlockCount();
    const std::vector<IntegerPeekCompare>& scan_peeks =
        base_scan.PeekCompares();
    if (block_count > 0 && !scan_peeks.empty()) {
      constexpr uint32_t kMaxSampleBlocks = 64;
      const uint32_t step =
          block_count <= kMaxSampleBlocks
              ? 1
              : (block_count + kMaxSampleBlocks - 1) / kMaxSampleBlocks;
      uint32_t sampled = 0;
      uint32_t matched = 0;
      for (uint32_t blk = 0; blk < block_count; blk += step) {
        ++sampled;
        if (tlcs->BlockMatchesZoneMaps(blk, &scan_peeks, nullptr, std::nullopt,
                                       nullptr, &table.GetSchema())) {
          ++matched;
        }
      }
      if (sampled > 0) {
        zone_map_factor = std::max(
            0.05, static_cast<double>(matched) / static_cast<double>(sampled));
      }
    }
    tlcs_factor = kTlcsCompressionFactor * zone_map_factor;
  }

  // Parallel scans overlap page decode across workers but remain bounded by
  // memory bandwidth and coordinator handoff; keep the speedup modest so
  // selective ParallelIndexScan ranges remain preferred over full scans.
  size_t target_dop = 1;
  if (!required.require_row_position &&
      scan_limit == std::numeric_limits<size_t>::max() &&
      statistics.Rows() >= kParallelScanMinRows &&
      ::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_PARALLEL_SCAN") ==
          nullptr) {
    size_t tasks = std::max<size_t>(1, (statistics.Rows() + 16383) / 16384);
    if (tlcs != nullptr && tlcs->BlockCount() > 0) {
      tasks = std::max(tasks, static_cast<size_t>(tlcs->BlockCount()));
    }
    target_dop = ParallelWorkerCount(tasks);
  }
  const double dop_factor =
      target_dop <= 1
          ? 1.0
          : std::max(0.75,
                     1.0 / (1.0 + 0.08 * static_cast<double>(target_dop - 1)));

  return 16.0 + static_cast<double>(access_rows) * table_width_scale *
                    projection_factor * tlcs_factor * dop_factor;
}

// Narrow full scans to the required columns at the iterator. Default ON;
// set TINYLAMB_SCAN_PROJECTION=0 / false / off to disable (A/B hatch).
bool ScanProjectionEnabled() {
  const char* raw = ::tinylamb::platform::GetEnv("TINYLAMB_SCAN_PROJECTION");
  if (raw == nullptr) {
    return true;
  }
  const std::string_view value(raw);
  if (value == "0") {
    return false;
  }
  if (value.size() == 5 && (value[0] == 'f' || value[0] == 'F') &&
      (value[1] == 'a' || value[1] == 'A') &&
      (value[2] == 'l' || value[2] == 'L') &&
      (value[3] == 's' || value[3] == 'S') &&
      (value[4] == 'e' || value[4] == 'E')) {
    return false;
  }
  if (value.size() == 3 && (value[0] == 'o' || value[0] == 'O') &&
      (value[1] == 'f' || value[1] == 'F') &&
      (value[2] == 'f' || value[2] == 'F')) {
    return false;
  }
  return true;
}

// Diagnostic gate for join-order quality investigations (zero cost when
// unset): prints per-key selectivity inputs and hash-join orientation
// candidates so a collapsed estimate or a wrong build side is visible.
bool JoinCardinalityDebug() {
  static const bool join_card_debug =
      ::tinylamb::platform::GetEnv("TINYLAMB_JOIN_CARD_DEBUG") != nullptr;
  return join_card_debug;
}

using cascades::BestPlan;
using cascades::PhysicalProperties;
using cascades::PlanAlternative;

// True when any subexpression is a subquery: join residuals must stay
// side-effect free scalar comparisons because the merge executor evaluates
// them through the plain AST path.
bool ResidualContainsQuery(const Expression& expression) {
  if (!expression) {
    return false;
  }
  if (expression->Type() == TypeTag::kQueryExp) {
    return true;
  }
  return std::ranges::any_of(
      ExpressionChildren(expression),
      [](const Expression& child) { return ResidualContainsQuery(child); });
}

// Pushdown safety: moving a conjunct below a join changes how often it
// evaluates (once per child row instead of once per candidate pair). That is
// observable for volatile functions like RANDOM(), and also for deterministic
// but throwing expressions (CAST of non-numeric text, division by zero,
// overflow): below the join they are evaluated for child rows that have no
// matching pair, so an error appears that the original plan never raised.
// "immutable" is not synonymous with "cannot throw".
bool DeterministicForPushdown(const Expression& expression) {
  if (!ExpressionCannotThrowForPlanner(expression)) {
    return false;
  }
  if (expression->Type() == TypeTag::kFunctionCallExp &&
      GetFunctionVolatility(
          expression->AsFunctionCallExpression().FuncName()) !=
          Volatility::kImmutable) {
    return false;
  }
  return std::ranges::all_of(
      ExpressionChildren(expression),
      [](const Expression& child) { return DeterministicForPushdown(child); });
}

size_t RowEstimate(double rows);

struct Range {
  std::optional<Value> min;
  std::optional<Value> max;
  // Bounds are only index seek keys (always inclusive); the scan rechecks the
  // original predicate, so the planner deliberately does not distinguish open
  // from closed endpoints. `<` and `<=` therefore share one estimate and no
  // inclusivity state needs to be carried here.
  enum class Direction : bool { kRight, kLeft };

  void Update(BinaryOperation operation, const Value& value,
              Direction direction) {
    // A comparison against a literal NULL constant evaluates to UNKNOWN for
    // every row, so it proves nothing about the column's range: leave the
    // envelope unconstrained (the Selection above the scan drops the rows).
    // Without this guard the min/max narrowing below runs Value::operator<
    // (ExcShim) with a NULL bound and planning aborts with
    // "Different type cannot be compared." on e.g. `WHERE a > NULL`.
    if (value.IsNull() || value.IsCaseInsensitive() ||
        value.type == ValueType::kArray || value.type == ValueType::kStruct) {
      return;
    }
    switch (operation) {
      case BinaryOperation::kEquals:
        min = max = value;
        return;
      case BinaryOperation::kNotEquals:
        // `a != v` removes a point, not a prefix: one inclusive [min,max] seek
        // envelope cannot express both remaining sides. Widening one side to
        // cover the hole would change the rows actually visited, so leave the
        // bounds alone and let the residual recheck drop v. The row estimate
        // is NOT taken from this seek envelope: ScanAlternatives prices an
        // unconstrained scan with statistics.Rows() * filter_selectivity,
        // which already discounts the != predicate, so a selective != does
        // not force a full-cardinality estimate or an unbounded seek cost.
        return;
      case BinaryOperation::kLessThan:
      case BinaryOperation::kGreaterThan: {
        const bool upper = (direction == Direction::kRight &&
                            operation == BinaryOperation::kLessThan) ||
                           (direction == Direction::kLeft &&
                            operation == BinaryOperation::kGreaterThan);
        if (upper) {
          if (!max || value < *max) {
            max = value;
          }
        } else {
          if (!min || *min < value) {
            min = value;
          }
        }
        return;
      }
      case BinaryOperation::kLessThanEquals:
      case BinaryOperation::kGreaterThanEquals: {
        const bool upper = (direction == Direction::kRight &&
                            operation == BinaryOperation::kLessThanEquals) ||
                           (direction == Direction::kLeft &&
                            operation == BinaryOperation::kGreaterThanEquals);
        // Same bounds as the strict form: endpoint inclusivity is enforced by
        // the residual predicate, not by the seek key.
        if (upper) {
          if (!max || value < *max) {
            max = value;
          }
        } else {
          if (!min || *min < value) {
            min = value;
          }
        }
        return;
      }
      default:
        return;
    }
  }
};

enum class JoinAlternativeKind : uint8_t {
  kInner,
  kSemi,
  kAnti,
  kLeftOuter,
  kRightOuter,
  kFullOuter,
};

template <typename T>
bool Covered(const std::unordered_set<T>& available,
             const std::unordered_set<T>& required) {
  return std::ranges::all_of(
      required, [&](const T& value) { return available.contains(value); });
}

// Selectivity of a (possibly null) predicate; 1.0 when absent. Estimator
// limitation: equality/range heuristics from per-column NDV, no histograms.
double Selectivity(const TableStatistics& stats, const Schema& schema,
                   const Expression& predicate) {
  if (!predicate) {
    return 1.0;
  }
  return std::clamp(stats.EstimateSelectivity(schema, predicate), 0.0, 1.0);
}

bool ContainsAggregateExpression(const Expression& expression) {
  if (!expression) {
    return false;
  }
  if (expression->Type() == TypeTag::kAggregateExp) {
    return true;
  }
  return std::ranges::any_of(ExpressionChildren(expression),
                             ContainsAggregateExpression);
}

bool ContainsWindowFunctionExpression(const Expression& expression) {
  if (!expression) {
    return false;
  }
  if (expression->Type() == TypeTag::kWindowFunctionExp) {
    return true;
  }
  return std::ranges::any_of(ExpressionChildren(expression),
                             ContainsWindowFunctionExpression);
}

bool CanPushLimitIntoFullScan(const Expression& filter,
                              const PhysicalProperties& required,
                              const cascades::RuleContext& context) {
  if (filter || context.query == nullptr || context.query->limit_count_ == 0 ||
      context.query->distinct_ || !context.query->grouping_keys_.empty() ||
      !context.query->order_expressions_.empty() ||
      // TABLESAMPLE is applied AFTER the scan, so truncating the scan input
      // changes which rows are even eligible for sampling (REPEATABLE draws
      // from a different population). The statement-level LimitPlan applies
      // LIMIT to the sampled output instead.
      !context.query->samples_.empty() ||
      required.limit_hint == std::numeric_limits<size_t>::max() ||
      required.limit_hint == 0) {
    return false;
  }
  // Aggregation must see every input row even when its result has a LIMIT.
  // Window functions are equally input-holistic: the default frame is the
  // whole partition, and any frame reaching past the current row
  // (UNBOUNDED FOLLOWING, LEAD, NTILE, CUME_DIST, ...) reads rows the
  // limit prefix would truncate away.
  return !std::ranges::any_of(
             context.query->select_,
             [](const auto& output) {
               return ContainsAggregateExpression(output.expression) ||
                      ContainsWindowFunctionExpression(output.expression);
             }) &&
         !ContainsAggregateExpression(context.query->qualify_) &&
         !ContainsWindowFunctionExpression(context.query->qualify_);
}

std::optional<Value> IndexBoundConstantForColumn(const Column& col,
                                                 const Value& constant) {
  if (constant.IsNull() || constant.type != col.Type() ||
      constant.IsUnsigned() != col.IsUnsigned() ||
      col.Type() == ValueType::kArray || col.Type() == ValueType::kStruct ||
      col.IsVector()) {
    return std::nullopt;
  }
  if (col.GetCollation() == static_cast<uint8_t>(Collation::kCaseInsensitive)) {
    if (constant.Collation() == static_cast<uint8_t>(Collation::kBinary)) {
      return std::nullopt;
    }
    if (constant.type == ValueType::kVarChar && !constant.IsInterval()) {
      return Value(FoldCaseForCollation(constant.value.varchar_value));
    }
    return constant;
  }
  if (constant.IsCaseInsensitive()) {
    return std::nullopt;
  }
  return constant;
}

std::optional<std::pair<std::string, std::string>> LikePrefixBounds(
    std::string_view pattern, bool case_insensitive = false) {
  if (pattern.empty()) {
    return std::nullopt;
  }
  // Any non-empty literal ASCII prefix before the first wildcard ('%', '_', or
  // escape '\') bounds the index seek to [prefix, next_prefix), while the
  // full LIKE predicate remains as a residual filter.
  const size_t first_wildcard = pattern.find_first_of("%_\\");
  const std::string_view raw_prefix = first_wildcard == std::string_view::npos
                                          ? pattern
                                          : pattern.substr(0, first_wildcard);
  if (raw_prefix.empty()) {
    return std::nullopt;
  }
  for (const char byte : raw_prefix) {
    // The storage comparison currently has no collation contract. Restrict
    // the rewrite to byte-stable ASCII so a locale/UTF-8 collation cannot
    // turn the computed half-open range into a different language predicate.
    if (static_cast<unsigned char>(byte) >= 0x80) {
      return std::nullopt;
    }
  }
  std::string lower = case_insensitive ? FoldCaseForCollation(raw_prefix)
                                       : std::string(raw_prefix);
  // All bytes are ASCII (< 0x80) by the check above, so incrementing the last
  // byte can never carry. A trailing DEL (0x7f) is the exception: incrementing
  // it crosses 0x80, leaving the ASCII domain the caller relies on, and this
  // Range is an inclusive seek key, so UTF-8 lead/continuation bytes would be
  // pulled into the seek range (the residual would drop them, but the cost
  // would be skewed). Decline the rewrite and let the residual decide.
  if (static_cast<unsigned char>(lower.back()) == 0x7f) {
    return std::nullopt;
  }
  std::string upper = lower;
  ++upper.back();
  return std::pair{std::move(lower), std::move(upper)};
}

// Smallest non-NULL value in memcomparable index key order for `col`.
// Because memcomparable NULL encodes as tag 0 (strictly below every typed
// value) while IndexScanIterator::EncodeParts stops at Value::IsNull(), an
// upper-only seek bound [..MinNonNullValueForColumn(col)] covers all NULL
// entries (and at most that single boundary value, which the residual IS NULL
// predicate rejects) while skipping the rest of the index.
std::optional<Value> MinNonNullValueForColumn(const Column& col) {
  switch (col.Type()) {
    case ValueType::kInt64:
      if (col.IsUnsigned()) {
        return Value(int64_t{0}).WithUnsigned();
      }
      return Value(std::numeric_limits<int64_t>::min());
    case ValueType::kDate:
      return Value::DateFromDays(std::numeric_limits<int64_t>::min());
    case ValueType::kVarChar:
      return Value(std::string());
    case ValueType::kBytes:
      return Value::Bytes(std::string());
    case ValueType::kDouble:
      return Value(-std::numeric_limits<double>::infinity());
    case ValueType::kNull:
    case ValueType::kArray:
    case ValueType::kStruct:
    case ValueType::kNumeric:
      return std::nullopt;
  }
  return std::nullopt;
}

// Memo expressions may be deeper than the original parser-bounded AST after
// CTE inline / derived flattening, so guard these walks explicitly.
constexpr size_t kMaxImplementationRuleDepth = 512;
thread_local size_t tls_impl_rule_depth = 0;
struct
    ImplementationRuleDepthGuard {  // NOLINT(cppcoreguidelines-special-member-functions)
  bool entered{false};
  ImplementationRuleDepthGuard() {
    if (tls_impl_rule_depth < kMaxImplementationRuleDepth) {
      ++tls_impl_rule_depth;
      entered = true;
    }
  }
  ~ImplementationRuleDepthGuard() {
    if (entered) {
      --tls_impl_rule_depth;
    }
  }
};

// Rewrites column qualifiers matching `from_schema` into `to_schema` (used both
// to translate query relation names down to physical table names and to clear
// physical table qualifiers before matching bare ColumnNames on base schemas).
Expression RewriteColumnQualifiers(
    const Expression& expression,  // NOLINT(misc-no-recursion) // AST rewrite
                                   // recursion mirrors expression tree depth;
                                   // bounded by parser depth guard.
    std::string_view from_schema, std::string_view to_schema) {
  ImplementationRuleDepthGuard depth_guard;
  if (!expression || from_schema == to_schema || !depth_guard.entered) {
    return expression;
  }
  if (expression->Type() == TypeTag::kColumnValue) {
    ColumnName column = expression->AsColumnValue().GetColumnName();
    if (column.schema == from_schema) {
      column.schema = to_schema;
      return ColumnValueExp(column);
    }
    return expression;
  }
  std::vector<Expression> children;
  children.reserve(ExpressionChildren(expression).size());
  for (const Expression& child : ExpressionChildren(expression)) {
    children.push_back(RewriteColumnQualifiers(child, from_schema, to_schema));
  }
  return WithExpressionChildren(expression, std::move(children));
}

// Rewrites column qualifiers equal to `relation` into `physical`. Scan-level
// machinery (range extraction, executor evaluation) speaks physical table
// names while memo conjuncts speak relation identities (Phase 8).
Expression QualifyDown(const Expression& expression,
                       const std::string& relation, std::string_view physical) {
  return RewriteColumnQualifiers(expression, relation, physical);
}

// Rewrites every column reference to its ordinal ("#<offset>") in `schema`,
// so two spellings of the same conjunct — physical table name vs query
// alias — canonicalize identically while predicates over different columns
// can never collide the way qualifier-stripping allowed (t1.a = t1.b and
// x.a = y.b both used to collapse to "a = b").  References that do not
// resolve keep a "?"-marked spelling: distinct unresolved names still
// compare unequal and identical ones still match.  Used by the "selection"
// rule to recognize that the child plan already applies exactly this filter.
Expression CanonicalizeFilterColumns(
    const Expression& expression,
    const Schema& schema) {  // NOLINT(misc-no-recursion) // AST rewrite
                             // recursion mirrors expression tree depth;
                             // bounded by parser depth guard.
  ImplementationRuleDepthGuard depth_guard;
  if (!expression || !depth_guard.entered) {
    return expression;
  }
  if (expression->Type() == TypeTag::kColumnValue) {
    const ColumnName column = expression->AsColumnValue().GetColumnName();
    const int offset = schema.Offset(column);
    return ColumnValueExp(ColumnName("", offset >= 0
                                             ? "#" + std::to_string(offset)
                                             : "?" + column.ToString()));
  }
  std::vector<Expression> children;
  const std::vector<Expression> original = ExpressionChildren(expression);
  children.reserve(original.size());
  bool changed = false;
  for (const Expression& child : original) {
    Expression canonical = CanonicalizeFilterColumns(child, schema);
    changed |= canonical.get() != child.get();
    children.push_back(std::move(canonical));
  }
  return changed ? WithExpressionChildren(expression, std::move(children))
                 : expression;
}

// True when both predicates select the same rows of the same child output.
// Each side is canonicalized against the schema its columns actually
// resolve against — the pushed filter sees the physical schema below any
// renames, the logical predicate sees the child plan's (possibly renamed)
// schema — so alias-vs-physical spellings of one conjunct still match while
// different column pairs can no longer collide.
bool SameFilterIgnoringQualifier(const Expression& left,
                                 const Expression& right,
                                 const Schema& left_schema,
                                 const Schema& right_schema) {
  if (!left || !right) {
    return !left && !right;
  }
  if (left->ToString() == right->ToString()) {
    return true;
  }
  return CanonicalizeFilterColumns(left, left_schema)->ToString() ==
         CanonicalizeFilterColumns(right, right_schema)->ToString();
}

// Wraps a scan-level candidate so its output schema is named by the relation
// identity instead of the physical table (self-join support): rows stream
// through unchanged while downstream operators resolve `alias.column`
// references against the renamed schema.
Plan RenameToRelation(Plan candidate, const std::string& relation,
                      std::string_view physical) {
  if (relation == physical) {
    return candidate;
  }
  // Positional pass-through rename; IsOrderedBy translates requests back to
  // physical names so index-provided order stays visible above the rename.
  return std::make_shared<RelationRenamePlan>(std::move(candidate), relation,
                                              std::string(physical));
}

bool SameColumnLayout(const Schema& left, const Schema& right) {
  if (left.ColumnCount() != right.ColumnCount()) {
    return false;
  }
  for (size_t i = 0; i < left.ColumnCount(); ++i) {
    if (left.GetColumn(i).Name() != right.GetColumn(i).Name()) {
      return false;
    }
  }
  return true;
}

bool IsIdentityProjection(const Schema& child_schema,
                          const std::vector<NamedExpression>& columns) {
  if (columns.size() != child_schema.ColumnCount()) {
    return false;
  }
  for (size_t i = 0; i < columns.size(); ++i) {
    const Expression& expr = columns[i].expression;
    if (!expr || expr->Type() != TypeTag::kColumnValue) {
      return false;
    }
    const ColumnName& ref = expr->AsColumnValue().GetColumnName();
    if (child_schema.Offset(ref) != static_cast<int>(i)) {
      return false;
    }
  }
  return true;
}

Plan RemoveIdentityProjection(Plan child,
                              const std::vector<NamedExpression>& columns) {
  Plan projection = std::make_shared<ProjectionPlan>(child, columns);
  return IsIdentityProjection(child->GetSchema(), columns) &&
                 SameColumnLayout(projection->GetSchema(), child->GetSchema())
             ? std::move(child)
             : std::move(projection);
}

double EstimateDistinctRows(const Plan& input,
                            const std::vector<Expression>& columns) {
  const auto rows = static_cast<double>(input->GetStats().Rows());
  if (rows <= 0.0) {
    return 0.0;
  }
  if (columns.empty()) {
    return rows;
  }
  const Schema& schema = input->GetSchema();
  const TableStatistics& statistics = input->GetStats();
  std::vector<size_t> offsets;
  offsets.reserve(columns.size());
  for (const Expression& column : columns) {
    // NDV(DISTINCT(a, expr)) >= NDV(DISTINCT(a)): dropping an unresolvable
    // key would only lower the estimate and bias aggregation/spill decisions
    // towards the unsafe side. Fall back to the full row count as soon as any
    // key cannot be resolved instead of estimating a partial key.
    if (!column || column->Type() != TypeTag::kColumnValue) {
      return rows;
    }
    const int offset = schema.Offset(column->AsColumnValue().GetColumnName());
    if (offset < 0) {
      return rows;
    }
    offsets.push_back(static_cast<size_t>(offset));
  }
  if (offsets.empty()) {
    return rows;
  }
  return statistics.EstimateDistinctRows(offsets);
}

double LimitOutputRows(double input, size_t limit, size_t offset) {
  if (input <= static_cast<double>(offset)) {
    return 0;
  }
  const double remaining = input - static_cast<double>(offset);
  return limit == 0 ? remaining
                    : std::min(remaining, static_cast<double>(limit));
}

double LimitReadRows(double input, size_t limit, size_t offset) {
  if (limit == 0) {
    return input;
  }
  return std::min(input,
                  static_cast<double>(offset) + static_cast<double>(limit));
}

Plan BuildIndexScan(const Table& table, const Index& index,
                    const TableStatistics& statistics,
                    std::vector<Value> begin_key, std::vector<Value> end_key,
                    bool ascending, const Expression& predicate,
                    const std::vector<NamedExpression>& select,
                    bool require_row_position, bool wait_for_write_intent,
                    std::vector<ColumnName> provided_order,
                    size_t limit_hint = std::numeric_limits<size_t>::max()) {
  // A caller may pass no residual predicate; match Selectivity()'s
  // null-tolerant contract instead of dereferencing it unconditionally.
  std::unordered_set<ColumnName> touched;
  if (predicate) {
    touched = predicate->TouchedColumns();
  }
  for (const NamedExpression& item : select) {
    if (item.expression) {
      touched.merge(item.expression->TouchedColumns());
    }
  }
  std::unordered_set<slot_t> touched_offsets;
  touched_offsets.reserve(touched.size());
  for (const ColumnName& column : touched) {
    const int offset = table.GetSchema().Offset(column);
    if (offset >= 0) {
      touched_offsets.insert(static_cast<slot_t>(offset));
    }
  }
  if (!require_row_position && !index.RetainsDeletedEntries() &&
      !index.sc_.HasCaseInsensitiveKey() &&
      Covered(index.CoveredColumns(), touched_offsets)) {
    return std::make_shared<IndexOnlyScanPlan>(
        table, index, statistics, std::move(begin_key), std::move(end_key),
        ascending, predicate, std::move(provided_order));
  }
  Plan scan = std::make_shared<IndexScanPlan>(
      table, index, statistics, std::move(begin_key), std::move(end_key),
      ascending, predicate, std::move(provided_order), require_row_position,
      wait_for_write_intent, limit_hint);
  // A range over a secondary index belongs to the skip-scan access family:
  // the executor seeks range boundaries in the index instead of reading the
  // table.  Covering (index-only) scans keep their dedicated node because
  // DISTINCT planning pattern-matches on it.
  if (!index.IsUnique()) {
    return std::make_shared<IndexSkipScanPlan>(std::move(scan));
  }
  return scan;
}

// Top-K costing: an alternative that already delivers the required
// ordering only streams limit-hint rows because the executor stack is lazy.
void ApplyLimitHint(const Plan& plan, const PhysicalProperties& required,
                    const cascades::RuleContext& context, double selectivity,
                    double* local_cost, double* estimated_rows) {
  if (required.limit_hint == std::numeric_limits<size_t>::max() ||
      context.query == nullptr) {
    return;
  }
  const auto rows = static_cast<double>(required.limit_hint);
  const double finite_selectivity =
      std::isfinite(selectivity) ? std::clamp(selectivity, 0.0, 1.0) : 0.01;
  // Unordered LIMIT n: a streaming scan/filter stops as soon as `limit_hint`
  // surviving rows are produced, so cost reflects the expected prefix read
  // (`limit_hint / selectivity`) rather than a full table scan.
  if (context.query->order_expressions_.empty()) {
    if (context.query->limit_count_ == 0 || context.query->distinct_ ||
        !context.query->grouping_keys_.empty() ||
        !context.query->samples_.empty() || required.require_row_position ||
        required.limit_hint == 0) {
      return;
    }
    const bool holistic =
        std::ranges::any_of(
            context.query->select_,
            [](const auto& output) {
              return ContainsAggregateExpression(output.expression) ||
                     ContainsWindowFunctionExpression(output.expression);
            }) ||
        ContainsAggregateExpression(context.query->qualify_) ||
        ContainsWindowFunctionExpression(context.query->qualify_);
    if (holistic) {
      return;
    }
    *local_cost = std::min(*local_cost,
                           16.0 + (rows / std::max(finite_selectivity, 1e-6)));
    *estimated_rows = std::min(*estimated_rows, rows);
    return;
  }
  if (!plan->IsOrderedBy(context.query->order_expressions_,
                         context.query->order_ascending_,
                         context.query->order_nulls_first_)) {
    return;
  }
  // A matching key list produced under another collation is not the required
  // order, so it cannot justify the early-stop discount either.
  if (!cascades::SatisfiesOrderingCollation(plan, required)) {
    return;
  }
  // The discount models "stop the scan after the requested prefix". Only a
  // structurally ordered scan can: a measured clustered order saves a sort, but
  // the LIMIT stays above a scan that still walks the whole chain, so
  // discounting it would price a full read as a prefix read.
  if (plan->OrderIsMeasured()) {
    return;
  }
  // Even a contradictory filter may need to inspect the complete ordered
  // input before proving that it yields no rows; retain a small floor instead
  // of treating it as a zero-cost access path.
  *local_cost =
      std::min(*local_cost, rows / std::max(finite_selectivity, 0.01));
  *estimated_rows = std::min(*estimated_rows, rows);
}

// Clustering penalty for range index scans. A range scan
// over a physically clustered column reads heap rows mostly sequentially,
// while the same range over randomly ordered rows pays a seek per row.
// Point lookups (full equality prefix) are excluded by the caller: they
// fetch scattered rows either way, so correlation carries no signal there.
// The penalty is multiplicative on the heap-fetch portion and bounded at
// 1+k for a fully uncorrelated column.
inline constexpr double kIndexRangeClusteringPenalty = 2.0;

// Covering (index-only) scans read the index alone: no heap fetch per row,
// and the executor skips version resolution entirely on chain-free pages
// (the index-only visibility map).  Price them as a fraction of a heap row
// touch so they win against a non-covering alternative of the same range and
// stay competitive with the sequential full scan.
inline constexpr double kCoveringIndexCostFactor = 0.5;
// A non-covering index row also pays a heap lookup, visibility resolution and
// row reconstruction. PAX full scans amortize those costs over whole batches.
inline constexpr double kIndexHeapFetchCost = 4.0;

double RangeClusteringPenalty(const TableStatistics& statistics, slot_t slot) {
  double correlation = 1.0;
  if (slot < statistics.Columns()) {
    correlation = statistics.Column(slot).ClusteringStrength();
  }
  return 1.0 + (kIndexRangeClusteringPenalty * (1.0 - correlation));
}

// Lookup locality (Phase 2 "ソート済み外側からのlookup locality").  When the
// outer side already arrives in the probe key order, consecutive probes either
// land on the leaf the previous one used or on the one next to it, so the
// looked-up run position stays hot in the index scan instead
// of being re-read per row.  True when `plan` delivers `columns` ascending; the
// probe's own left-column names are handed over unchanged because every
// IsOrderedBy implementation resolves the qualified and unqualified spellings.
//
// A measured order (the clustered-scan claim) counts here.  The reason costing
// keeps measured orders out of the LIMIT early-stop discount -- "the scan
// already walked a whole chain to obtain the order" -- says the ORDER was not
// earned; it does not say the order is absent.  The probe really does receive
// sorted keys, so the locality is real, and a statement that folded such a
// claim is kept out of the compiled-plan cache anyway.
bool DeliversProbeOrder(const Plan& plan,
                        const std::vector<ColumnName>& columns) {
  if (columns.empty()) {
    return false;
  }
  std::vector<Expression> order;
  order.reserve(columns.size());
  for (const ColumnName& column : columns) {
    order.push_back(ColumnValueExp(column));
  }
  return plan->IsOrderedBy(order, std::vector<bool>(columns.size(), true));
}

// Multiplier on the per-probe half of an index nested-loop join's cost when
// the outer side delivers the probe order.  Only the probe is discounted: the
// rows the probe hands back and their assembly cost the same either way.
inline constexpr double kOrderedLookupProbeFactor = 0.75;

// Independent-column statistics are sufficient to distinguish two common
// composite-index choices even without multi-column histograms.  In
// particular, (warehouse,district,customer,order) is far narrower for three
// equality predicates than (warehouse,district,order).  Costing only the
// first key made both look identical and a LIMIT 1 tie selected the latter,
// scanning and sorting an entire TPC-C district.
double EqualityPrefixRows(const TableStatistics& statistics, const Index& index,
                          const std::vector<Value>& equality_values) {
  if (statistics.Rows() == 0) {
    return 0;
  }
  auto rows = static_cast<double>(statistics.Rows());
  for (size_t key = 0;
       key < equality_values.size() && key < index.sc_.key_.size(); ++key) {
    const slot_t column = index.sc_.key_[key];
    if (column >= statistics.Columns()) {
      break;
    }
    const ColumnStats& stats = statistics.Column(column);
    double selectivity = 1.0;
    if (!stats.Unmeasured()) {
      const double frequency = stats.EstimateEqual(equality_values[key]);
      // EstimateEqual is a row count among non-NULL values, while the prefix
      // starts from the table's total row count. Divide by that same total so
      // NULL mass reduces the equality selectivity (and an all-NULL measured
      // column estimates zero matches).
      selectivity = frequency / static_cast<double>(statistics.Rows());
    }
    rows *= std::clamp(selectivity, 0.0, 1.0);
  }
  return rows;
}

std::optional<std::vector<std::vector<Value>>> DisjunctiveIndexPrefixes(
    const Expression& filter, const Schema& schema, const Index& index) {
  const std::vector<Expression> disjuncts =
      relational_detail::SplitDisjuncts(filter);
  if (disjuncts.size() < 2) {
    return std::nullopt;
  }
  std::vector<std::vector<Value>> prefixes;
  prefixes.reserve(disjuncts.size());
  size_t common_size = 0;
  for (const Expression& disjunct : disjuncts) {
    std::unordered_map<slot_t, Value> equalities;
    for (const Expression& conjunct : SplitConjuncts(disjunct)) {
      if (!conjunct || conjunct->Type() != TypeTag::kBinaryExp) {
        continue;
      }
      const auto& binary = conjunct->AsBinaryExpression();
      if (binary.Op() != BinaryOperation::kEquals || !binary.Left() ||
          !binary.Right()) {
        continue;
      }
      const ColumnValue* column = nullptr;
      const ConstantValue* constant = nullptr;
      if (binary.Left()->Type() == TypeTag::kColumnValue &&
          binary.Right()->Type() == TypeTag::kConstantValue) {
        column = &binary.Left()->AsColumnValue();
        constant = &binary.Right()->AsConstantValue();
      } else if (binary.Right()->Type() == TypeTag::kColumnValue &&
                 binary.Left()->Type() == TypeTag::kConstantValue) {
        column = &binary.Right()->AsColumnValue();
        constant = &binary.Left()->AsConstantValue();
      }
      if (column == nullptr || constant == nullptr) {
        continue;
      }
      const int offset = schema.Offset(column->GetColumnName());
      if (offset >= 0) {
        const Column& col = schema.GetColumn(static_cast<size_t>(offset));
        if (auto bound =
                IndexBoundConstantForColumn(col, constant->GetValue())) {
          equalities.insert_or_assign(static_cast<slot_t>(offset),
                                      std::move(*bound));
        }
      }
    }
    std::vector<Value> prefix;
    prefix.reserve(index.sc_.key_.size());
    for (slot_t slot : index.sc_.key_) {
      const auto value = equalities.find(slot);
      if (value == equalities.end()) {
        break;
      }
      prefix.push_back(value->second);
    }
    if (prefix.empty()) {
      return std::nullopt;
    }
    if (common_size == 0) {
      common_size = prefix.size();
    } else if (prefix.size() != common_size) {
      return std::nullopt;
    }
    prefixes.push_back(std::move(prefix));
  }
  std::ranges::sort(prefixes);
  prefixes.erase(std::ranges::unique(prefixes).begin(), prefixes.end());
  if (prefixes.size() != disjuncts.size()) {
    // Overlapping prefixes could emit a physical row more than once.
    return std::nullopt;
  }
  return prefixes;
}

std::unordered_map<slot_t, Range> ComparisonRanges(const Expression& predicate,
                                                   const Schema& schema) {
  std::unordered_map<slot_t, Range> result;
  for (const Expression& conjunct : SplitConjuncts(predicate)) {
    if (!conjunct) {
      continue;
    }
    if (conjunct->Type() == TypeTag::kUnaryExp) {
      const auto& unary = conjunct->AsUnaryExpression();
      if (unary.Op() == UnaryOperation::kIsNull && unary.Child() &&
          unary.Child()->Type() == TypeTag::kColumnValue) {
        const int offset =
            schema.Offset(unary.Child()->AsColumnValue().GetColumnName());
        if (offset >= 0) {
          const Column& col = schema.GetColumn(static_cast<size_t>(offset));
          if (const auto bound = MinNonNullValueForColumn(col)) {
            Range& range = result[static_cast<slot_t>(offset)];
            if (!range.max || *bound < *range.max) {
              range.max = *bound;
            }
          }
        }
      }
      continue;
    }
    if (conjunct->Type() != TypeTag::kBinaryExp) {
      continue;
    }
    const auto& binary = conjunct->AsBinaryExpression();
    if (binary.Op() == BinaryOperation::kLike && binary.Left() &&
        binary.Right() && binary.Left()->Type() == TypeTag::kColumnValue &&
        binary.Right()->Type() == TypeTag::kConstantValue) {
      const Value& pattern = binary.Right()->AsConstantValue().GetValue();
      const int offset =
          schema.Offset(binary.Left()->AsColumnValue().GetColumnName());
      if (offset >= 0 && !pattern.IsNull() &&
          pattern.type == ValueType::kVarChar) {
        const Column& col = schema.GetColumn(static_cast<size_t>(offset));
        const bool col_ci = col.GetCollation() ==
                            static_cast<uint8_t>(Collation::kCaseInsensitive);
        const bool pattern_ok =
            col_ci ? pattern.Collation() !=
                         static_cast<uint8_t>(Collation::kBinary)
                   : !pattern.IsCaseInsensitive();
        if (col.Type() == ValueType::kVarChar && pattern_ok) {
          if (const auto bounds =
                  LikePrefixBounds(pattern.value.varchar_value, col_ci)) {
            Range& range = result[static_cast<slot_t>(offset)];
            const Value lower(std::string(bounds->first));
            const Value upper(std::string(bounds->second));
            if (!range.min || *range.min < lower) {
              range.min = lower;
            }
            if (!range.max || upper < *range.max) {
              range.max = upper;
            }
          }
        }
      }
      continue;
    }
    if (!IsComparison(binary.Op()) || !binary.Left() || !binary.Right()) {
      continue;
    }
    const ColumnValue* column = nullptr;
    const ConstantValue* constant = nullptr;
    Range::Direction direction = Range::Direction::kRight;
    if (binary.Left()->Type() == TypeTag::kColumnValue &&
        binary.Right()->Type() == TypeTag::kConstantValue) {
      column = &binary.Left()->AsColumnValue();
      constant = &binary.Right()->AsConstantValue();
    } else if (binary.Left()->Type() == TypeTag::kConstantValue &&
               binary.Right()->Type() == TypeTag::kColumnValue) {
      column = &binary.Right()->AsColumnValue();
      constant = &binary.Left()->AsConstantValue();
      direction = Range::Direction::kLeft;
    }
    if (column == nullptr || constant == nullptr) {
      continue;
    }
    const int offset = schema.Offset(column->GetColumnName());
    if (offset < 0) {
      continue;
    }
    const Column& col = schema.GetColumn(static_cast<size_t>(offset));
    const auto bound = IndexBoundConstantForColumn(col, constant->GetValue());
    if (!bound) {
      continue;
    }
    result[static_cast<slot_t>(offset)].Update(binary.Op(), *bound, direction);
  }
  return result;
}

std::vector<PlanAlternative> ScanAlternatives(
    const cascades::Memo& memo, cascades::GroupId group,
    const cascades::LogicalExpression& logical,
    const PhysicalProperties& required, const cascades::RuleContext& context,
    bool include_indexes, bool include_full_scan) {
  if (memo.Get(group).sample_barrier) {
    return {};
  }
  // Materialized CTE singletons (M4) carry a stray kScan alongside their
  // kValues leaf; with no catalog objects the scan offers no alternative
  // (the kValues implementation wins by default).
  std::string relation = logical.table;
  if (const auto& tag = memo.Get(group).tag;
      tag.starts_with("self_join_win_base:")) {
    constexpr std::string_view kPrefix = "self_join_win_base:";
    const size_t colon1 = tag.find(':', kPrefix.size());
    if (colon1 != std::string::npos) {
      size_t rel_len = 0;
      bool valid_len = colon1 > kPrefix.size();
      for (size_t i = kPrefix.size(); i < colon1 && valid_len; ++i) {
        if (tag[i] < '0' || tag[i] > '9') {
          valid_len = false;
        } else {
          rel_len = (rel_len * 10) + static_cast<size_t>(tag[i] - '0');
        }
      }
      if (valid_len && colon1 + 1 + rel_len <= tag.size()) {
        relation = tag.substr(colon1 + 1, rel_len);
      }
    }
  }
  auto table_it = context.tables.find(relation);
  auto statistics_it = context.statistics.find(relation);
  if (table_it == context.tables.end() ||
      statistics_it == context.statistics.end()) {
    for (const std::string& rel : memo.Get(group).relations) {
      const auto cand_tbl = context.tables.find(rel);
      const auto cand_stats = context.statistics.find(rel);
      if (cand_tbl != context.tables.end() &&
          cand_stats != context.statistics.end() &&
          cand_tbl->second->GetSchema().Name() == logical.table) {
        relation = rel;
        table_it = cand_tbl;
        statistics_it = cand_stats;
        break;
      }
    }
  }
  if (table_it == context.tables.end() ||
      statistics_it == context.statistics.end()) {
    return {};
  }
  const Table& table = *table_it->second;
  const TableStatistics& statistics = *statistics_it->second;
  const Schema& schema = table.GetSchema();
  const std::string_view physical = schema.Name();
  // The group filter carries the single-relation conjuncts of the WHERE
  // clause; it must be applied in full because the root
  // SelectionPlan wrap no longer exists. Conjuncts speak relation identities
  // while scan machinery speaks physical table names, so translate down.
  Expression filter = QualifyDown(memo.Get(group).filter, relation, physical);
  // Canonicalize the neutral predicate before access-path costing. Keeping a
  // literal TRUE as a non-null filter would disable safe unordered LIMIT
  // pushdown into FullScan even though it cannot reject a row.
  if (filter && filter->Type() == TypeTag::kConstantValue &&
      filter->AsConstantValue().GetValue().Truthy()) {
    filter = nullptr;
  }
  // The scan predicate handed to the executor: the group filter, or the
  // neutral `true` constant when the group has none.
  const Expression scan_predicate =
      filter ? filter : ConstantValueExp(Value(true));
  const bool no_filter =
      !filter || (filter->Type() == TypeTag::kConstantValue &&
                  filter->AsConstantValue().GetValue().Truthy());
  std::vector<NamedExpression> fallback_select;
  fallback_select.reserve(schema.ColumnCount());
  if (const auto found = context.scan_projections.find(relation);
      found != context.scan_projections.end()) {
    // An empty required-column list is meaningful: queries such as
    // COUNT(*) do not need heap payload columns at all. Keep it empty so a
    // covering index can be selected instead of expanding it back to every
    // table column.
    fallback_select = found->second;
  } else {
    for (size_t i = 0; i < schema.ColumnCount(); ++i) {
      fallback_select.emplace_back(schema.GetColumn(i).Name());
    }
  }
  // Exposes the candidate under the relation identity so self-joins of one
  // physical table stay distinguishable downstream (no-op when unaliased).
  const auto finalize = [&relation, &physical](const Plan& plan) {
    return RenameToRelation(plan, relation, physical);
  };

  const double filter_selectivity = Selectivity(statistics, schema, filter);

  // A descending leading ORDER BY key is deliverable natively: the LSM index
  // iterator walks the range backwards with a stable leaf cache.  Offer a
  // reverse twin only when the root ordering actually asks for it so unordered
  // queries keep a stable candidate set (the forward twin is always emitted
  // first).
  const bool wants_descending = [&] {
    if (required.ordering.empty()) {
      return false;
    }
    if (!required.sort_ascending.empty()) {
      return !required.sort_ascending.front();
    }
    if (context.query == nullptr) {
      return false;
    }
    const std::vector<bool>& ascending = context.query->order_ascending_;
    if (ascending.empty() || ascending.size() < required.ordering.size()) {
      return false;
    }
    return !ascending.front();
  }();

  std::vector<PlanAlternative> candidates;
  if (include_indexes) {
    std::unordered_map<slot_t, Range> ranges;
    // Constant IN lists per column (post-Phase 8 follow-up #3): each distinct
    // value becomes one point-lookup range on a leading index key.
    std::unordered_map<slot_t, std::vector<Value>> point_sets;
    const std::vector<Expression> filter_conjuncts = SplitConjuncts(filter);
    std::vector<Expression> disjunctions;
    disjunctions.reserve(filter_conjuncts.size());
    std::vector<Expression> range_predicates;
    range_predicates.reserve(filter_conjuncts.size());
    for (const Expression& conjunct : filter_conjuncts) {
      if (conjunct->Type() == TypeTag::kBinaryExp &&
          conjunct->AsBinaryExpression().Op() == BinaryOperation::kOr) {
        disjunctions.push_back(conjunct);
      }
      if (conjunct->Type() == TypeTag::kInExp) {
        const auto& in = conjunct->AsInExpression();
        if (in.child_ == nullptr ||
            in.child_->Type() != TypeTag::kColumnValue || in.list_.empty()) {
          continue;
        }
        bool all_constant = true;
        for (const Expression& item : in.list_) {
          if (item->Type() != TypeTag::kConstantValue) {
            all_constant = false;
            break;
          }
        }
        if (!all_constant) {
          continue;
        }
        const int offset =
            schema.Offset(in.child_->AsColumnValue().GetColumnName());
        if (offset < 0) {
          continue;
        }
        const Column& col = schema.GetColumn(static_cast<size_t>(offset));
        std::vector<Value> points;
        points.reserve(in.list_.size());
        bool indexable = true;
        for (const Expression& item : in.list_) {
          const Value& point = item->AsConstantValue().GetValue();
          // A NULL point can never satisfy an equality seek; keeping it
          // would also break the sort below (NULL is not ordered against
          // typed values).
          if (point.IsNull()) {
            continue;
          }
          const auto bound = IndexBoundConstantForColumn(col, point);
          if (!bound) {
            indexable = false;
            break;
          }
          points.push_back(*bound);
        }
        if (indexable && !points.empty()) {
          auto& bucket = point_sets[static_cast<slot_t>(offset)];
          bucket.insert(bucket.end(), std::make_move_iterator(points.begin()),
                        std::make_move_iterator(points.end()));
        }
        continue;
      }
      if (conjunct->Type() == TypeTag::kUnaryExp) {
        const auto& unary = conjunct->AsUnaryExpression();
        if (unary.Op() == UnaryOperation::kIsNull && unary.Child() &&
            unary.Child()->Type() == TypeTag::kColumnValue) {
          const int offset =
              schema.Offset(unary.Child()->AsColumnValue().GetColumnName());
          if (offset >= 0) {
            const Column& col = schema.GetColumn(static_cast<size_t>(offset));
            if (const auto bound = MinNonNullValueForColumn(col)) {
              Range& range = ranges[static_cast<slot_t>(offset)];
              if (!range.max || *bound < *range.max) {
                range.max = *bound;
              }
              range_predicates.push_back(conjunct);
            }
          }
        }
        continue;
      }
      if (conjunct->Type() != TypeTag::kBinaryExp) {
        continue;
      }
      const auto& binary = conjunct->AsBinaryExpression();
      if (binary.Op() == BinaryOperation::kLike && binary.Left() &&
          binary.Right() && binary.Left()->Type() == TypeTag::kColumnValue &&
          binary.Right()->Type() == TypeTag::kConstantValue) {
        const Value& pattern = binary.Right()->AsConstantValue().GetValue();
        const int offset =
            schema.Offset(binary.Left()->AsColumnValue().GetColumnName());
        if (offset >= 0 && !pattern.IsNull() &&
            pattern.type == ValueType::kVarChar) {
          const Column& col = schema.GetColumn(static_cast<size_t>(offset));
          const bool col_ci = col.GetCollation() ==
                              static_cast<uint8_t>(Collation::kCaseInsensitive);
          const bool pattern_ok =
              col_ci ? pattern.Collation() !=
                           static_cast<uint8_t>(Collation::kBinary)
                     : !pattern.IsCaseInsensitive();
          // LIKE bounds are VARCHAR-encoded; they can only probe a
          // VARCHAR column's index.  On any other column the seek would
          // silently return nothing where the residual predicate should
          // have raised a type error.
          if (col.Type() == ValueType::kVarChar && pattern_ok) {
            if (const auto bounds =
                    LikePrefixBounds(pattern.value.varchar_value, col_ci)) {
              Range& range = ranges[static_cast<slot_t>(offset)];
              const Value lower(std::string(bounds->first));
              const Value upper(std::string(bounds->second));
              if (!range.min || *range.min < lower) {
                range.min = lower;
              }
              if (!range.max || upper < *range.max) {
                range.max = upper;
              }
              range_predicates.push_back(conjunct);
            }
          }
        }
        continue;
      }
      if (!IsComparison(binary.Op()) || !binary.Left() || !binary.Right()) {
        continue;
      }

      const ColumnValue* column = nullptr;
      const ConstantValue* constant = nullptr;
      Range::Direction direction = Range::Direction::kRight;
      if (binary.Left()->Type() == TypeTag::kColumnValue &&
          binary.Right()->Type() == TypeTag::kConstantValue) {
        column = &binary.Left()->AsColumnValue();
        constant = &binary.Right()->AsConstantValue();
      } else if (binary.Left()->Type() == TypeTag::kConstantValue &&
                 binary.Right()->Type() == TypeTag::kColumnValue) {
        column = &binary.Right()->AsColumnValue();
        constant = &binary.Left()->AsConstantValue();
        direction = Range::Direction::kLeft;
      }
      if (column == nullptr || constant == nullptr) {
        continue;
      }
      const int offset = schema.Offset(column->GetColumnName());
      if (offset < 0) {
        continue;
      }
      const Column& col = schema.GetColumn(static_cast<size_t>(offset));
      const auto bound = IndexBoundConstantForColumn(col, constant->GetValue());
      if (!bound) {
        continue;
      }
      ranges[static_cast<slot_t>(offset)].Update(binary.Op(), *bound,
                                                 direction);
      range_predicates.push_back(conjunct);
    }

    // The AND bitmap below scans every index for a leading-key range, so its
    // candidate does not depend on the loop's current index: build it once
    // instead of once per qualifying index (k identical alternatives would
    // multiply rule time and eat the memo's expression cap).
    const bool can_prefilter_conjunction =
        !ranges.empty() && (!disjunctions.empty() || !point_sets.empty()) &&
        SafeToReduceEvaluationCountWithSchema(filter, schema);
    bool and_bitmap_built = false;
    for (size_t index_offset = 0; index_offset < table.IndexCount();
         ++index_offset) {
      const Index& index = table.GetIndex(index_offset);

      // An unconstrained covering index is a valid access path as well.  It
      // is especially important for COUNT(*) and for ORDER BY/LIMIT shapes:
      // the index can provide the required order and the lazy executor can
      // stop after the requested prefix without touching the heap.  A
      // filtered ordered LIMIT can also stop early after checking residual
      // predicates. Its cost must account for rejected heap rows.
      const bool ordered_limit =
          !required.ordering.empty() &&
          required.limit_hint != std::numeric_limits<size_t>::max();
      if (no_filter || ordered_limit) {
        std::vector<ColumnName> full_index_order;
        full_index_order.reserve(index.sc_.key_.size());
        for (const slot_t slot : index.sc_.key_) {
          full_index_order.push_back(schema.GetColumn(slot).Name());
        }
        for (const bool scan_ascending : {true, false}) {
          // The forward twin is unconditional; the reverse twin appears only
          // when the query ordering is descending, keeping unordered
          // candidate sets unchanged.
          if (!scan_ascending && !wants_descending) {
            break;
          }
          Plan unconstrained = BuildIndexScan(
              table, index, statistics, {}, {}, scan_ascending, scan_predicate,
              fallback_select, required.require_row_position,
              required.wait_for_write_intent, full_index_order,
              required.limit_hint);
          // Detect covering before finalize wraps the node (aliased
          // relations get a rename node that hides the scan type).
          const bool covering = std::dynamic_pointer_cast<IndexOnlyScanPlan>(
                                    unconstrained) != nullptr;
          unconstrained = finalize(unconstrained);
          double unconstrained_cost =
              static_cast<double>(statistics.Rows()) *
              (covering ? kCoveringIndexCostFactor : kIndexHeapFetchCost);
          if (covering && !index.sc_.key_.empty()) {
            const std::vector<size_t> key_slots(index.sc_.key_.begin(),
                                                index.sc_.key_.end());
            // Key transitions pay for cursor navigation and list decoding;
            // duplicate entries amortize that work until the next key.
            unconstrained_cost +=
                4.0 * statistics.EstimateDistinctRows(key_slots);
          }
          double output_rows =
              static_cast<double>(statistics.Rows()) * filter_selectivity;
          ApplyLimitHint(unconstrained, required, context, filter_selectivity,
                         &unconstrained_cost, &output_rows);
          candidates.push_back(PlanAlternative{.plan = std::move(unconstrained),
                                               .local_cost = unconstrained_cost,
                                               .estimated_rows = output_rows});
        }
      }

      // Combine independent bitmap index scans before fetching heap rows.
      // The final predicate is still rechecked by BitmapHeapScan, so the
      // bitmap is only an access-path optimization and never a semantic
      // shortcut.  Each participating index needs its range on the leading
      // key: single-key indexes qualify directly, composite indexes when the
      // leading column carries the bound (a leading-prefix range scan is
      // well defined; deeper-key bounds need a prefix equality proof and are
      // left to the regular range scan).  At most one index per leading key
      // slot participates: two indexes sharing the leading column produce
      // near-identical bitmaps whose AND cannot beat the regular composite
      // range scan (e.g. TPC-C customer lookups hit the (w,d,id) primary
      // index, not two overlapping w-prefix bitmaps).
      auto leading_key_range =
          [&](const Index& candidate) -> const std::pair<const slot_t, Range>* {
        if (candidate.sc_.key_.empty()) {
          return nullptr;
        }
        const auto found = ranges.find(candidate.sc_.key_.front());
        if (found == ranges.end() ||
            (!found->second.min && !found->second.max)) {
          return nullptr;
        }
        return &*found;
      };
      // Bitmap heap scans fetch rows by position through the snapshot read
      // path with no write-intent acquisition, so they cannot serve a DML
      // source that must lock and re-resolve each row's committed head
      // (same restriction as index-only scans).
      if (!and_bitmap_built && !required.require_row_position && filter &&
          leading_key_range(index) != nullptr) {
        and_bitmap_built = true;
        // AND: every independent indexed predicate contributes one bitmap.
        std::vector<BitmapIndexRange> and_ranges;
        and_ranges.reserve(table.IndexCount());
        std::unordered_set<slot_t> seen_leading_slots;
        seen_leading_slots.reserve(table.IndexCount());
        for (size_t other_offset = 0; other_offset < table.IndexCount();
             ++other_offset) {
          const Index& other = table.GetIndex(other_offset);
          const auto* const other_range = leading_key_range(other);
          if (other_range == nullptr ||
              !seen_leading_slots.insert(other.sc_.key_.front()).second) {
            continue;
          }
          BitmapIndexRange range;
          range.index = &other;
          if (other_range->second.min) {
            range.begin_key.push_back(*other_range->second.min);
          }
          if (other_range->second.max) {
            range.end_key.push_back(*other_range->second.max);
          }
          and_ranges.push_back(std::move(range));
        }
        if (and_ranges.size() >= 2 &&
            relational_detail::SplitDisjuncts(filter).size() == 1) {
          std::vector<Expression> index_predicates;
          for (const Expression& conjunct : range_predicates) {
            std::optional<slot_t> constrained_slot;
            bool only_one_slot = true;
            for (const ColumnName& column : conjunct->TouchedColumns()) {
              const int offset = schema.Offset(column);
              if (offset < 0) {
                only_one_slot = false;
                break;
              }
              const auto slot = static_cast<slot_t>(offset);
              if (constrained_slot && *constrained_slot != slot) {
                only_one_slot = false;
                break;
              }
              constrained_slot = slot;
            }
            if (only_one_slot && constrained_slot &&
                seen_leading_slots.contains(*constrained_slot)) {
              index_predicates.push_back(conjunct);
            }
          }
          const double index_selectivity = Selectivity(
              statistics, schema, CombineConjuncts(index_predicates));
          const double bitmap_rows = std::max(
              1.0, static_cast<double>(statistics.Rows()) * index_selectivity);
          const double index_access = std::max(
              1.0, bitmap_rows * static_cast<double>(and_ranges.size()));
          Plan bitmap = std::make_shared<BitmapScanPlan>(
              table, statistics, std::move(and_ranges), BitmapCombine::kAnd,
              scan_predicate, RowEstimate(bitmap_rows),
              RowEstimate(index_access + bitmap_rows));
          if (fallback_select.size() != bitmap->GetSchema().ColumnCount()) {
            bitmap = std::make_shared<ProjectionPlan>(bitmap, fallback_select);
          }
          bitmap = finalize(bitmap);
          candidates.push_back(PlanAlternative{
              .plan = std::move(bitmap),
              .local_cost =
                  std::max(1.0, index_access * 0.25 + bitmap_rows * 0.25),
              .estimated_rows = bitmap_rows});
        }
      }

      // Each top-level OR conjunct can supply bitmap ranges, even when a
      // rewrite has added an enclosing range. Recheck the full predicate.
      if (!required.require_row_position && index.sc_.key_.size() == 1) {
        for (const Expression& disjunction : disjunctions) {
          if (disjunction != filter && !can_prefilter_conjunction) {
            continue;
          }
          const auto disjuncts = relational_detail::SplitDisjuncts(disjunction);
          std::vector<BitmapIndexRange> or_ranges;
          or_ranges.reserve(disjuncts.size());
          for (const Expression& disjunct : disjuncts) {
            const auto disjunct_ranges = ComparisonRanges(disjunct, schema);
            const auto found = disjunct_ranges.find(index.sc_.key_.front());
            if (found == disjunct_ranges.end() ||
                (!found->second.min && !found->second.max)) {
              or_ranges.clear();
              break;
            }
            BitmapIndexRange range;
            range.index = &index;
            if (found->second.min) {
              range.begin_key.push_back(*found->second.min);
            }
            if (found->second.max) {
              range.end_key.push_back(*found->second.max);
            }
            or_ranges.push_back(std::move(range));
          }
          if (or_ranges.size() == disjuncts.size()) {
            const double bitmap_rows =
                std::max(1.0, filter_selectivity *
                                  static_cast<double>(statistics.Rows()));
            const double index_access =
                std::max(1.0, static_cast<double>(statistics.Rows()));
            Plan bitmap = std::make_shared<BitmapScanPlan>(
                table, statistics, std::move(or_ranges), BitmapCombine::kOr,
                scan_predicate, RowEstimate(bitmap_rows),
                RowEstimate(index_access + bitmap_rows));
            if (fallback_select.size() != bitmap->GetSchema().ColumnCount()) {
              bitmap =
                  std::make_shared<ProjectionPlan>(bitmap, fallback_select);
            }
            bitmap = finalize(bitmap);
            candidates.push_back(PlanAlternative{
                .plan = std::move(bitmap),
                .local_cost =
                    std::max(1.0, index_access * 0.25 + bitmap_rows * 0.25),
                .estimated_rows = bitmap_rows});
          }
        }
      }

      // OR-of-conjunctions over distinct composite-key prefixes is a union
      // of disjoint index ranges.  This keeps batched OLTP DML on its indexes
      // instead of turning `(...pk...) OR (...pk...)` into a table scan.
      if (const auto prefixes =
              DisjunctiveIndexPrefixes(filter, schema, index)) {
        std::vector<std::pair<std::vector<Value>, std::vector<Value>>>
            scan_ranges;
        scan_ranges.reserve(prefixes->size());
        double access_rows = 0;
        for (const std::vector<Value>& prefix : *prefixes) {
          scan_ranges.emplace_back(prefix, prefix);
          access_rows += EqualityPrefixRows(statistics, index, prefix);
        }
        // The prefixes are sorted, disjoint and of equal size, so every
        // entry of one range precedes every entry of the next: scanning the
        // ranges in sequence delivers the index key order.  Advertise the
        // full key list so an ORDER BY on the key (or any prefix) needs no
        // Sort.
        std::vector<ColumnName> prefix_order;
        prefix_order.reserve(index.sc_.key_.size());
        for (const slot_t slot : index.sc_.key_) {
          prefix_order.push_back(schema.GetColumn(slot).Name());
        }
        Plan disjunctive = std::make_shared<IndexScanPlan>(
            table, index, statistics, std::move(scan_ranges), true,
            scan_predicate, std::move(prefix_order),
            required.require_row_position, required.wait_for_write_intent);
        if (fallback_select.size() != disjunctive->GetSchema().ColumnCount()) {
          disjunctive =
              std::make_shared<ProjectionPlan>(disjunctive, fallback_select);
        }
        disjunctive = finalize(disjunctive);
        double disjunctive_cost = access_rows;
        double disjunctive_rows = access_rows;
        // Like the point-union sibling, this scan advertises the full key
        // order (sorted, disjoint ranges), so an ORDER BY key LIMIT n can
        // stop after the requested prefix.  Without the hint the candidate
        // is priced as a full walk and loses the cost race to point-union /
        // full-scan alternatives that take the discount.
        ApplyLimitHint(disjunctive, required, context, filter_selectivity,
                       &disjunctive_cost, &disjunctive_rows);
        candidates.push_back(
            PlanAlternative{.plan = std::move(disjunctive),
                            .local_cost = disjunctive_cost,
                            .estimated_rows = disjunctive_rows});
      }

      // Point-union alternative for a constant IN list after an equality
      // prefix. Examples: `id IN (...)` and a composite `(warehouse,item)`
      // index queried by `warehouse = ? AND item IN (...)`. Each point is a
      // complete seek key through the IN column; the residual predicate keeps
      // correctness independent of bound construction.
      size_t point_key_offset = 0;
      std::vector<Value> equality_prefix_values;
      equality_prefix_values.reserve(index.sc_.key_.size());
      while (point_key_offset < index.sc_.key_.size()) {
        const slot_t slot = index.sc_.key_[point_key_offset];
        if (point_sets.contains(slot)) {
          break;
        }
        const auto range = ranges.find(slot);
        if (range == ranges.end() || !range->second.min || !range->second.max ||
            *range->second.min != *range->second.max) {
          point_key_offset = index.sc_.key_.size();
          break;
        }
        equality_prefix_values.push_back(*range->second.min);
        ++point_key_offset;
      }
      const bool has_point_column = point_key_offset < index.sc_.key_.size();
      const slot_t point_key_slot =
          has_point_column ? index.sc_.key_[point_key_offset] : slot_t{0};
      const auto points =
          has_point_column ? point_sets.find(point_key_slot) : point_sets.end();
      if (points != point_sets.end() &&
          (!ranges.contains(point_key_slot) || can_prefilter_conjunction)) {
        std::vector<Value> values = points->second;
        std::ranges::sort(values, [](const Value& a, const Value& b) {
          return CompareForOrderBy(a, b) < 0;
        });
        values.erase(std::ranges::unique(values,
                                         [](const Value& a, const Value& b) {
                                           return CompareForOrderBy(a, b) == 0;
                                         })
                         .begin(),
                     values.end());
        if (!values.empty()) {
          std::vector<std::pair<std::vector<Value>, std::vector<Value>>>
              scan_ranges;
          scan_ranges.reserve(values.size());
          for (const Value& value : values) {
            // Build into a reserved vector: copying first and then appending
            // reallocates once per IN value (the prefix size is already known).
            std::vector<Value> key;
            key.reserve(equality_prefix_values.size() + 1);
            key.insert(key.end(), equality_prefix_values.begin(),
                       equality_prefix_values.end());
            key.push_back(value);
            std::vector<Value> end_key = key;
            scan_ranges.emplace_back(std::move(key), std::move(end_key));
          }
          // The point ranges are sorted and disjoint, so scanning them in
          // sequence preserves the index key order: the equality prefix is
          // constant across ranges and the IN column ascends, so every entry
          // of one point precedes every entry of the next.  Advertise the
          // full key list so an ORDER BY on the key (or any prefix) needs no
          // Sort.
          std::vector<ColumnName> point_order;
          point_order.reserve(index.sc_.key_.size());
          for (const slot_t slot : index.sc_.key_) {
            point_order.push_back(schema.GetColumn(slot).Name());
          }
          Plan point_candidate = std::make_shared<IndexScanPlan>(
              table, index, statistics, std::move(scan_ranges), true,
              scan_predicate, std::move(point_order),
              required.require_row_position, required.wait_for_write_intent);
          if (fallback_select.size() !=
              point_candidate->GetSchema().ColumnCount()) {
            point_candidate = std::make_shared<ProjectionPlan>(point_candidate,
                                                               fallback_select);
          }
          point_candidate = finalize(point_candidate);
          auto point_cost =
              static_cast<double>(point_candidate->AccessRowCount());
          auto point_rows =
              static_cast<double>(point_candidate->EmitRowCount());
          ApplyLimitHint(point_candidate, required, context, filter_selectivity,
                         &point_cost, &point_rows);
          candidates.push_back(
              PlanAlternative{.plan = std::move(point_candidate),
                              .local_cost = point_cost,
                              .estimated_rows = point_rows});
        }
      }

      std::vector<Value> begin_key;
      begin_key.reserve(index.sc_.key_.size());
      std::vector<Value> end_key;
      end_key.reserve(index.sc_.key_.size());
      std::unordered_set<slot_t> consumed;
      consumed.reserve(index.sc_.key_.size());
      // Slots fully pinned by equality. Only these are provably exact in the
      // scan output. Range-bound slots still need the scan's residual check
      // and contribute the range I/O penalty below.
      std::unordered_set<slot_t> equality_slots;
      equality_slots.reserve(index.sc_.key_.size());
      size_t equality_prefix = 0;
      // Key construction contract: begin/end vectors may differ in length
      // beyond an equality prefix. EncodeParts encodes begin verbatim while
      // EncodeEndParts appends 0xff to a SHORT end vector, turning it into a
      // prefix ceiling; the scan predicate re-checks every conjunct either
      // way, so boundary inclusivity is always corrected per row.
      for (slot_t slot : index.sc_.key_) {
        const auto range = ranges.find(slot);
        if (range == ranges.end()) {
          break;
        }
        const bool equality = range->second.min && range->second.max &&
                              *range->second.min == *range->second.max;
        if (equality) {
          begin_key.push_back(*range->second.min);
          end_key.push_back(*range->second.max);
          consumed.insert(slot);
          equality_slots.insert(slot);
          ++equality_prefix;
          continue;
        }
        if (range->second.min) {
          // Lower bound: seek starts at this key.
          begin_key.push_back(*range->second.min);
          // A two-sided range on the current key can carry both bounds.  The
          // residual predicate remains authoritative for inclusive/exclusive
          // edges, while the iterator avoids scanning the entire suffix.
          if (range->second.max) {
            end_key.push_back(*range->second.max);
          }
        } else if (!begin_key.empty()) {
          // Upper bound only after an equality prefix: end keeps the prefix,
          // relying on the short-end ceiling described above.
          if (range->second.max) {
            end_key.push_back(*range->second.max);
          }
        } else if (range->second.max) {
          // An empty begin is the index's unbounded lower endpoint. A
          // first-column upper bound is useful too; the residual preserves
          // strictness and rejects NULL keys in both scan directions.
          end_key.push_back(*range->second.max);
        } else {
          break;
        }
        consumed.insert(slot);
        break;
      }
      if (begin_key.empty() && end_key.empty()) {
        continue;
      }

      std::vector<ColumnName> provided_order;
      provided_order.reserve(index.sc_.key_.size() - equality_prefix);
      for (size_t key = equality_prefix; key < index.sc_.key_.size(); ++key) {
        provided_order.push_back(schema.GetColumn(index.sc_.key_[key]).Name());
      }
      // Prefix encoding serves both directions: EncodeParts gives the verbatim
      // begin (the reverse scan's stop condition) while EncodeEndParts turns a
      // short end into a prefix ceiling (the reverse scan's start position,
      // resolved by the index scan bounds). The residual predicate stays
      // authoritative for inclusive/exclusive edges in either direction.
      const bool reverse_twin = wants_descending && !provided_order.empty();
      for (const bool scan_ascending : {true, false}) {
        if (!scan_ascending && !reverse_twin) {
          break;
        }
        Plan candidate = BuildIndexScan(
            table, index, statistics, begin_key, end_key, scan_ascending,
            scan_predicate, fallback_select, required.require_row_position,
            required.wait_for_write_intent, provided_order,
            required.limit_hint);
        // Covering-ness is a property of the scan BuildIndexScan picked; the
        // Selection/Projection/Rename wrappers below hide the node type, so
        // capture it before wrapping.
        const bool covering =
            std::dynamic_pointer_cast<IndexOnlyScanPlan>(candidate) != nullptr;
        // Keep the residual's logical selectivity and EXPLAIN node. The scan
        // holds this same expression, so SelectionPlan emits only the child
        // without evaluating the shared predicate twice.
        const bool covered =
            !filter ||
            std::ranges::all_of(
                filter->TouchedColumns(), [&](const ColumnName& column) {
                  const int offset = schema.Offset(column);
                  return offset >= 0 &&
                         equality_slots.contains(static_cast<slot_t>(offset));
                });
        if (!covered) {
          candidate =
              std::make_shared<SelectionPlan>(candidate, filter, statistics);
        }
        if (fallback_select.size() != candidate->GetSchema().ColumnCount()) {
          candidate =
              std::make_shared<ProjectionPlan>(candidate, fallback_select);
        }
        candidate = finalize(candidate);
        auto local_cost =
            std::max(1.0, static_cast<double>(candidate->AccessRowCount()));
        local_cost = std::min(
            local_cost,
            EqualityPrefixRows(statistics, index, equality_prefix_values));
        // Random heap I/O for range scans: a range over a
        // clustered column reads mostly sequentially, while the same range
        // over randomly ordered rows seeks per matching row and can cost
        // more than a full sequential scan. Model it as
        // matched-rows x clustering penalty. Equality-pinned slots are
        // exact point lookups with no clustering signal, so a pure point
        // scan keeps the base cost above. Statistics-free tables keep the
        // old cost exactly (no datapoint to penalize with).
        //
        // A covering (index-only) candidate reads only the index, whose
        // entries arrive in key order: it has no scattered heap seek to
        // penalize, and its cost is the index traversal times the covering
        // factor.  This is what lets a covering index win over a
        // non-covering index with the same range and over a full scan on an
        // unclustered column.
        bool has_range_slot = false;
        double range_penalty = 1.0;
        for (const slot_t slot : consumed) {
          if (!equality_slots.contains(slot)) {
            has_range_slot = true;
            range_penalty *= RangeClusteringPenalty(statistics, slot);
          }
        }
        if (has_range_slot && candidate->AccessRowCount() > 0) {
          local_cost = static_cast<double>(candidate->AccessRowCount()) *
                       (covering ? 1.0 : range_penalty * kIndexHeapFetchCost);
        }
        if (covering) {
          local_cost *= kCoveringIndexCostFactor;
        }
        auto estimated_rows = static_cast<double>(candidate->GetStats().Rows());
        ApplyLimitHint(candidate, required, context, filter_selectivity,
                       &local_cost, &estimated_rows);
        candidates.push_back(PlanAlternative{.plan = std::move(candidate),
                                             .local_cost = local_cost,
                                             .estimated_rows = estimated_rows});
      }
    }

    // Multi-index covering: two or more indexes whose stored columns together
    // cover every column the predicate and the output list touch, while no
    // single index covers them alone (that case is the index-only path
    // above).  Each participant contributes a leading-key range from the
    // filter, so the intersection of their entries is a superset of the
    // matching rows and the recheck on the covered columns decides.  A
    // participant without a range would force a full index walk per position
    // and stays with the bitmap / single-index paths.
    if (!required.require_row_position && filter &&
        relational_detail::SplitDisjuncts(filter).size() == 1) {
      std::unordered_set<slot_t> touched;
      for (const ColumnName& column : filter->TouchedColumns()) {
        const int offset = schema.Offset(column);
        if (offset >= 0) {
          touched.insert(static_cast<slot_t>(offset));
        }
      }
      for (const NamedExpression& item : fallback_select) {
        if (!item.expression) {
          continue;
        }
        for (const ColumnName& column : item.expression->TouchedColumns()) {
          const int offset = schema.Offset(column);
          if (offset >= 0) {
            touched.insert(static_cast<slot_t>(offset));
          }
        }
      }
      // Participants: one per distinct leading key slot, each with a usable
      // range on a non-retained index (a retained entry is not the committed
      // image the covering read serves).
      std::vector<BitmapIndexRange> participants;
      participants.reserve(table.IndexCount());
      std::unordered_set<slot_t> seen_leading;
      seen_leading.reserve(table.IndexCount());
      for (size_t index_offset = 0; index_offset < table.IndexCount();
           ++index_offset) {
        const Index& candidate = table.GetIndex(index_offset);
        if (candidate.RetainsDeletedEntries() ||
            candidate.sc_.HasCaseInsensitiveKey()) {
          continue;
        }
        // A covering participant must contribute a leading-key range; an
        // index with no key columns has no leading key to look up.  The
        // bitmap-AND path above applies the same guard before key_.front().
        if (candidate.sc_.key_.empty()) {
          continue;
        }
        const auto bound = ranges.find(candidate.sc_.key_.front());
        if (bound == ranges.end() ||
            (!bound->second.min && !bound->second.max)) {
          continue;
        }
        if (!seen_leading.insert(candidate.sc_.key_.front()).second) {
          continue;
        }
        BitmapIndexRange range;
        range.index = &candidate;
        if (bound->second.min) {
          range.begin_key.push_back(*bound->second.min);
        }
        if (bound->second.max) {
          range.end_key.push_back(*bound->second.max);
        }
        participants.push_back(std::move(range));
      }
      // Greedy minimal cover over the touched columns.
      std::vector<BitmapIndexRange> chosen;
      chosen.reserve(participants.size());
      {
        std::unordered_set<slot_t> covered;
        covered.reserve(touched.size());
        std::vector<bool> used(participants.size(), false);
        while (!Covered(covered, touched)) {
          size_t best = participants.size();
          size_t best_gain = 0;
          for (size_t i = 0; i < participants.size(); ++i) {
            if (used[i]) {
              continue;
            }
            size_t gain = 0;
            for (const slot_t slot : participants[i].index->CoveredColumns()) {
              if (touched.contains(slot) && !covered.contains(slot)) {
                ++gain;
              }
            }
            if (gain > best_gain) {
              best_gain = gain;
              best = i;
            }
          }
          if (best == participants.size()) {
            break;
          }
          used[best] = true;
          for (const slot_t slot : participants[best].index->CoveredColumns()) {
            if (touched.contains(slot)) {
              covered.insert(slot);
            }
          }
          chosen.push_back(std::move(participants[best]));
        }
        if (!Covered(covered, touched)) {
          chosen.clear();
        }
      }
      // Drop participants whose touched columns the rest already provide:
      // they would only widen the intersection work.  At least two stay -- a
      // single covering index is the index-only path's job.
      bool pruned = true;
      while (pruned && chosen.size() > 2) {
        pruned = false;
        for (size_t i = 0; i < chosen.size() && !pruned; ++i) {
          std::unordered_set<slot_t> others;
          others.reserve(touched.size());
          for (size_t j = 0; j < chosen.size(); ++j) {
            if (i == j) {
              continue;
            }
            for (const slot_t slot : chosen[j].index->CoveredColumns()) {
              if (touched.contains(slot)) {
                others.insert(slot);
              }
            }
          }
          const bool redundant = std::ranges::all_of(
              chosen[i].index->CoveredColumns(), [&](const slot_t slot) {
                return !touched.contains(slot) || others.contains(slot);
              });
          if (redundant) {
            chosen.erase(chosen.begin() + static_cast<std::ptrdiff_t>(i));
            pruned = true;
          }
        }
      }
      if (chosen.size() >= 2) {
        // The narrowest range is materialized first: the executor seeds its
        // intersection table from the first participant.
        const auto range_rows = [&](const BitmapIndexRange& range) {
          if (!range.begin_key.empty() && range.begin_key == range.end_key) {
            return EqualityPrefixRows(statistics, *range.index,
                                      range.begin_key);
          }
          return static_cast<double>(statistics.Rows()) * filter_selectivity;
        };
        // Stable, so two participants with the same estimated width keep
        // their catalog (creation) order: the participant order is visible in
        // EXPLAIN and must not wobble between runs of the same statement.
        std::ranges::stable_sort(
            chosen, [&](const BitmapIndexRange& a, const BitmapIndexRange& b) {
              return range_rows(a) < range_rows(b);
            });
        const double covering_rows = std::max(
            1.0, static_cast<double>(statistics.Rows()) * filter_selectivity);
        const double index_access =
            std::max(1.0, covering_rows * static_cast<double>(chosen.size()));
        Plan covering = std::make_shared<MultiIndexCoveringScanPlan>(
            table, statistics, std::move(chosen), scan_predicate,
            RowEstimate(covering_rows),
            RowEstimate(index_access + covering_rows));
        covering =
            RemoveIdentityProjection(std::move(covering), fallback_select);
        covering = finalize(covering);
        // The same shape as the bitmap AND price, discounted like every
        // covering (index-only) read: the intersection costs one index walk
        // per participant but saves every heap fetch the recheck would need.
        candidates.push_back(PlanAlternative{
            .plan = std::move(covering),
            .local_cost =
                std::max(1.0, (index_access * 0.25 + covering_rows * 0.25) *
                                  kCoveringIndexCostFactor),
            .estimated_rows = covering_rows});
      }
    }
  }

  if (include_full_scan) {
    const size_t scan_limit =
        CanPushLimitIntoFullScan(filter, required, context)
            ? required.limit_hint
            : std::numeric_limits<size_t>::max();
    // Extract integer peek-compare predicates from the filter so the scan
    // iterator can reject rows at the raw-byte level before full
    // deserialization.
    relational_detail::CompiledScanFilter peek_filter;
    if (filter) {
      const std::vector<Expression> conjuncts = SplitConjuncts(filter);
      for (const Expression& conjunct : conjuncts) {
        // A ParameterSlot's peeked integer would stay sniffed after rebind
        // and drop rows the residual predicate would have kept.
        if (ContainsParameterSlot(conjunct)) {
          continue;
        }
        // LocalColumnOffset matches column qualifiers strictly against the base
        // Schema's ColumnName entries (which store empty schema qualifiers).
        const Expression local_conjunct =
            RewriteColumnQualifiers(conjunct, physical, "");
        if (auto simple = relational_detail::TryCompileSimpleCompare(
                local_conjunct, schema)) {
          peek_filter.simple.push_back(std::move(*simple));
        }
      }
    }
    // An integer constant does not prove the stored column is signed INT64
    // (Q6 compares a DOUBLE quantity with 25). Reuse the schema-aware gate:
    // interpreting DOUBLE bits or unsigned payloads as signed integers can
    // reject rows before the exact residual gets a chance to evaluate them.
    std::vector<IntegerPeekCompare> scan_peeks =
        relational_detail::BuildIntegerPeeks(peek_filter, nullptr, schema);
    // Required-column narrowing (decode floor): when the required
    // columns (projection + filter + peek compares) form a strict subset of
    // plain table columns, emit only those columns from the scan itself (the
    // iterator skips the others before deserialize, while still applying
    // scan_peeks on physical table slots). Preserve the full-width scan when
    // an ordering request can exploit a provable clustered order (narrowed
    // scans intentionally drop the clustered-order claim).
    std::vector<slot_t> scan_slots;
    scan_slots.reserve(fallback_select.size() + scan_peeks.size());
    // When integer peek filters are present on a clustered table and the query
    // asks for an ordering, keep the full-width scan so its clustered-order
    // claim survives (avoiding a Sort enforcer over a secondary range scan);
    // unfiltered scans still narrow so covering IndexOnlyScan remains
    // preferred.
    const bool keep_clustered_order =
        !scan_peeks.empty() && !required.ordering.empty() &&
        ClusteredOrderColumn(table, statistics) != kNoClusteredColumn;
    // Narrow full scans to the required columns at the iterator by default
    // (disable via TINYLAMB_SCAN_PROJECTION=0 / false / off).
    bool narrow_scan =
        ScanProjectionEnabled() && !required.require_row_position &&
        !keep_clustered_order && fallback_select.size() < schema.ColumnCount();
    if (narrow_scan) {
      std::set<slot_t> needed_slots;
      for (const auto& named : fallback_select) {
        const int offset =
            named.expression &&
                    named.expression->Type() == TypeTag::kColumnValue
                ? schema.Offset(
                      named.expression->AsColumnValue().GetColumnName())
                : -1;
        if (offset < 0) {
          narrow_scan = false;
          break;
        }
        needed_slots.insert(static_cast<slot_t>(offset));
      }
      if (narrow_scan && filter) {
        for (const ColumnName& col : filter->TouchedColumns()) {
          const int offset = schema.Offset(col);
          if (offset < 0) {
            narrow_scan = false;
            break;
          }
          needed_slots.insert(static_cast<slot_t>(offset));
        }
      }
      if (narrow_scan) {
        for (const IntegerPeekCompare& peek : scan_peeks) {
          if (peek.column >= schema.ColumnCount()) {
            narrow_scan = false;
            break;
          }
          needed_slots.insert(peek.column);
        }
      }
      if (narrow_scan && needed_slots.size() < schema.ColumnCount()) {
        scan_slots.assign(needed_slots.begin(), needed_slots.end());
      } else {
        narrow_scan = false;
      }
    }
    std::shared_ptr<FullScanPlan> base_full_scan;
    if (narrow_scan) {
      if (scan_peeks.empty()) {
        const FullScanPlan base(table, statistics, scan_limit,
                                required.require_row_position,
                                required.wait_for_write_intent);
        base_full_scan =
            std::make_shared<FullScanPlan>(base, std::move(scan_slots));
      } else {
        const FullScanPlan base(table, statistics, std::move(scan_peeks),
                                scan_limit, required.require_row_position,
                                required.wait_for_write_intent);
        base_full_scan =
            std::make_shared<FullScanPlan>(base, std::move(scan_slots));
      }
    } else {
      base_full_scan =
          scan_peeks.empty()
              ? std::make_shared<FullScanPlan>(table, statistics, scan_limit,
                                               required.require_row_position,
                                               required.wait_for_write_intent)
              : std::make_shared<FullScanPlan>(
                    table, statistics, std::move(scan_peeks), scan_limit,
                    required.require_row_position,
                    required.wait_for_write_intent);
    }
    Plan full_scan = base_full_scan;
    if (filter) {
      full_scan = std::make_shared<SelectionPlan>(full_scan, filter,
                                                  full_scan->GetStats());
    }
    const bool matches_fallback_schema = [&]() {
      const Schema& cur_schema = full_scan->GetSchema();
      if (fallback_select.size() != cur_schema.ColumnCount()) {
        return false;
      }
      for (size_t i = 0; i < fallback_select.size(); ++i) {
        if (!fallback_select[i].expression ||
            fallback_select[i].expression->Type() != TypeTag::kColumnValue) {
          return false;
        }
        if (cur_schema.Offset(fallback_select[i]
                                  .expression->AsColumnValue()
                                  .GetColumnName()) != static_cast<int>(i)) {
          return false;
        }
      }
      return true;
    }();
    if (!matches_fallback_schema) {
      full_scan = std::make_shared<ProjectionPlan>(full_scan, fallback_select);
    }
    full_scan = finalize(full_scan);
    // A table scan initializes its page cursor and filter/batch machinery.
    // Keep that fixed startup separate from per-row work: tiny selective
    // index walks should not lose merely because heap accesses cost more.
    auto local_cost = ComputeFullScanLocalCost(
        table, statistics, *base_full_scan, full_scan->AccessRowCount(),
        narrow_scan, required, scan_limit);
    if (required.require_row_position) {
      // DML locks every visited head before checking the residual predicate.
      // Charge for that admission, including a startup cost when statistics
      // still say an initially empty table has zero rows. A zero-cost cached
      // full scan otherwise beats a unique point seek forever and conflicts
      // with unrelated, newly inserted keys in other open transactions.
      local_cost = 2.0 * std::max(1.0, local_cost);
    }
    // access_method hint: a soft preference against full scans.
    if (required.access_method == cascades::AccessMethod::kPreferIndex &&
        table.IndexCount() > 0) {
      local_cost *= 2.0;
    }
    auto estimated_rows = static_cast<double>(full_scan->GetStats().Rows());
    ApplyLimitHint(full_scan, required, context, filter_selectivity,
                   &local_cost, &estimated_rows);
    candidates.push_back(PlanAlternative{.plan = std::move(full_scan),
                                         .local_cost = local_cost,
                                         .estimated_rows = estimated_rows});
  }
  return candidates;
}

// A residual conjunct can carry a query alias (`FROM t a` -> `a.val`) while
// the child plan's schema speaks physical names. Honour an explicit qualifier
// when it resolves, then fall back to a name-only match (the same rule as
// product_plan.cpp's ResolveUnqualified), so a single-side residual keeps its
// selectivity instead of being dropped as unresolved.
int ResolveResidualColumn(const Schema& schema, const ColumnName& column) {
  if (!column.schema.empty()) {
    const int offset = schema.Offset(column);
    if (offset >= 0) {
      return offset;
    }
  }
  return schema.Offset(ColumnName("", column.name));
}

// D3 join cardinality: |L|*|R| times EstimateEquijoinSelectivity of the
// per-key 1/max(NDV) values, capped by the cross product. A single equality
// is the historical |L|*|R|/max(NDV) model. Missing stats fall back to the
// cross product.
double JoinCardinality(
    const BestPlan& left, const BestPlan& right,
    const std::vector<std::pair<ColumnName, ColumnName>>& equalities,
    const Expression& residual = nullptr,
    const std::vector<bool>* null_safe = nullptr) {
  std::vector<double> key_selectivities;
  key_selectivities.reserve(equalities.size());
  for (size_t key = 0; key < equalities.size(); ++key) {
    const auto& [left_column, right_column] = equalities[key];
    const bool matches_null =
        null_safe != nullptr && key < null_safe->size() && (*null_safe)[key];
    const int lo = left.plan->GetSchema().Offset(left_column);
    const int ro = right.plan->GetSchema().Offset(right_column);
    const auto& left_stats = left.plan->GetStats();
    const auto& right_stats = right.plan->GetStats();
    if (lo >= 0 && ro >= 0 && static_cast<size_t>(lo) < left_stats.Columns() &&
        static_cast<size_t>(ro) < right_stats.Columns()) {
      const auto& l = left_stats.Column(static_cast<size_t>(lo));
      const auto& r = right_stats.Column(static_cast<size_t>(ro));
      const double population =
          (static_cast<double>(l.NonNullCount() + l.NullCount())) *
          (static_cast<double>(r.NonNullCount() + r.NullCount()));
      if (population > 0.0) {
        key_selectivities.push_back(std::clamp(
            l.EstimateJoinMatches(r, matches_null) / population, 0.0, 1.0));
      }
    }
  }
  const double cross = left.estimated_rows * right.estimated_rows;
  double estimate = cross;
  if (!key_selectivities.empty()) {
    const double backoff =
        cascades::EstimateEquijoinSelectivity(key_selectivities);
    double combined_selectivity = backoff;
    // Exponential backoff (s1 * s2^(1/2) * s3^(1/4) ...) already damps
    // multi-key correlation without ignoring trailing keys. When the equality
    // columns cover a declared composite UNIQUE/PK index on either base table
    // (e.g. TPC-H (partkey, suppkey) against partsupp's composite PK), the
    // composite key domain cannot exceed that table's base row count: cap the
    // backoff floor at 1 / unique_base_rows (bounded by min_key) so composite
    // FK-PK joins are not underestimated while non-unique composite joins keep
    // the full backoff reduction.
    if (key_selectivities.size() >= 2) {
      const auto find_composite_unique_base_rows =
          [](const Plan& root, const auto& cols, bool take_left) -> double {
        Plan cur = root;
        while (cur != nullptr) {
          if (cur->ScanSource() != nullptr) {
            const Table* tbl = cur->ScanSource();
            const Schema& phys = tbl->GetSchema();
            std::set<slot_t> key_slots;
            for (const auto& pair : cols) {
              const ColumnName& col = take_left ? pair.first : pair.second;
              int off = phys.Offset(col);
              if (off < 0) {
                off = phys.Offset(ColumnName("", col.name));
              }
              if (off >= 0) {
                key_slots.insert(static_cast<slot_t>(off));
              }
            }
            for (size_t idx = 0; idx < tbl->IndexCount(); ++idx) {
              const Index& index = tbl->GetIndex(idx);
              if (!index.IsUnique() || index.sc_.key_.size() < 2) {
                continue;
              }
              const bool covered = std::ranges::all_of(
                  index.sc_.key_,
                  [&](slot_t slot) { return key_slots.contains(slot); });
              if (covered) {
                const auto base_rows =
                    static_cast<double>(cur->GetStats().Rows());
                if (base_rows > 0.0) {
                  return base_rows;
                }
              }
            }
            return 0.0;
          }
          if (const auto* sel = dynamic_cast<const SelectionPlan*>(cur.get())) {
            cur = sel->Src();
          } else if (const auto* proj =
                         dynamic_cast<const ProjectionPlan*>(cur.get())) {
            cur = proj->GetSource();
          } else if (const auto* ren =
                         dynamic_cast<const RelationRenamePlan*>(cur.get())) {
            cur = ren->GetSource();
          } else if (const auto* lim =
                         dynamic_cast<const LimitPlan*>(cur.get())) {
            cur = lim->Src();
          } else if (const auto* sort =
                         dynamic_cast<const SortPlan*>(cur.get())) {
            cur = sort->Child();
          } else if (const auto* inc_sort =
                         dynamic_cast<const IncrementalSortPlan*>(cur.get())) {
            cur = inc_sort->Child();
          } else if (const auto* topn =
                         dynamic_cast<const TopNPlan*>(cur.get())) {
            cur = topn->Child();
          } else if (const auto* dist =
                         dynamic_cast<const DistinctPlan*>(cur.get())) {
            cur = dist->Child();
          } else if (const auto* sdist =
                         dynamic_cast<const SortDistinctPlan*>(cur.get())) {
            cur = sdist->Child();
          } else {
            return 0.0;
          }
        }
        return 0.0;
      };
      const double unique_base = std::max(
          find_composite_unique_base_rows(left.plan, equalities, true),
          find_composite_unique_base_rows(right.plan, equalities, false));
      if (unique_base > 0.0) {
        const double min_key = *std::ranges::min_element(key_selectivities);
        const double composite_unique_sel =
            std::min(min_key, 1.0 / unique_base);
        combined_selectivity = std::max(backoff, composite_unique_sel);
      }
    }
    estimate = std::min(cross, cross * combined_selectivity);
  }
  // LpBound / CorrBound (SIGMOD 2025/2026): cap the join cardinality estimate
  // with sound per-key Holder-inequality upper bounds across equality keys:
  // min(L1_L * Linf_R, Linf_L * L1_R, L2_L * L2_R) + null_pairs.
  const auto env_disabled = [](const char* name) noexcept {
    const char* raw = ::tinylamb::platform::GetEnv(name);
    return raw != nullptr && raw[0] != '\0' && std::string_view(raw) != "0" &&
           std::string_view(raw) != "false";
  };
  if (!env_disabled("TINYLAMB_DISABLE_LPBOUND") && !equalities.empty()) {
    struct LpSubtreeShape {
      bool unexpanded{false};
      bool filtered{false};
    };
    const auto analyze_subtree = [](const Plan& root) -> LpSubtreeShape {
      LpSubtreeShape shape{};
      Plan cur = root;
      while (cur != nullptr) {
        if (dynamic_cast<const FullScanPlan*>(cur.get()) != nullptr ||
            dynamic_cast<const IndexScanPlan*>(cur.get()) != nullptr ||
            dynamic_cast<const IndexOnlyScanPlan*>(cur.get()) != nullptr ||
            dynamic_cast<const BitmapScanPlan*>(cur.get()) != nullptr ||
            dynamic_cast<const MultiIndexCoveringScanPlan*>(cur.get()) !=
                nullptr) {
          if (dynamic_cast<const FullScanPlan*>(cur.get()) == nullptr) {
            shape.filtered = true;
          }
          shape.unexpanded = true;
          return shape;
        }
        if (const auto* sel = dynamic_cast<const SelectionPlan*>(cur.get())) {
          shape.filtered = true;
          cur = sel->Src();
        } else if (const auto* proj =
                       dynamic_cast<const ProjectionPlan*>(cur.get())) {
          cur = proj->GetSource();
        } else if (const auto* ren =
                       dynamic_cast<const RelationRenamePlan*>(cur.get())) {
          cur = ren->GetSource();
        } else if (const auto* lim =
                       dynamic_cast<const LimitPlan*>(cur.get())) {
          shape.filtered = true;
          cur = lim->Src();
        } else if (const auto* sort =
                       dynamic_cast<const SortPlan*>(cur.get())) {
          cur = sort->Child();
        } else if (const auto* inc_sort =
                       dynamic_cast<const IncrementalSortPlan*>(cur.get())) {
          cur = inc_sort->Child();
        } else if (const auto* topn =
                       dynamic_cast<const TopNPlan*>(cur.get())) {
          shape.filtered = true;
          cur = topn->Child();
        } else if (const auto* dist =
                       dynamic_cast<const DistinctPlan*>(cur.get())) {
          shape.filtered = true;
          cur = dist->Child();
        } else if (const auto* sdist =
                       dynamic_cast<const SortDistinctPlan*>(cur.get())) {
          shape.filtered = true;
          cur = sdist->Child();
        } else {
          // Joins, UNNEST, APPLY, UNION, etc. can amplify per-key degrees
          // arbitrarily beyond average scale factors.
          return LpSubtreeShape{.unexpanded = false, .filtered = true};
        }
      }
      return LpSubtreeShape{.unexpanded = false, .filtered = true};
    };
    const auto sound_linf_upper = [](const ColumnStats& col, double eff_l1,
                                     const LpSubtreeShape& shape,
                                     double scale) -> double {
      if (!shape.unexpanded || scale > 1.0 + 1e-9 || eff_l1 <= 0.0) {
        return 0.0;
      }
      const double linf = col.DegreeLinfNorm();
      if (linf > 0.0) {
        return std::min(linf, eff_l1);
      }
      if (!shape.filtered && scale >= 1.0 - 1e-9 && col.NonNullCount() > 0 &&
          col.Distinct() >= col.NonNullCount()) {
        return std::min(1.0, eff_l1);
      }
      return 0.0;
    };
    const auto sound_l2_upper = [](const ColumnStats& col, double eff_l1,
                                   const LpSubtreeShape& shape,
                                   double scale) -> double {
      if (!shape.unexpanded || scale > 1.0 + 1e-9 || eff_l1 <= 0.0) {
        return 0.0;
      }
      // If Linf <= 1, every key in the (possibly filtered) scan has frequency
      // at most 1, so ||d||_2 <= sqrt(||d||_1) holds exactly.
      const double linf = col.DegreeLinfNorm();
      if (linf > 0.0 && linf <= 1.0 + 1e-9) {
        return std::sqrt(eff_l1);
      }
      // TableStatistics::ScaleCardinality and ColumnStats::operator*= shrink
      // degree_l2_norm_ linearly by multiplier, which is not a valid upper
      // bound when a correlated predicate preserves a hot key. Skip L2 on
      // filtered inputs and rely on the monotone Linf upper bound instead.
      if (shape.filtered || scale < 1.0 - 1e-9) {
        return 0.0;
      }
      if (col.NonNullCount() > 0 && col.Distinct() >= col.NonNullCount()) {
        return std::sqrt(eff_l1);
      }
      // ColumnStats::DegreeL2Norm() falls back to a uniform distribution over
      // remaining mass (a Cauchy-Schwarz LOWER bound) when degree_l2_norm_ was
      // not persisted across reopen. Compute a sound majorization upper bound
      // from MCVs (remaining mass bounded above by min_mcv per non-MCV value).
      const auto& mcvs = col.MostCommonValues();
      if (mcvs.empty()) {
        return 0.0;
      }
      double sum_sq = 0.0;
      auto rem_mass = static_cast<double>(col.NonNullCount());
      double min_mcv = std::numeric_limits<double>::infinity();
      for (const ValueFrequency& vf : mcvs) {
        const double c = std::min(rem_mass, static_cast<double>(vf.count));
        if (c <= 0.0) {
          continue;
        }
        sum_sq += c * c;
        rem_mass -= c;
        min_mcv = std::min(min_mcv, c);
      }
      if (rem_mass > 0.0) {
        if (!std::isfinite(min_mcv)) {
          return 0.0;
        }
        sum_sq += rem_mass * min_mcv;
      }
      const double mcv_upper_l2 = std::sqrt(sum_sq);
      return std::min(std::max(col.DegreeL2Norm(), mcv_upper_l2), eff_l1);
    };
    const LpSubtreeShape left_shape = analyze_subtree(left.plan);
    const LpSubtreeShape right_shape = analyze_subtree(right.plan);
    double lp_upper = cross;
    for (size_t key = 0; key < equalities.size(); ++key) {
      const auto& [left_column, right_column] = equalities[key];
      const bool matches_null =
          null_safe != nullptr && key < null_safe->size() && (*null_safe)[key];
      const int lo = left.plan->GetSchema().Offset(left_column);
      const int ro = right.plan->GetSchema().Offset(right_column);
      const auto& left_stats = left.plan->GetStats();
      const auto& right_stats = right.plan->GetStats();
      if (lo >= 0 && ro >= 0 &&
          static_cast<size_t>(lo) < left_stats.Columns() &&
          static_cast<size_t>(ro) < right_stats.Columns()) {
        const auto& l = left_stats.Column(static_cast<size_t>(lo));
        const auto& r = right_stats.Column(static_cast<size_t>(ro));
        if (l.Unmeasured() || r.Unmeasured()) {
          continue;
        }
        const auto l_tot =
            static_cast<double>(l.NonNullCount() + l.NullCount());
        const auto r_tot =
            static_cast<double>(r.NonNullCount() + r.NullCount());
        if (l_tot <= 0.0 || r_tot <= 0.0) {
          continue;
        }
        const double l_scale = left.estimated_rows / l_tot;
        const double r_scale = right.estimated_rows / r_tot;
        const double eff_l1_l = static_cast<double>(l.NonNullCount()) * l_scale;
        const double eff_l1_r = static_cast<double>(r.NonNullCount()) * r_scale;
        const double null_pairs =
            matches_null ? (static_cast<double>(l.NullCount()) * l_scale) *
                               (static_cast<double>(r.NullCount()) * r_scale)
                         : 0.0;
        double key_bound = eff_l1_l * eff_l1_r;
        const double eff_linf_l =
            sound_linf_upper(l, eff_l1_l, left_shape, l_scale);
        const double eff_linf_r =
            sound_linf_upper(r, eff_l1_r, right_shape, r_scale);
        const double eff_l2_l =
            sound_l2_upper(l, eff_l1_l, left_shape, l_scale);
        const double eff_l2_r =
            sound_l2_upper(r, eff_l1_r, right_shape, r_scale);
        if (eff_linf_r > 0.0) {
          key_bound = std::min(key_bound, eff_l1_l * eff_linf_r);
        }
        if (eff_linf_l > 0.0) {
          key_bound = std::min(key_bound, eff_linf_l * eff_l1_r);
        }
        if (eff_l2_l > 0.0 && eff_l2_r > 0.0) {
          key_bound = std::min(key_bound, eff_l2_l * eff_l2_r);
        }
        lp_upper = std::min(lp_upper, key_bound + null_pairs);
      }
    }
    estimate = std::min(estimate, lp_upper);
  }
  // Diagnostic for join-order quality investigations (zero cost when unset):
  // per-key selectivity inputs are the difference between a sound join order
  // and a collapsed estimate, so print both sides of each key.
  if (JoinCardinalityDebug()) {
    std::string keys;
    for (size_t key = 0; key < equalities.size(); ++key) {
      const auto& [left_column, right_column] = equalities[key];
      const auto& left_stats = left.plan->GetStats();
      const auto& right_stats = right.plan->GetStats();
      const int lo = left.plan->GetSchema().Offset(left_column);
      const int ro = right.plan->GetSchema().Offset(right_column);
      keys += " [";
      keys += left_column.ToString();
      if (lo >= 0 && static_cast<size_t>(lo) < left_stats.Columns()) {
        const auto& l = left_stats.Column(static_cast<size_t>(lo));
        keys += " nn=" + std::to_string(l.NonNullCount()) +
                " ndv=" + std::to_string(l.Distinct()) +
                (l.Unmeasured() ? " UNMEASURED" : "");
      } else {
        keys += " no-stats";
      }
      keys += "=";
      keys += right_column.ToString();
      if (ro >= 0 && static_cast<size_t>(ro) < right_stats.Columns()) {
        const auto& r = right_stats.Column(static_cast<size_t>(ro));
        keys += " nn=" + std::to_string(r.NonNullCount()) +
                " ndv=" + std::to_string(r.Distinct()) +
                (r.Unmeasured() ? " UNMEASURED" : "");
      } else {
        keys += " no-stats";
      }
      keys += " sel=";
      keys += key < key_selectivities.size()
                  ? std::to_string(key_selectivities[key])
                  : std::string("dropped");
      keys += "]";
    }
    LOG(INFO) << "join-card l_rows=" << left.estimated_rows
              << " r_rows=" << right.estimated_rows << " est=" << estimate
              << keys;
  }
  if (!residual) {
    return estimate;
  }
  double residual_factor = 1.0;
  for (const Expression& conjunct : SplitConjuncts(residual)) {
    if (!conjunct) {
      return estimate;
    }
    bool touches_left = false;
    bool touches_right = false;
    for (const ColumnName& column : conjunct->TouchedColumns()) {
      const int lo = ResolveResidualColumn(left.plan->GetSchema(), column);
      const int ro = ResolveResidualColumn(right.plan->GetSchema(), column);
      if (lo < 0 && ro < 0) {
        return estimate;
      }
      // Both checks must run: a self-join (or two relations sharing a column
      // name) can resolve the same ColumnName on both sides, and an `else if`
      // would misclassify such a spanning predicate as left-only.
      if (lo >= 0) {
        touches_left = true;
      }
      if (ro >= 0) {
        touches_right = true;
      }
    }
    if (touches_left && touches_right) {
      continue;
    }
    const BestPlan& side = touches_right ? right : left;
    residual_factor *= std::clamp(side.plan->GetStats().EstimateSelectivity(
                                      side.plan->GetSchema(), conjunct),
                                  0.0, 1.0);
  }
  return estimate * residual_factor;
}

size_t RowEstimate(double rows) {
  // NaN is not an unbounded estimate: it means the estimator had no usable
  // input (unmeasured statistics, a broken selectivity). Letting it flow into
  // SIZE_MAX makes it dominate every cost comparison and silently pick an
  // extreme plan, so fall back to an empty estimate like DistinctPlan does.
  // A genuine infinity still means "unknown but unbounded" -> SIZE_MAX.
  if (std::isnan(rows)) {
    return 0;
  }
  if (!std::isfinite(rows) ||
      rows >= static_cast<double>(std::numeric_limits<size_t>::max())) {
    return std::numeric_limits<size_t>::max();
  }
  if (rows <= 0.0) {
    return 0;
  }
  return static_cast<size_t>(std::ceil(rows));
}

bool SamePhysicalJoinType(const Schema& left_schema, const ColumnName& left,
                          const Schema& right_schema, const ColumnName& right) {
  const int left_offset = left_schema.Offset(left);
  const int right_offset = right_schema.Offset(right);
  if (left_offset < 0 || right_offset < 0) {
    return false;
  }
  const Column& lcol = left_schema.GetColumn(static_cast<size_t>(left_offset));
  const Column& rcol =
      right_schema.GetColumn(static_cast<size_t>(right_offset));
  return lcol.Type() == rcol.Type() && lcol.IsUnsigned() == rcol.IsUnsigned() &&
         lcol.IsInterval() == rcol.IsInterval() &&
         lcol.IsVector() == rcol.IsVector();
}

// MergeJoin compares keys under ResolveCollation(lhs, rhs), while each side's
// Sort encodes keys under its own value collation. A mixed case-insensitive vs
// plain/binary key pair sorts one side folded and the other binary, causing the
// merge walk to skip valid matches; decline mixed pairs from merge-join keys.
bool MergeJoinCollationCompatible(const Schema& left_schema,
                                  const ColumnName& left,
                                  const Schema& right_schema,
                                  const ColumnName& right) {
  const int left_offset = left_schema.Offset(left);
  const int right_offset = right_schema.Offset(right);
  if (left_offset < 0 || right_offset < 0) {
    return false;
  }
  const Collation lcol = CollationOf(
      left_schema.GetColumn(static_cast<size_t>(left_offset)).GetCollation());
  const Collation rcol = CollationOf(
      right_schema.GetColumn(static_cast<size_t>(right_offset)).GetCollation());
  return (lcol == Collation::kCaseInsensitive) ==
         (rcol == Collation::kCaseInsensitive);
}

bool HasNullSafeCrossJoinEquality(const Expression& predicate, const Plan& left,
                                  const Plan& right) {
  return std::ranges::any_of(
      SplitConjuncts(predicate), [&](const Expression& conjunct) {
        if (!conjunct || conjunct->Type() != TypeTag::kBinaryExp) {
          return false;
        }
        const auto& binary = conjunct->AsBinaryExpression();
        if (binary.Op() != BinaryOperation::kIsNotDistinctFrom ||
            !binary.Left() || !binary.Right() ||
            binary.Left()->Type() != TypeTag::kColumnValue ||
            binary.Right()->Type() != TypeTag::kColumnValue) {
          return false;
        }
        const ColumnName& lhs = binary.Left()->AsColumnValue().GetColumnName();
        const ColumnName& rhs = binary.Right()->AsColumnValue().GetColumnName();
        return (left->GetSchema().Offset(lhs) >= 0 &&
                right->GetSchema().Offset(rhs) >= 0) ||
               (left->GetSchema().Offset(rhs) >= 0 &&
                right->GetSchema().Offset(lhs) >= 0);
      });
}

bool SupportsLateMaterializationKeyType(ValueType type) {
  return type == ValueType::kInt64 || type == ValueType::kDate;
}

// Dynamic ("shared information passing") join filter, Phase 2 "Dynamic
// Filter Join / SIP / Bloom".
//
// The `dynamic_filter_pushdown_join` logical rule annotates a probe group with
// the join keys a build side can publish a sound filter over. This is the
// physical gate:
//
//   * the probe group must carry that annotation and it must name exactly the
//     equi-join key -- an annotation over a different key set describes a
//     different filter, and applying it would be a guess;
//   * at least one equi-join key must be a same-typed signed INT64, DATE, or
//     VARCHAR column pair (the domains the runtime filter is defined over;
//     note that the legacy HashJoin executor only publishes for a single
//     INT64/DATE key, whereas the default pipeline engine also handles
//     VARCHAR and composite keys);
//   * the join must be inner and free of null-safe keys, because a
//     null-rejecting filter is not a membership test for `<=>`;
//   * the build side must be materially smaller than the probe side, or
//     building and testing the filter costs more than the rows it saves.
constexpr double kDynamicFilterBuildRowCost = 0.5;
constexpr double kDynamicFilterProbeMembershipCost = 0.25;
constexpr double kDynamicFilterPrunedRowSaving = 0.75;

[[nodiscard]] bool ShouldUseHybridHashJoinForPlan(
    double build_rows, const Schema& build_schema,
    const cascades::RuleContext& context,
    cascades::MemoryBudget* join_budget_out = nullptr) {
  const size_t row_bytes = cascades::EffectiveEstimatedRowBytes(
      context, build_schema, kHashJoinRowBytesEstimate);
  const size_t budget_bytes = cascades::EffectiveOperatorMemoryBudgetBytes(
      context, kSortDefaultMemoryBudgetBytes);
  if (join_budget_out != nullptr) {
    join_budget_out->max_memory_bytes = static_cast<double>(budget_bytes);
    join_budget_out->row_size_bytes = static_cast<double>(row_bytes);
  }
  const double build_bytes = build_rows * static_cast<double>(row_bytes);
  if (std::isnan(build_bytes)) {
    return false;
  }
  if (context.operator_memory_budget_bytes > 0) {
    return !std::isfinite(build_bytes) ||
           build_bytes > static_cast<double>(budget_bytes);
  }
  const size_t global_limit = QueryMemoryBudget::Global().Limit();
  const size_t effective_limit = global_limit > 0
                                     ? std::min(budget_bytes, global_limit / 4)
                                     : budget_bytes;
  return !std::isfinite(build_bytes) ||
         build_bytes > static_cast<double>(effective_limit);
}

[[nodiscard]] bool DynamicFilterBuildWouldSpill(
    double build_rows, const Schema& build_schema,
    const cascades::RuleContext& context) {
  return ShouldUseHybridHashJoinForPlan(build_rows, build_schema, context);
}

// Estimates the fraction of probe rows that survive a sound dynamic filter
// built over the build side's join keys. Combines NDV domain ratio, key
// min/max range overlap, and probe NULL fraction when statistics are
// available, falling back to the build/probe row ratio otherwise.
[[nodiscard]] double DynamicFilterSurvivalRate(
    const Plan& build_plan, const std::vector<ColumnName>& build_columns,
    double build_rows, const Plan& probe_plan,
    const std::vector<ColumnName>& probe_columns, double probe_rows) {
  if (!(build_rows >= 1.0) || !(probe_rows >= 1.0) ||
      !std::isfinite(build_rows) || !std::isfinite(probe_rows)) {
    return 1.0;
  }
  const double build_domain = JoinKeyDomainEstimate(build_plan, build_columns);
  const double probe_domain = JoinKeyDomainEstimate(probe_plan, probe_columns);
  const double effective_build_domain =
      build_domain >= 1.0 ? std::min(build_domain, build_rows) : build_rows;
  // JoinStats linearly scales non-join ColumnStats::Distinct() by the join
  // selectivity, which underestimates the domain of an independent key column
  // pushed through a multi-table join chain. Fall back to `probe_rows` when
  // the probe side is itself a join so chain-join dynamic filters stay viable.
  const bool probe_is_join =
      dynamic_cast<const ProductPlan*>(probe_plan.get()) != nullptr;
  double survival = 1.0;
  if (!probe_is_join && probe_domain >= 1.0) {
    const double effective_probe_domain = std::min(probe_domain, probe_rows);
    survival =
        std::clamp(effective_build_domain / effective_probe_domain, 0.0, 1.0);
  } else {
    survival = std::clamp(effective_build_domain / probe_rows, 0.0, 1.0);
  }

  if (build_plan != nullptr && probe_plan != nullptr) {
    const Schema& build_schema = build_plan->GetSchema();
    const Schema& probe_schema = probe_plan->GetSchema();
    const TableStatistics& build_stats = build_plan->GetStats();
    const TableStatistics& probe_stats = probe_plan->GetStats();
    const size_t key_count =
        std::min(build_columns.size(), probe_columns.size());
    for (size_t i = 0; i < key_count; ++i) {
      const int build_offset = build_schema.Offset(build_columns[i]);
      const int probe_offset = probe_schema.Offset(probe_columns[i]);
      if (build_offset < 0 || probe_offset < 0 ||
          static_cast<size_t>(build_offset) >= build_stats.Columns() ||
          static_cast<size_t>(probe_offset) >= probe_stats.Columns()) {
        continue;
      }
      const ColumnStats& b_col =
          build_stats.Column(static_cast<size_t>(build_offset));
      const ColumnStats& p_col =
          probe_stats.Column(static_cast<size_t>(probe_offset));
      if (p_col.Unmeasured()) {
        continue;
      }
      const auto total_probe =
          static_cast<double>(p_col.NonNullCount() + p_col.NullCount());
      double key_upper_bound = 1.0;
      if (total_probe > 0.0) {
        key_upper_bound =
            static_cast<double>(p_col.NonNullCount()) / total_probe;
      }
      if (!b_col.Unmeasured() && b_col.Type() == p_col.Type() &&
          b_col.Type() != ValueType::kArray && !b_col.LowestValues().empty() &&
          !b_col.HighestValues().empty() && !p_col.LowestValues().empty() &&
          !p_col.HighestValues().empty() && p_col.NonNullCount() > 0) {
        const Value& b_lo = b_col.LowestValues().front().value;
        const Value& b_hi = b_col.HighestValues().back().value;
        const bool safe_bounds = !b_lo.IsNull() && !b_hi.IsNull() &&
                                 b_lo.type == p_col.Type() &&
                                 b_hi.type == p_col.Type() &&
                                 (b_col.Type() != ValueType::kDouble ||
                                  (std::isfinite(b_lo.value.double_value) &&
                                   std::isfinite(b_hi.value.double_value)));
        if (safe_bounds) {
          const double in_range = p_col.EstimateRange(b_lo, true, b_hi, true);
          const double range_fraction = std::clamp(
              in_range / static_cast<double>(p_col.NonNullCount()), 0.0, 1.0);
          key_upper_bound *= range_fraction;
        }
      }
      survival = std::min(survival, std::clamp(key_upper_bound, 0.0, 1.0));
    }
  }
  return std::clamp(survival, 0.0, 1.0);
}

[[nodiscard]] double DynamicFilterPrunableRows(double probe_rows,
                                               double survival_rate) {
  return probe_rows * (1.0 - std::clamp(survival_rate, 0.0, 1.0));
}

[[nodiscard]] bool DynamicFilterIsProfitable(
    const Plan& build_plan, const std::vector<ColumnName>& build_columns,
    double build_rows, const Plan& probe_plan,
    const std::vector<ColumnName>& probe_columns, double probe_rows,
    const cascades::RuleContext& context, double* survival_out = nullptr) {
  if (!(build_rows >= 1.0) || !(probe_rows > build_rows) ||
      !std::isfinite(build_rows) || !std::isfinite(probe_rows)) {
    return false;
  }
  // A spilling build side cannot publish an in-memory runtime filter.
  if (DynamicFilterBuildWouldSpill(
          build_rows, build_plan ? build_plan->GetSchema() : Schema{},
          context)) {
    return false;
  }
  const double survival =
      DynamicFilterSurvivalRate(build_plan, build_columns, build_rows,
                                probe_plan, probe_columns, probe_rows);
  if (survival_out != nullptr) {
    *survival_out = survival;
  }
  const double prunable = DynamicFilterPrunableRows(probe_rows, survival);
  if (survival > 0.5 || prunable <= 0.0) {
    return false;
  }
  const double filtered_cost =
      (build_rows * kDynamicFilterBuildRowCost) +
      (probe_rows * kDynamicFilterProbeMembershipCost) -
      (prunable * kDynamicFilterPrunedRowSaving);
  return filtered_cost < 0.0;
}

[[nodiscard]] bool DynamicFilterAnnotated(
    const cascades::Memo& memo, const BestPlan& probe,
    const std::vector<ColumnName>& probe_keys) {
  // A hand-built BestPlan (unit tests calling ImplementationRule::Apply
  // directly) carries no group; only a searched plan can be annotated.
  if (probe.group == cascades::kInvalidGroup) {
    return false;
  }
  const std::vector<ColumnName>& annotated =
      memo.Get(probe.group).dynamic_filter_keys;
  if (annotated.empty() || annotated.size() != probe_keys.size()) {
    return false;
  }
  return std::ranges::all_of(probe_keys, [&](const ColumnName& key) {
    return std::ranges::find(annotated, key) != annotated.end();
  });
}

// Hash semi reduction (Phase 2 "Hash Semi Reduction"): the physical gate.
//
// `SemiReductionIsProfitable` / `JoinKeyDomainEstimate` live in
// plan/product_plan.cpp because the subquery-decorrelation path builds the same
// ProductPlan shape and has to reach the same verdict.
//
//   * only a semi / anti kind qualifies. Outer joins null-pad build rows that
//     the probe never matches, so the build cannot be cut to the probe domain;
//     inner joins emit every matching build row;
//   * a null-safe key (IS NOT DISTINCT FROM) is left to the plain pipeline: it
//     is a legal shape, but the reduction is not worth a second code path over
//     a key that is rare in practice;
//   * the probe group must carry exactly the semi-reduction key annotation the
//     `semi_reduction_pushdown_semi_join` / `..._anti_join` rules recorded, so
//     the domain is built over the columns that actually carry the join key;
//   * the build side must be large enough that cutting it pays.
[[nodiscard]] bool SemiReductionAnnotated(const cascades::Memo& memo,
                                          const BestPlan& probe,
                                          const std::vector<ColumnName>& keys) {
  if (probe.group == cascades::kInvalidGroup) {
    return false;
  }
  const std::vector<ColumnName>& annotated =
      memo.Get(probe.group).semi_reduction_probe_keys;
  if (annotated.size() != keys.size()) {
    return false;
  }
  return std::ranges::all_of(keys, [&](const ColumnName& key) {
    return std::ranges::find(annotated, key) != annotated.end();
  });
}

[[nodiscard]] bool DynamicFilterKeyTypeSupported(
    const Schema& build_schema, const ColumnName& build_column,
    const Schema& probe_schema, const ColumnName& probe_column) {
  const int build_offset = build_schema.Offset(build_column);
  const int probe_offset = probe_schema.Offset(probe_column);
  if (build_offset < 0 || probe_offset < 0) {
    return false;
  }
  const Column& build_col =
      build_schema.GetColumn(static_cast<size_t>(build_offset));
  const Column& probe_col =
      probe_schema.GetColumn(static_cast<size_t>(probe_offset));
  if (build_col.IsUnsigned() || probe_col.IsUnsigned()) {
    return false;
  }
  const ValueType build_type = build_col.Type();
  const ValueType probe_type = probe_col.Type();
  // Type equality is part of the filter's soundness: INT64 and DATE share the
  // int64 bit domain but not the comparison domain.
  return build_type == probe_type &&
         (build_type == ValueType::kInt64 || build_type == ValueType::kDate ||
          build_type == ValueType::kVarChar);
}

bool IsBandComparison(BinaryOperation operation) {
  switch (operation) {
    case BinaryOperation::kLessThan:
    case BinaryOperation::kLessThanEquals:
    case BinaryOperation::kGreaterThan:
    case BinaryOperation::kGreaterThanEquals:
      return true;
    default:
      return false;
  }
}

// The index nested-loop probe always evaluates its range bound as
// `right_index_column <op> left_bound_column`, so a predicate written the
// other way round is mirrored here.
BinaryOperation MirrorRangeOperation(BinaryOperation operation) {
  switch (operation) {
    case BinaryOperation::kLessThan:
      return BinaryOperation::kGreaterThan;
    case BinaryOperation::kLessThanEquals:
      return BinaryOperation::kGreaterThanEquals;
    case BinaryOperation::kGreaterThan:
      return BinaryOperation::kLessThan;
    case BinaryOperation::kGreaterThanEquals:
      return BinaryOperation::kLessThanEquals;
    default:
      return operation;
  }
}

struct LookupRangeCandidate {
  ColumnName left_column;
  // Relation-qualified, i.e. the name the residual predicate and the join's
  // declared output schema use.
  ColumnName right_column;
  // Physical (table-qualified), i.e. the name the probe's right column list
  // and the index key use.
  ColumnName right_physical;
  BinaryOperation operation = BinaryOperation::kEquals;
  Expression conjunct;
};

// Picks the range conjuncts that can narrow a probe whose equality prefix is
// already fixed: at most one lower and one upper bound on the same key column
// (an interval probe). Only column-vs-column comparisons qualify: a constant
// bound belongs to the right child's scan filter, and the index join bypasses
// the right child plan entirely. `right_key_column` is the relation-qualified
// name of the first index key column the prefix leaves unpinned.
std::vector<LookupRangeCandidate> FindLookupRanges(
    const std::vector<Expression>& conjuncts, const Schema& left_schema,
    const Schema& right_schema, const ColumnName& right_key_column,
    const ColumnName& right_key_physical) {
  std::vector<LookupRangeCandidate> found;
  bool have_lower = false;
  bool have_upper = false;
  for (const Expression& conjunct : conjuncts) {
    if (!conjunct || conjunct->Type() != TypeTag::kBinaryExp) {
      continue;
    }
    const auto& binary = conjunct->AsBinaryExpression();
    if (!IsBandComparison(binary.Op()) || !binary.Left() || !binary.Right()) {
      continue;
    }
    if (binary.Left()->Type() != TypeTag::kColumnValue ||
        binary.Right()->Type() != TypeTag::kColumnValue) {
      continue;
    }
    const ColumnName& lhs = binary.Left()->AsColumnValue().GetColumnName();
    const ColumnName& rhs = binary.Right()->AsColumnValue().GetColumnName();
    LookupRangeCandidate candidate;
    if (left_schema.Offset(lhs) >= 0 && right_schema.Offset(rhs) >= 0) {
      candidate.left_column = lhs;
      candidate.right_column = rhs;
      candidate.operation = MirrorRangeOperation(binary.Op());
    } else if (left_schema.Offset(rhs) >= 0 && right_schema.Offset(lhs) >= 0) {
      candidate.left_column = rhs;
      candidate.right_column = lhs;
      candidate.operation = binary.Op();
    } else {
      continue;
    }
    if (candidate.right_column != right_key_column) {
      continue;
    }
    // One bound per side: the first conjunct on each side wins; the rest stay
    // with the residual predicate.
    const bool lower = IsLowerLookupRange(candidate.operation);
    if ((lower && have_lower) || (!lower && have_upper)) {
      continue;
    }
    (lower ? have_lower : have_upper) = true;
    candidate.right_physical = right_key_physical;
    candidate.conjunct = conjunct;
    found.push_back(std::move(candidate));
    if (have_lower && have_upper) {
      break;
    }
  }
  return found;
}

// Returns true iff `group_id` represents a direct base table scan (or, when
// `allow_filter` is true, a selection directly above a base table scan).
// Lookup joins bypass the right child plan and probe the raw table via its
// index, so groups wrapped in Sample, Aggregation, Distinct, Limit, etc. must
// never be treated as direct base scans even though ScanSource() forwards.
bool IsDirectBaseScanGroup(const cascades::Memo& memo,
                           cascades::GroupId group_id, bool allow_filter) {
  const auto& group = memo.Get(group_id);
  if (group.sample_barrier) {
    return false;
  }
  return std::ranges::any_of(group.expressions, [&](const auto& expr) {
    if (expr.operation == cascades::LogicalOperator::kScan) {
      return true;
    }
    return allow_filter &&
           expr.operation == cascades::LogicalOperator::kSelection &&
           expr.children.size() == 1 &&
           IsDirectBaseScanGroup(memo, expr.children[0], true);
  });
}

std::vector<PlanAlternative> JoinAlternatives(
    const cascades::Memo& memo, cascades::GroupId right_group,
    const std::optional<Expression>& condition, const BestPlan& left,
    const BestPlan& right, const cascades::RuleContext& context, bool hash,
    bool index, bool cross,
    JoinAlternativeKind kind = JoinAlternativeKind::kInner,
    bool allow_outer_residual = false) {
  const Expression predicate = condition ? *condition : nullptr;
  std::vector<std::pair<ColumnName, ColumnName>> equalities;
  std::vector<bool> equality_null_safe;
  std::vector<Expression> equi_conjuncts;
  for (const Expression& conjunct : SplitConjuncts(predicate)) {
    if (conjunct->Type() != TypeTag::kBinaryExp) {
      continue;
    }
    const auto& binary = conjunct->AsBinaryExpression();
    const bool null_safe = binary.Op() == BinaryOperation::kIsNotDistinctFrom;
    if ((binary.Op() != BinaryOperation::kEquals && !null_safe) ||
        binary.Left()->Type() != TypeTag::kColumnValue ||
        binary.Right()->Type() != TypeTag::kColumnValue) {
      continue;
    }
    const ColumnName& lhs = binary.Left()->AsColumnValue().GetColumnName();
    const ColumnName& rhs = binary.Right()->AsColumnValue().GetColumnName();
    ColumnName left_column;
    ColumnName right_column;
    if (left.plan->GetSchema().Offset(lhs) >= 0 &&
        right.plan->GetSchema().Offset(rhs) >= 0) {
      left_column = lhs;
      right_column = rhs;
    } else if (left.plan->GetSchema().Offset(rhs) >= 0 &&
               right.plan->GetSchema().Offset(lhs) >= 0) {
      left_column = rhs;
      right_column = lhs;
    } else {
      continue;
    }
    if (!SamePhysicalJoinType(left.plan->GetSchema(), left_column,
                              right.plan->GetSchema(), right_column)) {
      continue;
    }
    equalities.emplace_back(left_column, right_column);
    equality_null_safe.push_back(null_safe);
    equi_conjuncts.push_back(conjunct);
  }
  std::vector<Expression> residual_conjuncts;
  if (predicate) {
    std::unordered_set<std::string> equi;
    for (const Expression& conjunct : equi_conjuncts) {
      equi.insert(conjunct->ToString());
    }
    const std::vector<Expression> predicate_conjuncts =
        SplitConjuncts(predicate);
    residual_conjuncts.reserve(predicate_conjuncts.size());
    for (const Expression& conjunct : predicate_conjuncts) {
      if (!equi.contains(conjunct->ToString())) {
        residual_conjuncts.push_back(conjunct);
      }
    }
  }
  // Inner joins allow moving a single-side residual conjunct below the join:
  // it evaluates to the same value for every candidate pair, so filtering
  // the child first is exactly equivalent while shrinking the join input
  // (the join executor materializes its build side and every output pair,
  // so dropped probe/build rows save real work).  Conjuncts referencing both
  // sides, constants only, unresolved (outer) columns, subqueries, or
  // non-immutable functions stay at the join.
  std::vector<Expression> join_residual_conjuncts;
  Plan left_child = left.plan;
  Plan right_child = right.plan;
  std::vector<Expression> left_pushed;
  std::vector<Expression> right_pushed;
  // Each residual conjunct goes to exactly one of the three buckets below;
  // reserve the known upper bound so a long residual list does not reallocate.
  left_pushed.reserve(residual_conjuncts.size());
  right_pushed.reserve(residual_conjuncts.size());
  if (kind == JoinAlternativeKind::kInner) {
    for (const Expression& conjunct : residual_conjuncts) {
      bool left_only = false;
      bool right_only = false;
      bool keep_at_join = conjunct->TouchedColumns().empty();
      if (!ResidualContainsQuery(conjunct) && !keep_at_join &&
          DeterministicForPushdown(conjunct)) {
        left_only = true;
        right_only = true;
        for (const ColumnName& column : conjunct->TouchedColumns()) {
          const int lo = left.plan->GetSchema().Offset(column);
          const int ro = right.plan->GetSchema().Offset(column);
          if (lo >= 0 && ro < 0) {
            right_only = false;
          } else if (ro >= 0 && lo < 0) {
            left_only = false;
          } else {
            left_only = false;
            right_only = false;
            break;
          }
        }
      } else {
        left_only = false;
        right_only = false;
      }
      if (left_only) {
        left_pushed.push_back(conjunct);
      } else if (right_only) {
        right_pushed.push_back(conjunct);
      } else {
        join_residual_conjuncts.push_back(conjunct);
      }
    }
    if (!left_pushed.empty()) {
      left_child = std::make_shared<SelectionPlan>(
          left_child, CombineConjuncts(left_pushed), left_child->GetStats());
    }
    if (!right_pushed.empty()) {
      right_child = std::make_shared<SelectionPlan>(
          right_child, CombineConjuncts(right_pushed), right_child->GetStats());
    }
  } else {
    join_residual_conjuncts = residual_conjuncts;
  }
  const Expression residual = join_residual_conjuncts.empty()
                                  ? nullptr
                                  : CombineConjuncts(join_residual_conjuncts);

  // A semi/anti hash join emits only the probe side. A residual predicate
  // mentioning the build side cannot be evaluated after that reduction. Outer
  // joins keep the residual in the join node so failed pairs still produce
  // their preserved-side NULL padding.
  if (kind != JoinAlternativeKind::kInner && residual &&
      (!allow_outer_residual ||
       (kind != JoinAlternativeKind::kLeftOuter &&
        kind != JoinAlternativeKind::kRightOuter &&
        kind != JoinAlternativeKind::kFullOuter) ||
       ResidualContainsQuery(residual))) {
    return {};
  }

  const double l_rows = left.estimated_rows;
  const double r_rows = right.estimated_rows;
  // Pass all residual conjuncts (including single-side predicates pushed into
  // left_child/right_child) because `left`/`right` are pre-filter plans and
  // the pushed SelectionPlans retain the child's unfiltered statistics.
  const Expression cardinality_residual =
      residual_conjuncts.empty() ? nullptr
                                 : CombineConjuncts(residual_conjuncts);
  const double equi_estimate = JoinCardinality(
      left, right, equalities, cardinality_residual, &equality_null_safe);
  const std::optional<size_t> equi_rows = RowEstimate(equi_estimate);

  const auto with_residual = [&](Plan plan) {
    if (residual && kind == JoinAlternativeKind::kInner &&
        !ContainsVolatileCall(residual)) {
      plan = std::make_shared<SelectionPlan>(plan, residual, plan->GetStats());
    }
    const auto rows = static_cast<double>(plan->EmitRowCount());
    return std::pair<Plan, double>{std::move(plan), rows};
  };

  std::vector<PlanAlternative> candidates;
  // cross product + hash/index/merge join alternatives; the exact count is
  // mode-dependent but small and known to be bounded, so reserve up front.
  candidates.reserve(8);
  if (cross) {
    auto product_plan = std::make_shared<ProductPlan>(left.plan, right.plan);
    Plan product = std::move(product_plan);
    // The cross-product executor does not consume join keys.  A nested-loop
    // implementation must therefore evaluate the complete join predicate,
    // including equality conjuncts; `with_residual` is only valid for hash
    // and index joins that already enforce those equalities themselves.
    if (predicate) {
      // A cross product that filters every pair by the join predicate IS a
      // nested-loop join: carry the predicate into the plan node so the
      // executor lowers to NestedLoopJoin.
      std::static_pointer_cast<ProductPlan>(product)->SetJoinNotes({},
                                                                   predicate);
      // The nested-loop executor already filters every pair by the residual
      // note; the Selection above re-evaluates the same predicate. That is
      // only a cost for immutable predicates, but a volatile one (RAND())
      // would be drawn twice per pair and keep a different row set than the
      // AST reference, so it is evaluated by the join alone.
      if (kind == JoinAlternativeKind::kInner &&
          !ContainsVolatileCall(predicate)) {
        product = std::make_shared<SelectionPlan>(product, predicate,
                                                  product->GetStats());
      }
    }
    const double local_cost = (l_rows * r_rows) + l_rows + r_rows;
    const auto product_rows = static_cast<double>(product->EmitRowCount());
    candidates.push_back(PlanAlternative{.plan = std::move(product),
                                         .local_cost = local_cost,
                                         .estimated_rows = product_rows});
  }
  if (equi_conjuncts.empty()) {
    return candidates;
  }

  std::vector<ColumnName> left_columns;
  left_columns.reserve(equalities.size());
  std::vector<ColumnName> right_columns;
  right_columns.reserve(equalities.size());
  for (const auto& [left_column, right_column] : equalities) {
    left_columns.push_back(left_column);
    right_columns.push_back(right_column);
  }

  if (hash) {
    // Offer both physical strategies; the in-memory build is penalized when
    // its estimated footprint exceeds the query-memory soft budget.
    for (const HashJoinMode mode :
         {HashJoinMode::kInMemory, HashJoinMode::kHybrid}) {
      Plan join;
      if (kind == JoinAlternativeKind::kInner) {
        join =
            std::make_shared<ProductPlan>(left_child, left_columns, right_child,
                                          right_columns, mode, equi_rows);
      } else {
        JoinKind physical_kind = AntiJoinKind();
        if (kind == JoinAlternativeKind::kSemi) {
          physical_kind = SemiJoinKind();
        } else if (kind == JoinAlternativeKind::kLeftOuter) {
          physical_kind = LeftOuterJoinKind();
        } else if (kind == JoinAlternativeKind::kRightOuter) {
          physical_kind = RightOuterJoinKind();
        } else if (kind == JoinAlternativeKind::kFullOuter) {
          physical_kind = FullOuterJoinKind();
        }
        join = std::make_shared<ProductPlan>(left_child, left_columns,
                                             right_child, right_columns, mode,
                                             physical_kind, equi_rows);
      }
      // Cost the actual build orientation chosen by `ProductPlan::BuildLeft()`,
      // not an assumed right build: asymmetric outer/inner joins may build
      // left when left is cheaper to hash, and hybrid-spill pricing must follow
      // whichever side actually populates the hash table.
      const auto* prod = dynamic_cast<const ProductPlan*>(join.get());
      const bool build_left = prod != nullptr && prod->BuildLeft();
      const double build_rows = build_left ? l_rows : r_rows;
      const double probe_rows = build_left ? r_rows : l_rows;
      const Schema& build_schema =
          build_left ? left_child->GetSchema() : right_child->GetSchema();
      const double build_weight = build_rows > probe_rows * 4.0 ? 2.0 : 1.0;
      double local_cost = probe_rows + (build_rows * build_weight);
      if (kind == JoinAlternativeKind::kInner && build_rows > probe_rows) {
        local_cost += (build_rows - probe_rows) * 0.5;
      }
      // When build_left is only a heuristic weight preference (no explicit
      // asymmetric join or dynamic-filter direction), break exact symmetric
      // costs in favor of right-build canonical orientation so Cascades and
      // legacy ProductPlan::EmitExecutor pick matching build sides.
      // Only apply to inner joins, which have a symmetric commutative pair
      // (R JOIN L); outer joins do not commute in outer_hash_join and must not
      // yield a 0.0-cost tie to MergeJoinAlternative on un-analyzed tables.
      if (kind == JoinAlternativeKind::kInner && prod != nullptr &&
          build_left && !prod->HasExplicitBuildSide()) {
        local_cost += 1e-6;
      }
      cascades::MemoryBudget join_budget;
      const bool prefer_hybrid = ShouldUseHybridHashJoinForPlan(
          build_rows, build_schema, context, &join_budget);
      const double build_spill = cascades::EstimateMemorySpillCost(
          cascades::OperatorCostKind::kHashJoin, build_rows, join_budget);
      double hybrid_spill = build_spill;
      if (build_spill > 0.0 && build_rows > 0.0 && std::isfinite(build_rows)) {
        const double capacity_rows =
            join_budget.max_memory_bytes / join_budget.row_size_bytes;
        const double spill_frac =
            std::clamp(1.0 - (capacity_rows / build_rows), 0.0, 1.0);
        hybrid_spill +=
            probe_rows * spill_frac * join_budget.io_spill_cost_multiplier;
      }
      const double hybrid_overhead = hybrid_spill + (build_rows * 0.05);
      if (mode == HashJoinMode::kHybrid) {
        local_cost += hybrid_overhead;
      } else if (prefer_hybrid) {
        local_cost += std::max(build_rows * 3.0, hybrid_overhead + build_rows);
      }
      const bool right_prefers_hybrid =
          build_left ? ShouldUseHybridHashJoinForPlan(
                           r_rows, right_child->GetSchema(), context)
                     : prefer_hybrid;
      if (auto* pp = dynamic_cast<ProductPlan*>(join.get())) {
        pp->SetJoinNotes(equality_null_safe, residual);
        // A dynamic filter requires an inner, in-memory, non-NULL-safe
        // equi-join with at least one supported key column (INT64, DATE, or
        // VARCHAR). Composite keys are allowed when at least one key pair is
        // supported; the executor publishes filters for the supported keys.
        if (kind == JoinAlternativeKind::kInner &&
            mode == HashJoinMode::kInMemory && !right_columns.empty() &&
            right_columns.size() == left_columns.size() &&
            !std::ranges::any_of(equality_null_safe,
                                 [](bool safe) { return safe; })) {
          // The logical rule annotates children[1], so the annotated side is
          // the probe and children[0] is the build. join_commutativity emits
          // the mirrored expression, whose children[1] is the other side, so
          // this single rule already offers both orientations and cost picks
          // the one whose build side is the smaller estimate.
          const double df_build_rows = l_rows;
          const double df_probe_rows = r_rows;
          bool any_key_supported = false;
          for (size_t ki = 0; ki < left_columns.size(); ++ki) {
            if (DynamicFilterKeyTypeSupported(
                    left.plan->GetSchema(), left_columns[ki],
                    right.plan->GetSchema(), right_columns[ki])) {
              any_key_supported = true;
              break;
            }
          }
          double survival_rate = 1.0;
          if (DynamicFilterAnnotated(memo, right, right_columns) &&
              any_key_supported &&
              DynamicFilterIsProfitable(
                  left.plan, left_columns, df_build_rows, right.plan,
                  right_columns, df_probe_rows, context, &survival_rate)) {
            pp->PreferDynamicFilter(/*build_left=*/true);
            const double prunable =
                DynamicFilterPrunableRows(df_probe_rows, survival_rate);
            // Cost model, on a SYMMETRIC base. The plain hash join's local cost
            // presumes the right side builds, so it is orientation-asymmetric
            // (l + r*weight + (r-l)/2); a dynamic filter makes the build side
            // a free choice, because the executor publishes the filter from
            // whichever side it drains first. `l + r` is a lower bound on the
            // plain cost (weight >= 1 and (r-l)/2 >= 0), so the decision is
            // made purely by the filter's own terms: build one filter row,
            // one membership test per probe row, and one saved hash lookup plus
            // output row per rejected probe row. A build domain that barely
            // narrows the probe side loses to the plain hash join on cost, not
            // on a flag.
            const double filtered_cost =
                (df_build_rows * kDynamicFilterBuildRowCost) +
                (df_probe_rows * kDynamicFilterProbeMembershipCost) -
                (prunable * kDynamicFilterPrunedRowSaving);
            // `DynamicFilterIsProfitable` already verified the actual build
            // side (`left`) fits in memory and `r_rows > l_rows`, so neither
            // the right-side `prefer_hybrid` spill penalty nor `build_weight`
            // applies to this `build_left=true` alternative.
            local_cost = std::max(0.0, l_rows + r_rows + filtered_cost);
          } else if (!right_prefers_hybrid &&
                     dynamic_cast<const ProductPlan*>(left.plan.get()) !=
                         nullptr &&
                     any_key_supported &&
                     DynamicFilterIsProfitable(
                         right.plan, right_columns, r_rows, left.plan,
                         left_columns, l_rows, context, &survival_rate)) {
            pp->PreferDynamicFilter(/*build_left=*/false);
            const double prunable =
                DynamicFilterPrunableRows(l_rows, survival_rate);
            const double filtered_cost =
                (r_rows * kDynamicFilterBuildRowCost) +
                (l_rows * kDynamicFilterProbeMembershipCost) -
                (prunable * kDynamicFilterPrunedRowSaving);
            local_cost = std::max(0.0, l_rows + r_rows + filtered_cost);
          }
        }
        // Hash semi reduction (Phase 2 "Hash Semi Reduction"). Only an
        // existence-only kind qualifies: semi / anti emit the probe side only,
        // so the build rows exist to answer "is this key present?" and can be
        // cut to the probe side's key domain (and to one row per distinct key)
        // without changing an output row. Outer / inner / mark / single kinds
        // null-pad or emit build columns, so they are structurally excluded --
        // and JoinAlternatives already refuses a semi/anti join that carries a
        // residual, because a residual needs the build row it would discard.
        if ((kind == JoinAlternativeKind::kSemi ||
             kind == JoinAlternativeKind::kAnti) &&
            !std::ranges::any_of(equality_null_safe,
                                 [](bool safe) { return safe; }) &&
            SemiReductionAnnotated(memo, left, left_columns) &&
            SemiReductionProfitable(left.plan, left_columns, right.plan,
                                    right_columns)) {
          const double kept = SemiReductionKeptRows(
              l_rows, r_rows, JoinKeyDomainEstimate(left.plan, left_columns),
              JoinKeyDomainEstimate(right.plan, right_columns));
          pp->PreferSemiReduction();
          // Cost model. The plain semi/anti hash cost is `l + r*weight`; the
          // reduction adds one domain insert per probe row and one membership
          // test per build row, and saves the row handling (hash insert, chain
          // walk, resident memory) of every build row the domain removes.
          constexpr double kDomainInsertCost = 0.25;
          constexpr double kBuildMembershipCost = 0.25;
          constexpr double kPrunedRowSaving = 1.0;
          const double reduced_cost = (l_rows * kDomainInsertCost) +
                                      (r_rows * kBuildMembershipCost) -
                                      ((r_rows - kept) * kPrunedRowSaving);
          local_cost = std::max(0.0, local_cost + reduced_cost);
        }
      }
      auto [plan, est] = with_residual(std::move(join));
      if (JoinCardinalityDebug()) {
        std::ostringstream left_dump;
        std::ostringstream right_dump;
        left_child->Dump(left_dump, 0);
        right_child->Dump(right_dump, 0);
        LOG(INFO) << "join-alt kind=" << static_cast<int>(kind)
                  << " mode=" << static_cast<int>(mode) << " l_rows=" << l_rows
                  << " r_rows=" << r_rows << " local_cost=" << local_cost
                  << " est=" << est << " left=[" << left_dump.str()
                  << "] right=[" << right_dump.str() << "]";
      }
      candidates.push_back(PlanAlternative{.plan = std::move(plan),
                                           .local_cost = local_cost,
                                           .estimated_rows = est});
    }
  }

  if (index &&
      IsDirectBaseScanGroup(memo, right_group, /*allow_filter=*/true) &&
      !std::ranges::any_of(equality_null_safe,
                           [](bool safe) { return safe; })) {
    const Table* right_table = right.plan->ScanSource();
    if (right_table != nullptr) {
      // The index nested-loop executor bypasses the right child plan entirely
      // and probes the raw table through its index, so anything that child
      // plan would have filtered has to be enforced HERE instead.  That is the
      // contract: an inner filter the index probe cannot express is not a
      // reason to refuse the shape, it is a conjunct the residual carries.
      //
      // Locate the relation key owning this physical table: aliased
      // self-joins rename scan schemas, and statistics are keyed by the
      // relation identity.  Prefer the qualifier the right child's own
      // schema carries — in `FROM t a JOIN t b` several relation keys map
      // to the same Table*, so the first Table* match can pick the sibling
      // alias and mislabel the declared output columns.
      std::string right_relation;
      const Schema& right_child_schema = right.plan->GetSchema();
      if (right_child_schema.ColumnCount() > 0) {
        const std::string& qualifier =
            right_child_schema.GetColumn(0).Name().schema;
        const auto by_qualifier = context.tables.find(qualifier);
        if (by_qualifier != context.tables.end() &&
            by_qualifier->second.get() == right_table) {
          right_relation = qualifier;
        }
      }
      if (right_relation.empty()) {
        for (const auto& [relation, table] : context.tables) {
          if (table.get() == right_table) {
            right_relation = relation;
            break;
          }
        }
      }
      const auto stats_it = right_relation.empty()
                                ? context.statistics.end()
                                : context.statistics.find(right_relation);
      if (stats_it != context.statistics.end()) {
        const Schema& physical_schema = right_table->GetSchema();
        const auto to_physical = [&](const ColumnName& column) {
          if (column.schema == right_relation &&
              right_relation != std::string(physical_schema.Name())) {
            return ColumnName(physical_schema.Name(), column.name);
          }
          return column;
        };
        // Declared output renames the full-width right side so the raw
        // rows emitted by the executor stay positionally aligned with the
        // schema consumed above us.
        std::vector<Column> renamed_columns;
        renamed_columns.reserve(physical_schema.ColumnCount());
        for (size_t i = 0; i < physical_schema.ColumnCount(); ++i) {
          Column col = physical_schema.GetColumn(i);
          col.Name() = ColumnName(right_relation, col.Name().name);
          renamed_columns.push_back(std::move(col));
        }
        const Schema declared_output =
            left.plan->GetSchema() + Schema("", std::move(renamed_columns));
        std::vector<ColumnName> right_physical;
        right_physical.reserve(right_columns.size());
        for (const ColumnName& c : right_columns) {
          right_physical.push_back(to_physical(c));
        }
        // Every conjunct of the join predicate. The probe decides only a
        // prefix of them, so this is also the source of the residual that
        // restores the rest.
        const std::vector<Expression> all_conjuncts =
            predicate ? SplitConjuncts(predicate) : std::vector<Expression>{};
        // Only the LEFT child is consumed by this executor, so only its
        // pushed conjuncts are genuinely already applied.  A conjunct
        // pushed into the RIGHT child plan is NOT: the probe bypasses that
        // plan, so skipping it here would silently answer a different
        // query.
        std::unordered_set<std::string> pushed;
        for (const Expression& conjunct : left_pushed) {
          pushed.insert(conjunct->ToString());
        }
        // Everything this executor still has to enforce itself, from three
        // sources: the join predicate's own conjuncts, the conjuncts pushed
        // into the bypassed right child plan, and the inner relation's
        // scan-group filter.  The joined row carries every right column
        // (declared_output renames them under the right relation), so an
        // inner conjunct evaluates on it exactly as it would on the child.
        // Deduplicated because the same conjunct commonly arrives by two
        // of these routes.
        std::vector<Expression> residual_pool = all_conjuncts;
        // pool() may append right-pushed, scan-group and index-derived
        // conjuncts; reserve the known part so those appends do not reallocate.
        residual_pool.reserve(all_conjuncts.size() + right_pushed.size() + 4);
        std::unordered_set<std::string> pooled;
        pooled.reserve(all_conjuncts.size());
        for (const Expression& conjunct : all_conjuncts) {
          pooled.insert(conjunct->ToString());
        }
        const auto pool = [&residual_pool,
                           &pooled](const Expression& conjunct) {
          if (!conjunct) {
            return;
          }
          if (pooled.insert(conjunct->ToString()).second) {
            residual_pool.push_back(conjunct);
          }
        };
        for (const Expression& conjunct : right_pushed) {
          pool(conjunct);
        }
        if (const Expression& inner_filter = memo.Get(right_group).filter;
            inner_filter) {
          for (const Expression& conjunct : SplitConjuncts(inner_filter)) {
            pool(conjunct);
          }
        }
        for (size_t i = 0; i < right_table->IndexCount(); ++i) {
          const Index& index_handle = right_table->GetIndex(i);
          // Equality prefix in the index's own key order. Deriving it (rather
          // than reusing the equi-join's key order) is what makes a
          // composite index usable when only some of its key columns are
          // join keys: the seek key has to be a prefix of the stored key
          // image, not an unrelated byte range.
          std::optional<LookupSeek> probe = DeriveLookupSeek(
              index_handle, physical_schema, right_physical, left_columns);
          if (!probe) {
            continue;
          }
          bool collation_compatible = true;
          for (size_t k = 0; k < probe->right_columns.size(); ++k) {
            const int roff = physical_schema.Offset(probe->right_columns[k]);
            const int loff =
                left.plan->GetSchema().Offset(probe->left_columns[k]);
            if (roff < 0 || loff < 0) {
              continue;
            }
            const uint8_t rcol =
                physical_schema.GetColumn(static_cast<size_t>(roff))
                    .GetCollation();
            const uint8_t lcol = left.plan->GetSchema()
                                     .GetColumn(static_cast<size_t>(loff))
                                     .GetCollation();
            if (rcol == static_cast<uint8_t>(Collation::kCaseInsensitive)) {
              if (lcol == static_cast<uint8_t>(Collation::kBinary)) {
                collation_compatible = false;
                break;
              }
            } else if (lcol ==
                       static_cast<uint8_t>(Collation::kCaseInsensitive)) {
              collation_compatible = false;
              break;
            }
          }
          if (!collation_compatible) {
            continue;
          }
          // Conjuncts this probe decides by itself: the pinned prefix
          // equalities, plus the range bound below when it is admissible.
          std::unordered_set<std::string> enforced;
          for (const ColumnName& key_column : probe->right_columns) {
            const auto equality = std::ranges::find_if(
                equalities,
                [&](const std::pair<ColumnName, ColumnName>& entry) {
                  return to_physical(entry.second) == key_column;
                });
            if (equality != equalities.end()) {
              enforced.insert(equi_conjuncts[static_cast<size_t>(
                                                 equality - equalities.begin())]
                                  ->ToString());
            }
          }
          // Range bounds on the first index key column the equality prefix
          // leaves open: at most one lower and one upper conjunct (an
          // interval probe). SetLookupRange rejects the shapes that cannot
          // be probed safely (a later key column, mismatched operand types,
          // a type outside the range allowlist) and the conjunct then simply
          // stays in the residual predicate below: an explicit fallback,
          // never a silently dropped one.
          std::vector<LookupRangeCandidate> ranges;
          auto range_key_slot = slot_t{0};
          const size_t prefix_len = probe->right_columns.size();
          if (prefix_len < index_handle.sc_.key_.size()) {
            const slot_t next_key = index_handle.sc_.key_[prefix_len];
            if (next_key < physical_schema.ColumnCount()) {
              const ColumnName& key_physical =
                  physical_schema.GetColumn(next_key).Name();
              ranges = FindLookupRanges(
                  all_conjuncts, left.plan->GetSchema(),
                  right.plan->GetSchema(),
                  ColumnName(right_relation, key_physical.name), key_physical);
              range_key_slot = next_key;
            }
          }
          const bool point_probe =
              ranges.empty() && prefix_len == index_handle.sc_.key_.size();
          // A unique index caps the output at the left row count only for a
          // point probe on the complete key; with a range bound (or a prefix
          // shorter than the key) one left row can still match several right
          // rows.
          std::optional<size_t> index_rows = equi_rows;
          if (point_probe && index_handle.IsUnique() &&
              index_rows.has_value()) {
            index_rows = std::min(*index_rows, RowEstimate(l_rows));
          }
          Plan join = std::make_shared<ProductPlan>(
              left_child, left_columns, *right_table, index_handle,
              right_physical, *stats_it->second, declared_output, index_rows);
          bool range_adopted = false;
          for (const LookupRangeCandidate& range : ranges) {
            if (dynamic_cast<ProductPlan&>(*join)
                    .SetLookupRange(  // NOLINT(cppcoreguidelines-pro-type-static-cast-downcast)
                        prefix_len, range.left_column, range.right_physical,
                        range.operation)) {
              range_adopted = true;
              enforced.insert(range.conjunct->ToString());
            }
          }
          // Everything the probe does not decide, and that this
          // executor is not already applying through a child it consumes,
          // becomes the residual predicate. This is where a second range
          // column, an equality on a non-key column, a range the allowlist
          // rejected and the inner relation's whole filter all end up: the
          // probe over-fetches and the predicate decides the rows.
          std::vector<Expression> lookup_residual;
          lookup_residual.reserve(residual_pool.size());
          for (const Expression& conjunct : residual_pool) {
            const std::string printed = conjunct->ToString();
            if (enforced.contains(printed) || pushed.contains(printed)) {
              continue;
            }
            lookup_residual.push_back(conjunct);
          }
          Plan lookup_plan = std::move(join);
          if (!lookup_residual.empty()) {
            lookup_plan = std::make_shared<SelectionPlan>(
                lookup_plan, CombineConjuncts(lookup_residual),
                lookup_plan->GetStats());
          }
          // One index probe plus row assembly per left row, plus the rows
          // the probe is expected to hand back. The probe half is discounted
          // when the outer side already arrives in the probe key order: the
          // descent then amortizes into a left-to-right leaf walk, so the
          // pages it touches stay resident. A range bound turns the point
          // probe into a range walk over the heap, so it pays the same
          // clustering penalty the range-sliced index scan applies
          // (see RangeClusteringPenalty).
          const double probe_factor =
              DeliversProbeOrder(left.plan, probe->left_columns)
                  ? kOrderedLookupProbeFactor
                  : 1.0;
          // The lookup bypasses the filtered right plan. Charge for all
          // candidates read from the index before applying its residuals,
          // rather than only the much smaller final join result.
          std::vector<size_t> probe_slots(
              index_handle.sc_.key_.begin(),
              index_handle.sc_.key_.begin() +
                  static_cast<ptrdiff_t>(prefix_len));
          const double domains = std::max(
              1.0, stats_it->second->EstimateDistinctRows(probe_slots));
          const double candidates_per_probe =
              point_probe && index_handle.StoresSingleValue()
                  ? 1.0
                  : std::max(1.0,
                             static_cast<double>(stats_it->second->Rows()) /
                                 domains);
          const double candidate_rows = std::max(
              equi_estimate, std::max(1.0, l_rows) * candidates_per_probe);
          // Match ComputeFullScanLocalCost's fixed scan startup overhead and
          // kIndexHeapFetchCost per non-covering candidate fetch so IndexJoin
          // is priced consistently once right.cost is omitted via
          // child_cost_override.
          constexpr double kIndexLookupStartupCost = 12.0;
          double local_cost = kIndexLookupStartupCost +
                              (l_rows * probe_factor) +
                              (candidate_rows * kIndexHeapFetchCost);
          if (range_adopted) {
            local_cost = std::max(
                1.0, local_cost * RangeClusteringPenalty(*stats_it->second,
                                                         range_key_slot));
          }
          // Read the estimate before the move: designated initializers are
          // evaluated in declaration order, so `.plan = std::move(...)` runs
          // before a later member's initializer would touch the plan.
          const auto lookup_rows =
              static_cast<double>(lookup_plan->EmitRowCount());
          candidates.push_back(
              PlanAlternative{.plan = std::move(lookup_plan),
                              .local_cost = local_cost,
                              .estimated_rows = lookup_rows,
                              .child_cost_override = left.cost});
        }
      }
    }
  }
  return candidates;
}

std::vector<PlanAlternative> LateMaterializationAlternative(
    const cascades::Memo& memo, cascades::GroupId right_group,
    const std::optional<Expression>& condition, const BestPlan& left,
    const BestPlan& right, const cascades::PhysicalProperties& required,
    const cascades::RuleContext& context) {
  if (!condition || !*condition || required.require_row_position ||
      !IsDirectBaseScanGroup(memo, right_group, /*allow_filter=*/false)) {
    return {};
  }
  const Table* right_table = right.plan->ScanSource();
  if (right_table == nullptr || left.plan == nullptr || right.plan == nullptr) {
    return {};
  }
  const Schema& left_schema = left.plan->GetSchema();
  const Schema& right_schema = right.plan->GetSchema();
  const Schema& physical_schema = right_table->GetSchema();
  const Expression& inner_filter = memo.Get(right_group).filter;
  Expression effective_predicate = *condition;
  if (inner_filter) {
    if (ResidualContainsQuery(inner_filter) ||
        !DeterministicForPushdown(inner_filter)) {
      return {};
    }
    for (const ColumnName& column : inner_filter->TouchedColumns()) {
      if (right_schema.Offset(column) < 0 || left_schema.Offset(column) >= 0) {
        return {};
      }
    }
    std::vector<Expression> combined = SplitConjuncts(*condition);
    std::unordered_set<std::string> seen;
    seen.reserve(combined.size());
    for (const Expression& c : combined) {
      seen.insert(c->ToString());
    }
    for (const Expression& c : SplitConjuncts(inner_filter)) {
      if (c && seen.insert(c->ToString()).second) {
        combined.push_back(c);
      }
    }
    effective_predicate = CombineConjuncts(combined);
  }
  const auto has_array = [](const Schema& schema) {
    return std::ranges::any_of(
        std::views::iota(size_t{0}, schema.ColumnCount()),
        [&schema](size_t index) {
          return schema.GetColumn(index).Type() == ValueType::kArray;
        });
  };
  if (has_array(left_schema) || has_array(right_schema) ||
      has_array(physical_schema)) {
    return {};
  }
  std::vector<std::pair<ColumnName, ColumnName>> equalities;
  for (const Expression& conjunct : SplitConjuncts(*condition)) {
    if (!conjunct || conjunct->Type() != TypeTag::kBinaryExp) {
      continue;
    }
    const auto& binary = conjunct->AsBinaryExpression();
    if (binary.Op() == BinaryOperation::kIsNotDistinctFrom) {
      return {};
    }
    if (binary.Op() != BinaryOperation::kEquals ||
        binary.Left()->Type() != TypeTag::kColumnValue ||
        binary.Right()->Type() != TypeTag::kColumnValue) {
      continue;
    }
    const ColumnName& lhs = binary.Left()->AsColumnValue().GetColumnName();
    const ColumnName& rhs = binary.Right()->AsColumnValue().GetColumnName();
    ColumnName left_column;
    ColumnName right_column;
    if (left_schema.Offset(lhs) >= 0 && right_schema.Offset(rhs) >= 0) {
      left_column = lhs;
      right_column = rhs;
    } else if (left_schema.Offset(rhs) >= 0 && right_schema.Offset(lhs) >= 0) {
      left_column = rhs;
      right_column = lhs;
    } else {
      continue;
    }
    if (!SamePhysicalJoinType(left_schema, left_column, right_schema,
                              right_column)) {
      return {};
    }
    equalities.emplace_back(std::move(left_column), std::move(right_column));
  }
  if (equalities.empty() || ResidualContainsQuery(*condition) ||
      !DeterministicForPushdown(*condition)) {
    return {};
  }
  for (const ColumnName& column : (*condition)->TouchedColumns()) {
    if (left_schema.Offset(column) < 0 && right_schema.Offset(column) < 0) {
      return {};
    }
  }
  std::string right_relation;
  if (const auto* rename =
          dynamic_cast<const RelationRenamePlan*>(right.plan.get())) {
    right_relation = rename->RelationName();
  } else if (!equalities.empty() && !equalities.front().second.schema.empty()) {
    right_relation = equalities.front().second.schema;
  }
  if (right_relation.empty() || !context.statistics.contains(right_relation)) {
    right_relation.clear();
    for (const auto& [relation, table] : context.tables) {
      if (table.get() == right_table) {
        right_relation = relation;
        break;
      }
    }
  }
  const auto statistics = context.statistics.find(right_relation);
  if (statistics == context.statistics.end()) {
    return {};
  }
  // LateMaterializationJoin probes the full right-table index and evaluates
  // `inner_filter` only after materializing the payload; using the post-filter
  // `right.estimated_rows` would make a selective inner filter look like a
  // small build side even though HashJoin can filter right before building.
  const double left_rows = left.estimated_rows;
  const double right_rows =
      inner_filter ? std::max(right.estimated_rows,
                              static_cast<double>(statistics->second->Rows()))
                   : right.estimated_rows;
  const bool small_build_side =
      right_rows <= 0.0 || left_rows >= right_rows * 4.0;
  if (!small_build_side && right_schema.ColumnCount() < 6) {
    return {};
  }
  std::vector<ColumnName> left_columns;
  left_columns.reserve(equalities.size());
  std::vector<ColumnName> right_columns;
  right_columns.reserve(equalities.size());
  for (const auto& [left_column, right_column] : equalities) {
    left_columns.push_back(left_column);
    right_columns.push_back(right_column);
  }
  const auto to_physical = [&](const ColumnName& column) {
    const int offset = physical_schema.Offset(ColumnName("", column.name));
    return offset < 0
               ? ColumnName("", column.name)
               : physical_schema.GetColumn(static_cast<size_t>(offset)).Name();
  };
  std::vector<ColumnName> physical_right_columns;
  physical_right_columns.reserve(right_columns.size());
  for (const ColumnName& column : right_columns) {
    physical_right_columns.push_back(to_physical(column));
  }
  std::vector<PlanAlternative> alternatives;
  for (size_t index_offset = 0; index_offset < right_table->IndexCount();
       ++index_offset) {
    const Index& index = right_table->GetIndex(index_offset);
    if (index.RetainsDeletedEntries() || index.sc_.HasCaseInsensitiveKey()) {
      continue;
    }
    const std::optional<LookupSeek> probe = DeriveLookupSeek(
        index, physical_schema, physical_right_columns, left_columns);
    if (!probe || probe->right_columns.empty() ||
        right_schema.ColumnCount() <= probe->right_columns.size()) {
      continue;
    }
    bool supported = true;
    for (size_t i = 0; i < probe->right_columns.size(); ++i) {
      const int offset = physical_schema.Offset(probe->right_columns[i]);
      const int left_offset = left_schema.Offset(probe->left_columns[i]);
      if (offset < 0 || left_offset < 0 ||
          !SupportsLateMaterializationKeyType(
              physical_schema.GetColumn(static_cast<size_t>(offset)).Type()) ||
          !SupportsLateMaterializationKeyType(
              left_schema.GetColumn(static_cast<size_t>(left_offset)).Type()) ||
          physical_schema.GetColumn(static_cast<size_t>(offset)).IsUnsigned() ||
          left_schema.GetColumn(static_cast<size_t>(left_offset))
              .IsUnsigned()) {
        supported = false;
        break;
      }
    }
    if (!supported) {
      continue;
    }
    std::vector<slot_t> right_projection;
    right_projection.reserve(right_schema.ColumnCount());
    for (size_t i = 0; i < right_schema.ColumnCount(); ++i) {
      const int offset = physical_schema.Offset(
          ColumnName("", right_schema.GetColumn(i).Name().name));
      if (offset < 0) {
        supported = false;
        break;
      }
      right_projection.push_back(static_cast<slot_t>(offset));
    }
    if (!supported) {
      continue;
    }
    double equi_estimate =
        JoinCardinality(left, right, equalities, effective_predicate);
    const size_t estimated_rows = RowEstimate(equi_estimate);
    const bool unique_winner =
        index.StoresSingleValue() &&
        probe->right_columns.size() == index.sc_.key_.size();
    const Schema declared_output = left_schema + right_schema;
    Plan late = std::make_shared<LateMaterializationJoinPlan>(
        left.plan, probe->left_columns, *right_table, index,
        probe->right_columns, *statistics->second, effective_predicate,
        declared_output, std::move(right_projection), unique_winner,
        estimated_rows);
    double local_cost = (left_rows * 0.5) + (equi_estimate * 0.5);
    ApplyLimitHint(late, required, context, 1.0, &local_cost, &equi_estimate);
    alternatives.push_back(PlanAlternative{.plan = std::move(late),
                                           .local_cost = local_cost,
                                           .estimated_rows = equi_estimate,
                                           .child_cost_override = left.cost});
  }
  return alternatives;
}

struct ZigZagJoinSpec {
  ColumnName left;
  ColumnName right;
  BinaryOperation operation;
  Expression comparison;
};

bool IsZigZagComparison(BinaryOperation operation) {
  return operation == BinaryOperation::kEquals || IsBandComparison(operation);
}

bool IsZigZagKeyNotNull(const Expression& conjunct, const ColumnName& left,
                        const ColumnName& right) {
  if (!conjunct || conjunct->Type() != TypeTag::kUnaryExp) {
    return false;
  }
  const auto& unary = conjunct->AsUnaryExpression();
  if (unary.Op() != UnaryOperation::kIsNotNull || !unary.Child() ||
      unary.Child()->Type() != TypeTag::kColumnValue) {
    return false;
  }
  const ColumnName& column = unary.Child()->AsColumnValue().GetColumnName();
  return column == left || column == right;
}

std::optional<ZigZagJoinSpec> TryZigZagJoinSpec(const Expression& predicate,
                                                const Plan& left,
                                                const Plan& right) {
  const std::vector<Expression> conjuncts = SplitConjuncts(predicate);
  std::optional<ZigZagJoinSpec> spec;
  for (const Expression& conjunct : conjuncts) {
    if (!conjunct) {
      return std::nullopt;
    }
    if (conjunct->Type() == TypeTag::kUnaryExp) {
      continue;
    }
    if (conjunct->Type() != TypeTag::kBinaryExp || spec) {
      return std::nullopt;
    }
    const auto& binary = conjunct->AsBinaryExpression();
    if (!IsZigZagComparison(binary.Op()) || !binary.Left() || !binary.Right() ||
        binary.Left()->Type() != TypeTag::kColumnValue ||
        binary.Right()->Type() != TypeTag::kColumnValue) {
      return std::nullopt;
    }
    const ColumnName& lhs = binary.Left()->AsColumnValue().GetColumnName();
    const ColumnName& rhs = binary.Right()->AsColumnValue().GetColumnName();
    const int left_lhs = left->GetSchema().Offset(lhs);
    const int left_rhs = left->GetSchema().Offset(rhs);
    const int right_lhs = right->GetSchema().Offset(lhs);
    const int right_rhs = right->GetSchema().Offset(rhs);
    if (left_lhs >= 0 && right_rhs >= 0 && left_rhs < 0 && right_lhs < 0) {
      spec = ZigZagJoinSpec{.left = lhs,
                            .right = rhs,
                            .operation = binary.Op(),
                            .comparison = conjunct};
    } else if (left_rhs >= 0 && right_lhs >= 0 && left_lhs < 0 &&
               right_rhs < 0) {
      spec = ZigZagJoinSpec{.left = rhs,
                            .right = lhs,
                            .operation = MirrorRangeOperation(binary.Op()),
                            .comparison = conjunct};
    } else {
      return std::nullopt;
    }
  }
  if (!spec) {
    return std::nullopt;
  }
  for (const Expression& conjunct : conjuncts) {
    if (conjunct == spec->comparison ||
        IsZigZagKeyNotNull(conjunct, spec->left, spec->right)) {
      continue;
    }
    return std::nullopt;
  }
  const int left_offset = left->GetSchema().Offset(spec->left);
  const int right_offset = right->GetSchema().Offset(spec->right);
  if (left_offset < 0 || right_offset < 0) {
    return std::nullopt;
  }
  const Column& left_column =
      left->GetSchema().GetColumn(static_cast<size_t>(left_offset));
  const Column& right_column =
      right->GetSchema().GetColumn(static_cast<size_t>(right_offset));
  if (left_column.Type() != ValueType::kInt64 ||
      right_column.Type() != ValueType::kInt64 || left_column.IsUnsigned() ||
      right_column.IsUnsigned()) {
    return std::nullopt;
  }
  return spec;
}

bool IsOrderedIndexPlan(const Plan& plan, const ColumnName& key) {
  const bool index_access =
      dynamic_cast<const IndexScanPlan*>(plan.get()) != nullptr ||
      dynamic_cast<const IndexOnlyScanPlan*>(plan.get()) != nullptr ||
      dynamic_cast<const IndexSkipScanPlan*>(plan.get()) != nullptr;
  return index_access && plan->IsOrderedBy({ColumnValueExp(key)}, {true});
}

std::vector<PlanAlternative> ZigZagJoinAlternative(
    const std::optional<Expression>& condition, const BestPlan& left,
    const BestPlan& right) {
  if (!condition || !*condition) {
    return {};
  }
  const auto spec = TryZigZagJoinSpec(*condition, left.plan, right.plan);
  if (!spec || !IsOrderedIndexPlan(left.plan, spec->left) ||
      !IsOrderedIndexPlan(right.plan, spec->right)) {
    return {};
  }

  double estimated_rows = 0.0;
  if (spec->operation == BinaryOperation::kEquals) {
    estimated_rows =
        JoinCardinality(left, right,
                        std::vector<std::pair<ColumnName, ColumnName>>{
                            {spec->left, spec->right}});
  } else {
    estimated_rows = left.estimated_rows * right.estimated_rows * 0.5;
  }
  const size_t output_rows = RowEstimate(estimated_rows);
  Plan plan = std::make_shared<ZigZagJoinPlan>(
      left.plan, spec->left, right.plan, spec->right, spec->operation,
      *condition, output_rows);
  const double local_cost = 0.8 * (left.estimated_rows + right.estimated_rows);
  return {PlanAlternative{.plan = std::move(plan),
                          .local_cost = local_cost,
                          .estimated_rows = static_cast<double>(output_rows)}};
}

struct BandJoinSpec {
  ColumnName left;
  ColumnName right;
  BinaryOperation comparison;
};

std::optional<BandJoinSpec> TryBandJoinSpec(const Expression& predicate,
                                            const Plan& left,
                                            const Plan& right) {
  const std::vector<Expression> conjuncts = SplitConjuncts(predicate);
  if (conjuncts.size() != 1 || !conjuncts.front() ||
      conjuncts.front()->Type() != TypeTag::kBinaryExp) {
    return std::nullopt;
  }
  const auto& binary = conjuncts.front()->AsBinaryExpression();
  if (!IsBandComparison(binary.Op()) || !binary.Left() || !binary.Right() ||
      binary.Left()->Type() != TypeTag::kColumnValue ||
      binary.Right()->Type() != TypeTag::kColumnValue) {
    return std::nullopt;
  }
  const ColumnName& lhs = binary.Left()->AsColumnValue().GetColumnName();
  const ColumnName& rhs = binary.Right()->AsColumnValue().GetColumnName();
  const int left_lhs = left->GetSchema().Offset(lhs);
  const int left_rhs = left->GetSchema().Offset(rhs);
  const int right_lhs = right->GetSchema().Offset(lhs);
  const int right_rhs = right->GetSchema().Offset(rhs);

  ColumnName left_column;
  ColumnName right_column;
  BinaryOperation comparison = binary.Op();
  if (left_lhs >= 0 && right_rhs >= 0 && left_rhs < 0 && right_lhs < 0) {
    left_column = lhs;
    right_column = rhs;
  } else if (left_rhs >= 0 && right_lhs >= 0 && left_lhs < 0 && right_rhs < 0) {
    left_column = rhs;
    right_column = lhs;
    // The predicate reads `lhs <op> rhs` but this join's children are in the
    // opposite order, so the spec must describe `left_column <comparison>
    // right_column` -- the form the executor's candidate range is computed
    // from. Keeping the written operator here would make the range enumerate
    // the mirrored condition (e.g. treat `f.a <= d.k` as `d.k <= f.a` after
    // join_commutativity swapped the children), so the range and the residual
    // re-check would disagree and the join would silently drop rows.
    comparison = MirrorRangeOperation(binary.Op());
  } else {
    return std::nullopt;
  }

  const int left_offset = left->GetSchema().Offset(left_column);
  const int right_offset = right->GetSchema().Offset(right_column);
  if (left_offset < 0 || right_offset < 0 ||
      left->GetSchema().GetColumn(static_cast<size_t>(left_offset)).Type() !=
          right->GetSchema()
              .GetColumn(static_cast<size_t>(right_offset))
              .Type()) {
    return std::nullopt;
  }
  const ValueType type =
      left->GetSchema().GetColumn(static_cast<size_t>(left_offset)).Type();
  if ((type != ValueType::kInt64 && type != ValueType::kDate) ||
      left->GetSchema()
          .GetColumn(static_cast<size_t>(left_offset))
          .IsUnsigned() ||
      right->GetSchema()
          .GetColumn(static_cast<size_t>(right_offset))
          .IsUnsigned()) {
    return std::nullopt;
  }
  return BandJoinSpec{.left = std::move(left_column),
                      .right = std::move(right_column),
                      .comparison = comparison};
}

std::vector<PlanAlternative> BandJoinAlternative(
    const cascades::Memo& memo, cascades::GroupId right_group,
    const std::optional<Expression>& condition, const BestPlan& left,
    const BestPlan& right, JoinKind kind,
    const cascades::RuleContext& context) {
  if (!condition || !*condition) {
    return {};
  }
  const auto spec = TryBandJoinSpec(*condition, left.plan, right.plan);
  if (!spec) {
    return {};
  }

  const Expression left_order = ColumnValueExp(spec->left);
  const Expression right_order = ColumnValueExp(spec->right);
  const std::vector<bool> ascending{true};
  const cascades::PhysicalProperties binary_order{};
  const bool left_ordered =
      cascades::SatisfiesOrderingCollation(left.plan, binary_order) &&
      left.plan->IsOrderedBy({left_order}, ascending);
  const bool right_ordered =
      cascades::SatisfiesOrderingCollation(right.plan, binary_order) &&
      right.plan->IsOrderedBy({right_order}, ascending);
  const auto make_sort_policy = [&](const Schema& schema) {
    SortMemoryPolicy memory;
    memory.memory_budget_bytes = cascades::EffectiveOperatorMemoryBudgetBytes(
        context, kSortDefaultMemoryBudgetBytes);
    memory.estimated_row_bytes = cascades::EffectiveEstimatedRowBytes(
        context, schema, kSortEstimatedRowBytes);
    return memory;
  };
  const auto sort_cost = [&](double rows, const SortMemoryPolicy& memory) {
    cascades::MemoryBudget budget;
    budget.max_memory_bytes = static_cast<double>(memory.memory_budget_bytes);
    budget.row_size_bytes = static_cast<double>(memory.estimated_row_bytes);
    return (rows * std::log2(std::max(2.0, rows))) +
           cascades::EstimateMemorySpillCost(cascades::OperatorCostKind::kSort,
                                             rows, budget);
  };

  Plan left_plan = left.plan;
  Plan right_plan = right.plan;
  double local_cost = left.estimated_rows + right.estimated_rows;
  if (!left_ordered) {
    const SortMemoryPolicy left_mem = make_sort_policy(left_plan->GetSchema());
    left_plan =
        MakeSortPlan(std::move(left_plan),
                     std::vector<SortKey>{SortKey{.expression = left_order,
                                                  .ascending = true,
                                                  .nulls_first = std::nullopt}},
                     left.estimated_rows, left_mem);
    local_cost += sort_cost(left.estimated_rows, left_mem);
  }
  if (!right_ordered) {
    const SortMemoryPolicy right_mem =
        make_sort_policy(right_plan->GetSchema());
    right_plan =
        MakeSortPlan(std::move(right_plan),
                     std::vector<SortKey>{SortKey{.expression = right_order,
                                                  .ascending = true,
                                                  .nulls_first = std::nullopt}},
                     right.estimated_rows, right_mem);
    local_cost += sort_cost(right.estimated_rows, right_mem);
  }

  const double match_estimate =
      left.estimated_rows * right.estimated_rows * 0.5;
  const size_t match_rows = RowEstimate(match_estimate);
  const size_t output_rows =
      EstimatedJoinRowCount(kind, RowEstimate(left.estimated_rows),
                            RowEstimate(right.estimated_rows), match_rows);
  local_cost += static_cast<double>(output_rows);
  if (left_ordered && right_ordered) {
    local_cost *= 0.8;
  }
  Plan band = std::make_shared<BandJoinPlan>(
      std::move(left_plan), std::vector<ColumnName>{spec->left},
      std::move(right_plan), std::vector<ColumnName>{spec->right}, kind,
      spec->comparison, *condition, output_rows);
  (void)memo;
  (void)right_group;
  return {PlanAlternative{.plan = std::move(band),
                          .local_cost = local_cost,
                          .estimated_rows = static_cast<double>(output_rows)}};
}

// A merge join is only sound when both children deliver the equality keys in
// the same ascending order.  Existing ordering is reused; an unordered child
// is made sound by inserting a local SortPlan below the merge join.  The
// alternative's cost includes that sort, so a cheaper hash/index alternative
// can still win the Cascades search.
std::vector<PlanAlternative> MergeJoinAlternative(
    const cascades::Memo& memo, cascades::GroupId right_group,
    const std::optional<Expression>& condition, const BestPlan& left,
    const BestPlan& right, const cascades::RuleContext& context,
    JoinAlternativeKind kind = JoinAlternativeKind::kInner) {
  const Expression predicate = condition ? *condition : nullptr;
  if (HasNullSafeCrossJoinEquality(predicate, left.plan, right.plan)) {
    return {};
  }
  std::vector<ColumnName> left_columns;
  std::vector<ColumnName> right_columns;
  std::vector<Expression> equality_expressions;
  for (const Expression& conjunct : SplitConjuncts(predicate)) {
    if (!conjunct || conjunct->Type() != TypeTag::kBinaryExp) {
      continue;
    }
    const auto& binary = conjunct->AsBinaryExpression();
    if (binary.Op() != BinaryOperation::kEquals ||
        binary.Left()->Type() != TypeTag::kColumnValue ||
        binary.Right()->Type() != TypeTag::kColumnValue) {
      continue;
    }
    const ColumnName& lhs = binary.Left()->AsColumnValue().GetColumnName();
    const ColumnName& rhs = binary.Right()->AsColumnValue().GetColumnName();
    ColumnName left_column;
    ColumnName right_column;
    if (left.plan->GetSchema().Offset(lhs) >= 0 &&
        right.plan->GetSchema().Offset(rhs) >= 0) {
      left_column = lhs;
      right_column = rhs;
    } else if (left.plan->GetSchema().Offset(rhs) >= 0 &&
               right.plan->GetSchema().Offset(lhs) >= 0) {
      left_column = rhs;
      right_column = lhs;
    } else {
      continue;
    }
    if (!SamePhysicalJoinType(left.plan->GetSchema(), left_column,
                              right.plan->GetSchema(), right_column) ||
        !MergeJoinCollationCompatible(left.plan->GetSchema(), left_column,
                                      right.plan->GetSchema(), right_column)) {
      continue;
    }
    left_columns.push_back(left_column);
    right_columns.push_back(right_column);
    equality_expressions.push_back(conjunct);
  }
  if (equality_expressions.empty()) {
    return {};
  }
  std::unordered_set<std::string> equalities;
  equalities.reserve(equality_expressions.size());
  for (const Expression& expression : equality_expressions) {
    equalities.insert(expression->ToString());
  }
  std::vector<Expression> residual_conjuncts = SplitConjuncts(predicate);
  std::erase_if(residual_conjuncts, [&](const Expression& conjunct) {
    return equalities.contains(conjunct->ToString());
  });
  // Non-inner merge joins carry the residual inside the plan node so the
  // executor can apply it while pairing (outer NULL-padding and semi/anti
  // matching respect it). Inner keeps the plain merge + Selection shape.
  Expression merge_residual;
  if (kind != JoinAlternativeKind::kInner && !residual_conjuncts.empty()) {
    if (std::ranges::any_of(residual_conjuncts, [](const Expression& conjunct) {
          return ResidualContainsQuery(conjunct);
        })) {
      return {};
    }
    merge_residual = CombineConjuncts(residual_conjuncts);
    residual_conjuncts.clear();
  }
  std::vector<Expression> ordering_left;
  std::vector<Expression> ordering_right;
  ordering_left.reserve(left_columns.size());
  ordering_right.reserve(right_columns.size());
  for (const ColumnName& column : left_columns) {
    ordering_left.push_back(ColumnValueExp(column));
  }
  for (const ColumnName& column : right_columns) {
    ordering_right.push_back(ColumnValueExp(column));
  }
  std::vector<Collation> key_collations;
  key_collations.reserve(left_columns.size());
  Collation order_collation = Collation::kNone;
  for (size_t i = 0; i < left_columns.size(); ++i) {
    const Collation left_col =
        CollationOfExpression(ordering_left[i], left.plan->GetSchema());
    const Collation right_col =
        CollationOfExpression(ordering_right[i], right.plan->GetSchema());
    const Collation key_col = ResolveCollation(left_col, right_col);
    key_collations.push_back(key_col);
    order_collation = ResolveCollation(order_collation, key_col);
  }
  const std::vector<bool> ascending(left_columns.size(), true);
  cascades::PhysicalProperties expected_order;
  expected_order.collation = std::string(CollationName(order_collation));
  const bool left_ordered =
      cascades::SatisfiesOrderingCollation(left.plan, expected_order) &&
      left.plan->IsOrderedBy(ordering_left, ascending);
  const bool right_ordered =
      cascades::SatisfiesOrderingCollation(right.plan, expected_order) &&
      right.plan->IsOrderedBy(ordering_right, ascending);

  const auto make_sort_policy = [&](const Schema& schema) {
    SortMemoryPolicy memory;
    memory.memory_budget_bytes = cascades::EffectiveOperatorMemoryBudgetBytes(
        context, kSortDefaultMemoryBudgetBytes);
    memory.estimated_row_bytes = cascades::EffectiveEstimatedRowBytes(
        context, schema, kSortEstimatedRowBytes);
    return memory;
  };
  const auto sort_cost = [&](double rows, const SortMemoryPolicy& memory) {
    cascades::MemoryBudget budget;
    budget.max_memory_bytes = static_cast<double>(memory.memory_budget_bytes);
    budget.row_size_bytes = static_cast<double>(memory.estimated_row_bytes);
    return (rows * std::log2(std::max(2.0, rows))) +
           cascades::EstimateMemorySpillCost(cascades::OperatorCostKind::kSort,
                                             rows, budget);
  };
  Plan left_plan = left.plan;
  Plan right_plan = right.plan;
  double local_cost = left.estimated_rows + right.estimated_rows;
  constexpr double kOrderedMergeJoinRowsThreshold = 1024.0;
  if (left_ordered && right_ordered &&
      std::max(left.estimated_rows, right.estimated_rows) >=
          kOrderedMergeJoinRowsThreshold) {
    local_cost *= 0.8;
  }
  if (!left_ordered) {
    std::vector<SortKey> keys;
    keys.reserve(left_columns.size());
    for (size_t i = 0; i < left_columns.size(); ++i) {
      keys.push_back(SortKey{.expression = ordering_left[i],
                             .ascending = true,
                             .nulls_first = std::nullopt,
                             .collation = key_collations[i]});
    }
    const SortMemoryPolicy left_mem = make_sort_policy(left_plan->GetSchema());
    left_plan = MakeSortPlan(std::move(left_plan), std::move(keys),
                             left.estimated_rows, left_mem);
    local_cost += sort_cost(left.estimated_rows, left_mem);
  }
  if (!right_ordered) {
    std::vector<SortKey> keys;
    keys.reserve(right_columns.size());
    for (size_t i = 0; i < right_columns.size(); ++i) {
      keys.push_back(SortKey{.expression = ordering_right[i],
                             .ascending = true,
                             .nulls_first = std::nullopt,
                             .collation = key_collations[i]});
    }
    const SortMemoryPolicy right_mem =
        make_sort_policy(right_plan->GetSchema());
    right_plan = MakeSortPlan(std::move(right_plan), std::move(keys),
                              right.estimated_rows, right_mem);
    local_cost += sort_cost(right.estimated_rows, right_mem);
  }
  auto physical_kind = JoinKind{};
  if (kind == JoinAlternativeKind::kSemi) {
    physical_kind = SemiJoinKind();
  } else if (kind == JoinAlternativeKind::kAnti) {
    physical_kind = AntiJoinKind();
  } else if (kind == JoinAlternativeKind::kLeftOuter) {
    physical_kind = LeftOuterJoinKind();
  } else if (kind == JoinAlternativeKind::kRightOuter) {
    physical_kind = RightOuterJoinKind();
  } else if (kind == JoinAlternativeKind::kFullOuter) {
    physical_kind = FullOuterJoinKind();
  }
  std::vector<std::pair<ColumnName, ColumnName>> equality_pairs;
  equality_pairs.reserve(left_columns.size());
  for (size_t i = 0; i < left_columns.size(); ++i) {
    equality_pairs.emplace_back(left_columns[i], right_columns[i]);
  }
  const Expression estimate_residual =
      kind == JoinAlternativeKind::kInner
          ? (residual_conjuncts.empty() ? nullptr
                                        : CombineConjuncts(residual_conjuncts))
          : merge_residual;
  double equi_estimate =
      JoinCardinality(left, right, equality_pairs, estimate_residual);
  // Semi/anti emit at most one row per probe row. The equi-cardinality
  // estimate can exceed |L| when the build side has duplicates, so cap it or
  // the plan's row count (and the alternative's estimate taken from it) skews
  // downstream cost and the join choice.
  if (kind == JoinAlternativeKind::kSemi ||
      kind == JoinAlternativeKind::kAnti) {
    // std::min(NaN, |L|) returns NaN (the comparison is false), which would
    // break the |L| cap on unmeasured statistics and later inflate to
    // SIZE_MAX in RowEstimate. Treat a non-finite estimate as unknown and
    // use the probe-side cap directly.
    equi_estimate = std::isfinite(equi_estimate)
                        ? std::min(equi_estimate, left.estimated_rows)
                        : left.estimated_rows;
  }
  Plan merge = std::make_shared<MergeJoinPlan>(
      std::move(left_plan), left_columns, std::move(right_plan), right_columns,
      physical_kind, std::move(merge_residual), RowEstimate(equi_estimate));
  if (!residual_conjuncts.empty()) {
    const TableStatistics merge_stats = merge->GetStats();
    merge = std::make_shared<SelectionPlan>(
        std::move(merge), CombineConjuncts(residual_conjuncts), merge_stats);
  }
  const auto estimated_rows = static_cast<double>(merge->EmitRowCount());
  (void)memo;
  (void)right_group;
  (void)context;
  return {PlanAlternative{.plan = std::move(merge),
                          .local_cost = local_cost,
                          .estimated_rows = estimated_rows}};
}

// True when the predicate holds at least one spanning equi column-pair whose
// physical types match what Hash/Merge/Index join operators can hash and
// compare directly (`SamePhysicalJoinType`, including signedness/interval/
// vector). Mixed-type equalities such as `INT64 = UINT64` or `INT64 = DOUBLE`
// are declined by Hash/Merge/Index rules and MUST return false here so
// `batch_nested_loop` / `nested_loop_join` remain available as fallback plans.
bool HasPhysicalTypeCompatibleEquiPair(const Expression& predicate,
                                       const Plan& left, const Plan& right) {
  const Schema& ls = left->GetSchema();
  const Schema& rs = right->GetSchema();
  return std::ranges::any_of(
      SplitConjuncts(predicate), [&ls, &rs](const Expression& conjunct) {
        if (!conjunct || conjunct->Type() != TypeTag::kBinaryExp) {
          return false;
        }
        const auto& binary = conjunct->AsBinaryExpression();
        const bool null_safe =
            binary.Op() == BinaryOperation::kIsNotDistinctFrom;
        if ((binary.Op() != BinaryOperation::kEquals && !null_safe) ||
            !binary.Left() || !binary.Right() ||
            binary.Left()->Type() != TypeTag::kColumnValue ||
            binary.Right()->Type() != TypeTag::kColumnValue) {
          return false;
        }
        const ColumnName& lhs = binary.Left()->AsColumnValue().GetColumnName();
        const ColumnName& rhs = binary.Right()->AsColumnValue().GetColumnName();
        if (ls.Offset(lhs) >= 0 && rs.Offset(rhs) >= 0) {
          return SamePhysicalJoinType(ls, lhs, rs, rhs);
        }
        if (ls.Offset(rhs) >= 0 && rs.Offset(lhs) >= 0) {
          return SamePhysicalJoinType(ls, rhs, rs, lhs);
        }
        return false;
      });
}

// Shared builder for the batch_nested_loop family: a cross-shaped
// ProductPlan carrying the full predicate, marked for the blocked executor.
// The gate (usable predicate, no equi pair) keeps hash/merge shapes — and
// single-key equi NOT IN, the only source of null-aware anti joins — out of
// reach, so the rule only fires where hash/merge offer nothing:
// - inner: the blocked kernel has a lower per-pair cost than the tuple
//   nested loop, so ordinary SQL can select it.
// - semi/anti/full/right-outer: no tuple implementation exists, so the
//   blocked form is new capability (previously relational fallback).
// Semi/anti/outer carry no Selection wrapper: the executor null-pads
// unmatched rows (outer) and reduces to the probe side (semi/anti) while
// pairing, and a Selection above would filter those rows back out.
std::vector<PlanAlternative> BatchNestedLoopFor(
    const std::optional<Expression>& condition, const BestPlan& left,
    const BestPlan& right, const std::optional<JoinKind>& kind,
    bool wrap_selection) {
  if (!condition.has_value() || !*condition) {
    return {};
  }
  const Expression& predicate = *condition;
  if (!wrap_selection && predicate->Type() == TypeTag::kConstantValue) {
    // ON FALSE/NULL over an outer/semi/anti shape is short-circuited by the
    // logical layer; like outer_nested_loop, leave those shapes out. (ON
    // TRUE stays: the blocked executor pads correctly around it.)
    const Value constant = predicate->AsConstantValue().GetValue();
    if (constant.IsNull() || !constant.Truthy()) {
      return {};
    }
  }
  if (HasPhysicalTypeCompatibleEquiPair(predicate, left.plan, right.plan)) {
    return {};
  }
  const double l_rows = left.estimated_rows;
  const double r_rows = right.estimated_rows;
  Plan join;
  if (!kind.has_value()) {
    join = std::make_shared<ProductPlan>(left.plan, right.plan);
  } else if (IsSemiJoinKind(*kind) || IsAntiJoinKind(*kind) ||
             IsNullAwareAntiJoinKind(*kind)) {
    join = std::make_shared<ProductPlan>(left.plan, std::vector<ColumnName>{},
                                         right.plan, std::vector<ColumnName>{},
                                         HashJoinMode::kInMemory, *kind);
  } else {
    join = std::make_shared<ProductPlan>(left.plan, right.plan, *kind,
                                         RowEstimate(l_rows * r_rows));
  }
  std::static_pointer_cast<ProductPlan>(join)->SetJoinNotes({}, predicate);
  std::static_pointer_cast<ProductPlan>(join)->PreferBatchNestedLoop();
  // See JoinAlternatives: never evaluate a volatile predicate twice.
  if (wrap_selection && !ContainsVolatileCall(predicate)) {
    join = std::make_shared<SelectionPlan>(join, predicate, join->GetStats());
  }
  const auto estimated_rows = static_cast<double>(join->EmitRowCount());
  return {
      PlanAlternative{.plan = std::move(join),
                      .local_cost = (l_rows * r_rows * 0.8) + l_rows + r_rows,
                      .estimated_rows = estimated_rows}};
}

// What the two sort shapes agree on, so the rules that pick between them differ
// only in the memory decision. The ORDER BY contract (keys, directions, NULL
// placement, collation) and the elision check are shared verbatim: eliding a
// sort is only sound when the child delivers the order under the collation the
// parent asked for, because a case-insensitive ORDER BY is not a binary order.
struct SortShapeInput {
  Plan child;
  std::vector<SortKey> keys;
  double rows{0.0};
  bool elided{false};
};

// Nullopt when the shape does not apply to this node at all.
std::optional<SortShapeInput> PrepareSortShape(
    const cascades::LogicalExpression& logical,
    const PhysicalProperties& required, const std::vector<BestPlan>& children) {
  if (children.size() != 1 ||
      logical.target_list.size() != logical.sort_ascending.size()) {
    return std::nullopt;
  }
  SortShapeInput input;
  input.rows = children[0].estimated_rows;
  input.keys.reserve(logical.target_list.size());
  std::vector<Expression> expressions;
  expressions.reserve(logical.target_list.size());
  for (size_t i = 0; i < logical.target_list.size(); ++i) {
    expressions.push_back(logical.target_list[i].expression);
    input.keys.push_back(SortKey{
        .expression = logical.target_list[i].expression,
        .ascending = logical.sort_ascending[i],
        .nulls_first = i < logical.sort_nulls_first.size()
                           ? logical.sort_nulls_first[i]
                           : std::nullopt,
        .collation = CollationOfExpression(logical.target_list[i].expression,
                                           children[0].plan->GetSchema())});
  }
  if (cascades::SatisfiesOrderingCollation(children[0].plan, required) &&
      children[0].plan->IsOrderedBy(expressions, logical.sort_ascending,
                                    logical.sort_nulls_first)) {
    input.child = children[0].plan;
    input.elided = true;
    return input;
  }
  input.child = children[0].plan;
  return input;
}

// In-memory comparison cost, shared by both shapes.
double SortComparisonCost(double rows) {
  return rows * std::log2(std::max(2.0, rows));
}

// The two shapes are the same ORDER BY, so the choice between them is a
// memory one: the buffered sort while the estimated input fits the memory
// budget, the external merge sort above it. Each of those two rules owns one
// side of that split, so exactly one of THEM applies to a node and the
// selection is a deterministic function of the estimate (which the contract
// tests pin down). They are not exclusive with the third sort rule:
// sort_incremental also matches kSort and can add an alternative when the
// child already delivers a key prefix. Both shapes keep the operator's own
// spill selection as the last resort, so a mis-estimated shape still returns
// identical rows in identical order.
std::vector<PlanAlternative> ImplementBufferedSort(
    cascades::GroupId /*group*/, const cascades::Memo& /*memo*/,
    const cascades::Bindings& /*bindings*/,
    const cascades::LogicalExpression& logical,
    const std::vector<BestPlan>& children, const PhysicalProperties& required,
    const cascades::RuleContext& context) {
  const std::optional<SortShapeInput> prepared =
      PrepareSortShape(logical, required, children);
  if (!prepared) {
    return {};
  }
  if (prepared->elided) {
    return {PlanAlternative{.plan = prepared->child,
                            .local_cost = 0,
                            .estimated_rows = prepared->rows}};
  }
  // Only the buffered side of the split: above the row capacity the estimate
  // belongs to the external merge shape, which offers the alternative instead.
  SortMemoryPolicy memory;
  memory.memory_budget_bytes = cascades::EffectiveOperatorMemoryBudgetBytes(
      context, kSortDefaultMemoryBudgetBytes);
  memory.estimated_row_bytes = cascades::EffectiveEstimatedRowBytes(
      context, prepared->child->GetSchema(), kSortEstimatedRowBytes);
  if (SortStrategyForRows(prepared->rows, memory) != SortStrategy::kBuffered) {
    return {};
  }
  Plan sort =
      MakeSortPlan(prepared->child, prepared->keys, prepared->rows, memory);
  return {PlanAlternative{.plan = std::move(sort),
                          .local_cost = SortComparisonCost(prepared->rows),
                          .estimated_rows = prepared->rows}};
}

std::vector<PlanAlternative> ImplementExternalMergeSort(
    cascades::GroupId /*group*/, const cascades::Memo& /*memo*/,
    const cascades::Bindings& /*bindings*/,
    const cascades::LogicalExpression& logical,
    const std::vector<BestPlan>& children, const PhysicalProperties& required,
    const cascades::RuleContext& context) {
  const std::optional<SortShapeInput> prepared =
      PrepareSortShape(logical, required, children);
  if (!prepared || prepared->elided) {
    return {};
  }
  // Only the spill side of the split, and never a second copy of the elision
  // the buffered rule already offered.
  SortMemoryPolicy memory;
  memory.memory_budget_bytes = cascades::EffectiveOperatorMemoryBudgetBytes(
      context, kSortDefaultMemoryBudgetBytes);
  memory.estimated_row_bytes = cascades::EffectiveEstimatedRowBytes(
      context, prepared->child->GetSchema(), kSortEstimatedRowBytes);
  if (SortStrategyForRows(prepared->rows, memory) !=
      SortStrategy::kExternalMerge) {
    return {};
  }
  Plan sort =
      MakeSortPlan(prepared->child, prepared->keys, prepared->rows, memory);
  // Writing and re-merging the runs is what the buffered shape avoids, so the
  // shape is priced with the same n log n term plus the spill the estimate
  // says is unavoidable (MemoryBudget in the same unit as the policy).
  cascades::MemoryBudget budget;
  budget.max_memory_bytes = static_cast<double>(memory.memory_budget_bytes);
  budget.row_size_bytes = static_cast<double>(memory.estimated_row_bytes);
  const double cost =
      SortComparisonCost(prepared->rows) +
      cascades::EstimateMemorySpillCost(cascades::OperatorCostKind::kSort,
                                        prepared->rows, budget);
  return {PlanAlternative{.plan = std::move(sort),
                          .local_cost = cost,
                          .estimated_rows = prepared->rows}};
}

// The optimizer's memory model in the unit the aggregate policy counts in
// (bytes over groups of the estimated row width), so the rule's spill decision
// and the operator's accounting speak the same language.
cascades::MemoryBudget AggregateMemoryBudget(
    const AggregateMemoryPolicy& memory = AggregateMemoryPolicy{}) {
  cascades::MemoryBudget budget;
  budget.max_memory_bytes = static_cast<double>(memory.memory_budget_bytes);
  budget.row_size_bytes = static_cast<double>(memory.estimated_row_bytes);
  return budget;
}

// Whether a child already delivers the group-key order the stream shape
// requires: the keys ascending with NULLs first, which is the engine default
// for an ascending key. Anything else (a different direction, a different key
// list, a missing order) leaves the shape unusable, because folding an
// unordered input would silently produce an order it never had.
bool ChildDeliversGroupKeyOrder(const BestPlan& child,
                                const std::vector<Expression>& keys) {
  if (child.plan == nullptr || keys.empty()) {
    return false;
  }
  std::vector<bool> ascending(keys.size(), true);
  std::vector<std::optional<bool>> nulls_first(keys.size(), true);
  return child.plan->OrderCollation() ==
             CollationOfOrdering(keys, child.plan->GetSchema()) &&
         child.plan->IsOrderedBy(keys, ascending, nulls_first);
}

}  // namespace

StatusOr<Plan> OptimizeMinMaxIndex(
    const QueryData& query, const Expression& predicate,
    const std::vector<NamedExpression>& projection_items,
    const cascades::RuleContext& context) {
  if (query.from_.size() != 1 || projection_items.size() != 1 ||
      query.distinct_ || query.require_row_position_ ||
      (predicate && (predicate->Type() != TypeTag::kConstantValue ||
                     !predicate->AsConstantValue().GetValue().Truthy()))) {
    return Status::kNotImplemented;
  }
  const std::string& relation = query.from_.front();
  if (!context.tables.contains(relation) ||
      !context.statistics.contains(relation)) {
    return Status::kNotImplemented;
  }
  const NamedExpression& output = projection_items.front();
  if (output.expression &&
      output.expression->Type() == TypeTag::kAggregateExp) {
    const auto& aggregate = output.expression->AsAggregateExpression();
    const bool is_min = aggregate.GetType() == AggregationType::kMin;
    const bool is_max = aggregate.GetType() == AggregationType::kMax;
    const Expression& child = aggregate.Child();
    if ((is_min || is_max) && !aggregate.Distinct() &&
        !aggregate.NeedsGroupContext() && !aggregate.HasWhereFilter() &&
        !aggregate.HasInnerGroupBy() && !aggregate.IgnoreNulls() && child &&
        child->Type() == TypeTag::kColumnValue) {
      const ColumnName target = child->AsColumnValue().GetColumnName();
      const Table& table = *context.tables.at(relation);
      const Schema& schema = table.GetSchema();
      const int target_slot = schema.Offset(target);
      if (target_slot >= 0) {
        const Column& target_column =
            schema.GetColumn(static_cast<size_t>(target_slot));
        // Index keys are stored in raw memcomparable byte order, which agrees
        // with MIN/MAX's Value::TryLess comparator for DATE and uniform INT64
        // columns (Table::Insert/Update canonicalize INT64 signedness to match
        // Column::IsUnsigned()):
        // - VARCHAR columns may carry per-value COLLATE('und:ci') or ENUM tags
        //   whose comparator order differs from raw byte order.
        // - DOUBLE columns poison both MIN and MAX on NaN, which an endpoint
        //   scan on one end of the index cannot observe.
        // - ARRAY columns can carry NULL elements / non-total order.
        const bool index_order_matches_minmax =
            target_column.Type() == ValueType::kDate ||
            target_column.Type() == ValueType::kInt64;
        const bool non_null = target_column.IsNotNull();
        if (non_null && index_order_matches_minmax) {
          const TableStatistics& statistics = *context.statistics.at(relation);
          for (size_t index_offset = 0; index_offset < table.IndexCount();
               ++index_offset) {
            const Index& index = table.GetIndex(index_offset);
            if (index.sc_.key_.size() != 1 ||
                index.sc_.key_.front() != static_cast<slot_t>(target_slot) ||
                index.RetainsDeletedEntries()) {
              continue;
            }
            const ColumnName provided =
                schema.GetColumn(static_cast<size_t>(target_slot)).Name();
            Plan scan = std::make_shared<IndexOnlyScanPlan>(
                table, index, statistics, std::vector<Value>{},
                std::vector<Value>{}, is_min, ConstantValueExp(Value(true)),
                std::vector<ColumnName>{provided});
            Plan minmax = std::make_shared<MinMaxIndexPlan>(std::move(scan),
                                                            output, 0, is_max);
            return minmax;
          }
        }
      }
    }
  }
  return Status::kNotImplemented;
}

namespace {

std::string SqlTypeNameForNullCast(ValueType type) {
  switch (type) {
    case ValueType::kInt64:
      return "INT64";
    case ValueType::kDouble:
      return "FLOAT64";
    case ValueType::kVarChar:
      return "STRING";
    case ValueType::kDate:
      return "DATE";
    default:
      return "";
  }
}

struct AntiJoinRightInfo {
  std::unordered_set<std::string> relations;
  // Relation/alias name -> base table name discovered from kScan expressions in
  // the anti-join right subgraph.
  std::unordered_map<std::string, std::string> relation_tables;
  // Published output schemas discovered in the anti-join right subgraph.
  // Empty relation name means a multi-relation schema that must match by
  // qualified ColumnName.
  std::vector<std::pair<std::string, Schema>> relation_schemas;
};

void CollectAntiJoinRightSubgraph(
    const cascades::Memo& memo, cascades::GroupId group_id,
    AntiJoinRightInfo* out, std::unordered_set<cascades::GroupId>* visited) {
  if (!visited->insert(group_id).second || group_id >= memo.GroupCount()) {
    return;
  }
  const auto& group = memo.Get(group_id);
  const std::string single_rel =
      group.relations.size() == 1 ? group.relations.front() : std::string();
  for (const auto& expr : group.expressions) {
    if (!single_rel.empty() &&
        expr.operation == cascades::LogicalOperator::kScan &&
        !expr.table.empty()) {
      out->relation_tables.emplace(single_rel, expr.table);
    }
    if (expr.output_schema.ColumnCount() > 0) {
      out->relation_schemas.emplace_back(single_rel, expr.output_schema);
    }
    for (const cascades::GroupId child : expr.children) {
      CollectAntiJoinRightSubgraph(memo, child, out, visited);
    }
  }
}

void CollectAntiJoinRightRelations(
    const cascades::Memo& memo, cascades::GroupId group_id,
    AntiJoinRightInfo* out, std::unordered_set<cascades::GroupId>* visited) {
  if (!visited->insert(group_id).second || group_id >= memo.GroupCount()) {
    return;
  }
  for (const auto& expr : memo.Get(group_id).expressions) {
    if (expr.operation == cascades::LogicalOperator::kAntiJoin &&
        expr.children.size() == 2) {
      for (const std::string& rel : memo.Get(expr.children[1]).relations) {
        out->relations.insert(rel);
      }
      std::unordered_set<cascades::GroupId> right_visited;
      CollectAntiJoinRightSubgraph(memo, expr.children[1], out, &right_visited);
    } else if (expr.operation == cascades::LogicalOperator::kSelection &&
               expr.children.size() == 1) {
      CollectAntiJoinRightRelations(memo, expr.children[0], out, visited);
    }
  }
}

// Lean proof: lean/TinylambOpt/OuterJoinToAntiJoin.lean
// (outer_to_anti_join_aggressive)
Expression FoldAntiJoinColumnsToNull(const Expression& expr,
                                     const Schema& child_schema,
                                     const AntiJoinRightInfo& anti_right,
                                     const cascades::Memo& memo,
                                     const cascades::RuleContext& context,
                                     bool* ok) {
  if (!expr || !*ok) {
    return expr;
  }
  if (expr->Type() == TypeTag::kColumnValue) {
    const ColumnName& col = expr->AsColumnValue().GetColumnName();
    if (col.name == "*" || child_schema.Offset(col) >= 0) {
      return expr;
    }
    if (col.schema.empty() || !anti_right.relations.contains(col.schema)) {
      if (child_schema.Offset(ColumnName("", col.name)) >= 0) {
        return expr;
      }
      *ok = false;
      return expr;
    }
    const auto resolve_in_schema =
        [&](const Schema& schema, bool allow_bare) -> std::optional<ValueType> {
      int off = schema.Offset(col);
      if (off < 0 && allow_bare) {
        off = schema.Offset(ColumnName("", col.name));
      }
      if (off >= 0) {
        return schema.GetColumn(static_cast<size_t>(off)).Type();
      }
      return std::nullopt;
    };
    const auto& memo_schemas = memo.GetTableSchemas();
    const auto lookup_by_name =
        [&](const std::string& rel_name) -> std::optional<ValueType> {
      if (const auto found = memo_schemas.find(rel_name);
          found != memo_schemas.end()) {
        if (const auto type = resolve_in_schema(found->second, true);
            type.has_value()) {
          return type;
        }
      }
      if (const auto found = context.tables.find(rel_name);
          found != context.tables.end() && found->second != nullptr) {
        if (const auto type =
                resolve_in_schema(found->second->GetSchema(), true);
            type.has_value()) {
          return type;
        }
      }
      return std::nullopt;
    };

    std::optional<ValueType> resolved_type;
    // 1. Published schemas collected directly from the anti-join right child.
    for (const auto& [rel, schema] : anti_right.relation_schemas) {
      if (rel == col.schema) {
        resolved_type = resolve_in_schema(schema, true);
      } else if (rel.empty()) {
        resolved_type = resolve_in_schema(schema, false);
      }
      if (resolved_type.has_value()) {
        break;
      }
    }
    // 2. Direct relation lookup by col.schema (never scanning unrelated
    // tables).
    if (!resolved_type.has_value()) {
      resolved_type = lookup_by_name(col.schema);
    }
    // 3. Query alias -> base table or lifted CTE schema lookup.
    if (!resolved_type.has_value() && context.query != nullptr) {
      if (const auto aliased = context.query->aliases_.find(col.schema);
          aliased != context.query->aliases_.end()) {
        resolved_type = lookup_by_name(aliased->second);
      }
      if (!resolved_type.has_value()) {
        if (const auto cell =
                context.query->lifted_ctes_.cells.find(col.schema);
            cell != context.query->lifted_ctes_.cells.end() &&
            cell->second != nullptr) {
          resolved_type = resolve_in_schema(cell->second->schema, true);
        }
      }
      if (!resolved_type.has_value()) {
        if (const auto rec =
                context.query->lifted_ctes_.recursive.find(col.schema);
            rec != context.query->lifted_ctes_.recursive.end()) {
          resolved_type = resolve_in_schema(rec->second.output_schema, true);
        }
      }
    }
    // 4. Alias -> base table mapping from kScan nodes in the anti-join right
    // subgraph (covers memo-only callers without context.query).
    if (!resolved_type.has_value()) {
      if (const auto mapped = anti_right.relation_tables.find(col.schema);
          mapped != anti_right.relation_tables.end()) {
        resolved_type = lookup_by_name(mapped->second);
      }
    }
    // Refuse to fold if the column type cannot be uniquely resolved from its
    // own anti-join right relation.
    if (!resolved_type.has_value()) {
      *ok = false;
      return expr;
    }
    const std::string type_name = SqlTypeNameForNullCast(*resolved_type);
    if (!type_name.empty()) {
      return std::make_shared<CastExpression>(ConstantValueExp(Value()),
                                              type_name);
    }
    return ConstantValueExp(Value());
  }
  if (expr->Type() == TypeTag::kAggregateExp) {
    const auto& agg = expr->AsAggregateExpression();
    if (!agg.Child() || agg.NeedsGroupContext() || agg.HasWhereFilter() ||
        !agg.InnerGroupBy().empty()) {
      for (const ColumnName& col : expr->TouchedColumns()) {
        if (col.name != "*" && child_schema.Offset(col) < 0) {
          *ok = false;
          return expr;
        }
      }
      return expr;
    }
    Expression folded_child = FoldAntiJoinColumnsToNull(
        agg.Child(), child_schema, anti_right, memo, context, ok);
    if (!*ok || folded_child.get() == agg.Child().get()) {
      return expr;
    }
    auto copy = std::make_shared<AggregateExpression>(
        agg.GetType(), std::move(folded_child), agg.Distinct());
    copy->SetNullHandling(agg.GetNullHandling());
    copy->SetArrayElementSqlType(agg.ArrayElementSqlType());
    return copy;
  }
  if (expr->Type() == TypeTag::kWindowFunctionExp ||
      expr->Type() == TypeTag::kQueryExp) {
    for (const ColumnName& col : expr->TouchedColumns()) {
      if (col.name != "*" && child_schema.Offset(col) < 0) {
        *ok = false;
        return expr;
      }
    }
    return expr;
  }
  const std::vector<Expression> children = ExpressionChildren(expr);
  if (children.empty()) {
    return expr;
  }
  bool changed = false;
  std::vector<Expression> folded_children;
  folded_children.reserve(children.size());
  for (const Expression& child : children) {
    Expression folded = FoldAntiJoinColumnsToNull(
        child, child_schema, anti_right, memo, context, ok);
    if (!*ok) {
      return expr;
    }
    if (folded.get() != child.get()) {
      changed = true;
    }
    folded_children.push_back(std::move(folded));
  }
  return changed ? WithExpressionChildren(expr, std::move(folded_children))
                 : expr;
}

}  // namespace

const cascades::ImplementationRuleSet& DefaultImplementationRules() {
  using cascades::dsl::Any;
  using cascades::dsl::Join;
  using cascades::dsl::OuterJoin;
  using cascades::dsl::Scan;
  using cascades::dsl::Selection;
  namespace c = cascades;
  static const c::ImplementationRuleSet rules = [] {
    c::ImplementationRuleSet built;
    built.Add(c::ImplementationRule(
        "relational_ir", c::Pattern::Op(c::LogicalOperator::kRelational, {}),
        [](c::GroupId, const c::Memo&, const c::Bindings&,
           const c::LogicalExpression& logical, const std::vector<BestPlan>&,
           const PhysicalProperties&, const c::RuleContext&) {
          if (!logical.relational_statement) {
            return std::vector<PlanAlternative>{};
          }
          Plan plan = std::make_shared<RelationalPlan>(
              logical.relational_statement, logical.output_schema);
          // Opaque undecomposed relational IR leaf: avoid poisoning parent
          // join/sort/aggregate costing with a 1-row / 1-cost placeholder.
          constexpr double kOpaqueRelationalEstimatedRows = 1000.0;
          constexpr double kOpaqueRelationalLocalCost = 10000.0;
          return std::vector<PlanAlternative>{PlanAlternative{
              .plan = std::move(plan),
              .local_cost = kOpaqueRelationalLocalCost,
              .estimated_rows = kOpaqueRelationalEstimatedRows}};
        },
        c::LogicalOperator::kRelational));
    built.Add(c::ImplementationRule(
        "dummy_scan", c::dsl::DummyScan(),
        [](c::GroupId, const c::Memo&, const c::Bindings&,
           const c::LogicalExpression&, const std::vector<BestPlan>& children,
           const PhysicalProperties&, const c::RuleContext&) {
          if (!children.empty()) {
            return std::vector<PlanAlternative>{};
          }
          Plan plan = std::make_shared<DummyScanPlan>();
          return std::vector<PlanAlternative>{PlanAlternative{
              .plan = std::move(plan), .local_cost = 0, .estimated_rows = 1}};
        },
        c::LogicalOperator::kDummyScan));
    built.Add(c::ImplementationRule(
        "values", c::dsl::Values(),
        [](c::GroupId, const c::Memo&, const c::Bindings&,
           const c::LogicalExpression& logical,
           const std::vector<BestPlan>& children, const PhysicalProperties&,
           const c::RuleContext&) {
          if (!children.empty()) {
            return std::vector<PlanAlternative>{};
          }
          const size_t row_count = logical.ValuesRows().size();
          Plan plan = logical.shared_values
                          ? std::make_shared<ValuesPlan>(logical.output_schema,
                                                         logical.shared_values)
                          : std::make_shared<ValuesPlan>(logical.output_schema,
                                                         logical.values);
          return std::vector<PlanAlternative>{PlanAlternative{
              .plan = std::move(plan),
              .local_cost = static_cast<double>(row_count),
              .estimated_rows = static_cast<double>(row_count)}};
        },
        c::LogicalOperator::kValues));
    built.Add(c::ImplementationRule(
        "unnest", c::dsl::Unnest(),
        [](c::GroupId, const c::Memo&, const c::Bindings&,
           const c::LogicalExpression& logical,
           const std::vector<BestPlan>& children, const PhysicalProperties&,
           const c::RuleContext&) {
          if (children.size() != 1) {
            return std::vector<PlanAlternative>{};
          }
          Expression unnest_expr =
              logical.predicate ? *logical.predicate : nullptr;
          Plan plan = std::make_shared<UnnestPlan>(
              children[0].plan, std::move(unnest_expr), logical.unnest_alias,
              logical.offset_alias, logical.output_schema);
          const double rows = children[0].estimated_rows * 10.0;
          return std::vector<PlanAlternative>{
              PlanAlternative{.plan = std::move(plan),
                              .local_cost = rows,
                              .estimated_rows = rows}};
        },
        c::LogicalOperator::kUnnest));
    built.Add(c::ImplementationRule(
        "apply", c::Pattern::Op(c::LogicalOperator::kApply, {}),
        [](c::GroupId, const c::Memo&, const c::Bindings&,
           const c::LogicalExpression& logical,
           const std::vector<BestPlan>& children, const PhysicalProperties&,
           const c::RuleContext&) {
          if (children.empty()) {
            return std::vector<PlanAlternative>{};
          }
          auto kind = static_cast<JoinKind>(logical.join_type);
          Expression predicate =
              logical.predicate ? *logical.predicate : nullptr;
          Plan plan;
          if (children.size() == 1) {
            plan = std::make_shared<ApplyPlan>(
                children[0].plan, logical.relational_statement, logical.table,
                std::move(predicate), kind, logical.output_schema);
          } else if (children.size() == 2) {
            plan = std::make_shared<ApplyPlan>(
                children[0].plan, children[1].plan,
                logical.relational_statement, logical.table,
                std::move(predicate), kind, logical.output_schema);
          } else {
            return std::vector<PlanAlternative>{};
          }
          const double rows =
              children[0].estimated_rows *
              static_cast<double>(ApplyPlan::RowsPerOuterRowEstimate(kind));
          return std::vector<PlanAlternative>{
              PlanAlternative{.plan = std::move(plan),
                              .local_cost = children[0].estimated_rows * 2.0,
                              .estimated_rows = rows}};
        },
        c::LogicalOperator::kApply));
    built.Add(c::ImplementationRule(
        "recursive_cte", c::Pattern::Op(c::LogicalOperator::kRecursiveCte, {}),
        [](c::GroupId, const c::Memo&, const c::Bindings&,
           const c::LogicalExpression& logical,
           const std::vector<BestPlan>& children, const PhysicalProperties&,
           const c::RuleContext&) {
          Plan plan;
          std::optional<RecursiveDepthSpec> depth_spec;
          if (logical.depth_spec.has_value()) {
            depth_spec = logical.depth_spec;
          } else if (logical.depth_limit > 0) {
            depth_spec = RecursiveDepthSpec{
                .column = "depth",
                .lower = 0,
                .upper = static_cast<int64_t>(logical.depth_limit),
            };
          }
          if (children.empty()) {
            plan = std::make_shared<RecursiveCtePlan>(
                nullptr, logical.cte_name, logical.relational_statement,
                std::move(depth_spec), logical.output_schema);
          } else if (children.size() == 1) {
            plan = std::make_shared<RecursiveCtePlan>(
                children[0].plan, logical.cte_name,
                logical.relational_statement, std::move(depth_spec),
                logical.output_schema);
          } else if (children.size() == 2) {
            plan = std::make_shared<RecursiveCtePlan>(
                children[0].plan, children[1].plan, logical.cte_name,
                logical.relational_statement, std::move(depth_spec),
                logical.output_schema);
          } else {
            return std::vector<PlanAlternative>{};
          }
          const double rows =
              children.empty() ? 10.0 : children[0].estimated_rows * 10.0;
          return std::vector<PlanAlternative>{PlanAlternative{
              .plan = std::move(plan),
              .local_cost =
                  children.empty() ? 10.0 : children[0].estimated_rows * 2.0,
              .estimated_rows = rows}};
        },
        c::LogicalOperator::kRecursiveCte));
    built.Add(c::ImplementationRule(
        "index_scan", Scan(),
        [](c::GroupId group, const c::Memo& memo, const c::Bindings&,
           const c::LogicalExpression& logical, const std::vector<BestPlan>&,
           const PhysicalProperties& required, const c::RuleContext& context) {
          return ScanAlternatives(memo, group, logical, required, context, true,
                                  false);
        },
        c::LogicalOperator::kScan));
    built.Add(c::ImplementationRule(
        "full_scan", Scan(),
        [](c::GroupId group, const c::Memo& memo, const c::Bindings&,
           const c::LogicalExpression& logical, const std::vector<BestPlan>&,
           const PhysicalProperties& required, const c::RuleContext& context) {
          return ScanAlternatives(memo, group, logical, required, context,
                                  false, true);
        },
        c::LogicalOperator::kScan));
    built.Add(c::ImplementationRule(
        "selection", Selection(),
        [](c::GroupId, const c::Memo&, const c::Bindings&,
           const c::LogicalExpression& logical,
           const std::vector<BestPlan>& children, const PhysicalProperties&,
           const c::RuleContext&) {
          if (children.size() != 1 || !logical.predicate) {
            return std::vector<PlanAlternative>{};
          }
          auto is_constant_false_or_null = [](const Expression& expr) {
            if (!expr) {
              return false;
            }
            if (expr->Type() == TypeTag::kConstantValue) {
              const Value value = expr->AsConstantValue().GetValue();
              return value.IsNull() || !value.Truthy();
            }
            if (expr->Type() == TypeTag::kCastExp) {
              const Expression& inner = expr->AsCastExpression().Child();
              if (inner && inner->Type() == TypeTag::kConstantValue &&
                  inner->AsConstantValue().GetValue().IsNull()) {
                return true;
              }
            }
            return false;
          };
          if (is_constant_false_or_null(*logical.predicate)) {
            Plan empty = std::make_shared<EmptyPlan>(children[0].plan);
            return std::vector<PlanAlternative>{
                PlanAlternative{.plan = std::move(empty),
                                .local_cost = 0,
                                .estimated_rows = 0}};
          }
          // Calc merge: a scan implementation already wraps the group filter in
          // a SelectionPlan ("The group filter carries the single-relation
          // conjuncts ... it must be applied in full"), and the selection node
          // that produced it can still be the logical parent.  Stacking a
          // second SelectionPlan with the same predicate evaluates the filter
          // twice per row and copies every surviving row across an extra batch
          // boundary, so keep the inner node (its statistics already fold the
          // predicate) and treat the outer selection as the identity.  The
          // comparison ignores relation qualifiers: the pushed filter speaks
          // physical table names, the logical one keeps the query's alias.
          // A relation-rename wrapper (`Rename: t AS x`) only relabels the
          // schema: the rows the filter keeps are identical, so look through it
          // before deciding the filter is already applied.  The wrapper stays
          // in place (the consumer still resolves `x.*` against it).
          Plan already_filtered = children[0].plan;
          while (const auto* rename = dynamic_cast<const RelationRenamePlan*>(
                     already_filtered.get())) {
            already_filtered = rename->GetSource();
          }
          if (const auto* inner =
                  dynamic_cast<const SelectionPlan*>(already_filtered.get());
              inner != nullptr && !ContainsVolatileCall(*logical.predicate) &&
              !ContainsVolatileCall(inner->Predicate()) &&
              SameFilterIgnoringQualifier(inner->Predicate(),
                                          *logical.predicate,
                                          already_filtered->GetSchema(),
                                          children[0].plan->GetSchema())) {
            Plan merged = children[0].plan;
            return std::vector<PlanAlternative>{
                PlanAlternative{.plan = std::move(merged),
                                .local_cost = 0,
                                .estimated_rows = children[0].estimated_rows}};
          }
          Plan selection = std::make_shared<SelectionPlan>(
              children[0].plan, *logical.predicate,
              children[0].plan->GetStats());
          const double input = children[0].estimated_rows;
          const auto emitted = static_cast<double>(selection->EmitRowCount());
          return std::vector<PlanAlternative>{
              PlanAlternative{.plan = std::move(selection),
                              .local_cost = input,
                              .estimated_rows = emitted}};
        },
        c::LogicalOperator::kSelection));
    built.Add(c::ImplementationRule(
        "sample", cascades::dsl::Sample(),
        [](c::GroupId, const c::Memo&, const c::Bindings&,
           const c::LogicalExpression& logical,
           const std::vector<BestPlan>& children, const PhysicalProperties&,
           const c::RuleContext&) {
          if (children.size() != 1 || !logical.sample_size) {
            return std::vector<PlanAlternative>{};
          }
          TableSampleSpec spec;
          spec.method = logical.sample_method;
          spec.unit = logical.sample_unit;
          spec.size = logical.sample_size;
          spec.repeatable_seed = logical.sample_seed;
          spec.partition_by = logical.partition_by;
          spec.with_weight = logical.sample_with_weight;
          spec.weight_alias = logical.sample_weight_alias;
          Plan sample =
              std::make_shared<SamplePlan>(children[0].plan, std::move(spec));
          const auto rows = static_cast<double>(sample->EmitRowCount());
          return std::vector<PlanAlternative>{
              PlanAlternative{.plan = std::move(sample),
                              .local_cost = children[0].estimated_rows,
                              .estimated_rows = rows}};
        },
        c::LogicalOperator::kSample));
    built.Add(c::ImplementationRule(
        "projection", cascades::dsl::Projection(),
        [](c::GroupId, const c::Memo& memo, const c::Bindings&,
           const c::LogicalExpression& logical,
           const std::vector<BestPlan>& children, const PhysicalProperties&,
           const c::RuleContext& context) {
          if (children.size() != 1) {
            return std::vector<PlanAlternative>{};
          }
          const Schema& child_schema = children[0].plan->GetSchema();
          bool needs_anti_null_fold = false;
          for (const auto& target : logical.target_list) {
            if (!target.expression) {
              return std::vector<PlanAlternative>{};
            }
            for (const auto& column : target.expression->TouchedColumns()) {
              if (child_schema.Offset(column) < 0) {
                needs_anti_null_fold = true;
              }
            }
          }
          std::vector<NamedExpression> effective_targets = logical.target_list;
          if (needs_anti_null_fold) {
            AntiJoinRightInfo anti_right;
            std::unordered_set<c::GroupId> visited;
            if (!logical.children.empty()) {
              CollectAntiJoinRightRelations(memo, logical.children[0],
                                            &anti_right, &visited);
            }
            if (anti_right.relations.empty()) {
              return std::vector<PlanAlternative>{};
            }
            bool ok = true;
            for (auto& target : effective_targets) {
              if (target.name.empty() &&
                  target.expression->Type() == TypeTag::kColumnValue) {
                const ColumnName& col =
                    target.expression->AsColumnValue().GetColumnName();
                if (child_schema.Offset(col) < 0) {
                  target.name = col.ToString();
                }
              }
              target.expression =
                  FoldAntiJoinColumnsToNull(target.expression, child_schema,
                                            anti_right, memo, context, &ok);
              if (!ok) {
                return std::vector<PlanAlternative>{};
              }
            }
          }
          // Scan projection: when the child chain is a stack of row-shaping
          // wrappers (projections, filters) over a plain full scan, narrow
          // the scan to the columns the chain actually reads. Full-row decode
          // is the scan's dominant cost on wide tables and the relational
          // route has always decoded only the required columns; this carries
          // the same win into Cascades plans. Gates: no DML source
          // (head-image reads need every column), no peek compares or
          // max-rows (other scan shapes), no clustered-order claim (the
          // claiming column may not be emitted), and the scan must not
          // already be narrowed. The wrapper stack is rebuilt over the
          // narrowed scan because each wrapper caches its child-schema
          // derived output.
          Plan scan_input = children[0].plan;
          {
            std::vector<const ProjectionPlan*> projections;
            std::vector<const SelectionPlan*> filters;
            // A short wrapper stack is the common case; reserve enough that
            // walking it does not grow either vector one level at a time.
            projections.reserve(4);
            filters.reserve(4);
            const FullScanPlan* scan = nullptr;
            std::set<slot_t> needed;
            const Schema* scan_schema = nullptr;
            const auto collect = [&](const Expression& expression) {
              if (!expression || scan_schema == nullptr) {
                return;
              }
              for (const ColumnName& column : expression->TouchedColumns()) {
                const int offset = scan_schema->Offset(column);
                if (offset >= 0) {
                  needed.insert(static_cast<slot_t>(offset));
                }
              }
            };
            Plan holder = children[0].plan;
            while (holder != nullptr) {
              if (const auto* projection =
                      dynamic_cast<const ProjectionPlan*>(holder.get())) {
                for (const auto& named : projection->Columns()) {
                  collect(named.expression);
                }
                projections.push_back(projection);
                holder = projection->GetSource();
              } else if (const auto* selection =
                             dynamic_cast<const SelectionPlan*>(holder.get())) {
                collect(selection->Predicate());
                filters.push_back(selection);
                holder = selection->Src();
              } else {
                scan = dynamic_cast<const FullScanPlan*>(holder.get());
                break;
              }
            }
            if (scan != nullptr && scan->CanNarrowForProjection() &&
                ScanProjectionEnabled()) {
              scan_schema = &scan->GetSchema();
              needed.clear();
              for (const auto* projection : projections) {
                for (const auto& named : projection->Columns()) {
                  collect(named.expression);
                }
              }
              for (const auto* selection : filters) {
                collect(selection->Predicate());
              }
              for (const auto& target : effective_targets) {
                collect(target.expression);
              }
              for (const IntegerPeekCompare& peek : scan->PeekCompares()) {
                if (peek.column < scan_schema->ColumnCount()) {
                  needed.insert(peek.column);
                }
              }
              if (!needed.empty() &&
                  needed.size() < scan->GetSchema().ColumnCount()) {
                Plan rebuilt = std::make_shared<FullScanPlan>(
                    *scan, std::vector<slot_t>(needed.begin(), needed.end()));
                // Rebuild the wrapper stack bottom-up over the narrowed scan.
                for (const auto& filter : std::ranges::reverse_view(filters)) {
                  rebuilt = std::make_shared<SelectionPlan>(
                      rebuilt, filter->Predicate(), rebuilt->GetStats());
                }
                for (const auto& projection :
                     std::ranges::reverse_view(projections)) {
                  rebuilt = std::make_shared<ProjectionPlan>(
                      rebuilt, projection->Columns());
                }
                scan_input = std::move(rebuilt);
              }
            }
          }
          Plan projection =
              RemoveIdentityProjection(scan_input, effective_targets);
          return std::vector<PlanAlternative>{
              PlanAlternative{.plan = std::move(projection),
                              .local_cost = children[0].estimated_rows,
                              .estimated_rows = children[0].estimated_rows}};
        },
        c::LogicalOperator::kProjection));
    built.Add(c::ImplementationRule(
        "aggregation", cascades::dsl::Aggregation(),
        [](c::GroupId, const c::Memo& memo, const c::Bindings&,
           const c::LogicalExpression& logical,
           const std::vector<BestPlan>& children,
           const PhysicalProperties& required, const c::RuleContext& context) {
          // Aggregated output carries no row positions.
          if (children.size() != 1 || required.require_row_position) {
            return std::vector<PlanAlternative>{};
          }
          const Schema& child_schema = children[0].plan->GetSchema();
          std::vector<Expression> effective_grouping_keys =
              logical.grouping_sets.empty() ? logical.partition_by
                                            : logical.grouping_sets;
          std::vector<NamedExpression> effective_targets = logical.target_list;
          bool needs_anti_null_fold = false;
          for (const Expression& key : effective_grouping_keys) {
            if (!key) {
              continue;
            }
            for (const ColumnName& col : key->TouchedColumns()) {
              if (col.name != "*" && child_schema.Offset(col) < 0) {
                needs_anti_null_fold = true;
              }
            }
          }
          for (const NamedExpression& target : effective_targets) {
            if (!target.expression) {
              continue;
            }
            for (const ColumnName& col : target.expression->TouchedColumns()) {
              if (col.name != "*" && child_schema.Offset(col) < 0) {
                needs_anti_null_fold = true;
              }
            }
          }
          if (needs_anti_null_fold) {
            AntiJoinRightInfo anti_right;
            std::unordered_set<c::GroupId> visited;
            if (!logical.children.empty()) {
              CollectAntiJoinRightRelations(memo, logical.children[0],
                                            &anti_right, &visited);
            }
            if (!anti_right.relations.empty()) {
              bool ok = true;
              for (Expression& key : effective_grouping_keys) {
                key = FoldAntiJoinColumnsToNull(key, child_schema, anti_right,
                                                memo, context, &ok);
                if (!ok) {
                  return std::vector<PlanAlternative>{};
                }
              }
              for (NamedExpression& target : effective_targets) {
                if (target.name.empty() && target.expression &&
                    target.expression->Type() == TypeTag::kColumnValue) {
                  const ColumnName& col =
                      target.expression->AsColumnValue().GetColumnName();
                  if (child_schema.Offset(col) < 0 &&
                      anti_right.relations.contains(col.schema)) {
                    target.name = col.ToString();
                  }
                }
                target.expression =
                    FoldAntiJoinColumnsToNull(target.expression, child_schema,
                                              anti_right, memo, context, &ok);
                if (!ok) {
                  return std::vector<PlanAlternative>{};
                }
              }
            }
          }
          const double rows = children[0].estimated_rows;
          const std::vector<Expression>& grouping_keys =
              effective_grouping_keys;
          const bool has_aggregate =
              std::ranges::any_of(effective_targets, [](const auto& item) {
                return ContainsAggregateExpression(item.expression);
              });
          if (!has_aggregate) {
            // A grouping-only alternative is executable as projected DISTINCT
            // when every grouping key survives, and every output is a key.
            if (grouping_keys.empty() || logical.predicate) {
              return std::vector<PlanAlternative>{};
            }
            const auto same = [](const Expression& l, const Expression& r) {
              return l && r && l->ToString() == r->ToString();
            };
            if (!std::ranges::all_of(
                    grouping_keys,
                    [&](const auto& key) {
                      return std::ranges::any_of(
                          effective_targets, [&](const auto& target) {
                            return same(key, target.expression);
                          });
                    }) ||
                !std::ranges::all_of(
                    effective_targets, [&](const auto& target) {
                      return std::ranges::any_of(
                          grouping_keys, [&](const auto& key) {
                            return same(key, target.expression);
                          });
                    })) {
              return std::vector<PlanAlternative>{};
            }
            Plan projection =
                RemoveIdentityProjection(children[0].plan, effective_targets);
            Plan distinct = std::make_shared<DistinctPlan>(projection);
            return std::vector<PlanAlternative>{PlanAlternative{
                .plan = std::move(distinct),
                .local_cost = rows * 2.0,
                .estimated_rows =
                    EstimateDistinctRows(children[0].plan, grouping_keys)}};
          }
          const double output_rows =
              grouping_keys.empty()
                  ? 1.0
                  : EstimateDistinctRows(children[0].plan, grouping_keys);
          // The GROUP BY payload every shape receives: the keys (named after
          // the column they reference, so the projection above resolves them by
          // the name it asked for), the aggregate target list, the estimated
          // group count and the memory contract. Nothing here names an
          // algorithm.
          AggregatePayload payload;
          payload.group_keys.reserve(grouping_keys.size());
          for (size_t i = 0; i < grouping_keys.size(); ++i) {
            const Expression& key = grouping_keys[i];
            std::string name = "group_key_" + std::to_string(i);
            if (key && key->Type() == TypeTag::kColumnValue) {
              name = key->AsColumnValue().GetColumnName().name;
            }
            payload.group_keys.emplace_back(name, key);
          }
          payload.aggregates = effective_targets;
          // A HAVING on the aggregation node itself is a predicate over the
          // group's output row (keys then aggregates), which is the scope every
          // shape filters in. A HAVING that survived the rewrite as a
          // kSelection above the node keeps that shape instead -- the two never
          // overlap.
          if (logical.predicate && *logical.predicate) {
            payload.having = *logical.predicate;
          }
          payload.estimated_groups = output_rows;
          AggregateMemoryPolicy agg_memory;
          agg_memory.memory_budget_bytes =
              cascades::EffectiveOperatorMemoryBudgetBytes(
                  context, kAggregateDefaultMemoryBudgetBytes);
          agg_memory.estimated_row_bytes = cascades::EffectiveEstimatedRowBytes(
              context, children[0].plan->GetSchema(),
              kAggregateEstimatedRowBytes);
          payload.memory = agg_memory;

          // COUNT(column) evaluates an argument and checks NULL per row;
          // COUNT(*) only increments the accumulator. Without this work in
          // all three shape costs, the not-null rewrite always ties its
          // original and can never be selected by the memo.
          double count_argument_cost = 0.0;
          for (const auto& target : effective_targets) {
            if (target.expression &&
                target.expression->Type() == TypeTag::kAggregateExp) {
              const auto& aggregate =
                  target.expression->AsAggregateExpression();
              if (aggregate.GetType() == AggregationType::kCount &&
                  aggregate.Child()) {
                count_argument_cost += rows * 0.1;
              }
            }
          }

          Plan aggregate_input = children[0].plan;
          // An unbounded COUNT(*) can fold the heap's typed visible batches
          // directly. Walking a covering index still expands every duplicate
          // row position; retain that access path for bounded predicates,
          // ordered/grouped consumers and explicit index preferences.
          if (grouping_keys.empty() && rows >= kParallelScanMinRows &&
              required.access_method == c::AccessMethod::kAny &&
              std::ranges::all_of(payload.aggregates, [](const auto& item) {
                if (!item.expression ||
                    item.expression->Type() != TypeTag::kAggregateExp) {
                  return false;
                }
                const auto& aggregate =
                    item.expression->AsAggregateExpression();
                return aggregate.GetType() == AggregationType::kCount &&
                       !aggregate.Distinct() && !aggregate.HasWhereFilter() &&
                       !aggregate.NeedsGroupContext() &&
                       (!aggregate.Child() ||
                        (aggregate.Child()->Type() == TypeTag::kColumnValue &&
                         aggregate.Child()
                                 ->AsColumnValue()
                                 .GetColumnName()
                                 .name == "*"));
              })) {
            Plan scan_input = aggregate_input;
            if (const auto* projection =
                    dynamic_cast<const ProjectionPlan*>(scan_input.get())) {
              if (std::ranges::all_of(
                      projection->Columns(), [&](const auto& item) {
                        return item.expression &&
                               item.expression->Type() ==
                                   TypeTag::kColumnValue &&
                               projection->GetSource()->GetSchema().Offset(
                                   item.expression->AsColumnValue()
                                       .GetColumnName()) >= 0;
                      })) {
                scan_input = projection->GetSource();
              }
            }
            if (const auto* covering =
                    dynamic_cast<const IndexOnlyScanPlan*>(scan_input.get());
                covering && covering->BeginKey().empty() &&
                covering->EndKey().empty() && covering->ScanPredicate() &&
                covering->ScanPredicate()->Type() == TypeTag::kConstantValue &&
                covering->ScanPredicate()
                    ->AsConstantValue()
                    .GetValue()
                    .Truthy()) {
              for (const auto& [relation, table] : context.tables) {
                if (table.get() != covering->ScanSource()) {
                  continue;
                }
                const auto found = context.statistics.find(relation);
                if (found == context.statistics.end() || !found->second ||
                    table->GetSchema().ColumnCount() == 0 ||
                    found->second->Columns() <
                        table->GetSchema().ColumnCount()) {
                  break;
                }
                slot_t cheapest = 0;
                for (size_t i = 0; i < table->GetSchema().ColumnCount(); ++i) {
                  if (table->GetSchema().GetColumn(i).Type() ==
                      ValueType::kInt64) {
                    cheapest = static_cast<slot_t>(i);
                    break;
                  }
                }
                FullScanPlan heap(*table, *found->second);
                aggregate_input = std::make_shared<FullScanPlan>(
                    heap, std::vector<slot_t>{cheapest});
                break;
              }
            }
          }

          // HashAgg: one hash table over the group keys, valid over any input
          // order and the cheapest single pass. Above the group capacity the
          // table partitions its input and re-groups it per partition, so the
          // cost carries that spill exactly where the estimate says it happens.
          const cascades::MemoryBudget agg_budget =
              AggregateMemoryBudget(payload.memory);
          Plan hash =
              std::make_shared<HashAggregatePlan>(aggregate_input, payload);
          const double hash_cost =
              rows + cascades::EstimateMemorySpillCost(
                         cascades::OperatorCostKind::kHashJoin, output_rows,
                         agg_budget);
          // SortAgg: sorted runs over the group keys, then one pass over the
          // equal runs. It materializes an ordering the hash shape does not, so
          // it is priced as a sort plus the accumulator pass and stays
          // selectable by rule disabling or a hint.
          Plan sort =
              std::make_shared<SortAggregatePlan>(aggregate_input, payload);
          const double sort_cost =
              (rows * std::log2(std::max(2.0, rows))) + rows +
              cascades::EstimateMemorySpillCost(
                  cascades::OperatorCostKind::kSort, rows, agg_budget);
          std::vector<PlanAlternative> agg_alternatives{
              PlanAlternative{.plan = std::move(hash),
                              .local_cost = hash_cost + count_argument_cost,
                              .estimated_rows = output_rows},
              PlanAlternative{.plan = std::move(sort),
                              .local_cost = sort_cost + count_argument_cost,
                              .estimated_rows = output_rows}};
          // stream_aggregate_if_sorted: the streaming shape needs no hash table
          // and no sort, so it is offered at a single-pass cost — but ONLY when
          // the input already arrives in group-key order, which is the order
          // contract it promises. Without keys there is exactly one group,
          // which makes the shape valid over any input order.
          if (grouping_keys.empty() ||
              ChildDeliversGroupKeyOrder(children[0], grouping_keys)) {
            Plan stream =
                std::make_shared<StreamAggregatePlan>(aggregate_input, payload);
            agg_alternatives.push_back(PlanAlternative{
                .plan = std::move(stream),
                .local_cost = (rows * 0.8) + count_argument_cost,
                .estimated_rows = output_rows});
          }
          return agg_alternatives;
        },
        c::LogicalOperator::kAggregation));
    // sort / sort_external_merge: the same logical ORDER BY, planned as one of
    // two memory shapes (see PrepareSortShape). Those two rules are exclusive
    // halves of one decision — buffered at or below the policy's row capacity,
    // spill runs above it — so exactly one of THEM offers an alternative. The
    // sort_incremental rule below also matches the same kSort node and may
    // add a further alternative for a partially ordered child, so a kSort
    // node is not limited to a single alternative.
    built.Add(c::ImplementationRule(
        "sort_incremental", cascades::dsl::Sort(),
        [](c::GroupId, const c::Memo&, const c::Bindings&,
           const c::LogicalExpression& logical,
           const std::vector<BestPlan>& children,
           const PhysicalProperties& required, const c::RuleContext&) {
          const auto prepared = PrepareSortShape(logical, required, children);
          if (!prepared || prepared->elided || prepared->keys.size() < 2 ||
              !c::SatisfiesOrderingCollation(prepared->child, required)) {
            return std::vector<PlanAlternative>{};
          }
          for (size_t count = prepared->keys.size() - 1; count > 0; --count) {
            std::vector<Expression> expressions;
            expressions.reserve(count);
            std::vector<bool> directions;
            directions.reserve(count);
            std::vector<std::optional<bool>> nulls;
            nulls.reserve(count);
            for (size_t i = 0; i < count; ++i) {
              expressions.push_back(prepared->keys[i].expression);
              directions.push_back(prepared->keys[i].ascending);
              nulls.push_back(prepared->keys[i].nulls_first);
            }
            if (!prepared->child->IsOrderedBy(expressions, directions, nulls)) {
              continue;
            }
            std::vector<SortKey> prefix(
                prepared->keys.begin(),
                prepared->keys.begin() + static_cast<std::ptrdiff_t>(count));
            std::vector<SortKey> suffix(
                prepared->keys.begin() + static_cast<std::ptrdiff_t>(count),
                prepared->keys.end());
            const double groups = std::max(
                1.0, EstimateDistinctRows(prepared->child, expressions));
            Plan plan = std::make_shared<IncrementalSortPlan>(
                prepared->child, std::move(prefix), std::move(suffix));
            return std::vector<PlanAlternative>{PlanAlternative{
                .plan = std::move(plan),
                .local_cost = prepared->rows *
                              std::log2(std::max(2.0, prepared->rows / groups)),
                .estimated_rows = prepared->rows}};
          }
          return std::vector<PlanAlternative>{};
        },
        c::LogicalOperator::kSort));
    built.Add(c::ImplementationRule("sort", cascades::dsl::Sort(),
                                    ImplementBufferedSort,
                                    c::LogicalOperator::kSort));
    built.Add(c::ImplementationRule(
        "sort_external_merge", cascades::dsl::Sort(),
        ImplementExternalMergeSort, c::LogicalOperator::kSort));
    // window: one WindowPlan per kWindow node. Window evaluation preserves
    // the row count; the local cost prices the internal partition ordering
    // like a sort (the executor delegates to the canonical evaluator, so
    // framing and NULL placement agree with the relational path by
    // construction). The memory policy is decided here from the child's row
    // estimate: a shape that may spill gives up the child's ordering claim
    // (see WindowPlan), and one that fits keeps the buffered shape, whose
    // cost is unchanged.
    built.Add(c::ImplementationRule(
        "window", cascades::dsl::Window(),
        [](c::GroupId, const c::Memo&, const c::Bindings&,
           const c::LogicalExpression& logical,
           const std::vector<BestPlan>& children,
           const PhysicalProperties& required, const c::RuleContext& context) {
          if (children.size() != 1 || required.require_row_position ||
              logical.target_list.empty()) {
            return std::vector<PlanAlternative>{};
          }
          for (const NamedExpression& item : logical.target_list) {
            if (!item.expression ||
                item.expression->Type() != TypeTag::kWindowFunctionExp) {
              return std::vector<PlanAlternative>{};
            }
          }
          const double rows = children[0].estimated_rows;
          const size_t win_budget_bytes =
              cascades::EffectiveOperatorMemoryBudgetBytes(
                  context, kWindowDefaultMemoryBudgetBytes);
          const size_t win_row_bytes = cascades::EffectiveEstimatedRowBytes(
              context, children[0].plan->GetSchema(), kWindowEstimatedRowBytes);
          const WindowMemoryPolicy win_policy =
              WindowPolicyForRows(rows, win_budget_bytes, win_row_bytes);
          Plan window = std::make_shared<WindowPlan>(
              children[0].plan, logical.target_list, win_policy);
          cascades::MemoryBudget win_budget;
          win_budget.max_memory_bytes =
              static_cast<double>(win_policy.memory_budget_bytes);
          win_budget.row_size_bytes =
              static_cast<double>(win_policy.estimated_row_bytes);
          const double cost =
              (rows * std::log2(std::max(2.0, rows))) +
              cascades::EstimateMemorySpillCost(
                  cascades::OperatorCostKind::kSort, rows, win_budget);
          return std::vector<PlanAlternative>{
              PlanAlternative{.plan = std::move(window),
                              .local_cost = cost,
                              .estimated_rows = rows}};
        },
        c::LogicalOperator::kWindow));
    built.Add(c::ImplementationRule(
        "topn", cascades::dsl::TopN(),
        [](c::GroupId, const c::Memo&, const c::Bindings&,
           const c::LogicalExpression& logical,
           const std::vector<BestPlan>& children,
           const PhysicalProperties& required, const c::RuleContext&) {
          if (children.size() != 1 ||
              logical.target_list.size() != logical.sort_ascending.size() ||
              logical.limit_count == 0) {
            return std::vector<PlanAlternative>{};
          }
          std::vector<TopNKey> keys;
          keys.reserve(logical.target_list.size());
          for (size_t i = 0; i < logical.target_list.size(); ++i) {
            keys.push_back(TopNKey{
                .expression = logical.target_list[i].expression,
                .ascending = logical.sort_ascending[i],
                .nulls_first = i < logical.sort_nulls_first.size()
                                   ? logical.sort_nulls_first[i]
                                   : std::nullopt,
                .collation =
                    CollationOfExpression(logical.target_list[i].expression,
                                          children[0].plan->GetSchema())});
          }
          std::vector<Expression> ordering;
          ordering.reserve(logical.target_list.size());
          for (const auto& key : logical.target_list) {
            ordering.push_back(key.expression);
          }
          // Both halves of the contract matter: with_ties must be false (a
          // plain Limit would discard tied rows), and the child's order must
          // satisfy the required collation before IsOrderedBy is trusted as
          // proof that no sort is needed.
          if (!logical.with_ties &&
              c::SatisfiesOrderingCollation(children[0].plan, required) &&
              children[0].plan->IsOrderedBy(ordering, logical.sort_ascending,
                                            logical.sort_nulls_first)) {
            Plan limit = std::make_shared<LimitPlan>(
                children[0].plan, logical.limit_count, logical.limit_offset,
                logical.prior_limit_offset);
            return std::vector<PlanAlternative>{PlanAlternative{
                .plan = std::move(limit),
                .local_cost = 0.0,
                .estimated_rows = LimitOutputRows(children[0].estimated_rows,
                                                  logical.limit_count,
                                                  logical.limit_offset)}};
          }
          if (!logical.with_ties &&
              c::SatisfiesOrderingCollation(children[0].plan, required)) {
            for (size_t count = keys.size(); count > 1;) {
              // Defensive re-check: this branch lowers to a plain Limit, so a
              // with_ties TopN must never reach it even if the outer guard is
              // later refactored; keep the tie rows for TopN instead.
              if (logical.with_ties) {
                break;
              }
              --count;
              std::vector<Expression> prefix_expressions(
                  ordering.begin(),
                  ordering.begin() + static_cast<std::ptrdiff_t>(count));
              std::vector<bool> directions(
                  logical.sort_ascending.begin(),
                  logical.sort_ascending.begin() +
                      static_cast<std::ptrdiff_t>(count));
              std::vector<std::optional<bool>> nulls;
              nulls.reserve(count);
              for (size_t i = 0; i < count; ++i) {
                nulls.push_back(keys[i].nulls_first);
              }
              if (!children[0].plan->IsOrderedBy(prefix_expressions, directions,
                                                 nulls)) {
                continue;
              }
              std::vector<SortKey> prefix, suffix;
              for (size_t i = 0; i < keys.size(); ++i) {
                SortKey key{.expression = keys[i].expression,
                            .ascending = keys[i].ascending,
                            .nulls_first = keys[i].nulls_first,
                            .collation = keys[i].collation};
                (i < count ? prefix : suffix).push_back(std::move(key));
              }
              const double rows = children[0].estimated_rows;
              const double groups = std::max(
                  1.0,
                  EstimateDistinctRows(children[0].plan, prefix_expressions));
              const double group_rows = std::max(1.0, rows / groups);
              const double wanted = static_cast<double>(logical.limit_count) +
                                    static_cast<double>(logical.limit_offset);
              const double read_rows = std::min(rows, wanted + group_rows);
              Plan sorted = std::make_shared<IncrementalSortPlan>(
                  children[0].plan, std::move(prefix), std::move(suffix));
              Plan limit = std::make_shared<LimitPlan>(
                  std::move(sorted), logical.limit_count, logical.limit_offset,
                  logical.prior_limit_offset);
              return std::vector<PlanAlternative>{PlanAlternative{
                  .plan = std::move(limit),
                  .local_cost =
                      read_rows * std::log2(std::max(2.0, group_rows)),
                  .estimated_rows = LimitOutputRows(rows, logical.limit_count,
                                                    logical.limit_offset)}};
            }
          }
          Plan topn = std::make_shared<TopNPlan>(
              children[0].plan, std::move(keys), logical.limit_count,
              logical.limit_offset, logical.with_ties,
              logical.prior_limit_offset);
          const double rows = children[0].estimated_rows;
          const double capacity =
              std::min(rows, static_cast<double>(logical.limit_count) +
                                 static_cast<double>(logical.limit_offset));
          // Lean proof: lean/TinylambOpt/OuterFetchTies.lean
          //   (sql_outer_fetch_ties_sound)
          // Streaming heap + boundary ties runs in O(N log capacity), just
          // slightly above plain TopN when capacity < rows.
          const double cost =
              logical.with_ties
                  ? rows * std::log2(std::max(2.0, capacity)) * 1.05
                  : rows * std::log2(std::max(2.0, capacity));
          return std::vector<PlanAlternative>{PlanAlternative{
              .plan = std::move(topn),
              .local_cost = cost,
              .estimated_rows = LimitOutputRows(rows, logical.limit_count,
                                                logical.limit_offset)}};
        },
        c::LogicalOperator::kTopN));
    built.Add(c::ImplementationRule(
        "empty", cascades::dsl::Empty(),
        [](c::GroupId, const c::Memo&, const c::Bindings&,
           const c::LogicalExpression&, const std::vector<BestPlan>& children,
           const PhysicalProperties&, const c::RuleContext&) {
          if (children.size() != 1) {
            return std::vector<PlanAlternative>{};
          }
          Plan empty = std::make_shared<EmptyPlan>(children[0].plan);
          return std::vector<PlanAlternative>{PlanAlternative{
              .plan = std::move(empty), .local_cost = 0, .estimated_rows = 0}};
        },
        c::LogicalOperator::kEmpty));
    built.Add(c::ImplementationRule(
        "distinct", cascades::dsl::Distinct(),
        [](c::GroupId, const c::Memo&, const c::Bindings&,
           const c::LogicalExpression& logical,
           const std::vector<BestPlan>& children, const PhysicalProperties&,
           const c::RuleContext& context) {
          if (children.size() != 1) {
            return std::vector<PlanAlternative>{};
          }
          std::vector<Expression> columns;
          columns.reserve(logical.target_list.empty()
                              ? children[0].plan->GetSchema().ColumnCount()
                              : logical.target_list.size());
          if (logical.target_list.empty()) {
            for (size_t i = 0; i < children[0].plan->GetSchema().ColumnCount();
                 ++i) {
              columns.push_back(ColumnValueExp(
                  children[0].plan->GetSchema().GetColumn(i).Name()));
            }
          } else {
            for (const NamedExpression& item : logical.target_list) {
              columns.push_back(item.expression);
            }
          }
          const double output_rows =
              EstimateDistinctRows(children[0].plan, columns);
          Plan distinct = std::make_shared<DistinctPlan>(children[0].plan);
          AggregateMemoryPolicy distinct_mem;
          distinct_mem.memory_budget_bytes =
              cascades::EffectiveOperatorMemoryBudgetBytes(
                  context, kAggregateDefaultMemoryBudgetBytes);
          distinct_mem.estimated_row_bytes =
              cascades::EffectiveEstimatedRowBytes(
                  context, children[0].plan->GetSchema(),
                  kAggregateEstimatedRowBytes);
          const double distinct_cost =
              children[0].estimated_rows +
              cascades::EstimateMemorySpillCost(
                  cascades::OperatorCostKind::kHashJoin, output_rows,
                  AggregateMemoryBudget(distinct_mem));
          return std::vector<PlanAlternative>{
              PlanAlternative{.plan = std::move(distinct),
                              .local_cost = distinct_cost,
                              .estimated_rows = output_rows}};
        },
        c::LogicalOperator::kDistinct));
    built.Add(c::ImplementationRule(
        "sort_distinct", cascades::dsl::Distinct(),
        [](c::GroupId, const c::Memo&, const c::Bindings&,
           const c::LogicalExpression& logical,
           const std::vector<BestPlan>& children, const PhysicalProperties&,
           const c::RuleContext& context) {
          (void)logical;
          if (children.size() != 1) {
            return std::vector<PlanAlternative>{};
          }
          const Schema& schema = children[0].plan->GetSchema();
          std::vector<Expression> ordering;
          std::vector<SortKey> keys;
          ordering.reserve(schema.ColumnCount());
          keys.reserve(schema.ColumnCount());
          for (size_t i = 0; i < schema.ColumnCount(); ++i) {
            const ColumnName column = schema.GetColumn(i).Name();
            ordering.push_back(ColumnValueExp(column));
            keys.push_back(SortKey{.expression = ColumnValueExp(column),
                                   .ascending = true,
                                   .nulls_first = std::nullopt,
                                   .collation = CollationOfExpression(
                                       ColumnValueExp(column), schema)});
          }
          Plan input = children[0].plan;
          // Adjacent-row comparison avoids building a hash set. Include this
          // advantage even when sorting is needed, so the ordered parent can
          // compare sort+dedup against hash+sort without an artificial tie.
          double cost = children[0].estimated_rows * 0.8;
          const std::vector<bool> ascending(ordering.size(), true);
          if (input->OrderCollation() !=
                  CollationOfOrdering(ordering, schema) ||
              !input->IsOrderedBy(ordering, ascending)) {
            const double rows = children[0].estimated_rows;
            SortMemoryPolicy memory;
            memory.memory_budget_bytes =
                cascades::EffectiveOperatorMemoryBudgetBytes(
                    context, kSortDefaultMemoryBudgetBytes);
            memory.estimated_row_bytes = cascades::EffectiveEstimatedRowBytes(
                context, schema, kSortEstimatedRowBytes);
            cascades::MemoryBudget sort_budget;
            sort_budget.max_memory_bytes =
                static_cast<double>(memory.memory_budget_bytes);
            sort_budget.row_size_bytes =
                static_cast<double>(memory.estimated_row_bytes);
            cost += (rows * std::log2(std::max(2.0, rows))) +
                    cascades::EstimateMemorySpillCost(
                        cascades::OperatorCostKind::kSort, rows, sort_budget);
            input =
                MakeSortPlan(std::move(input), std::move(keys), rows, memory);
          }
          const double output_rows =
              EstimateDistinctRows(children[0].plan, ordering);
          Plan distinct = std::make_shared<SortDistinctPlan>(std::move(input));
          return std::vector<PlanAlternative>{
              PlanAlternative{.plan = std::move(distinct),
                              .local_cost = cost,
                              .estimated_rows = output_rows}};
        },
        c::LogicalOperator::kDistinct));
    // DISTINCT over a single-column covering index becomes a skip scan: the
    // executor jumps past duplicate index keys instead of hashing every row,
    // and the index order satisfies an ascending ORDER BY on that column.
    built.Add(c::ImplementationRule(
        "skip_scan_distinct", cascades::dsl::Distinct(),
        [](c::GroupId, const c::Memo&, const c::Bindings&,
           const c::LogicalExpression&, const std::vector<BestPlan>& children,
           const PhysicalProperties& required, const c::RuleContext&) {
          std::vector<PlanAlternative> alternatives;
          if (children.size() != 1 || required.require_row_position) {
            return alternatives;
          }
          // Accept both a bare index-only scan and a pure projection of the
          // distinct column over it (DISTINCT is planned above a projection
          // group).
          Plan scan_plan = children[0].plan;
          const ProjectionPlan* stripped_projection = nullptr;
          if (const auto* projection =
                  dynamic_cast<const ProjectionPlan*>(scan_plan.get())) {
            stripped_projection = projection;
            scan_plan = projection->GetSource();
          }
          const auto* index_only =
              dynamic_cast<const IndexOnlyScanPlan*>(scan_plan.get());
          if (index_only == nullptr) {
            return alternatives;
          }
          const Index& index = index_only->GetIndex();
          if (index.RetainsDeletedEntries() ||
              index.sc_.HasCaseInsensitiveKey() || index.sc_.key_.size() != 1 ||
              !index_only->BeginKey().empty() ||
              !index_only->EndKey().empty()) {
            return alternatives;
          }
          // SkipScanDistinctPlan carries no filter and walks the whole index;
          // reject any child IndexOnlyScanPlan that still has a residual
          // predicate (anything other than null or a constant truthy value).
          const Expression& scan_predicate = index_only->ScanPredicate();
          if (scan_predicate &&
              (scan_predicate->Type() != TypeTag::kConstantValue ||
               !scan_predicate->AsConstantValue().GetValue().Truthy())) {
            return alternatives;
          }
          const Schema& scan_schema = index_only->GetSchema();
          if (scan_schema.ColumnCount() != 1) {
            return alternatives;
          }
          const ColumnName distinct_column = scan_schema.GetColumn(0).Name();
          if (stripped_projection != nullptr) {
            const auto& proj_cols = stripped_projection->Columns();
            if (proj_cols.size() != 1 || !proj_cols[0].expression ||
                proj_cols[0].expression->Type() != TypeTag::kColumnValue ||
                scan_schema.Offset(
                    proj_cols[0].expression->AsColumnValue().GetColumnName()) !=
                    0) {
              return alternatives;
            }
          }
          const Table* table = index_only->ScanSource();
          const int offset = table->GetSchema().Offset(distinct_column);
          if (offset < 0 ||
              index.sc_.key_.front() != static_cast<slot_t>(offset)) {
            return alternatives;
          }
          // IndexOnlyScanPlan carries no projection of its own; synthesize the
          // distinct key as the skip-scan output item.
          std::vector<NamedExpression> select_items;
          select_items.reserve(1);
          const std::string output_name =
              (stripped_projection != nullptr &&
               !stripped_projection->Columns()[0].name.empty())
                  ? stripped_projection->Columns()[0].name
                  : distinct_column.name;
          select_items.emplace_back(output_name,
                                    ColumnValueExp(distinct_column));
          const Schema output_schema = stripped_projection != nullptr
                                           ? stripped_projection->GetSchema()
                                           : scan_schema;
          Plan skip_scan = std::make_shared<SkipScanDistinctPlan>(
              *table, index, index_only->GetStats(), index_only->IsAscending(),
              std::move(select_items), output_schema);
          // IndexOnlyScan statistics are already projected: the base-table
          // slot is not a statistics offset. Include NULL as one distinct key.
          double rows = index_only->GetStats().EstimateDistinctRows({0});
          // A NaN/infinite NDV cannot be a cost or a row count: NaN makes
          // score comparisons always false and inf behaves like SIZE_MAX.
          // Match DistinctPlan's guard and fall back to an empty estimate.
          if (!std::isfinite(rows) || rows < 0.0) {
            rows = 0.0;
          }
          return std::vector<PlanAlternative>{
              PlanAlternative{.plan = std::move(skip_scan),
                              .local_cost = rows,
                              .estimated_rows = rows}};
        },
        c::LogicalOperator::kDistinct));

    const auto implement_set_operation =
        [](c::GroupId, const c::Memo&, const c::Bindings&,
           const c::LogicalExpression& logical,
           const std::vector<BestPlan>& children,
           const PhysicalProperties& required, const c::RuleContext& context) {
          if (children.size() < 2) {
            return std::vector<PlanAlternative>{};
          }
          SetOperationKind operation{};
          switch (logical.operation) {
            case c::LogicalOperator::kUnion:
              operation = SetOperationKind::kUnion;
              break;
            case c::LogicalOperator::kUnionAll:
              operation = SetOperationKind::kUnionAll;
              break;
            case c::LogicalOperator::kIntersect:
              operation = SetOperationKind::kIntersect;
              break;
            case c::LogicalOperator::kIntersectAll:
              operation = SetOperationKind::kIntersectAll;
              break;
            case c::LogicalOperator::kExcept:
              operation = SetOperationKind::kExcept;
              break;
            case c::LogicalOperator::kExceptAll:
              operation = SetOperationKind::kExceptAll;
              break;
            default:
              return std::vector<PlanAlternative>{};
          }
          std::vector<Plan> plans;
          plans.reserve(children.size());
          double input_rows = 0;
          std::vector<SortKey> order_keys;
          std::vector<Expression> order_expressions;
          std::vector<bool> ascending;
          if (operation == SetOperationKind::kUnionAll &&
              !required.ordering.empty()) {
            order_expressions.reserve(required.ordering.size());
            ascending.assign(required.ordering.size(), true);
            for (const ColumnName& column : required.ordering) {
              order_expressions.push_back(ColumnValueExp(column));
            }
            if (required.sort_ascending.size() == ascending.size()) {
              ascending = required.sort_ascending;
            } else if (context.query != nullptr &&
                       context.query->order_ascending_.size() ==
                           ascending.size() &&
                       context.query->order_expressions_.size() ==
                           order_expressions.size()) {
              bool keys_match = true;
              for (size_t i = 0; i < order_expressions.size(); ++i) {
                if (!context.query->order_expressions_[i] ||
                    context.query->order_expressions_[i]->ToString() !=
                        order_expressions[i]->ToString()) {
                  keys_match = false;
                  break;
                }
              }
              if (keys_match) {
                ascending = context.query->order_ascending_;
              }
            }
            const Collation required_collation =
                CollationFromName(required.collation);
            order_keys.reserve(order_expressions.size());
            for (size_t i = 0; i < order_expressions.size(); ++i) {
              const std::optional<bool> nulls_first =
                  i < required.sort_nulls_first.size()
                      ? required.sort_nulls_first[i]
                      : std::nullopt;
              order_keys.push_back(SortKey{.expression = order_expressions[i],
                                           .ascending = ascending[i],
                                           .nulls_first = nulls_first,
                                           .collation = required_collation});
            }
          }
          for (const BestPlan& child : children) {
            Plan plan = child.plan;
            if (!order_expressions.empty() &&
                (!cascades::SatisfiesOrderingCollation(plan, required) ||
                 !plan->IsOrderedBy(order_expressions, ascending,
                                    required.sort_nulls_first))) {
              std::vector<SortKey> child_keys;
              child_keys.reserve(order_keys.size());
              for (const SortKey& key : order_keys) {
                child_keys.push_back(key);
              }
              plan = MakeSortPlan(std::move(plan), std::move(child_keys),
                                  child.estimated_rows);
            }
            plans.push_back(std::move(plan));
            input_rows += child.estimated_rows;
          }
          Plan set_operation = std::make_shared<SetOperationPlan>(
              std::move(plans), operation, std::move(order_keys));
          double output_rows = children.front().estimated_rows;
          if (operation == SetOperationKind::kUnionAll ||
              operation == SetOperationKind::kUnion) {
            // Without cross-branch overlap statistics, use the sum as a
            // conservative estimate instead of the first branch's cardinality.
            output_rows = input_rows;
          } else if (operation == SetOperationKind::kIntersect ||
                     operation == SetOperationKind::kIntersectAll) {
            for (const BestPlan& child : children) {
              output_rows = std::min(output_rows, child.estimated_rows);
            }
          }
          return std::vector<PlanAlternative>{
              PlanAlternative{.plan = std::move(set_operation),
                              .local_cost = input_rows,
                              .estimated_rows = output_rows}};
        };
    // The rule name names the DSL pattern it matches, not the physical
    // operator: every set-operation DSL node below shares
    // implement_set_operation, so EXPLAIN's applied_rules names do not map
    // 1:1 to the SetOperationPlan variants they produce.
    built.Add(c::ImplementationRule("union", cascades::dsl::Union(),
                                    implement_set_operation,
                                    c::LogicalOperator::kUnion));
    built.Add(c::ImplementationRule("union_all", cascades::dsl::UnionAll(),
                                    implement_set_operation,
                                    c::LogicalOperator::kUnionAll));
    built.Add(c::ImplementationRule("intersect", cascades::dsl::Intersect(),
                                    implement_set_operation,
                                    c::LogicalOperator::kIntersect));
    built.Add(c::ImplementationRule(
        "intersect_all", cascades::dsl::IntersectAll(), implement_set_operation,
        c::LogicalOperator::kIntersectAll));
    built.Add(c::ImplementationRule("except", cascades::dsl::Except(),
                                    implement_set_operation,
                                    c::LogicalOperator::kExcept));
    built.Add(c::ImplementationRule("except_all", cascades::dsl::ExceptAll(),
                                    implement_set_operation,
                                    c::LogicalOperator::kExceptAll));
    built.Add(c::ImplementationRule(
        "limit", cascades::dsl::Limit(),
        [](c::GroupId, const c::Memo&, const c::Bindings&,
           const c::LogicalExpression& logical,
           const std::vector<BestPlan>& children, const PhysicalProperties&,
           const c::RuleContext& context) {
          if (children.size() != 1) {
            return std::vector<PlanAlternative>{};
          }
          // Soundness guard: folding LIMIT below an engine-side sort would
          // truncate before ordering, yielding wrong top-N rows. When a
          // required ordering is not delivered by the child, pass the child
          // through unchanged; the engine's LimitExecutor above its
          // SortExecutor remains responsible (D6).
          const bool needs_ordering =
              context.query != nullptr &&
              !context.query->order_expressions_.empty();
          if (logical.limit_count != 0) {
            if (const auto sort =
                    std::dynamic_pointer_cast<SortPlan>(children[0].plan)) {
              std::vector<TopNKey> keys;
              keys.reserve(sort->Keys().size());
              for (const SortKey& key : sort->Keys()) {
                keys.push_back(TopNKey{.expression = key.expression,
                                       .ascending = key.ascending,
                                       .nulls_first = key.nulls_first,
                                       .collation = key.collation});
              }
              Plan topn = std::make_shared<TopNPlan>(
                  sort->Child(), std::move(keys), logical.limit_count,
                  logical.limit_offset, logical.with_ties,
                  logical.prior_limit_offset);
              const double input_rows = children[0].estimated_rows;
              const double capacity = std::min(
                  input_rows, static_cast<double>(logical.limit_count) +
                                  static_cast<double>(logical.limit_offset));
              const double heap_cost =
                  logical.with_ties
                      ? input_rows * std::log2(std::max(2.0, capacity)) * 1.05
                      : input_rows * std::log2(std::max(2.0, capacity));
              const double emitted =
                  LimitOutputRows(children[0].estimated_rows,
                                  logical.limit_count, logical.limit_offset);
              return std::vector<PlanAlternative>{PlanAlternative{
                  .plan = std::move(topn),
                  .local_cost = heap_cost,
                  .estimated_rows = emitted,
                  .child_cost_override = children[0].children_cost}};
            }
          }
          if (logical.with_ties && logical.limit_count != 0) {
            return std::vector<PlanAlternative>{};
          }
          const bool explicit_sort =
              std::dynamic_pointer_cast<SortPlan>(children[0].plan) != nullptr;
          if (needs_ordering && !explicit_sort) {
            PhysicalProperties expected_order;
            expected_order.collation = std::string(CollationName(
                CollationOfOrdering(context.query->order_expressions_,
                                    children[0].plan->GetSchema())));
            if (!cascades::SatisfiesOrderingCollation(children[0].plan,
                                                      expected_order) ||
                !children[0].plan->IsOrderedBy(
                    context.query->order_expressions_,
                    context.query->order_ascending_,
                    context.query->order_nulls_first_)) {
              return std::vector<PlanAlternative>{PlanAlternative{
                  .plan = children[0].plan,
                  .local_cost = 0,
                  .estimated_rows = children[0].estimated_rows}};
            }
          }
          const double rows =
              LimitReadRows(children[0].estimated_rows, logical.limit_count,
                            logical.limit_offset);
          const double emitted =
              LimitOutputRows(children[0].estimated_rows, logical.limit_count,
                              logical.limit_offset);
          Plan limit = std::make_shared<LimitPlan>(
              children[0].plan, logical.limit_count, logical.limit_offset,
              logical.prior_limit_offset);
          return std::vector<PlanAlternative>{
              PlanAlternative{.plan = std::move(limit),
                              .local_cost = rows,
                              .estimated_rows = emitted}};
        },
        c::LogicalOperator::kLimit));
    built.Add(c::ImplementationRule(
        "hash_join", Join(),
        [](c::GroupId, const c::Memo& memo, const c::Bindings&,
           const c::LogicalExpression& logical,
           const std::vector<BestPlan>& children,
           const PhysicalProperties& required, const c::RuleContext& context) {
          if (children.size() != 2 || required.require_row_position) {
            return std::vector<PlanAlternative>{};
          }
          return JoinAlternatives(memo, logical.children[1], logical.predicate,
                                  children[0], children[1], context, true,
                                  false, false);
        },
        c::LogicalOperator::kJoin));
    built.Add(c::ImplementationRule(
        "merge_join", Join(),
        [](c::GroupId, const c::Memo& memo, const c::Bindings&,
           const c::LogicalExpression& logical,
           const std::vector<BestPlan>& children,
           const PhysicalProperties& required, const c::RuleContext& context) {
          if (children.size() != 2 || required.require_row_position) {
            return std::vector<PlanAlternative>{};
          }
          return MergeJoinAlternative(memo, logical.children[1],
                                      logical.predicate, children[0],
                                      children[1], context);
        },
        c::LogicalOperator::kJoin));
    built.Add(c::ImplementationRule(
        "band_join", Join(),
        [](c::GroupId, const c::Memo& memo, const c::Bindings&,
           const c::LogicalExpression& logical,
           const std::vector<c::BestPlan>& children,
           const c::PhysicalProperties& required,
           const c::RuleContext& context) {
          if (children.size() != 2 || required.require_row_position) {
            return std::vector<PlanAlternative>{};
          }
          return BandJoinAlternative(memo, logical.children[1],
                                     logical.predicate, children[0],
                                     children[1], JoinKind::kInner, context);
        },
        c::LogicalOperator::kJoin));
    built.Add(c::ImplementationRule(
        "zigzag_join", Join(),
        [](c::GroupId, const c::Memo&, const c::Bindings&,
           const c::LogicalExpression& logical,
           const std::vector<c::BestPlan>& children,
           const c::PhysicalProperties& required, const c::RuleContext&) {
          if (children.size() != 2 || required.require_row_position) {
            return std::vector<PlanAlternative>{};
          }
          return ZigZagJoinAlternative(logical.predicate, children[0],
                                       children[1]);
        },
        c::LogicalOperator::kJoin));
    built.Add(c::ImplementationRule(
        "outer_hash_join", OuterJoin(),
        [](c::GroupId, const c::Memo& memo, const c::Bindings&,
           const c::LogicalExpression& logical,
           const std::vector<BestPlan>& children,
           const PhysicalProperties& required, const c::RuleContext& context) {
          if (children.size() != 2 || required.require_row_position) {
            return std::vector<PlanAlternative>{};
          }
          JoinAlternativeKind kind = JoinAlternativeKind::kLeftOuter;
          if (logical.join_type == 1) {
            kind = JoinAlternativeKind::kRightOuter;
          } else if (logical.join_type == 2) {
            kind = JoinAlternativeKind::kFullOuter;
          }
          std::vector<PlanAlternative> alternatives = JoinAlternatives(
              memo, logical.children[1], logical.predicate, children[0],
              children[1], context, true, false, false, kind, true);
          std::vector<PlanAlternative> merge =
              MergeJoinAlternative(memo, logical.children[1], logical.predicate,
                                   children[0], children[1], context, kind);
          alternatives.insert(alternatives.end(),
                              std::make_move_iterator(merge.begin()),
                              std::make_move_iterator(merge.end()));
          return alternatives;
        },
        c::LogicalOperator::kOuterJoin));
    built.Add(c::ImplementationRule(
        "cross_join", c::dsl::CrossJoin(),
        [](c::GroupId, const c::Memo& memo, const c::Bindings&,
           const c::LogicalExpression& logical,
           const std::vector<BestPlan>& children,
           const c::PhysicalProperties& required,
           const c::RuleContext& context) {
          if (children.size() != 2 || required.require_row_position ||
              (memo.JoinGraphConnected() && memo.HasColumnEqualityConjunct())) {
            return std::vector<PlanAlternative>{};
          }
          return JoinAlternatives(memo, logical.children[1], std::nullopt,
                                  children[0], children[1], context, false,
                                  false, true);
        },
        c::LogicalOperator::kCrossJoin));
    built.Add(c::ImplementationRule(
        "semi_hash_join", c::dsl::SemiJoin(),
        [](c::GroupId, const c::Memo& memo, const c::Bindings&,
           const c::LogicalExpression& logical,
           const std::vector<BestPlan>& children,
           const PhysicalProperties& required, const c::RuleContext& context) {
          if (children.size() != 2 || required.require_row_position) {
            return std::vector<PlanAlternative>{};
          }
          return JoinAlternatives(memo, logical.children[1], logical.predicate,
                                  children[0], children[1], context, true,
                                  false, false, JoinAlternativeKind::kSemi);
        },
        c::LogicalOperator::kSemiJoin));
    built.Add(c::ImplementationRule(
        "anti_hash_join", c::dsl::AntiJoin(),
        [](c::GroupId, const c::Memo& memo, const c::Bindings&,
           const c::LogicalExpression& logical,
           const std::vector<BestPlan>& children,
           const PhysicalProperties& required, const c::RuleContext& context) {
          if (children.size() != 2 || required.require_row_position) {
            return std::vector<PlanAlternative>{};
          }
          return JoinAlternatives(memo, logical.children[1], logical.predicate,
                                  children[0], children[1], context, true,
                                  false, false, JoinAlternativeKind::kAnti);
        },
        c::LogicalOperator::kAntiJoin));
    built.Add(c::ImplementationRule(
        "semi_merge_join", c::dsl::SemiJoin(),
        [](c::GroupId, const c::Memo& memo, const c::Bindings&,
           const c::LogicalExpression& logical,
           const std::vector<BestPlan>& children,
           const c::PhysicalProperties& required,
           const c::RuleContext& context) {
          if (children.size() != 2 || required.require_row_position) {
            return std::vector<PlanAlternative>{};
          }
          return MergeJoinAlternative(
              memo, logical.children[1], logical.predicate, children[0],
              children[1], context, JoinAlternativeKind::kSemi);
        },
        c::LogicalOperator::kSemiJoin));
    built.Add(c::ImplementationRule(
        "anti_merge_join", c::dsl::AntiJoin(),
        [](c::GroupId, const c::Memo& memo, const c::Bindings&,
           const c::LogicalExpression& logical,
           const std::vector<BestPlan>& children,
           const c::PhysicalProperties& required,
           const c::RuleContext& context) {
          if (children.size() != 2 || required.require_row_position) {
            return std::vector<PlanAlternative>{};
          }
          return MergeJoinAlternative(
              memo, logical.children[1], logical.predicate, children[0],
              children[1], context, JoinAlternativeKind::kAnti);
        },
        c::LogicalOperator::kAntiJoin));
    built.Add(c::ImplementationRule(
        "index_join", Join(),
        [](c::GroupId, const c::Memo& memo, const c::Bindings&,
           const c::LogicalExpression& logical,
           const std::vector<BestPlan>& children,
           const PhysicalProperties& required, const c::RuleContext& context) {
          if (children.size() != 2 || required.require_row_position) {
            return std::vector<PlanAlternative>{};
          }
          return JoinAlternatives(memo, logical.children[1], logical.predicate,
                                  children[0], children[1], context, false,
                                  true, false);
        },
        c::LogicalOperator::kJoin));
    built.Add(c::ImplementationRule(
        "late_materialization_join", Join(),
        [](c::GroupId, const c::Memo& memo, const c::Bindings&,
           const c::LogicalExpression& logical,
           const std::vector<c::BestPlan>& children,
           const c::PhysicalProperties& required,
           const c::RuleContext& context) {
          if (children.size() != 2) {
            return std::vector<PlanAlternative>{};
          }
          return LateMaterializationAlternative(memo, logical.children[1],
                                                logical.predicate, children[0],
                                                children[1], required, context);
        },
        c::LogicalOperator::kJoin));
    built.Add(c::ImplementationRule(
        "nested_loop_join", Join(),
        [](c::GroupId, const c::Memo& memo, const c::Bindings&,
           const c::LogicalExpression& logical,
           const std::vector<BestPlan>& children,
           const c::PhysicalProperties& required,
           const c::RuleContext& context) {
          if (children.size() != 2 || required.require_row_position ||
              (logical.predicate && *logical.predicate &&
               HasPhysicalTypeCompatibleEquiPair(
                   *logical.predicate, children[0].plan, children[1].plan))) {
            return std::vector<PlanAlternative>{};
          }
          return JoinAlternatives(memo, logical.children[1], logical.predicate,
                                  children[0], children[1], context, false,
                                  false, true);
        },
        c::LogicalOperator::kJoin));

    // outer_nested_loop: LEFT OUTER join via block nested loop. Hash/merge
    // cover equi-outer joins; this rule carries non-equi (and small) outer
    // joins into cost-based planning instead of the heuristic fallback. The
    // full predicate rides in the plan node (evaluated per pair) and the
    // executor null-pads unmatched outer rows. RIGHT arrives normalized to
    // LEFT (right_to_left_outer_join); FULL stays on hash/merge/fallback
    // because the executor has no full-outer nested loop.
    built.Add(c::ImplementationRule(
        "outer_nested_loop", c::dsl::LeftOuterJoin(),
        [](c::GroupId, const c::Memo&, const c::Bindings&,
           const c::LogicalExpression& logical,
           const std::vector<BestPlan>& children,
           const PhysicalProperties& required, const c::RuleContext& context) {
          if (children.size() != 2 || required.require_row_position ||
              logical.operation != c::LogicalOperator::kOuterJoin ||
              logical.join_type != 0 || !logical.predicate ||
              !*logical.predicate) {
            return std::vector<PlanAlternative>{};
          }
          // When outer_hash_join is enabled and can evaluate this LEFT OUTER
          // JOIN via a type-compatible equi-join key (and no subquery
          // residual), decline the O(N*M) nested loop so stale/small row
          // estimates never pick it over an O(N+M) hash join.
          const bool outer_hash_join_enabled =
              context.implementation_rules == nullptr ||
              context.implementation_rules->Contains("outer_hash_join");
          if (outer_hash_join_enabled &&
              !ResidualContainsQuery(*logical.predicate) &&
              std::ranges::any_of(
                  SplitConjuncts(*logical.predicate),
                  [&](const Expression& conjunct) {
                    if (!conjunct || conjunct->Type() != TypeTag::kBinaryExp) {
                      return false;
                    }
                    const auto& binary = conjunct->AsBinaryExpression();
                    const bool null_safe =
                        binary.Op() == BinaryOperation::kIsNotDistinctFrom;
                    if ((binary.Op() != BinaryOperation::kEquals &&
                         !null_safe) ||
                        !binary.Left() || !binary.Right() ||
                        binary.Left()->Type() != TypeTag::kColumnValue ||
                        binary.Right()->Type() != TypeTag::kColumnValue) {
                      return false;
                    }
                    const ColumnName& lhs =
                        binary.Left()->AsColumnValue().GetColumnName();
                    const ColumnName& rhs =
                        binary.Right()->AsColumnValue().GetColumnName();
                    const Schema& ls = children[0].plan->GetSchema();
                    const Schema& rs = children[1].plan->GetSchema();
                    if (ls.Offset(lhs) >= 0 && rs.Offset(rhs) >= 0) {
                      return SamePhysicalJoinType(ls, lhs, rs, rhs);
                    }
                    if (ls.Offset(rhs) >= 0 && rs.Offset(lhs) >= 0) {
                      return SamePhysicalJoinType(ls, rhs, rs, lhs);
                    }
                    return false;
                  })) {
            return std::vector<PlanAlternative>{};
          }
          if ((*logical.predicate)->Type() == TypeTag::kConstantValue) {
            const Value constant =
                (*logical.predicate)->AsConstantValue().GetValue();
            if (!constant.IsNull() && constant.Truthy()) {
              // ON TRUE over an empty inner side must still pad; the plain
              // cross shape cannot prove non-emptiness, so leave it out.
              return std::vector<PlanAlternative>{};
            }
            if (constant.IsNull() ||
                (!constant.IsNull() && !constant.Truthy())) {
              // ON FALSE / NULL never matches: every outer row pads. That is
              // a scan-wide projection, not a join worth nesting; the logical
              // layer already short-circuits it.
              return std::vector<PlanAlternative>{};
            }
          }
          Plan join = std::make_shared<ProductPlan>(
              children[0].plan, children[1].plan, LeftOuterJoinKind(),
              RowEstimate(children[0].estimated_rows *
                          children[1].estimated_rows));
          // The executor evaluates the full predicate while pairing and
          // null-pads unmatched outer rows, so unlike the inner nested loop
          // no Selection wrapper may be added: it would filter the padded
          // rows back out (same reason JoinAlternatives refuses residuals
          // for non-inner hash joins).
          std::static_pointer_cast<ProductPlan>(join)->SetJoinNotes(
              {}, *logical.predicate);
          const auto estimate = static_cast<double>(join->EmitRowCount());
          const double local_cost =
              children[0].estimated_rows * children[1].estimated_rows;
          return std::vector<PlanAlternative>{
              PlanAlternative{.plan = std::move(join),
                              .local_cost = local_cost,
                              .estimated_rows = estimate}};
        },
        c::LogicalOperator::kOuterJoin));
    // batch_nested_loop family: non-equi joins for the blocked executor.
    // The gate (no equi column-pair) means hash/merge offer nothing here, so
    // these alternatives only compete with the tuple nested loop (inner,
    // exact tie broken by registration order) or fill shapes with no tuple
    // implementation at all (semi/anti/full/right-outer, previously
    // relational fallback). LEFT stays with outer_nested_loop to avoid a
    // second tie; null-aware anti never reaches the gate (single-key equi
    // NOT IN always carries an equi pair).
    built.Add(c::ImplementationRule(
        "batch_nested_loop", Join(),
        [](c::GroupId, const c::Memo&, const c::Bindings&,
           const c::LogicalExpression& logical,
           const std::vector<BestPlan>& children,
           const PhysicalProperties& required, const c::RuleContext&) {
          if (children.size() != 2 || required.require_row_position) {
            return std::vector<PlanAlternative>{};
          }
          return BatchNestedLoopFor(logical.predicate, children[0], children[1],
                                    std::nullopt,
                                    /*wrap_selection=*/true);
        },
        c::LogicalOperator::kJoin));
    built.Add(c::ImplementationRule(
        "batch_nested_loop_semi", c::dsl::SemiJoin(),
        [](c::GroupId, const c::Memo&, const c::Bindings&,
           const c::LogicalExpression& logical,
           const std::vector<BestPlan>& children,
           const PhysicalProperties& required, const c::RuleContext&) {
          if (children.size() != 2 || required.require_row_position) {
            return std::vector<PlanAlternative>{};
          }
          return BatchNestedLoopFor(logical.predicate, children[0], children[1],
                                    SemiJoinKind(),
                                    /*wrap_selection=*/false);
        },
        c::LogicalOperator::kSemiJoin));
    built.Add(c::ImplementationRule(
        "batch_nested_loop_anti", c::dsl::AntiJoin(),
        [](c::GroupId, const c::Memo&, const c::Bindings&,
           const c::LogicalExpression& logical,
           const std::vector<BestPlan>& children,
           const PhysicalProperties& required, const c::RuleContext&) {
          if (children.size() != 2 || required.require_row_position) {
            return std::vector<PlanAlternative>{};
          }
          return BatchNestedLoopFor(logical.predicate, children[0], children[1],
                                    AntiJoinKind(),
                                    /*wrap_selection=*/false);
        },
        c::LogicalOperator::kAntiJoin));
    built.Add(c::ImplementationRule(
        "batch_nested_loop_outer", OuterJoin(),
        [](c::GroupId, const c::Memo&, const c::Bindings&,
           const c::LogicalExpression& logical,
           const std::vector<BestPlan>& children,
           const PhysicalProperties& required, const c::RuleContext&) {
          if (children.size() != 2 || required.require_row_position ||
              logical.operation != c::LogicalOperator::kOuterJoin ||
              (logical.join_type != 1 && logical.join_type != 2) ||
              !logical.predicate || !*logical.predicate) {
            return std::vector<PlanAlternative>{};
          }
          const JoinKind kind = logical.join_type == 1 ? RightOuterJoinKind()
                                                       : FullOuterJoinKind();
          return BatchNestedLoopFor(logical.predicate, children[0], children[1],
                                    kind,
                                    /*wrap_selection=*/false);
        },
        c::LogicalOperator::kOuterJoin));
    return built;
  }();
  return rules;
}

}  // namespace tinylamb
