/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_HIGH_PROGRAM_HPP
#define TINYLAMB_EXECUTOR_DETAIL_HIGH_PROGRAM_HPP

#include <algorithm>
#include <array>
#include <atomic>
#include <compare>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "common/constants.hpp"
#include "common/set_operation.hpp"
#include "executor/detail/lamb_value.hpp"
#include "executor/detail/r4b_gate.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/data_chunk.hpp"
#include "expression/jit.hpp"
#include "expression/lamb_facts.hpp"
#include "expression/lamb_scalar.hpp"
#include "expression/named_expression.hpp"
#include "expression/stage_program.hpp"
#include "expression/tile_view.hpp"
#include "table/table_statistics.hpp"
#include "type/collation.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"

namespace tinylamb {
enum class StatementType : uint8_t;
// Statement effects and relational values have different lifetimes. Effects
// are synchronous and may return a cursor but must never be replayed on error.
struct HighCommand {
  enum class Mode : uint8_t { kStatement, kExplain, kReplay };
  StatementType opcode;
  Mode mode{Mode::kStatement};
};

// Imported once from the optimizer. Values are (instruction, output slot).
// Access methods are runtime imports. Data flow and expression operands
// are owned by the program and remain valid after the optimizer is gone.
enum class HighOp : uint8_t {
  kCommand,
  kVectorScan,
  kInvalid,
  kScan,
  kIndexScan,
  kIndexOnlyScan,
  kBitmapScan,
  kMultiIndexCoveringScan,
  kMinMaxIndex,
  kValues,
  kPublishedInput,
  kDelta,
  kDummyScan,
  kEmpty,
  kFilter,
  kMap,
  kAlias,
  kSlice,
  kOrder,
  kIncrementalSort,
  kTopN,
  kDistinct,
  kUniqueAdjacent,
  kSkipScanDistinct,
  kReduce,
  kWindow,
  kJoin,
  kMergeJoin,
  kBandJoin,
  kLateMaterializationJoin,
  kFreeJoin,
  kSet,
  kSample,
  kUnnest,
  kApply,
  kRecursiveCte
};
struct LambHashKey {
  size_t slot{};
  ValueType type{ValueType::kNull};
  bool is_unsigned{};
  Collation collation{Collation::kNone};
  bool operator==(const LambHashKey&) const = default;
};
struct LambHashSpec {
  std::vector<LambHashKey> keys{};
  [[nodiscard]] bool CompatibleWith(const LambHashSpec& other) const noexcept {
    if (keys.empty() || keys.size() != other.keys.size()) return false;
    for (size_t i = 0; i < keys.size(); ++i) {
      if (keys[i].type != other.keys[i].type ||
          keys[i].is_unsigned != other.keys[i].is_unsigned ||
          keys[i].collation != other.keys[i].collation)
        return false;
    }
    return true;
  }
  bool operator==(const LambHashSpec&) const = default;
};
// L12 PartitionWiseStageChain membership metadata attached to consecutive
// single-use blocking stages sharing a compatible HashSpec with no global
// output order requirement.
struct LambPartitionChain {
  uint32_t chain_id{};
  uint32_t stage_index{};
  uint32_t chain_length{};
  LambHashSpec spec{};
  bool operator==(const LambPartitionChain&) const = default;
};
struct LambOrderKey {
  size_t slot;
  bool ascending;
  std::optional<bool> nulls_first;
  Collation collation;
};
struct HighOrderKey {
  Expression expression;
  bool ascending;
  std::optional<bool> nulls_first;
  Collation collation;
  std::optional<size_t> column_slot{};
};

// Independent result spaces. Row maps and weights are edge operands, not
// hidden SQL columns. The producer ordinal is local to a HighProgram.
struct HighRows {
  size_t producer;
  bool operator==(const HighRows&) const = default;
};
struct HighMultiplicity {
  size_t producer;
  // Evaluated runs require all expressions to run before equal adjacent
  // transitions can be coalesced. Full runs can arrive as representatives.
  enum class Use : uint8_t { kOrdered, kEvaluatedRuns, kRuns };
  Use use{Use::kOrdered};
  bool operator==(const HighMultiplicity&) const = default;
};
// A projected bag may retain one input row for many matches. Input
// ordinal distinguishes the two axes even when both refer to one CTE.
struct HighRepeat {
  HighRows rows;
  HighMultiplicity matches;
  size_t axis;
};
// A producer defines one ordered result space. A relation is result zero,
// followed by one state definition per distinct aggregate update. Multiple
// finalizers can consume the same definition without sharing runtime state.
enum class LambType : uint8_t { kRelation, kState, kSel, kVec, kDone, kReady };
// Physical requirements of a direct kernel. Selection and NULL bits are
// independent runtime inputs. No pointer to the current batch lives in IR.
struct LambInputGuard {
  VectorFormat format{VectorFormat::kFlat};
  bool is_unsigned{};
  bool operator==(const LambInputGuard&) const = default;
};

// An operation is identified within its lexical region, even when the
// surrounding flat instruction array is relocated during composition.
struct LambOrigin {
  size_t region{}, operation{};
  auto operator<=>(const LambOrigin&) const = default;
};

// Runtime slots are not part of the retained program or compiled code key.
// A copy keeps the IN indexes alive even after the source expression and
// original frame disappear. Text offsets remain relative to words.data().
struct LambLiteralFrame {
  std::vector<int64_t> words;
  std::vector<std::shared_ptr<const InExpression>> sets;
  const int64_t* data() const noexcept { return words.data(); }
  int64_t operator[](size_t i) const noexcept { return words[i]; }
  bool operator==(const LambLiteralFrame&) const = default;
};

// Bounded, once_flag-claimed cache of JIT kernels specialized for observed
// packed DecimalInput (layout, scale) tuples. Mirrors ScanPredicate's layout
// table so concurrent workers never add a mutex to the lock order. Keys are
// canonical (empty when every input slot is kNone).
struct LambDecimalKernelCache {
  static constexpr size_t kMaxSlots = 8;
  struct Slot {
    std::once_flag claim;
    std::vector<LambScalar::DecimalInput> key;
    std::atomic<bool> lookup_done{false};
    std::atomic<bool> promoted{false};
    std::once_flag promote;
    std::optional<JitInt64Kernels> kernel;
  };
  std::array<Slot, kMaxSlots> slots{};

  [[nodiscard]] Slot* FindOrClaim(
      std::span<const LambScalar::DecimalInput> key) {
    for (auto& slot : slots) {
      std::call_once(slot.claim,
                     [&] { slot.key.assign(key.begin(), key.end()); });
      if (std::ranges::equal(slot.key, key)) return &slot;
    }
    return nullptr;
  }

  template <typename Compile>
  [[nodiscard]] const JitInt64Kernels* GetOrCompile(
      std::span<const LambScalar::DecimalInput> key, Compile&& compile,
      JitCompileSink sink = {}) {
    Slot* slot = FindOrClaim(key);
    if (!slot) return nullptr;
    if (!slot->promoted.load(std::memory_order_acquire)) {
      std::call_once(slot->promote, [&] {
        slot->kernel = compile();
        sink.RecordIfFresh(slot->kernel);
      });
      slot->promoted.store(true, std::memory_order_release);
    }
    return slot->kernel ? &*slot->kernel : nullptr;
  }
};

[[nodiscard]] inline bool HasNumericStageInput(
    const LambScalar& program) noexcept {
  return std::ranges::any_of(program.code, [](const auto& inst) {
    return inst.kind == LambScalar::Kind::kInput &&
           inst.type == ValueType::kNumeric;
  });
}

[[nodiscard]] inline bool HasPackedDecimal(
    std::span<const LambScalar::DecimalInput> decimals) noexcept {
  return std::ranges::any_of(
      decimals, [](const auto& d) { return d.layout != DecimalLayout::kNone; });
}

// Compact IR descriptor for a residual ScalarFunctionId call supported by
// TileBuiltinRegistry (outside LambScalar::BuiltinResult) that emits a
// StageProgram::OpKind::kCallTile op on the owning LambProjectionStage.
struct LambTileCall {
  size_t output{};
  ScalarFunctionId id{ScalarFunctionId::kUnknown};
  uint32_t arity{};  // Tile ABI arg count (excl. const IntervalExpression).
  std::vector<size_t> inputs{};  // Deduplicated physical input column slots.
  std::string function_name{};   // Exact SQL spelling for kNeedsFunctionName.
  std::string interval_unit{};   // Lowercased unit for kNeedsIntervalArg.
  std::string interval_raw_amount{};  // Raw literal parsed lazily when set.
  int64_t interval_amount{0};  // Signed amount when const & no raw literal.
  bool has_interval_raw_amount{false};
  bool const_interval{false};  // Sets kTileSpecConstInterval.
  bool operator==(const LambTileCall&) const = default;
};

struct LambProjectionStage {
  // Parameter values belong to the execution frame, never the shared stage.
  struct Item {
    size_t output;
    LambScalar program{};
    std::vector<size_t> inputs{};
    LambInputGuard guard{};
    [[nodiscard]] bool SameDefinition(const Item& other) const {
      return program == other.program && inputs == other.inputs &&
             guard == other.guard;
    }
    bool operator==(const Item&) const = default;
  };
  // Execution-local bindings. Only Item belongs to the retained program.
  struct Bound {
    Item stage;
    LambLiteralFrame literals;
    std::optional<JitInt64Kernels> kernel;
    // Canonical per-kInput DecimalInput tuple matching `kernel` (empty means
    // all kNone). Immutable once shared across workers.
    std::vector<LambScalar::DecimalInput> kernel_decimals{};
    // Optional shared cache for layout/scale transitions when `Evaluate` sees
    // a chunk whose decimal tuple differs from `kernel_decimals`. Allocated at
    // bind/compile time only when `stage.program` reads NUMERIC.
    std::shared_ptr<LambDecimalKernelCache> decimal_kernels{};
    [[nodiscard]] StatusOr<ColumnVector> Evaluate(
        const TileView& input, const Schema& schema, bool* attempted,
        const JitInt64Kernels* override_kernel = nullptr,
        JitCompileSink jit_sink = {}) const;
  };
  // In output order. The returned program has one binding frame and
  // explicit result IDs, including repeated uses of the same result.
  // When `share_equal_literals` is true (E8), bit-identical kFrameSlot values
  // (distinguishing -0.0/+0.0, NaN payloads, Numeric128 scale, and
  // kVarChar/kBytes + collation) share a canonical eq_group and frame slot so
  // expressions like `1 - x` CSE across outputs. Pass false for the unshared
  // fallback (eq_group = slot) when a rebound frame splits an eq_group,
  // capping each stage at two compiled versions.
  [[nodiscard]] static std::optional<Bound> Merge(
      std::span<const Bound* const> items, bool share_equal_literals = true);
  std::vector<Item> items;
  // Residual TileBuiltinRegistry-supported calls (outside LambScalar::
  // BuiltinResult) emitted as StageProgram::OpKind::kCallTile ops.
  std::vector<LambTileCall> tile_calls{};
  // A shared DAG has one item. Each explicit root targets a separate
  // logical output, interleaved with any direct passthrough columns.
  std::vector<size_t> result_slots;
  [[nodiscard]] size_t OutputCount() const {
    return result_slots.empty() ? items.size() : result_slots.size();
  }
  [[nodiscard]] size_t OutputSlot(size_t i) const {
    return result_slots.empty() ? items[i].output : result_slots[i];
  }
  // Stage-level domain/op/barrier IR built for this map (or fused filter+map
  // when StageProgram contains a kFilter op).
  StageProgram stage_program{};
  [[nodiscard]] bool HasFusedFilter() const noexcept {
    for (const auto& op : stage_program.ops)
      if (op.kind == StageProgram::OpKind::kFilter) return true;
    return false;
  }
  [[nodiscard]] StageProgram BuildStageProgram(
      const Item* filter = nullptr,
      std::span<const StageProgram::Passthrough> passthrough = {}) const;
  // The guard and the bound call are the two operands of output zero.
  // The active mask belongs to the call site, never to the shared region.
  std::optional<BinaryOperation> masked_call{};
  static std::optional<BinaryOperation> MatchCall(const Expression& expression,
                                                  const Schema& schema);
  // No output slot means a filter root, evaluated under Value::Truthy.
  static std::optional<Item> Match(std::optional<size_t> output,
                                   const Expression& expression,
                                   const Schema& schema,
                                   LambLiteralFrame* bound = nullptr);
  // Matches a residual FunctionCallExpression supported by TileBuiltinRegistry
  // whose arguments map directly to TileColView inputs (or a constant
  // IntervalExpression folded into TileBuiltinSpec).
  static std::optional<LambTileCall> MatchTileCall(std::optional<size_t> output,
                                                   const Expression& expression,
                                                   const Schema& schema);
};

// Appends one DecimalInput per input slot (stage.program.num_inputs) from the
// declared schema types (kNone when unused, unspecified, non-NUMERIC, or
// BIGNUMERIC). Returns true if any appended slot uses a packed layout.
inline bool AppendDeclaredStageDecimals(
    const Schema& schema, const LambProjectionStage::Item& stage,
    std::vector<LambScalar::DecimalInput>& out) {
  const size_t base = out.size();
  out.resize(base + stage.program.num_inputs);
  bool packed = false;
  for (const auto& inst : stage.program.code) {
    if (inst.kind != LambScalar::Kind::kInput ||
        inst.lhs >= stage.program.num_inputs)
      continue;
    if (inst.type == ValueType::kNumeric && inst.lhs < stage.inputs.size() &&
        stage.inputs[inst.lhs] < schema.ColumnCount()) {
      uint8_t scale = kUnspecifiedDecimalScale;
      const DecimalLayout dl = DeclaredDecimalLayout(
          schema.GetColumn(stage.inputs[inst.lhs]), &scale);
      if (dl != DecimalLayout::kNone && scale <= Numeric128::kMaxNumericScale) {
        out[base + inst.lhs] = {dl, scale};
        packed = true;
      }
    }
  }
  return packed;
}

// Integer-slot layout check replacing DataChunk::HasLayout / HasNamedLayout
// inside TileView pipelines (no per-batch column-name lookup).
[[nodiscard]] inline bool TileHasLayout(const TileView& tile,
                                        const Schema& schema) noexcept {
  if (tile.ColumnCount() != schema.ColumnCount()) {
    return false;
  }
  for (size_t i = 0; i < tile.ColumnCount(); ++i) {
    const TileColumnView& col = tile.Col(i);
    if (col.is_heterogeneous || col.is_json) {
      return false;
    }
    if (col.logical_type != ValueType::kNull &&
        col.logical_type != schema.GetColumn(i).Type()) {
      return false;
    }
  }
  return true;
}

// TileView counterpart of AppendChunkStageDecimals.
inline bool AppendTileStageDecimals(const TileView& input,
                                    const LambProjectionStage::Item& stage,
                                    std::vector<LambScalar::DecimalInput>& out,
                                    bool* has_packed = nullptr) {
  const size_t base = out.size();
  out.resize(base + stage.program.num_inputs);
  bool packed = false;
  for (const auto& inst : stage.program.code) {
    if (inst.kind != LambScalar::Kind::kInput) continue;
    if (inst.lhs >= stage.program.num_inputs) {
      out.resize(base);
      return false;
    }
    if (inst.type == ValueType::kNumeric) {
      if (inst.lhs >= stage.inputs.size() ||
          stage.inputs[inst.lhs] >= input.ColumnCount()) {
        out.resize(base);
        return false;
      }
      const TileColumnView& col = input.Col(stage.inputs[inst.lhs]);
      if (col.logical_type == ValueType::kNumeric && !col.is_heterogeneous) {
        DecimalLayout dl = DecimalLayout::kNone;
        if (col.phys_type.kind == PhysTypeKind::kDec64) {
          dl = DecimalLayout::kDec64;
        } else if (col.phys_type.kind == PhysTypeKind::kDec128) {
          dl = DecimalLayout::kDec128;
        }
        if (dl != DecimalLayout::kNone) {
          const uint8_t scale = col.phys_type.scale;
          if (scale > Numeric128::kMaxNumericScale) {
            out.resize(base);
            return false;
          }
          out[base + inst.lhs] = {dl, scale};
          packed = true;
        }
      }
    }
  }
  if (has_packed && packed) *has_packed = true;
  return true;
}

// A comparison defines an ordered selection in the input's row domain.
// Its scalar operands have the same representation as a projection.
struct LambFilterStage {
  std::shared_ptr<const LambProjectionStage::Item> predicate;
  StageProgram stage_program{};
  [[nodiscard]] static std::optional<LambFilterStage> Match(
      const Expression& predicate, const Schema& input,
      LambLiteralFrame* literals = nullptr);
  bool operator==(const LambFilterStage& other) const {
    return stage_program == other.stage_program &&
           (predicate == other.predicate ||
            (predicate && other.predicate && *predicate == *other.predicate));
  }
};

struct StateBindings;
struct HighTopKHint;
// Import retains the original operands. Rebinding a stage after an edit
// must regenerate transitions and finalizers from these expressions.
struct LambReduceSpec {
  std::vector<NamedExpression> groups, outputs;
  Expression having;
  std::string explain;
  size_t group_domain{};  // A sizing hint before selective filters.
  bool ordered{}, stream_aggregate{}, case_insensitive{},
      planner_order_proven{};
};
struct LambReduction {
  std::shared_ptr<const LambReduceSpec> spec;
  size_t input_rows{};
  std::shared_ptr<const HighTopKHint> topk_hint;
  // State definitions in expression order. Finalizers reference their
  // transition by typed ID, including multiple reads of one transition.
  struct Transition {
    LambValue state;
    Expression aggregate;
  };
  std::vector<Transition> transitions{};
  // Sparse by transition ordinal, independent of shared accumulator IDs.
  std::vector<LambProjectionStage::Item> child_stages{};
  // Matching group definitions, sparse by group ordinal. Literal identity
  // is checked again in the execution frame, never assumed from shape.
  std::vector<LambProjectionStage::Item> key_stages{};
  std::shared_ptr<const StateBindings> bindings{};
  std::vector<NamedExpression> finalizers{};
  Expression final_filter{};
};

// Unary stages consume exactly one ordered row domain. Equal schemas and
// cardinalities do not make the results of two selections interchangeable.
struct LambStage {
  using Project = std::shared_ptr<const LambProjectionStage>;
  using Reduce = std::shared_ptr<const LambReduction>;
  HighRows domain;
  std::variant<LambFilterStage, Project, Reduce> attrs;
};

// Aggregate capabilities depend on both the modifiers and the bound input.
// Compact storage does not imply that a group may be discarded or that
// weighted input may replace ordered evaluation.
struct LambAggregateTraits {
  using Use = HighMultiplicity::Use;
  Use use{Use::kOrdered};
  std::optional<AggregationType> shared_transition;
  bool exact_input{}, group_elision{}, needs_count_bound{};

  [[nodiscard]] static bool Simple(const AggregateExpression& agg) {
    return !agg.Distinct() && !agg.HasWhereFilter() &&
           !agg.NeedsGroupContext() && !agg.HasInnerGroupBy() &&
           agg.GetPartialMode() == PartialAggMode::kNone;
  }
  // True for raw-input aggregates whose CompactState accumulation matches kNone
  // (kPartial SUM/AVG differ only by tracking count and serializing the partial
  // state blob on finalization).
  [[nodiscard]] static bool SimpleRawInput(const AggregateExpression& agg) {
    const auto mode = agg.GetPartialMode();
    return !agg.Distinct() && !agg.HasWhereFilter() && !agg.HasRowWeight() &&
           !agg.NeedsGroupContext() && !agg.HasInnerGroupBy() &&
           (mode == PartialAggMode::kNone ||
            (mode == PartialAggMode::kPartial &&
             (agg.GetType() == AggregationType::kSum ||
              agg.GetType() == AggregationType::kAvg)));
  }
  // True for SUM/AVG/COUNT with an explicit per-row integer weight expression
  // (emitted by one-sided scaled eager aggregation over inner equi-joins).
  [[nodiscard]] static bool IsWeightedRawInput(const AggregateExpression& agg) {
    return agg.HasRowWeight() && !agg.Distinct() && !agg.HasWhereFilter() &&
           !agg.NeedsGroupContext() && !agg.HasInnerGroupBy() &&
           agg.GetPartialMode() == PartialAggMode::kNone &&
           (agg.GetType() == AggregationType::kSum ||
            agg.GetType() == AggregationType::kAvg ||
            agg.GetType() == AggregationType::kCount);
  }
  // True for SUM/AVG kCombine or kFinal aggregates whose input is a serialized
  // kBytes partial-state blob produced by AggregateAccumulator / CompactState.
  [[nodiscard]] static bool IsPartialSumAvgInput(
      const AggregateExpression& agg) {
    const auto mode = agg.GetPartialMode();
    return !agg.Distinct() && !agg.HasWhereFilter() && !agg.HasRowWeight() &&
           !agg.NeedsGroupContext() && !agg.HasInnerGroupBy() &&
           (agg.GetType() == AggregationType::kSum ||
            agg.GetType() == AggregationType::kAvg) &&
           (mode == PartialAggMode::kCombine || mode == PartialAggMode::kFinal);
  }
  [[nodiscard]] static bool CompactKind(AggregationType kind) {
    using A = AggregationType;
    return kind == A::kCount || kind == A::kSum || kind == A::kAvg ||
           kind == A::kMin || kind == A::kMax || kind == A::kAnyValue;
  }
  [[nodiscard]] static bool CountStar(const AggregateExpression& agg);
  [[nodiscard]] static LambAggregateTraits Analyze(
      const AggregateExpression& agg, const Schema& input,
      std::optional<size_t> column);
};

// Transition identity is independent of finalization (e.g. SUM and AVG
// over the same signed INT64 or DOUBLE share the total and non-null count).
struct StateBindings {
  std::vector<size_t> states, updates;
  // Repeated inputs may be scaled only when the transition permits it.
  // Dynamic input types are checked again when the batch is bound.
  HighMultiplicity::Use use{HighMultiplicity::Use::kRuns};
  std::vector<bool> exact_input;
  void Define(const AggregateExpression* agg, const Schema& schema,
              std::optional<size_t> column);

  void Seal() { decltype(keys_){}.swap(keys_); }

 private:
  std::map<std::pair<size_t, AggregationType>, size_t> keys_;
};

// Per-slot observations, joined by union across all users. Every nonempty
// set still requires a physical column until a producer can supply a narrower
// representation. Last use is a property of the slot, not of individual bits.
struct LambColumnDemand {
  enum : uint8_t { kValue = 1, kNull = 2, kByteLength = 4, kExistence = 8 };
  static constexpr uint8_t kKnown = kValue | kNull | kByteLength | kExistence;
  [[nodiscard]] static size_t Count(std::span<const uint8_t> columns) {
    return columns.size() - static_cast<size_t>(std::ranges::count(columns, 0));
  }
};

struct HighInput {
  size_t producer;
  [[nodiscard]] HighRows Rows() const { return {producer}; }
  [[nodiscard]] HighMultiplicity Multiplicity(
      HighMultiplicity::Use use = HighMultiplicity::Use::kOrdered) const {
    return {producer, use};
  }
  std::vector<uint8_t> required;
  // Ordered key operands in the producer's logical schema, including repeats.
  std::vector<slot_t> keys{};
  size_t result{};
  [[nodiscard]] LambValue ValueRef() const { return {producer, result}; }
};

struct OocSharedCteState;
struct CosineRangeFilter;
struct HighRankingLimit {
  size_t slot, limit;
  bool from_consumer{false};
  // `input_schema` types the MIN/MAX arguments, whose accumulators reject some
  // domains; without it only literals are provable.
  [[nodiscard]] static bool Supports(std::span<const NamedExpression> outputs,
                                     size_t slot, size_t limit = 0,
                                     const Schema* input_schema = nullptr);
};
struct LambWindow {
  struct Spec {
    std::vector<NamedExpression> outputs;
    size_t budget{};
    bool spill_capable{};
  };
  std::shared_ptr<const Spec> spec;
  std::optional<HighRankingLimit> ranking_limit;
  bool ordered{}, partition_ordered{};
};
struct HighTopKHint {
  struct Key {
    size_t agg_output_slot{};
    bool ascending{true}, nulls_first{true};
    Collation collation{Collation::kNone};
  };
  std::vector<Key> keys;
  size_t keep_count{};
};
struct HighScan;
struct HighJoin;
struct HighFreeJoin;
struct LambApply;
struct HighSource;
struct RecursiveTerms;
struct LambLoop;
// A delta reads the named loop's previous iteration, never its current output.
struct LambFeedback {
  size_t loop;
};
class SelectStatement;
class TransactionContext;
struct HighRegionScope;
struct HighRegion {
  enum class Kind { kSubquery, kAnchor, kStep };
  Kind kind;
  std::shared_ptr<const SelectStatement> statement;
  size_t caller{}, begin{}, root{}, capture_base{};
  size_t requested_dop{1};
  Schema outer;
  std::string work_table;
  std::vector<slot_t> captures;
  bool cacheable{};
  Status error{Status::kSuccess};
};
struct LambCardinality {
  enum class Basis : uint8_t { kUnknown, kStatistics, kDerived, kExact };
  Basis basis{Basis::kUnknown};
  std::optional<size_t> rows, upper_bound, access_rows;
  // Output contains at most the rows of this scan. Its count is valid only
  // after the storage visibility guard succeeds in the current transaction.
  std::optional<HighRows> snapshot_source;
  bool operator==(const LambCardinality&) const = default;
  [[nodiscard]] bool KnownEmpty() const { return upper_bound == 0; }
  [[nodiscard]] std::optional<Proven<size_t>> ProvenUpperBound()
      const noexcept {
    if (!upper_bound) return std::nullopt;
    return Proven<size_t>(*upper_bound);
  }
  [[nodiscard]] std::optional<Estimate<size_t>> EstimatedRows() const noexcept {
    if (!rows) return std::nullopt;
    return Estimate<size_t>(*rows);
  }
  [[nodiscard]] size_t WorkRows() const;
  [[nodiscard]] size_t RequestedDop(size_t minimum = size_t{64} << 10) const;
};

// Only a fresh, single-statement import may specialize parameter values or
// apply destructive binding-local folds (R4a empty-branch folding, which still
// skips ParameterSlots so retained plans stay rebind-safe). Region bodies and
// standalone imports keep logical operators for replay and future edits.
enum class LambBinding { kReusable, kStatement };
class LambEditor;
struct LambDistinct {
  using Slots = std::vector<slot_t>;
  using Expressions = std::vector<Expression>;
  // DISTINCT ON is either a list of physical operands or expressions in
  // the declared input. An empty list means full-row DISTINCT.
  std::variant<Slots, Expressions> keys;
  bool ordered{};
  bool from_sort_distinct{};
  bool planner_order_proven{};

  [[nodiscard]] const Slots& KeySlots() const {
    static const Slots empty;
    if (const auto* p = std::get_if<Slots>(&keys)) return *p;
    return empty;
  }
  [[nodiscard]] const Expressions& Readers() const {
    static const Expressions empty;
    if (const auto* p = std::get_if<Expressions>(&keys)) return *p;
    return empty;
  }
};

struct LambOrdering {
  std::vector<HighOrderKey> keys;
  size_t offset{};
};
struct LambSet {
  std::vector<HighOrderKey> keys;
  SetOperationKind operation{SetOperationKind::kUnionAll};
};
struct LambTopN {
  // A derived bound is local to the current use graph. An absent original
  // limit denotes an unbounded ORDER BY.
  struct Demand {
    std::optional<size_t> original_limit;
  };
  std::vector<HighOrderKey> keys;
  size_t limit{}, offset{};
  bool with_ties{};
  std::optional<Demand> demand{};
};
struct LambIncrementalSort {
  std::vector<HighOrderKey> keys, suffix;
  bool planner_prefix_proven{};
};
// A missing bound preserves all remaining rows. LIMIT 0 emits none.
struct LambSlice {
  std::optional<size_t> limit;
  size_t offset{};
  [[nodiscard]] size_t Apply(size_t rows) const {
    rows -= std::min(rows, offset);
    return limit ? std::min(rows, *limit) : rows;
  }
};
struct LambMinMax {
  size_t value_slot{};
};

// Exactly one operation payload. A scan, a command and a bound stage
// cannot coexist on an instruction, including in a copied execution frame.
using LambAttrs = std::variant<
    std::monostate, HighCommand, std::shared_ptr<const HighScan>,
    std::shared_ptr<const HighJoin>, std::shared_ptr<const HighFreeJoin>,
    std::shared_ptr<const LambApply>, std::shared_ptr<const HighSource>,
    std::shared_ptr<const OocSharedCteState>,
    std::shared_ptr<const std::vector<Row>>,
    std::shared_ptr<const LambReduceSpec>, LambStage,
    std::shared_ptr<const LambLoop>, LambFeedback, LambOrdering, LambWindow,
    LambDistinct, LambSet, LambTopN, LambIncrementalSort, LambSlice,
    LambMinMax>;

// Scope of the proof that an upstream filter may suppress evaluation.
// A group proof never permits dropping individual members of a retained group.
struct LambEvaluation {
  enum class Scope : uint8_t { kRow, kWholeGroup };
  Scope scope{Scope::kRow};
  bool may_raise{}, volatile_call{}, unknown{}, needs_count_bound{};

  [[nodiscard]] bool CanDiscard(Scope unit,
                                std::optional<uint64_t> upper = {}) const {
    if (needs_count_bound && (!upper || *upper > INT64_MAX)) return false;
    return !may_raise && !volatile_call && !unknown &&
           (scope == Scope::kRow || unit == Scope::kWholeGroup);
  }
  [[nodiscard]] EffectFlags ToEffectFlags(
      Scope unit = Scope::kRow,
      std::optional<uint64_t> upper = {}) const noexcept {
    if (!CanDiscard(unit, upper)) return EffectFlags::Conservative();
    if (scope == Scope::kWholeGroup || needs_count_bound) {
      EffectFlags flags;
      flags.can_drop = true;
      return flags;
    }
    return EffectFlags::Pure();
  }
  [[nodiscard]] static LambEvaluation Scalar(const Expression& expr,
                                             const Schema& input);
};

struct LambOp {
  std::vector<HighRegion> regions;
  // Recomputed after each binding. Regions and activation-local substitutions
  // must be checked by HighProgram::Effects before using this proof.
  LambEvaluation bound_effects{.unknown = true};

  HighOp op{HighOp::kInvalid};
  LambAttrs attrs;
  Schema schema;
  uint64_t resource_id{}, shared_cte{};
  // Exact row count at publication, not an estimate.
  size_t input_rows{};
  // Zero in these legacy planner counters means unknown. Only the
  // cardinality analysis may turn it into a proof of emptiness.
  size_t planned_rows{}, access_rows{};
  LambOrigin origin{};
  // Revalidate R3 against the new inputs when importing a bound program.
  struct FilterReduction {
    Expression original, residual;
    bool contradiction{};
  };
  std::shared_ptr<const FilterReduction> reduced_filter;
  std::shared_ptr<const CosineRangeFilter> vector_range;
  size_t working_set_bytes{};
  std::vector<NamedExpression> columns;
  std::vector<LambOrderKey> provided_order;
  std::optional<LambPartitionChain> partition_chain{};
  // Optional `<op>:<reason>` recorded when ImportHigh or AnalyzeOrder
  // downgrades a planner-selected physical operator (emitted in Explain()).
  std::string downgrade;
  Expression predicate;
  bool predicate_enforced{};
  // R4 is local to this binding. Keep the logical operator for future edits.
  bool singleton_identity{};
  // Reasons belong to a single analysis revision, never to execution.
  enum class PrefixStop : uint8_t {
    kNone,
    kShared,
    kRegion,
    kZero,
    kOverflow,
    kNoKeys,
    kTies,
    kAlreadyBounded,
    kWidth,
    kResidual,
    kUnsafeMap,
    kBarrier
  };
  PrefixStop prefix_stop{};
  bool unproven_conjunct{};
  std::string label;
  std::vector<HighInput> inputs;
  std::vector<uint8_t> live;
  // Total ordinal mapping when the node only renames/reorders input values.
  std::vector<size_t> projection;

  [[nodiscard]] const LambDistinct* Distinct() const {
    return std::get_if<LambDistinct>(&attrs);
  }
  [[nodiscard]] LambDistinct* Distinct() {
    return std::get_if<LambDistinct>(&attrs);
  }
  [[nodiscard]] const LambWindow* Window() const {
    return std::get_if<LambWindow>(&attrs);
  }
  [[nodiscard]] LambWindow* Window() { return std::get_if<LambWindow>(&attrs); }

 private:
  static auto MainKeys(auto& node) {
    if (auto* set = std::get_if<LambSet>(&node.attrs)) return &set->keys;
    if (auto* top = std::get_if<LambTopN>(&node.attrs)) return &top->keys;
    if (auto* inc = std::get_if<LambIncrementalSort>(&node.attrs))
      return &inc->keys;
    auto* order = node.Ordering();
    return order ? &order->keys : nullptr;
  }

 public:
  [[nodiscard]] const LambOrdering* Ordering() const {
    return std::get_if<LambOrdering>(&attrs);
  }
  [[nodiscard]] LambOrdering* Ordering() {
    return std::get_if<LambOrdering>(&attrs);
  }
  [[nodiscard]] const LambSet* Set() const {
    return std::get_if<LambSet>(&attrs);
  }
  [[nodiscard]] const LambTopN* TopN() const {
    return std::get_if<LambTopN>(&attrs);
  }
  // Conservative bound: a peer group can extend past a WITH TIES limit.
  [[nodiscard]] LambSlice Bounds() const {
    if (const auto* slice = std::get_if<LambSlice>(&attrs)) return *slice;
    if (const auto* top = TopN())
      return {top->with_ties ? std::nullopt : std::optional(top->limit),
              top->offset};
    if (const auto* order = Ordering()) return {std::nullopt, order->offset};
    return {};
  }
  [[nodiscard]] size_t OrderKeyCapacity() const {
    const auto* keys = MainKeys(*this);
    const auto* inc = std::get_if<LambIncrementalSort>(&attrs);
    return (keys ? keys->capacity() : 0) + (inc ? inc->suffix.capacity() : 0);
  }
  [[nodiscard]] std::span<const HighOrderKey> OrderKeys() const {
    if (const auto* keys = MainKeys(*this)) return *keys;
    return {};
  }
  [[nodiscard]] std::span<const HighOrderKey> SuffixKeys() const {
    if (const auto* order = std::get_if<LambIncrementalSort>(&attrs))
      return order->suffix;
    return {};
  }
  template <class F>
  void VisitOrderKeys(F visit) {
    if (auto* keys = MainKeys(*this))
      for (auto& key : *keys) visit(key);
    if (auto* order = std::get_if<LambIncrementalSort>(&attrs))
      for (auto& key : order->suffix) visit(key);
  }

  [[nodiscard]] const HighCommand* Command() const {
    return std::get_if<HighCommand>(&attrs);
  }
  [[nodiscard]] const LambStage* Stage() const {
    return std::get_if<LambStage>(&attrs);
  }
  [[nodiscard]] LambStage* Stage() { return std::get_if<LambStage>(&attrs); }
  [[nodiscard]] const auto& Scan() const { return Get<HighScan>(); }
  [[nodiscard]] const auto& Join() const { return Get<HighJoin>(); }
  [[nodiscard]] const auto& FreeJoin() const { return Get<HighFreeJoin>(); }
  [[nodiscard]] const auto& Apply() const { return Get<LambApply>(); }
  [[nodiscard]] const auto& Source() const { return Get<HighSource>(); }
  [[nodiscard]] const auto& Loop() const { return Get<LambLoop>(); }
  [[nodiscard]] const LambFeedback* Feedback() const {
    return std::get_if<LambFeedback>(&attrs);
  }
  [[nodiscard]] const auto& Published() const {
    return Get<OocSharedCteState>();
  }
  [[nodiscard]] const auto& Values() const { return Get<std::vector<Row>>(); }

  [[nodiscard]] LambStage::Reduce Reduction() const {
    if (auto* stage = Stage()) {
      if (auto* attr = std::get_if<LambStage::Reduce>(&stage->attrs))
        return *attr;
    }
    return {};
  }
  [[nodiscard]] std::shared_ptr<const LambReduceSpec> ReduceSpec() const {
    if (auto r = Reduction()) return r->spec;
    return Get<LambReduceSpec>();
  }
  [[nodiscard]] bool ContainsParameterSlots() const;
  // A sealed relation is distinct from a mutable hash or aggregate state.
  [[nodiscard]] bool HasReadyInput() const;
  [[nodiscard]] std::optional<HighRepeat> Repeat() const;
  [[nodiscard]] bool HasHashBuild() const;
  // Direct hash-build filter. RPT transfers and semi reduction are separate.
  [[nodiscard]] bool HasProbeFilter() const;
  [[nodiscard]] LambEvaluation Evaluation(const Schema& input) const;
  [[nodiscard]] std::optional<BinaryOperation> MatchMaskedCall(
      const Schema& input) const;

  [[nodiscard]] std::optional<LambFilterStage> FilterStage() const {
    if (auto* stage = Stage()) {
      if (auto* attr = std::get_if<LambFilterStage>(&stage->attrs))
        return *attr;
    }
    return std::nullopt;
  }
  [[nodiscard]] bool RetainMapOutput(size_t slot, const Schema& input) const;
  [[nodiscard]] LambStage::Project RebindProjection(
      std::span<const NamedExpression> retained, const Schema& input) const;
  [[nodiscard]] LambStage::Project ProjectionStage() const {
    if (auto* stage = Stage()) {
      if (auto* attr = std::get_if<LambStage::Project>(&stage->attrs))
        return *attr;
    }
    return {};
  }

  // One completion covers all updates, including a key-only reduction.
  [[nodiscard]] std::optional<size_t> CompletionIndex() const {
    if (singleton_identity) return {};
    if (HasHashBuild()) return LambHashBuild{0}.Done().result;
    if (op == HighOp::kReduce) {
      if (auto r = Reduction(); r && r->bindings)
        return r->bindings->updates.size() + 1;
    }
    if (op == HighOp::kOrder || op == HighOp::kTopN ||
        op == HighOp::kDistinct || op == HighOp::kWindow)
      return 1;
    return {};
  }

  [[nodiscard]] std::optional<LambValue> Completion(size_t producer) const {
    if (auto index = CompletionIndex()) return LambValue{producer, *index};
    return {};
  }

  [[nodiscard]] std::optional<LambType> ResultType(size_t index) const {
    if (index == 0) return LambType::kRelation;
    if (index == 1 && op == HighOp::kPublishedInput && HasReadyInput())
      return LambType::kReady;
    if (op == HighOp::kMap && index <= columns.size()) {
      auto map = ProjectionStage();
      if (!map) return std::nullopt;
      if (map->masked_call && index == 1) return LambType::kVec;
      for (size_t i = 0; i < map->OutputCount(); ++i)
        if (map->OutputSlot(i) == index - 1) return LambType::kVec;
    }
    if (index == 1 && op == HighOp::kFilter && FilterStage())
      return LambType::kSel;
    if (auto done = CompletionIndex()) {
      if (index == *done) return LambType::kDone;
      if (index == *done + 1) return LambType::kReady;
      if (index < *done) return LambType::kState;
    }
    return std::nullopt;
  }

 private:
  template <class T>
  [[nodiscard]] const std::shared_ptr<const T>& Get() const {
    using Ptr = std::shared_ptr<const T>;
    if (const auto* ptr = std::get_if<Ptr>(&attrs)) return *ptr;
    static const Ptr absent;
    return absent;
  }
};

// The caller keeps the publication's grant and spill store alive for all
// readers.
[[nodiscard]] StatusOr<LambOp> MakePublishedInput(
    std::string label, std::shared_ptr<const OocSharedCteState> state);

class HighProgram {
 public:
  using Mask = std::vector<uint8_t>;
  using Input = HighInput;
  using Region = HighRegion;
  using RegionBinder = std::function<StatusOr<std::shared_ptr<HighProgram>>(
      TransactionContext&, const SelectStatement&, HighRegion&, const Schema&,
      HighRegionScope&)>;
  // Append bound unary instructions before running backward data flow.
  // These instructions have no corresponding optimizer node.
  using Tail = std::vector<LambOp>;
  explicit HighProgram(std::vector<LambOp> instructions);
  [[nodiscard]] std::span<const LambOp> Instructions() const { return nodes_; }
  [[nodiscard]] LambEvaluation Effects(size_t id) const;
  [[nodiscard]] LambEvaluation Effects(size_t id, const LambOp& instance,
                                       const Schema& input) const;
  [[nodiscard]] const LambCardinality& Cardinality(size_t id) const {
    return cardinality_.at(id);
  }
  [[nodiscard]] bool Valid() const { return status_.ok(); }
  [[nodiscard]] const Status& GetStatus() const { return status_; }
  [[nodiscard]] const Input& Output() const { return output_; }
  [[nodiscard]] std::string Explain() const;
  // Called only before publishing a program that can be rebound.
  void DiscardStatementHints();
  [[nodiscard]] StatusOr<std::shared_ptr<const SelectStatement>>
  BindCommandInput(TransactionContext& ctx, const SelectStatement& stmt,
                   const Schema& outer, const RegionBinder& binder);
  void BindRegions(TransactionContext& ctx, const RegionBinder& binder,
                   const Schema* outer_alias = nullptr,
                   size_t capture_base = 0);

 private:
  [[nodiscard]] Status AppendRegion(size_t caller, Region region,
                                    HighProgram body);
  [[nodiscard]] Status BuildRegions(TransactionContext&, const RegionBinder&,
                                    const Schema*, size_t);
  friend class LambEditor;
  HighProgram() = default;
  void RunLambPipeline(LambEditor&& edit);
  struct PassStats {
    size_t revision{}, rewritten_filters{}, bounded_sorts{}, uses{},
        live_slots{}, reanalyzed{}, removed_identity_maps{}, folded_empty{},
        elided_const_cols{}, disjunctive_masks{}, unique_adjacent{},
        stage_opt_regions{}, stage_opt_fused_spans{}, stage_opt_fanout_groups{},
        stage_opt_fanout_branches{}, stage_opt_unchecked{},
        stage_opt_in_range{}, partition_chains{};
  } passes_;
  void BindInstructions();
  void AnalyzeLiveness();
  void BindScalarStages(const LambEditor* edit);
  void AnalyzeOrder();
  void BindBlockingStages();
  void BindPartitionChains();
  void PlanConsumerHints(const LambEditor& edit);
  void Propagate(LambOp& node);
  Status BindOperands(LambOp& node);
  Status status_{Status::kSuccess};
  Input output_{};
  std::vector<LambOp> nodes_;
  std::vector<LambCardinality> cardinality_;
  size_t region_count_{1};
};

// An edit owns a single imported region. NodeIds stay stable across inserts,
// erases, and rewrites until Compact() or Finish(). Publish only through
// HighProgram, which compacts when needed, rebinds derived operands, and
// verifies the result.
class LambEditor {
 public:
  using NodeId = size_t;
  static constexpr size_t kInvalidSlot = static_cast<size_t>(-1);
  struct Use {
    size_t user, operand;
    auto operator<=>(const Use&) const = default;
  };
  // Input distributions are needed only while refining imported selections.
  using FilterInputs = std::map<size_t, TableStatistics>;
  using UserSlotRewriter =
      std::function<Status(size_t user, std::span<const size_t> old_to_new)>;

  explicit LambEditor(HighProgram::Tail code, FilterInputs filters = {},
                      LambBinding binding = LambBinding::kReusable);
  [[nodiscard]] const Status& GetStatus() const { return status_; }
  [[nodiscard]] size_t Revision() const { return revision_; }
  [[nodiscard]] bool IsAlive(NodeId id) const noexcept {
    return id < alive_.size() && alive_[id] != 0;
  }
  [[nodiscard]] NodeId Root() const noexcept { return root_; }
  [[nodiscard]] size_t ArenaSize() const noexcept { return nodes_.size(); }
  [[nodiscard]] const LambOp& Node(NodeId id) const { return nodes_.at(id); }
  [[nodiscard]] std::span<const Use> Users(size_t producer) const {
    return users_.at(producer);
  }
  [[nodiscard]] std::span<const LambCardinality> Cardinalities();
  [[nodiscard]] bool IsDemandStale(NodeId id) const noexcept {
    return id < analyses_.demand_stale.size() && analyses_.demand_stale[id];
  }
  [[nodiscard]] StatusOr<NodeId> Insert(LambOp op);
  // Inserts a unary node on `use`. `unary.inputs` may be empty (wired to the
  // edge's producer) or contain one edge matching the current producer.
  [[nodiscard]] StatusOr<NodeId> InsertOnEdge(Use use, LambOp unary);
  [[nodiscard]] Status Erase(NodeId id);
  [[nodiscard]] Status ReplaceOperand(Use use, size_t producer);
  [[nodiscard]] Status ReplaceAllUsesWith(NodeId from, NodeId to);
  // Transactionally narrows `id`'s output schema to the duplicate-free
  // `kept_slots` subset and remaps direct consumers' slot references.
  // `rewrite_user` (optional) runs once per unique direct consumer in old-slot
  // coordinates before automatic remapping of its remaining slot references to
  // `id`, and may recursively call NarrowSchema(user, ...). Any failure rolls
  // back the entire outermost NarrowSchema call without bumping Revision().
  [[nodiscard]] Status NarrowSchema(NodeId id,
                                    std::span<const size_t> kept_slots,
                                    const UserSlotRewriter& rewrite_user = {});
  // Topologically repacks alive nodes reachable from Root() (preserving
  // original relative order where possible) and renumbers all node-index
  // references. Invoked automatically by Finish() after structural edits.
  [[nodiscard]] Status Compact();
  [[nodiscard]] HighProgram Finish() &&;

 private:
  friend class HighProgram;
  struct FilterEdit {
    size_t id;
    Expression predicate;
    bool contradiction{};
  };
  struct SortEdit {
    size_t id, limit;
  };
  struct ShrinkPlan {
    size_t revision;
    std::vector<FilterEdit> redundant;
    std::vector<SortEdit> sorts;
  };
  // Facts are local to the editor. Forward bits propagate in topological order
  // from producers to users (kSchema clears LambStage on the node and its
  // direct users without propagating kSchema itself); kDemand propagates
  // backward from users to producers.
  struct Impact {
    enum : uint8_t {
      kNone = 0,
      kRows = 1U << 0,
      kFilterInput = 1U << 1,
      kDistribution = 1U << 2,
      kOrder = 1U << 3,
      kSchema = 1U << 4,
      kEffects = 1U << 5,
      kDemand = 1U << 6,
    };
    static constexpr uint8_t kForward =
        kRows | kFilterInput | kDistribution | kOrder | kEffects;
  };
  struct LambAnalyses {
    std::optional<std::vector<LambCardinality>> cardinality;
    FilterInputs refreshed;
    std::vector<bool> stale;
    std::vector<bool> demand_stale;
    size_t reanalyzed{};
  } analyses_;
  struct NarrowUndo {
    std::vector<std::pair<NodeId, LambOp>> saved;
    std::vector<uint8_t> seen;
    std::vector<uint8_t> changed;
    Status error{Status::kSuccess};
  };
  [[nodiscard]] bool DependsOn(NodeId node, NodeId ancestor) const;
  [[nodiscard]] std::vector<NodeId> TopoOrder() const;
  [[nodiscard]] StatusOr<NodeId> AppendValidated(LambOp op);
  [[nodiscard]] Status ReplaceAllUsesWithImpl(NodeId from, NodeId to,
                                              bool preserve_distribution);
  [[nodiscard]] Status EraseDeadSubtree(NodeId start);
  [[nodiscard]] StatusOr<size_t> EliminateIdentityMaps();
  [[nodiscard]] StatusOr<size_t> FoldEmptyBranches();
  [[nodiscard]] StatusOr<size_t> ElideConstantColumns();
  [[nodiscard]] StatusOr<size_t> ApplyDisjunctiveBranchMasks();
  void Changed(std::vector<uint8_t> changed);
  void AnalyzeSortDemand(ShrinkPlan& plan);
  void AnalyzeFilters(ShrinkPlan& plan);
  [[nodiscard]] Status ApplyShrink(ShrinkPlan plan);
  HighProgram::Tail nodes_;
  std::vector<uint8_t> alive_;
  NodeId root_{kInvalidSlot};
  size_t next_origin_{};
  bool needs_compact_{false};
  FilterInputs filter_inputs_;
  LambBinding binding_;
  Status status_;
  size_t revision_{};
  std::vector<std::vector<Use>> users_;
  NarrowUndo* active_narrow_{nullptr};
};

// Before binding only the original instructions are in scope. After binding,
// output identifies the main root, followed by zero or more lexical regions.
[[nodiscard]] Status VerifyLamb(std::span<const LambOp> code,
                                const HighInput& output);

bool SortedSetOpLowerable(const LambOp& node, std::span<const LambOp> code);

// Only the binder owns lexical CTE plans. Child scopes expire before lowering.
struct HighRegionScope {
  HighProgram::RegionBinder bind;
};

// Transfer filters may read an independent input program or reuse a build.
// All resource IDs are values. No optimizer tree is kept alive by a transfer.
struct HighTransfer {
  std::optional<size_t> input;
  uint64_t source{}, target{}, build{};
  bool build_left{}, backward{}, full_reducer{};
  std::vector<slot_t> src_key_slots, dst_key_slots;
  std::vector<ValueType> key_types;
};
struct HighMemory {
  LambCardinality input;
  size_t working_set{}, stream{}, minimum{size_t{64} << 10};
  bool force_blocking{}, scalar_stream{};
};
struct HighQuery {
  HighProgram program;
  std::vector<HighTransfer> transfers;
  HighMemory memory;
  [[nodiscard]] bool CanRetain() const;
  [[nodiscard]] size_t EstimatedBytes() const noexcept;
};

}  // namespace tinylamb
#endif
