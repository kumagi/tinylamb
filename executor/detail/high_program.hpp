/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_HIGH_PROGRAM_HPP
#define TINYLAMB_EXECUTOR_DETAIL_HIGH_PROGRAM_HPP

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "common/constants.hpp"
#include "common/join_kind.hpp"
#include "common/set_operation.hpp"
#include "expression/named_expression.hpp"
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
  kIndexSkipScan,
  kBitmapScan,
  kMultiIndexCoveringScan,
  kMinMaxIndex,
  kValues,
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
  kZigZagJoin,
  kLateMaterializationJoin,
  kSet,
  kSample,
  kUnnest,
  kApply,
  kRecursiveCte
};
struct HighOrderKey {
  Expression expression;
  bool ascending;
  std::optional<bool> nulls_first;
  Collation collation;
  std::optional<size_t> column_slot{};
};

struct HighInput {
  size_t producer;
  std::vector<uint8_t> required;
  // Last logical consumer of each producer slot in postorder. Runtime
  // release still waits for all concurrent consumers of a shared producer.
  std::vector<uint8_t> last_use;
  // Ordered key operands in the producer's logical schema, including repeats.
  std::vector<slot_t> keys{};
};

struct HighScan;
struct HighJoin;
struct HighSource;
struct RecursiveTerms;
class SelectStatement;
class TransactionContext;
struct HighRegionScope;
struct HighRegion {
  enum class Kind { kSubquery, kAnchor, kStep };
  Kind kind;
  std::shared_ptr<const SelectStatement> statement;
  size_t caller{}, begin{}, root{}, capture_base{};
  Schema outer;
  std::string work_table;
  std::vector<slot_t> captures;
  bool cacheable{};
  // Captures are logical slots of the caller, remapped when the input is
  // compacted.
  [[nodiscard]] std::optional<size_t> PhysicalSlot(size_t i,
                                                   const Schema& schema) const;
  Status error{Status::kSuccess};
};
class HighProgram {
 public:
  using Mask = std::vector<uint8_t>;
  using Input = HighInput;
  using Region = HighRegion;
  using RegionBinder = std::function<StatusOr<std::shared_ptr<HighProgram>>(
      TransactionContext&, const SelectStatement&, HighRegion&, const Schema&,
      HighRegionScope&)>;
  struct Node {
    std::vector<Region> regions;
    std::shared_ptr<const RecursiveTerms> recursion;
    // A delta reads the previous iteration, never the current output.
    std::optional<size_t> feedback;

    HighOp op{HighOp::kInvalid};
    std::optional<HighCommand> command;
    Schema schema;
    uint64_t resource_id{}, shared_cte{};
    std::shared_ptr<const HighScan> scan;
    std::shared_ptr<const HighJoin> join;
    std::shared_ptr<const HighSource> source;
    bool case_insensitive{}, partition_ordered{}, spill_capable{};
    size_t budget{};
    // Group domain before selective filters and rows entering the reduction.
    // Used only for sizing, never to exclude keys or rows.
    size_t group_domain{}, input_rows{};
    size_t working_set_bytes{};
    std::string explain;
    std::vector<NamedExpression> columns, groups;
    std::vector<HighOrderKey> order, suffix;
    Expression predicate;
    std::vector<Expression> readers;
    std::vector<ColumnName> left_keys, right_keys;
    JoinKind join_kind{JoinKind::kInner};
    std::vector<slot_t> key_slots;
    size_t limit{}, offset{};
    bool has_limit{}, ordered{}, stream_aggregate{};
    bool with_ties{}, predicate_enforced{};
    SetOperationKind set_operation{SetOperationKind::kUnionAll};
    std::shared_ptr<const std::vector<Row>> rows;
    std::string label;
    std::vector<Input> inputs;
    Mask live;
    // Total ordinal mapping when the node only renames/reorders input values.
    std::vector<size_t> projection;
  };

  // Append bound unary instructions before running backward data flow.
  // These instructions have no corresponding optimizer node.
  using Tail = std::vector<Node>;
  explicit HighProgram(std::vector<Node> instructions);
  [[nodiscard]] std::span<const Node> Instructions() const { return nodes_; }
  [[nodiscard]] bool Valid() const { return status_.ok(); }
  [[nodiscard]] const Status& GetStatus() const { return status_; }
  [[nodiscard]] const Input& Output() const { return output_; }
  [[nodiscard]] std::string Explain() const;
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
  void AnalyzeLiveness();
  void Propagate(Node& node);
  Status BindOperands(Node& node);
  Status status_{Status::kSuccess};
  Input output_{};
  std::vector<Node> nodes_;
};

// Only the binder owns lexical CTE plans. Child scopes expire before lowering.
struct HighRegionScope {
  HighProgram::RegionBinder bind;
};

// Transfer filters may read an independent input program or reuse a build.
// All resource IDs are values. No optimizer tree is kept alive by a transfer.
struct HighTransfer {
  std::optional<HighProgram> input;
  uint64_t source{}, target{}, build{};
  bool build_left{}, backward{};
  std::vector<slot_t> src_key_slots, dst_key_slots;
  std::vector<ValueType> key_types;
};
struct HighMemory {
  size_t working_set{}, stream{}, extra{}, minimum{size_t{64} << 10};
  bool known_empty{}, force_blocking{};
};
struct HighQuery {
  HighProgram program;
  std::vector<HighTransfer> transfers;
  HighMemory memory;
};

}  // namespace tinylamb
#endif
