/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_PIPELINE_PIPELINE_OPS_HPP
#define TINYLAMB_EXECUTOR_DETAIL_PIPELINE_PIPELINE_OPS_HPP

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "executor/detail/ooc/spillable_store.hpp"
#include "executor/detail/pipeline/pipeline_ir.hpp"
#include "executor/distinct.hpp"
#include "executor/projection.hpp"
#include "executor/selection.hpp"
#include "expression/bytecode.hpp"
#include "expression/expression.hpp"
#include "expression/jit.hpp"
#include "expression/named_expression.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"

namespace tinylamb {

class EmptyPipelineSource final : public PipelineSource {
 public:
  StatusOr<bool> NextBatch(PipelineContext* ctx, DataChunk* out,
                           size_t max_rows) override {
    (void)ctx;
    (void)max_rows;
    out->Reset();
    return false;
  }
  [[nodiscard]] std::string Describe() const override { return "Empty"; }
};

class ChunkVectorSource final : public PipelineSource {
 public:
  explicit ChunkVectorSource(std::vector<DataChunk> chunks,
                             std::string label = "ChunkVector")
      : chunks_(std::move(chunks)), label_(std::move(label)) {}

  StatusOr<bool> NextBatch(PipelineContext* ctx, DataChunk* out,
                           size_t max_rows) override;
  [[nodiscard]] std::string Describe() const override { return label_; }

 private:
  std::vector<DataChunk> chunks_;
  size_t idx_{0};
  size_t row_in_chunk_{0};
  std::string label_;
};

class RowVectorSource final : public PipelineSource {
 public:
  explicit RowVectorSource(
      std::vector<Row> rows, std::string label = "RowVector",
      std::optional<QueryMemoryGrant::ActiveConsumerGuard> guard = std::nullopt,
      std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache =
          std::nullopt)
      : rows_(std::move(rows)),
        label_(std::move(label)),
        guard_(std::move(guard)),
        grant_cache_(std::move(grant_cache)) {}

  StatusOr<bool> NextBatch(PipelineContext* ctx, DataChunk* out,
                           size_t max_rows) override;
  [[nodiscard]] std::string Describe() const override { return label_; }

 private:
  std::vector<Row> rows_;
  size_t idx_{0};
  std::string label_;
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> guard_;
  std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache_;
};

class SpillableStoreSource final : public PipelineSource {
 public:
  explicit SpillableStoreSource(std::unique_ptr<SpillableStore> store,
                                std::string label = "SpillableStore")
      : store_(std::move(store)), label_(std::move(label)) {}

  Status Open(PipelineContext* ctx) override {
    (void)ctx;
    active_chunk_.Reset();
    active_row_ = 0;
    // T3511: a null store used to report success while NextBatch() then
    // treated it as "input exhausted" (false), so a mis-wired OOC source
    // silently ended the branch with zero rows. Misconfiguration must fail
    // loudly at the Status boundary.
    if (store_ == nullptr) {
      return StatusError(StatusCode::kInvalidArgument,
                         "SpillableStoreSource opened without a spill store");
    }
    return store_->ResetCursor();
  }
  StatusOr<bool> NextBatch(PipelineContext* ctx, DataChunk* out,
                           size_t max_rows) override;
  [[nodiscard]] std::string Describe() const override { return label_; }

 private:
  std::unique_ptr<SpillableStore> store_;
  DataChunk active_chunk_;
  size_t active_row_{0};
  std::string label_;
};

// Reuses tinylamb's battle-tested SIMD/JIT/Bytecode/CSE Selection evaluator on
// a pull-pushed per-chunk adapter without buffering across chunks.
class FilterOp final : public PipelineOperator {
 public:
  FilterOp(Expression predicate, Schema input_schema);

  Status Process(PipelineContext* ctx, const DataChunk& input,
                 DataChunk* output, bool* exhausted) override;
  Status ProcessPassThrough(PipelineContext* ctx, const DataChunk& input,
                            DataChunk* output, bool* exhausted,
                            bool* passed_through) override;
  [[nodiscard]] std::string Describe() const override { return "Selection"; }
  [[nodiscard]] const Expression& Predicate() const noexcept {
    return predicate_;
  }
  [[nodiscard]] const Schema& InputSchema() const noexcept {
    return input_schema_;
  }
  [[nodiscard]] bool IsPassThrough() const noexcept override {
    return always_true_;
  }
  [[nodiscard]] bool IsRowPreserving() const noexcept override {
    return always_true_;
  }
  [[nodiscard]] bool IsParallelSafe() const noexcept override { return true; }
  [[nodiscard]] bool BlocksRuntimeFilterPushdown() const noexcept override {
    return false;
  }
  [[nodiscard]] std::unique_ptr<PipelineOperator> CloneForWorker()
      const override {
    return std::make_unique<FilterOp>(predicate_, input_schema_);
  }
  [[nodiscard]] size_t AllPassBatches() const noexcept {
    return all_pass_batches_;
  }
  [[nodiscard]] size_t EmptyBatches() const noexcept { return empty_batches_; }
  void DumpExplain(std::ostream& out, int indent) const override;

 private:
  Expression predicate_;
  Schema input_schema_;
  std::unique_ptr<Selection> selection_;
  bool always_true_{false};
  bool always_false_{false};
  std::optional<BytecodeProgram> bytecode_;
  std::vector<uint32_t> selection_vector_;
  size_t all_pass_batches_{0};
  size_t empty_batches_{0};
};

// Reuses tinylamb's SIMD/JIT/Bytecode/CSE Projection evaluator on a
// single-chunk adapter without materializing upstream or downstream batches.
class ProjectOp final : public PipelineOperator {
 public:
  ProjectOp(std::vector<NamedExpression> expressions, Schema input_schema);

  Status Process(PipelineContext* ctx, const DataChunk& input,
                 DataChunk* output, bool* exhausted) override;
  [[nodiscard]] std::string Describe() const override { return "Projection"; }
  [[nodiscard]] const std::vector<NamedExpression>& Expressions()
      const noexcept {
    return expressions_;
  }
  [[nodiscard]] const Schema& InputSchema() const noexcept {
    return input_schema_;
  }
  void DumpExplain(std::ostream& out, int indent) const override;
  [[nodiscard]] bool IsRowPreserving() const noexcept override { return true; }
  [[nodiscard]] bool IsParallelSafe() const noexcept override { return true; }
  [[nodiscard]] bool BlocksRuntimeFilterPushdown() const noexcept override {
    return true;
  }
  [[nodiscard]] std::unique_ptr<PipelineOperator> CloneForWorker()
      const override {
    return std::make_unique<ProjectOp>(expressions_, input_schema_);
  }

 private:
  std::vector<NamedExpression> expressions_;
  Schema input_schema_;
  std::unique_ptr<Projection> projection_;
};

// Fused Selection + Projection operator:
// - Pure-column mode (`evaluate_expressions == false`): evaluates the predicate
//   and gathers only `projected_cols` directly into `output`.
// - Expression mode (`evaluate_expressions == true`): evaluates the predicate,
//   gathers only the columns referenced by `expressions` (`projected_cols` /
//   `narrow_schema`) for surviving rows, and evaluates `expressions` strictly
//   on those surviving rows (preserving SQL error semantics for rejected rows).
class FusedFilterProjectOp final : public PipelineOperator {
 public:
  FusedFilterProjectOp(Expression predicate,
                       std::vector<NamedExpression> expressions,
                       std::vector<size_t> projected_cols, Schema input_schema,
                       Schema output_schema);

  FusedFilterProjectOp(Expression predicate,
                       std::vector<NamedExpression> expressions,
                       std::vector<size_t> needed_cols, Schema input_schema,
                       Schema narrow_schema, Schema output_schema,
                       bool evaluate_expressions);

  Status Process(PipelineContext* ctx, const DataChunk& input,
                 DataChunk* output, bool* exhausted) override;
  [[nodiscard]] std::string Describe() const override {
    return "FusedFilterProject";
  }
  [[nodiscard]] const Expression& Predicate() const noexcept {
    return predicate_;
  }
  [[nodiscard]] const std::vector<NamedExpression>& Expressions()
      const noexcept {
    return expressions_;
  }
  [[nodiscard]] const Schema& InputSchema() const noexcept {
    return input_schema_;
  }
  [[nodiscard]] size_t GatheredColumnCount() const noexcept {
    return projected_cols_.size();
  }
  [[nodiscard]] bool EvaluatesExpressions() const noexcept {
    return evaluate_expressions_;
  }
  [[nodiscard]] bool HasStageJit() const noexcept {
    return stage_jit_ != nullptr;
  }
  [[nodiscard]] const JitStageProgram* StageJitForTest() const noexcept {
    return stage_jit_.get();
  }
  [[nodiscard]] uint64_t JitBatches() const noexcept { return jit_batches_; }
  void DumpExplain(std::ostream& out, int indent) const override;
  [[nodiscard]] bool IsParallelSafe() const noexcept override { return true; }
  [[nodiscard]] bool BlocksRuntimeFilterPushdown() const noexcept override {
    return true;
  }
  [[nodiscard]] std::unique_ptr<PipelineOperator> CloneForWorker()
      const override;

 private:
  FusedFilterProjectOp(Expression predicate,
                       std::vector<NamedExpression> expressions,
                       std::vector<size_t> needed_cols, Schema input_schema,
                       Schema narrow_schema, Schema output_schema,
                       bool evaluate_expressions,
                       std::shared_ptr<const JitStageProgram> shared_jit,
                       Schema jit_output_schema);
  [[nodiscard]] bool TryProcessJit(const DataChunk& input, DataChunk* output);

  Expression predicate_;
  std::vector<NamedExpression> expressions_;
  std::vector<size_t> projected_cols_;
  Schema input_schema_;
  Schema narrow_schema_;
  Schema output_schema_;
  bool evaluate_expressions_{false};
  std::unique_ptr<Selection> selection_;
  std::unique_ptr<Projection> projection_;
  std::shared_ptr<const JitStageProgram> stage_jit_;
  Schema jit_output_schema_;
  DataChunk narrow_scratch_;
  std::vector<JitColumnInput> jit_col_inputs_;
  std::vector<int64_t*> jit_out_val_ptrs_;
  std::vector<uint8_t*> jit_out_null_ptrs_;
  std::vector<uint32_t> jit_selected_indices_;
  std::vector<std::vector<uint8_t>> jit_in_nulls_;
  std::vector<std::vector<int64_t>> jit_out_values_;
  std::vector<std::vector<uint8_t>> jit_out_nulls_;
  std::vector<uint8_t> jit_any_nulls_;
  uint64_t jit_batches_{0};
};

// Metadata-only pass-through preserving alias boundaries in EXPLAIN trees.
// PipelineExecutor::ApplyOperators skips IsPassThrough() operators without
// copying the DataChunk or disturbing scratch_chunk_ buffer reuse; Process()
// retains the copy fallback for any direct caller.
class RenameOp final : public PipelineOperator {
 public:
  RenameOp(std::string physical, std::string relation)
      : physical_(std::move(physical)), relation_(std::move(relation)) {}

  Status Process(PipelineContext* /*ctx*/, const DataChunk& input,
                 DataChunk* output, bool* /*exhausted*/) override {
    *output = input;
    return Status::kSuccess;
  }
  Status ProcessPassThrough(PipelineContext* /*ctx*/,
                            const DataChunk& /*input*/, DataChunk* /*output*/,
                            bool* /*exhausted*/,
                            bool* passed_through) override {
    *passed_through = true;
    return Status::kSuccess;
  }
  [[nodiscard]] std::string Describe() const override { return "Rename"; }
  [[nodiscard]] bool IsRowPreserving() const noexcept override { return true; }
  [[nodiscard]] bool IsPassThrough() const noexcept override { return true; }
  [[nodiscard]] bool IsParallelSafe() const noexcept override { return true; }
  [[nodiscard]] bool BlocksRuntimeFilterPushdown() const noexcept override {
    return false;
  }
  void DumpExplain(std::ostream& out, int indent) const override;

 private:
  std::string physical_;
  std::string relation_;
};

// Stateless pass-through LIMIT + OFFSET tracker that signals `*exhausted =
// true` as soon as the limit is satisfied so scans short-circuit cleanly.
class LimitOp final : public PipelineOperator {
 public:
  LimitOp(size_t limit, size_t offset = 0, bool has_limit = true)
      : limit_(limit), offset_(offset), has_limit_(has_limit) {}

  Status Open(PipelineContext* ctx) override;
  Status Process(PipelineContext* ctx, const DataChunk& input,
                 DataChunk* output, bool* exhausted) override;
  Status ProcessPassThrough(PipelineContext* ctx, const DataChunk& input,
                            DataChunk* output, bool* exhausted,
                            bool* passed_through) override;
  [[nodiscard]] std::string Describe() const override;
  [[nodiscard]] bool BlocksRuntimeFilterPushdown() const noexcept override {
    return true;
  }
  [[nodiscard]] std::optional<size_t> MaxInputDemand() const noexcept override {
    if (!has_limit_) {
      return std::nullopt;
    }
    const size_t rem_skip = offset_ > skipped_ ? offset_ - skipped_ : 0;
    const size_t rem_emit = limit_ > emitted_ ? limit_ - emitted_ : 0;
    if (rem_emit == 0) {
      return size_t{0};
    }
    if (rem_skip > std::numeric_limits<size_t>::max() - rem_emit) {
      return std::nullopt;
    }
    return rem_skip + rem_emit;
  }
  void DumpExplain(std::ostream& out, int indent) const override;
  void Explain(std::ostream& out, int indent) const override;

 private:
  size_t limit_{0};
  size_t offset_{0};
  bool has_limit_{true};
  size_t skipped_{0};
  size_t emitted_{0};
  size_t consumed_rows_{0};
  bool early_stop_{false};
};

// Streaming adjacent duplicate suppressor for `SortDistinctPlan`.
class AdjacentDistinctOp final : public PipelineOperator {
 public:
  Status Open(PipelineContext* ctx) override;
  Status Process(PipelineContext* ctx, const DataChunk& input,
                 DataChunk* output, bool* exhausted) override;
  [[nodiscard]] std::string Describe() const override { return "SortDistinct"; }
  [[nodiscard]] bool BlocksRuntimeFilterPushdown() const noexcept override {
    return true;
  }

 private:
  bool have_prev_{false};
  Row prev_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_EXECUTOR_DETAIL_PIPELINE_PIPELINE_OPS_HPP
