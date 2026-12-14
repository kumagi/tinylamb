/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_INCREMENTAL_SORT_HPP
#define TINYLAMB_EXECUTOR_INCREMENTAL_SORT_HPP

#include <cstddef>
#include <iosfwd>
#include <memory>
#include <optional>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/status_or.hpp"
#include "executor/data_chunk.hpp"
#include "executor/executor_base.hpp"
#include "executor/pipeline_breaker.hpp"
#include "executor/query_memory.hpp"
#include "executor/sort.hpp"
#include "executor/spill_file.hpp"
#include "page/row_position.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {

// Incremental sort that exploits presorted leading prefix columns to sort
// only trailing suffix columns within each prefix group.
class IncrementalSortExecutor : public ExecutorBase, public PipelineBreaker {
 public:
  // Non-copyable by design: instances are owned by smart pointers and
  // referenced by raw pointers throughout the executor/graph object web.
  IncrementalSortExecutor(const IncrementalSortExecutor&) = delete;
  IncrementalSortExecutor& operator=(const IncrementalSortExecutor&) = delete;
  IncrementalSortExecutor(IncrementalSortExecutor&&) = delete;
  IncrementalSortExecutor& operator=(IncrementalSortExecutor&&) = delete;
  IncrementalSortExecutor(Executor source, Schema schema,
                          std::vector<SortExecutor::Key> prefix_keys,
                          std::vector<SortExecutor::Key> suffix_keys);

  ~IncrementalSortExecutor() override = default;

  size_t NextBatch(DataChunk* destination,
                   size_t max_rows = kDefaultVectorSize) override;
  void Dump(std::ostream& o, int indent) const override;
  void Explain(std::ostream& o, int indent) const override;

  // EngineDecisions.Executor.RunOffset: push a downstream OFFSET so entire
  // prefix-peer runs covered by the offset are skipped without sorting.
  bool TryPushOffset(size_t offset);
  [[nodiscard]] size_t SkippedRuns() const noexcept { return skipped_runs_; }

  // PipelineBreaker interface
  [[nodiscard]] bool IsMaterialized() const override { return materialized_; }
  void MaterializePipeline() override;
  [[nodiscard]] size_t MaterializedRowCount() const override {
    return spilled_output_.has_value() ? spilled_output_->Count()
                                       : output_.size();
  }
  [[nodiscard]] size_t MaterializedBytes() const override {
    return charge_.Bytes() +
           (group_sort_ ? group_sort_->MaterializedBytes() : 0);
  }

 private:
  void EnsureMaterialized();
  void ExecuteIncrementalSort();
  bool NextStreaming(Row* dst, RowPosition* rp);
  [[nodiscard]] bool ArePrefixEqual(const Row& a, const Row& b);

  Executor source_;
  Schema schema_;
  std::vector<SortExecutor::Key> prefix_keys_;
  std::vector<SortExecutor::Key> suffix_keys_;
  std::vector<SortKeyOrder> prefix_orders_;
  std::shared_ptr<std::vector<SortKeyOrder>> suffix_orders_;
  Status ObserveSingleton(const Row& row);
  Status ObserveSuffixRow(const Row& row);
  Status PullSourceRow(Row* dst, RowPosition* rp, bool* got_row);
  Status PullGroupSortRow(Row* dst, RowPosition* rp, bool* got_row);

  std::vector<std::pair<Row, RowPosition>> output_;
  size_t output_offset_{0};
  std::optional<SpillFile> spilled_output_;
  std::optional<SpillFile::RowReader> spill_reader_;
  bool spill_eof_{false};
  Status sort_error_{Status::kSuccess};
  bool materialized_{false};
  QueryMemoryCharge charge_;
  std::shared_ptr<SortExecutor> group_sort_;
  DataChunk source_chunk_;
  size_t source_offset_{0};
  DataChunk group_sort_chunk_;
  size_t group_sort_offset_{0};
  Row pending_row_;
  RowPosition pending_position_;
  bool has_pending_{false};
  bool input_exhausted_{false};
  bool singleton_passthrough_{false};
  size_t singleton_runs_{0};
  size_t remaining_skip_{0};
  size_t skipped_runs_{0};
};

}  // namespace tinylamb

#endif  // TINYLAMB_EXECUTOR_INCREMENTAL_SORT_HPP
