/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_RELATIONAL_EXECUTOR_HPP
#define TINYLAMB_RELATIONAL_EXECUTOR_HPP

#include <memory>
#include <optional>
#include <vector>

#include "executor/executor_base.hpp"
#include "executor/spill_file.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"

namespace tinylamb {

class SelectStatement;
class TransactionContext;
class PlanBase;

namespace relational_detail {
struct Relation;
struct ColumnarTable;
struct ExecutionRuntime;
}  // namespace relational_detail

// Bridge for plan/GroupByPlan: materializes `core_plan` (the Cascades-
// optimized FROM + WHERE core) and runs the statement's grouping finish
// pipeline (Project / HAVING / DISTINCT / ORDER BY / LIMIT) over it.
Executor EmitGroupedFinishExecutor(
    TransactionContext& context, std::shared_ptr<PlanBase> core_plan,
    std::shared_ptr<const SelectStatement> statement);

class RelationalExecutor : public ExecutorBase {
 public:
  RelationalExecutor(TransactionContext& context,
                     std::shared_ptr<const SelectStatement> statement);
  // Statement-local relation supplied by a producer outside the catalog.
  RelationalExecutor(TransactionContext& context,
                     std::shared_ptr<const SelectStatement> statement,
                     std::string input_name,
                     std::shared_ptr<relational_detail::Relation> input);
  ~RelationalExecutor() override;
  RelationalExecutor(const RelationalExecutor&) = delete;
  RelationalExecutor& operator=(const RelationalExecutor&) = delete;
  RelationalExecutor(RelationalExecutor&&) = delete;
  RelationalExecutor& operator=(RelationalExecutor&&) = delete;
  size_t NextBatch(DataChunk* destination,
                   size_t max_rows = kDefaultVectorSize) override;
  void Dump(std::ostream& output, int indent) const override;
  void Explain(std::ostream& output, int indent) const override;

 private:
  Status Initialize();

  // Not owned. The executor must not outlive the TransactionContext it was
  // created with (same lifetime contract as full_scan.hpp's `table_`).
  TransactionContext* context_;
  std::shared_ptr<const SelectStatement> statement_;
  std::string input_name_;
  std::shared_ptr<relational_detail::Relation> input_;
  std::unique_ptr<relational_detail::ExecutionRuntime> runtime_keep_;
  std::vector<Row> rows_;
  std::shared_ptr<const relational_detail::ColumnarTable> columnar_;
  std::vector<std::shared_ptr<SpillFile>> spill_files_;
  size_t spill_file_idx_{0};
  std::optional<SpillFile::RowReader> spill_reader_;
  Schema output_schema_;
  size_t columnar_chunk_idx_{0};
  size_t columnar_row_in_chunk_{0};
  size_t offset_{0};
  size_t total_row_count_{0};
  bool initialized_{false};
  size_t hash_joins_{0};
  size_t hybrid_hash_joins_{0};
  size_t in_memory_hash_joins_{0};
  size_t nested_loop_joins_{0};
  size_t join_comparisons_{0};
  size_t peak_intermediate_rows_{0};
  size_t relation_spills_{0};
  size_t correlated_index_builds_{0};
  size_t prebuilt_exists_index_builds_{0};
  size_t prebuilt_exists_index_rows_{0};
  size_t prebuilt_exists_keys_{0};
  size_t correlated_index_probes_{0};
  size_t correlated_result_cache_hits_{0};
  size_t shared_exists_build_reuses_{0};
  size_t correlated_distinct_keys_{0};
  size_t uncorrelated_cache_hits_{0};
  size_t uncorrelated_hash_builds_{0};
  size_t uncorrelated_hash_probes_{0};
  size_t grouped_join_fusions_{0};
  size_t pushed_group_rows_{0};
  size_t pushed_group_joins_{0};
  size_t transfer_seed_rows_{0};
  size_t transfer_scan_tested_{0};
  size_t transfer_scan_rejected_{0};
  size_t streamed_grouped_joins_{0};
  size_t selective_index_scans_{0};
  size_t selective_index_rows_{0};
  size_t search_index_scans_{0};
  size_t search_index_candidates_{0};
  size_t search_index_fallbacks_{0};
  size_t search_index_postings_{0};
  double search_index_posting_ms_{0};
  double search_index_fetch_ms_{0};
  double scan_ms_{0};
  double filter_ms_{0};
  double join_ms_{0};
  double project_ms_{0};
  double sort_ms_{0};
  size_t topn_finish_uses_{0};
  size_t topn_finish_capacity_{0};
  size_t topn_finish_input_rows_{0};
  double planning_ms_{0};
  double join_estimate_ms_{0};
  size_t base_scan_cache_hits_{0};
  size_t aggregate_input_rows_{0};
  size_t aggregate_groups_{0};
  size_t aggregate_updates_{0};
  double aggregate_ms_{0};
  size_t scan_rows_{0};
  size_t scan_output_rows_{0};
  size_t scan_values_decoded_{0};
  size_t scan_values_available_{0};
  size_t exists_short_circuit_queries_{0};
  size_t correlated_domain_filter_builds_{0};
  size_t key_filter_scans_{0};
  size_t key_filter_keys_{0};
  size_t key_filter_rejected_{0};
  size_t key_filter_null_rejected_{0};
  // Dynamic filter composition: how many published filters carried a range
  // enclosure / a Bloom part, and their combined footprint.
  size_t key_filter_minmax_{0};
  size_t key_filter_bloom_{0};
  size_t key_filter_bytes_{0};
  bool empty_build_short_circuit_{false};
  bool null_aware_anti_build_contains_null_{false};
};

}  // namespace tinylamb

#endif  // TINYLAMB_RELATIONAL_EXECUTOR_HPP
