/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_PIPELINE_LOWERING_HPP
#define TINYLAMB_EXECUTOR_PIPELINE_LOWERING_HPP

#include <cstddef>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "common/status_or.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ir.hpp"
#include "executor/detail/pipeline/tile_view_adapter.hpp"
#include "executor/executor_base.hpp"
#include "executor/high_ir.hpp"
#include "executor/high_lowering.hpp"
#include "expression/named_expression.hpp"
#include "plan/plan.hpp"
#include "type/column_name.hpp"
#include "type/schema.hpp"

namespace tinylamb {

class Table;
class TableStatistics;
class TransactionContext;

enum class VectorSearchStrategy : uint8_t {
  kPostFilter,  // HNSW graph traversal with post-filtering (approx=true).
  kPreFilter,   // Canonical FullScan -> Selection -> TopN exact path.
};

// Cost- and recall-aware filter strategy selection for VECTOR_SEARCH(),
// factoring in vector dimensionality, TLCS ZoneMap pruning, secondary index
// availability, and parallel DOP (`effective_dop == 0` queries runtime DOP).
[[nodiscard]] VectorSearchStrategy ChooseVectorSearchStrategy(
    const Table& table, const TableStatistics* stats,
    const std::string& index_name, const Expression& pushed_where, size_t top_k,
    size_t ef_search, size_t effective_dop = 0);

struct PipelineLoweringOptions {
  bool apply_post_distinct{false};
  // Positional key columns for post-distinct; empty means the whole row.
  std::vector<slot_t> post_distinct_key_cols;
  std::vector<OocSortSink::KeySpec> post_sort_keys;
  std::optional<size_t> post_limit;
  size_t post_offset{0};
  std::vector<NamedExpression> post_projection;
  Schema post_projection_schema;
  bool keep_plan_explain_text{false};
  // True for EXPLAIN/Dump callers so blocking stages snapshot explain text.
  bool capture_explain{false};
  // True when the caller wants per-plan-node RuntimeFacts (e.g. CE feedback).
  bool collect_runtime_facts{false};
  // SQL requests sizing after the last estimate-changing rewrite. Direct
  // callers can still pin the maximum worker count explicitly.
  static constexpr size_t kAutoDop = 0;
  size_t requested_dop{1};
  HighBinder bind_high{};
  PipelineContext::SubqueryExecuteFn subquery_executor{};
};

// Import optimizer decisions once. LowerHigh consumes only bound instructions.
class PipelineLowering : public HighLowering {
 public:
  [[nodiscard]] static HighProgram::Tail BindOutput(
      const Plan& plan, const PipelineLoweringOptions& options);
  [[nodiscard]] static StatusOr<PipelineGraph> Lower(
      const Plan& plan, TransactionContext& ctx,
      const PipelineLoweringOptions& options = {},
      std::optional<HighQuery>* prepared = nullptr);

  [[nodiscard]] static StatusOr<Executor> LowerToExecutor(
      const Plan& plan, TransactionContext& ctx,
      const PipelineLoweringOptions& options = {},
      std::optional<HighQuery>* prepared = nullptr);

  [[nodiscard]] static Status LowerNode(const Plan& plan,
                                        TransactionContext& ctx,
                                        const HighBinder& custom_hook,
                                        PipelineGraph* graph,
                                        LoweredStream* out);
  [[nodiscard]] static HighQuery Bind(
      const Plan& plan, TransactionContext& ctx, const HighBinder& binder = {},
      HighProgram::Tail tail = {},
      const PipelineContext::SubqueryExecuteFn& scope = {});
};
}  // namespace tinylamb
#endif
