/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_PIPELINE_LOWERING_HPP
#define TINYLAMB_EXECUTOR_PIPELINE_LOWERING_HPP

#include <cstddef>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <unordered_map>
#include <unordered_set>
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

// Optional CE-feedback sidecar populated during PipelineLowering::Lower when
// `collect_runtime_facts` is enabled. Captures:
//   1. Exact pre-RF output rows from unpruned standalone forward RPT transfer
//      scans (so a leaf scan whose main-plan copy is later pruned by a backward
//      transfer or join DF still yields a clean standalone cardinality).
//   2. Join/subtree nodes whose only attached standalone RPT transfers
//   originate
//      strictly inside their own subtree (verified at EOF against runtime
//      `rf_writers` so external join DFs still fail closed).
struct UnprunedFactCollector {
  struct InternalRptNodeCheck {
    std::unordered_set<uint64_t> subtree_rids;
    std::vector<std::shared_ptr<RuntimeFactCounter>> leaf_counters;
  };

  std::unordered_map<uint64_t, std::shared_ptr<RuntimeFactCounter>>
      pre_rf_transfer_counters;
  std::unordered_map<uint64_t, InternalRptNodeCheck> internal_rpt_checks;

  [[nodiscard]] std::optional<uint64_t> FindUnprunedTransferRows(
      uint64_t rid) const noexcept {
    const auto it = pre_rf_transfer_counters.find(rid);
    if (it == pre_rf_transfer_counters.end() || it->second == nullptr) {
      return std::nullopt;
    }
    const RuntimeFactCounter& c = *it->second;
    if (!c.complete.load(std::memory_order_acquire) ||
        c.reset_invalidated.load(std::memory_order_acquire) ||
        c.rf_attach_count.load(std::memory_order_acquire) != 0) {
      return std::nullopt;
    }
    return c.output_rows.load(std::memory_order_relaxed);
  }

  [[nodiscard]] bool IsInternalOnlyRptNode(uint64_t rid) const {
    const auto it = internal_rpt_checks.find(rid);
    if (it == internal_rpt_checks.end()) {
      return false;
    }
    const InternalRptNodeCheck& chk = it->second;
    for (const auto& c : chk.leaf_counters) {
      if (c == nullptr) {
        continue;
      }
      std::lock_guard<std::mutex> lock(c->rf_mu);
      for (uint64_t writer : c->rf_writers) {
        if (!chk.subtree_rids.contains(writer)) {
          return false;
        }
      }
    }
    return true;
  }
};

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
  // Optional pre-RF / internal-RPT collector for CE feedback.
  std::shared_ptr<UnprunedFactCollector> unpruned_facts;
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
  [[nodiscard]] static Status LowerHighWithUnprunedFacts(
      const HighQuery& query, TransactionContext& ctx, PipelineGraph* graph,
      UnprunedFactCollector* unpruned_facts,
      const LambExecutionFrame* frame = nullptr);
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
