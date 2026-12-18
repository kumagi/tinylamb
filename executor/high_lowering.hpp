/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_HIGH_LOWERING_HPP
#define TINYLAMB_EXECUTOR_HIGH_LOWERING_HPP
#include "executor/detail/high_program.hpp"
#include "executor/detail/pipeline/pipeline_ir.hpp"
namespace tinylamb {
class HighLowering {
 public:
  [[nodiscard]] static Executor Failed(Status status);
  [[nodiscard]] static Status LowerInstruction(
      const HighProgram& high, size_t id, TransactionContext& ctx,
      PipelineGraph* graph, LoweredStream* out,
      std::vector<size_t>* output_slots = nullptr);

  [[nodiscard]] static Status LowerHigh(const HighQuery& query,
                                        TransactionContext& ctx,
                                        PipelineGraph* graph);

  [[nodiscard]] static Status LowerOutput(TransactionContext& ctx,
                                          PipelineGraph* graph,
                                          LoweredStream* out,
                                          const HighProgram& high);

  static void FinalizeGraphPasses(const HighMemory& memory,
                                  PipelineGraph* graph);

  static Status BreakWithSink(PipelineGraph* graph, LoweredStream* stream,
                              std::shared_ptr<PipelineSink> sink,
                              const std::string& stage_name,
                              const Schema& out_schema,
                              bool preserve_scan_origin = false);

  static void SetSemiReductionMaxDomainKeysForTest(size_t keys);
  [[nodiscard]] static size_t SemiReductionMaxDomainKeysForTest();
};

}  // namespace tinylamb

#endif  // TINYLAMB_EXECUTOR_HIGH_LOWERING_HPP
