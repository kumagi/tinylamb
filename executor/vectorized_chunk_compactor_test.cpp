/**
 * Copyright 2026 KUMAZAKI Hiroki
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "executor/detail/vectorized_chunk_compactor.hpp"

#include <gtest/gtest.h>

#include <array>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "common/test_util.hpp"
#include "executor/detail/pipeline/pipeline_ir.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"

namespace tinylamb {
namespace {

TEST(VectorizedChunkCompactorTest, AdaptiveControllerConvergesToOptimalArm) {
  AdaptiveCompactionController ctrl(2048);
  const std::array<double, 5> true_cost = {22.0, 12.0, 8.0, 5.0, 9.0};

  for (int w = 0; w < 25; ++w) {
    const size_t arm = ctrl.CurrentArm();
    const auto ns = static_cast<uint64_t>(true_cost[arm] * 1000.0);
    ctrl.ObserveWindow(ns, 1000);
  }

  EXPECT_EQ(ctrl.CurrentArm(), 3U);
  EXPECT_EQ(ctrl.CurrentThresholdRows(), 1536U);
}

TEST(VectorizedChunkCompactorTest, AdaptiveControllerReexploresAllArms) {
  AdaptiveCompactionController ctrl(2048);
  const std::array<double, 5> true_cost = {22.0, 12.0, 8.0, 5.0, 9.0};

  // Run enough windows (5 * 16 + initial 5) so periodic round-robin
  // re-exploration visits every arm at least once after the initial sweep.
  for (int w = 0; w < 90; ++w) {
    const size_t arm = ctrl.CurrentArm();
    const auto ns = static_cast<uint64_t>(true_cost[arm] * 1000.0);
    ctrl.ObserveWindow(ns, 1000);
  }

  for (size_t a = 0; a < AdaptiveCompactionController::kNumArms; ++a) {
    EXPECT_GE(ctrl.ArmSamples(a), 2U) << "arm " << a << " was never revisited";
  }
}

TEST(VectorizedChunkCompactorTest, DefaultOffAndOptInEnvGating) {
  ScopedEnvVar enable_compaction("TINYLAMB_ENABLE_CHUNK_COMPACTION", nullptr);
  ScopedEnvVar disable_compaction("TINYLAMB_DISABLE_CHUNK_COMPACTION", nullptr);

  EXPECT_FALSE(ChunkCompactionEnabled());

  enable_compaction.Set("0");
  EXPECT_FALSE(ChunkCompactionEnabled());

  enable_compaction.Set("false");
  EXPECT_FALSE(ChunkCompactionEnabled());

  enable_compaction.Set("1");
  EXPECT_TRUE(ChunkCompactionEnabled());

  disable_compaction.Set("1");
  EXPECT_FALSE(ChunkCompactionEnabled());

  disable_compaction.Set("0");
  EXPECT_TRUE(ChunkCompactionEnabled());
}

class SyntheticBatchSource final : public PipelineSource {
 public:
  SyntheticBatchSource(size_t num_batches, size_t rows_per_batch)
      : num_batches_(num_batches), rows_per_batch_(rows_per_batch) {}

  StatusOr<bool> NextBatch(PipelineContext* /*ctx*/, DataChunk* out,
                           size_t /*max_rows*/) override {
    if (emitted_ >= num_batches_) {
      return false;
    }
    out->Initialize({ValueType::kInt64, ValueType::kInt64}, rows_per_batch_);
    const auto base = static_cast<int64_t>(emitted_ * rows_per_batch_);
    std::vector<int64_t> ks(rows_per_batch_);
    std::vector<int64_t> vs(rows_per_batch_);
    for (size_t i = 0; i < rows_per_batch_; ++i) {
      ks[i] = base + static_cast<int64_t>(i);
      vs[i] = (ks[i] % 97) + 1;
    }
    out->ColumnAt(0).AppendIntBatch(ValueType::kInt64, false, ks.data(),
                                    nullptr, rows_per_batch_,
                                    out->MutableZoneMapAt(0));
    out->ColumnAt(1).AppendIntBatch(ValueType::kInt64, false, vs.data(),
                                    nullptr, rows_per_batch_,
                                    out->MutableZoneMapAt(1));
    out->CommitBatchAppend(rows_per_batch_);
    ++emitted_;
    return true;
  }

  [[nodiscard]] std::string Describe() const override {
    return "SyntheticBatchSource";
  }

 private:
  size_t num_batches_{0};
  size_t rows_per_batch_{0};
  size_t emitted_{0};
};

class ModuloFilterOperator final : public PipelineOperator {
 public:
  explicit ModuloFilterOperator(int64_t mod, int64_t keep_below = 1)
      : mod_(mod), keep_below_(keep_below) {}

  Status Process(PipelineContext* /*ctx*/, const DataChunk& input,
                 DataChunk* output, bool* /*exhausted*/) override {
    std::vector<uint32_t> sel;
    const auto& keys = input.ColumnAt(0).IntegerData();
    for (size_t i = 0; i < input.Size(); ++i) {
      if ((keys[i] % mod_) < keep_below_) {
        sel.push_back(static_cast<uint32_t>(i));
      }
    }
    output->Reset();
    if (!sel.empty()) {
      output->AppendGather(input, sel.data(), sel.size());
    }
    return Status::kSuccess;
  }

  [[nodiscard]] std::string Describe() const override {
    return "ModuloFilterOperator";
  }

 private:
  int64_t mod_{20};
  int64_t keep_below_{1};
};

class EmptyDoneSource final : public PipelineSource {
 public:
  StatusOr<bool> NextBatch(PipelineContext* /*ctx*/, DataChunk* /*out*/,
                           size_t /*max_rows*/) override {
    return false;
  }
  [[nodiscard]] std::string Describe() const override { return "EmptyDone"; }
};

class CountingSumSink final : public PipelineSink {
 public:
  Status Init(PipelineContext* /*ctx*/, size_t /*worker_count*/) override {
    return Status::kSuccess;
  }
  Status Consume(PipelineContext* /*ctx*/, size_t /*worker_id*/,
                 const DataChunk& input) override {
    ++consume_calls;
    total_rows += input.Size();
    const auto& vs = input.ColumnAt(1).IntegerData();
    for (size_t i = 0; i < input.Size(); ++i) {
      total_sum += vs[i];
    }
    return Status::kSuccess;
  }
  StatusOr<std::shared_ptr<PipelineSource>> Finalize(
      PipelineContext* /*ctx*/) override {
    return std::make_shared<EmptyDoneSource>();
  }
  [[nodiscard]] std::string Describe() const override {
    return "CountingSumSink";
  }

  size_t consume_calls{0};
  size_t total_rows{0};
  int64_t total_sum{0};
};

TEST(VectorizedChunkCompactorTest,
     PipelineExecutorAdaptiveCompactionCoalescesSparseChunks) {
  constexpr size_t kBatches = 40;
  constexpr size_t kRowsPerBatch = 1024;
  constexpr int64_t kMod = 20;

  auto run_pipeline = [&](const char* enable_val, const char* disable_val,
                          size_t* consume_calls, size_t* total_rows,
                          int64_t* total_sum, uint64_t* compacted_flushes) {
    const ScopedEnvVar enable_compaction("TINYLAMB_ENABLE_CHUNK_COMPACTION",
                                         enable_val);
    const ScopedEnvVar disable_compaction("TINYLAMB_DISABLE_CHUNK_COMPACTION",
                                          disable_val);
    PipelineExecutor::ResetCompactedFlushCountForTest();
    auto sink = std::make_shared<CountingSumSink>();
    PipelineGraph graph;
    PipelineStage stage;
    stage.id = 0;
    stage.name = "sparse_filter_agg";
    stage.source =
        std::make_shared<SyntheticBatchSource>(kBatches, kRowsPerBatch);
    stage.operators.push_back(std::make_shared<ModuloFilterOperator>(kMod));
    stage.sink = sink;
    graph.stages.push_back(std::move(stage));
    graph.requested_dop = 1;

    PipelineExecutor exec(nullptr, std::move(graph));
    DataChunk out;
    while (exec.NextBatch(&out) > 0) {
    }
    ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
    *consume_calls = sink->consume_calls;
    *total_rows = sink->total_rows;
    *total_sum = sink->total_sum;
    *compacted_flushes = PipelineExecutor::CompactedFlushCountForTest();
  };

  size_t default_calls = 0, default_rows = 0;
  int64_t default_sum = 0;
  uint64_t default_flushes = 0;
  run_pipeline(nullptr, nullptr, &default_calls, &default_rows, &default_sum,
               &default_flushes);

  size_t enabled_calls = 0, enabled_rows = 0;
  int64_t enabled_sum = 0;
  uint64_t enabled_flushes = 0;
  run_pipeline("1", nullptr, &enabled_calls, &enabled_rows, &enabled_sum,
               &enabled_flushes);

  size_t disabled_calls = 0, disabled_rows = 0;
  int64_t disabled_sum = 0;
  uint64_t disabled_flushes = 0;
  run_pipeline("1", "1", &disabled_calls, &disabled_rows, &disabled_sum,
               &disabled_flushes);

  EXPECT_EQ(default_calls, kBatches);
  EXPECT_EQ(default_flushes, 0U);
  EXPECT_EQ(enabled_rows, default_rows);
  EXPECT_EQ(enabled_sum, default_sum);
  EXPECT_GT(enabled_flushes, 0U);
  EXPECT_LT(enabled_calls, default_calls / 2);
  EXPECT_EQ(disabled_calls, kBatches);
  EXPECT_EQ(disabled_flushes, 0U);
  EXPECT_EQ(disabled_rows, default_rows);
  EXPECT_EQ(disabled_sum, default_sum);
}

TEST(VectorizedChunkCompactorTest,
     HighSelectivityAndRowPreservingStagesAvoidWastedCopies) {
  const ScopedEnvVar enable_compaction("TINYLAMB_ENABLE_CHUNK_COMPACTION", "1");
  const ScopedEnvVar disable_compaction("TINYLAMB_DISABLE_CHUNK_COMPACTION",
                                        nullptr);

  // 60% selectivity (~614 rows out of 1024): batches exceed vector_size / 2 and
  // cannot coalesce two chunks, so they must pass through without buffering.
  PipelineExecutor::ResetCompactedFlushCountForTest();
  auto hi_sink = std::make_shared<CountingSumSink>();
  {
    PipelineGraph graph;
    PipelineStage stage;
    stage.id = 0;
    stage.name = "high_sel_filter";
    stage.source = std::make_shared<SyntheticBatchSource>(20, 1024);
    stage.operators.push_back(std::make_shared<ModuloFilterOperator>(10, 6));
    stage.sink = hi_sink;
    graph.stages.push_back(std::move(stage));
    PipelineExecutor exec(nullptr, std::move(graph));
    DataChunk out;
    while (exec.NextBatch(&out) > 0) {
    }
    ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
  }
  const uint64_t hi_flushes = PipelineExecutor::CompactedFlushCountForTest();

  // Pure row-preserving stage (RenameOp) should never run compaction even on
  // small input chunks.
  PipelineExecutor::ResetCompactedFlushCountForTest();
  auto rp_sink = std::make_shared<CountingSumSink>();
  {
    PipelineGraph graph;
    PipelineStage stage;
    stage.id = 0;
    stage.name = "rename_only";
    stage.source = std::make_shared<SyntheticBatchSource>(20, 128);
    stage.operators.push_back(std::make_shared<RenameOp>("t", "a"));
    stage.sink = rp_sink;
    graph.stages.push_back(std::move(stage));
    PipelineExecutor exec(nullptr, std::move(graph));
    DataChunk out;
    while (exec.NextBatch(&out) > 0) {
    }
    ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
  }
  const uint64_t rp_flushes = PipelineExecutor::CompactedFlushCountForTest();

  EXPECT_EQ(hi_flushes, 0U);
  EXPECT_EQ(hi_sink->consume_calls, 20U);
  EXPECT_EQ(rp_flushes, 0U);
  EXPECT_EQ(rp_sink->consume_calls, 20U);
  EXPECT_EQ(rp_sink->total_rows, 20U * 128U);
}

}  // namespace
}  // namespace tinylamb
