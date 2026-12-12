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

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <random>
#include <vector>

namespace tinylamb {
namespace {

// Simple open-addressed int64 hash table simulating a vectorized hash join
// build side in a pipeline.
class MiniJoinHashTable {
 public:
  void Build(const std::vector<int64_t>& keys) {
    size_t cap = 16;
    while (cap < keys.size() * 2) {
      cap <<= 1;
    }
    table_.assign(cap, kEmpty);
    mask_ = cap - 1;
    for (int64_t k : keys) {
      size_t slot = static_cast<size_t>(Mix(static_cast<uint64_t>(k))) & mask_;
      while (table_[slot] != kEmpty && table_[slot] != k) {
        slot = (slot + 1) & mask_;
      }
      table_[slot] = k;
    }
  }

  [[nodiscard]] bool Contains(int64_t k) const noexcept {
    size_t slot = static_cast<size_t>(Mix(static_cast<uint64_t>(k))) & mask_;
    while (table_[slot] != kEmpty) {
      if (table_[slot] == k) {
        return true;
      }
      slot = (slot + 1) & mask_;
    }
    return false;
  }

 private:
  static constexpr int64_t kEmpty = -1;
  static inline uint64_t Mix(uint64_t x) noexcept {
    x ^= x >> 33;
    x *= 0xff51afd7ed558ccdULL;
    x ^= x >> 33;
    return x;
  }
  size_t mask_{0};
  std::vector<int64_t> table_;
};

TEST(VectorizedChunkCompactorTest, AdaptiveControllerConvergesToOptimalArm) {
  AdaptiveCompactionController ctrl(2048);
  // Simulated cost profile: arm 3 (0.75) has lowest cost per tuple (5 ns).
  const std::array<double, 5> true_cost = {22.0, 12.0, 8.0, 5.0, 9.0};
  for (int w = 0; w < 25; ++w) {
    const size_t arm = ctrl.CurrentArm();
    const auto ns = static_cast<uint64_t>(true_cost[arm] * 1000.0);
    ctrl.ObserveWindow(ns, 1000);
  }
  EXPECT_EQ(ctrl.CurrentArm(), 3U);
  EXPECT_EQ(ctrl.CurrentThresholdRows(), 1536U);
}

TEST(VectorizedChunkCompactorTest,
     MicrobenchmarkLogicalVsPhysicalAndUncompactedPipeline) {
  // SIGMOD'25 workload: 1,024,000 rows in 500 chunks of 2048 rows,
  // 12 int64 payload columns.
  // Stage 1 filter: 8% selectivity (~164 rows/chunk).
  // Stage 2 hash join: 5% match rate on surviving rows.
  // Stage 3 aggregation: sum across all 12 payload columns.
  constexpr size_t kNumChunks = 500;
  constexpr size_t kVecSize = 2048;
  constexpr size_t kPayloadCols = 12;

  std::mt19937_64 rng(20250215ULL);
  std::vector<VectorizedWideChunk> chunks(kNumChunks);
  std::vector<std::vector<uint32_t>> stage1_sels(kNumChunks);
  for (size_t c = 0; c < kNumChunks; ++c) {
    auto& ch = chunks[c];
    ch.chunk_id = static_cast<uint32_t>(c);
    ch.count = kVecSize;
    ch.join_keys.resize(kVecSize);
    ch.payload_cols.resize(kPayloadCols);
    for (size_t col = 0; col < kPayloadCols; ++col) {
      ch.payload_cols[col].resize(kVecSize);
    }
    for (size_t r = 0; r < kVecSize; ++r) {
      ch.join_keys[r] = static_cast<int64_t>(rng() % 20000);
      for (size_t col = 0; col < kPayloadCols; ++col) {
        ch.payload_cols[col][r] = static_cast<int64_t>((r + col + c) % 97);
      }
      if ((rng() % 100) < 8) {
        stage1_sels[c].push_back(static_cast<uint32_t>(r));
      }
    }
  }

  // Build hash table with 1,000 keys out of 20,000 (5% match rate).
  std::vector<int64_t> build_keys;
  build_keys.reserve(1000);
  for (int64_t k = 0; k < 1000; ++k) {
    build_keys.push_back(k);
  }
  MiniJoinHashTable ht;
  ht.Build(build_keys);

  // Baseline 1: Eager Physical Compaction (copies all 12 payload columns into
  // dense staging chunks before Stage 2 hash join drops 95% of them).
  uint64_t phys_cnt = 0;
  int64_t phys_sum = 0;
  auto t0 = std::chrono::steady_clock::now();
  PhysicalChunkCompactor phys_comp(kPayloadCols, kVecSize, 1536);
  auto run_phys_stage2 = [&](const VectorizedWideChunk& dense) {
    for (size_t i = 0; i < dense.count; ++i) {
      if (ht.Contains(dense.join_keys[i])) {
        ++phys_cnt;
        for (size_t col = 0; col < kPayloadCols; ++col) {
          phys_sum += dense.payload_cols[col][i];
        }
      }
    }
  };
  for (size_t c = 0; c < kNumChunks; ++c) {
    phys_comp.AppendSelected(chunks[c], stage1_sels[c].data(),
                             stage1_sels[c].size(), run_phys_stage2);
  }
  phys_comp.Flush(run_phys_stage2);
  auto t1 = std::chrono::steady_clock::now();

  // Candidate: SIGMOD'25 Logical Compaction (buffers only 16B logical
  // (chunk_id, row_idx) + key across sparse Stage 1 chunks, probes hash table
  // in full-width dense batches, and gathers 12 payload columns ONLY for the
  // 5% Stage 2 survivors).
  uint64_t log_cnt = 0;
  int64_t log_sum = 0;
  LogicalChunkCompactor log_comp(kVecSize, 1536);
  auto run_log_stage2 = [&](const std::vector<int64_t>& keys,
                            const std::vector<LogicalRowRef>& refs) {
    const size_t n = keys.size();
    for (size_t i = 0; i < n; ++i) {
      if (ht.Contains(keys[i])) {
        ++log_cnt;
        const auto& src = chunks[refs[i].chunk_id];
        const uint32_t r = refs[i].row_idx;
        for (size_t col = 0; col < kPayloadCols; ++col) {
          log_sum += src.payload_cols[col][r];
        }
      }
    }
  };
  for (size_t c = 0; c < kNumChunks; ++c) {
    log_comp.AppendSelected(chunks[c], stage1_sels[c].data(),
                            stage1_sels[c].size(), run_log_stage2);
  }
  log_comp.Flush(run_log_stage2);
  auto t2 = std::chrono::steady_clock::now();

  ASSERT_EQ(log_cnt, phys_cnt);
  ASSERT_EQ(log_sum, phys_sum);
  EXPECT_GT(log_cnt, 0U);
  EXPECT_EQ(log_comp.FlushCount(), phys_comp.FlushCount());

  const double phys_ms =
      std::chrono::duration<double, std::milli>(t1 - t0).count();
  const double log_ms =
      std::chrono::duration<double, std::milli>(t2 - t1).count();
  std::printf(
      "[ChunkCompactionBench] 1M rows x 12 payload cols (8%% filter -> 5%% "
      "join, flushes=%llu): physical=%.2f ms -> logical=%.2f ms (%.2fx)\n",
      static_cast<unsigned long long>(log_comp.FlushCount()), phys_ms, log_ms,
      phys_ms / log_ms);

  EXPECT_LT(log_ms, phys_ms);
}

}  // namespace
}  // namespace tinylamb
