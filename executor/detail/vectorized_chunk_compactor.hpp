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

#ifndef TINYLAMB_EXECUTOR_DETAIL_VECTORIZED_CHUNK_COMPACTOR_HPP
#define TINYLAMB_EXECUTOR_DETAIL_VECTORIZED_CHUNK_COMPACTOR_HPP

#include <array>
#include <cstddef>
#include <cstdint>
#include <vector>

namespace tinylamb {

// Data Chunk Compaction in Vectorized Execution
// (Yiming Qiao, Huanchen Zhang — SIGMOD 2025 / DuckDB).
//
// Addresses the small-chunk degradation problem in vectorized pipelines where
// selective filters or hash joins produce sparse chunks (count << vector_size):
// 1. AdaptiveCompactionController: dynamically selects the fill threshold
//    (fraction of vector_size) online using an epsilon-greedy / EMA cost model
//    measuring nanoseconds per output tuple across candidate thresholds.
// 2. LogicalChunkCompactor: accumulates compact logical row references
//    (chunk_id, row_idx, join_key) across sparse input chunks without copying
//    wide payload columns, flushing a full-width dense batch once the adaptive
//    threshold is reached so downstream operators enjoy full vectorization
//    while payload materialization is deferred to final survivors.

struct VectorizedWideChunk {
  uint32_t chunk_id{0};
  uint32_t count{0};
  std::vector<int64_t> join_keys;
  std::vector<std::vector<int64_t>> payload_cols;
};

struct LogicalRowRef {
  uint32_t chunk_id{0};
  uint32_t row_idx{0};
};

class AdaptiveCompactionController {
 public:
  static constexpr size_t kNumArms = 5;
  static constexpr std::array<double, kNumArms> kCandidateRatios = {
      0.0, 0.25, 0.50, 0.75, 1.0};

  explicit AdaptiveCompactionController(size_t vector_size = 2048);

  // Selects the active compaction threshold (in rows) for the next window.
  [[nodiscard]] size_t CurrentThresholdRows() const noexcept;
  [[nodiscard]] size_t CurrentArm() const noexcept { return active_arm_; }

  // Records observed execution cost (nanoseconds) and tuples processed for the
  // current arm and updates the active arm online.
  void ObserveWindow(uint64_t elapsed_ns, size_t tuples_processed) noexcept;

  [[nodiscard]] double ArmCostPerTupleNs(size_t arm) const noexcept {
    return arm < kNumArms ? ema_ns_per_tuple_[arm] : 0.0;
  }

 private:
  size_t vector_size_{2048};
  size_t active_arm_{3};  // Start near 0.75 * vector_size
  uint64_t total_windows_{0};
  std::array<uint64_t, kNumArms> arm_samples_{};
  std::array<double, kNumArms> ema_ns_per_tuple_{};
};

class LogicalChunkCompactor {
 public:
  explicit LogicalChunkCompactor(size_t vector_size = 2048,
                                 size_t threshold_rows = 1536);

  void SetThresholdRows(size_t threshold_rows) noexcept;
  [[nodiscard]] size_t ThresholdRows() const noexcept {
    return threshold_rows_;
  }
  [[nodiscard]] size_t BufferedRows() const noexcept { return keys_.size(); }

  // Appends selected rows from `chunk` into the logical compaction buffer
  // without copying any payload columns. Whenever buffered rows reach
  // `threshold_rows_`, invokes `flush_fn(keys, refs)` and resets the buffer.
  template <typename FlushFn>
  void AppendSelected(const VectorizedWideChunk& chunk,
                      const uint32_t* sel_indices, size_t sel_count,
                      FlushFn&& flush_fn) {
    if (sel_count == 0) {
      return;
    }
    if (threshold_rows_ == 0) {
      // Bypass compaction: pass through directly.
      keys_.clear();
      refs_.clear();
      for (size_t i = 0; i < sel_count; ++i) {
        const uint32_t r = sel_indices[i];
        keys_.push_back(chunk.join_keys[r]);
        refs_.push_back({chunk.chunk_id, r});
      }
      Flush(flush_fn);
      return;
    }

    size_t pos = 0;
    while (pos < sel_count) {
      const size_t space =
          (keys_.size() < vector_size_) ? (vector_size_ - keys_.size()) : 0;
      const size_t take = (sel_count - pos < space) ? (sel_count - pos) : space;
      const int64_t* src_keys = chunk.join_keys.data();
      const uint32_t cid = chunk.chunk_id;
      for (size_t i = 0; i < take; ++i) {
        const uint32_t r = sel_indices[pos + i];
        keys_.push_back(src_keys[r]);
        refs_.push_back({cid, r});
      }
      pos += take;
      if (keys_.size() >= threshold_rows_) {
        Flush(flush_fn);
      }
    }
  }

  // Flushes any remaining buffered logical rows at end-of-stream.
  template <typename FlushFn>
  void Flush(FlushFn&& flush_fn) {
    if (keys_.empty()) {
      return;
    }
    ++flushes_;
    total_emitted_rows_ += keys_.size();
    flush_fn(keys_, refs_);
    keys_.clear();
    refs_.clear();
  }

  [[nodiscard]] uint64_t FlushCount() const noexcept { return flushes_; }
  [[nodiscard]] uint64_t TotalEmittedRows() const noexcept {
    return total_emitted_rows_;
  }

 private:
  size_t vector_size_{2048};
  size_t threshold_rows_{1536};
  std::vector<int64_t> keys_;
  std::vector<LogicalRowRef> refs_;
  uint64_t flushes_{0};
  uint64_t total_emitted_rows_{0};
};

// Baseline physical compactor for benchmarking: copies all payload columns
// eagerly into a dense staging chunk whenever buffered rows reach threshold.
class PhysicalChunkCompactor {
 public:
  PhysicalChunkCompactor(size_t num_payload_cols, size_t vector_size = 2048,
                         size_t threshold_rows = 1536);

  template <typename FlushFn>
  void AppendSelected(const VectorizedWideChunk& chunk,
                      const uint32_t* sel_indices, size_t sel_count,
                      FlushFn&& flush_fn) {
    size_t pos = 0;
    while (pos < sel_count) {
      const size_t space = (staging_.join_keys.size() < vector_size_)
                               ? (vector_size_ - staging_.join_keys.size())
                               : 0;
      const size_t take = (sel_count - pos < space) ? (sel_count - pos) : space;
      for (size_t i = 0; i < take; ++i) {
        const uint32_t r = sel_indices[pos + i];
        staging_.join_keys.push_back(chunk.join_keys[r]);
      }
      for (size_t c = 0; c < staging_.payload_cols.size(); ++c) {
        const int64_t* src = chunk.payload_cols[c].data();
        auto& dst = staging_.payload_cols[c];
        for (size_t i = 0; i < take; ++i) {
          dst.push_back(src[sel_indices[pos + i]]);
        }
      }
      pos += take;
      if (staging_.join_keys.size() >= threshold_rows_) {
        Flush(flush_fn);
      }
    }
  }

  template <typename FlushFn>
  void Flush(FlushFn&& flush_fn) {
    if (staging_.join_keys.empty()) {
      return;
    }
    staging_.count = static_cast<uint32_t>(staging_.join_keys.size());
    ++flushes_;
    flush_fn(staging_);
    staging_.join_keys.clear();
    for (auto& col : staging_.payload_cols) {
      col.clear();
    }
    staging_.count = 0;
  }

  [[nodiscard]] uint64_t FlushCount() const noexcept { return flushes_; }

 private:
  size_t vector_size_{2048};
  size_t threshold_rows_{1536};
  VectorizedWideChunk staging_;
  uint64_t flushes_{0};
};

}  // namespace tinylamb

#endif  // TINYLAMB_EXECUTOR_DETAIL_VECTORIZED_CHUNK_COMPACTOR_HPP
