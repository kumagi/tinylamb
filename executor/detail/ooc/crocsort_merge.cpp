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

#include "executor/detail/ooc/crocsort_merge.hpp"

#include <algorithm>
#include <atomic>
#include <cmath>
#include <cstdlib>
#include <cstring>
#include <queue>
#include <string_view>

namespace tinylamb {
namespace {

std::atomic<uint64_t> g_crocsort_huffman_steps{0};
std::atomic<uint64_t> g_crocsort_prefix_decisions{0};

constexpr uint8_t kTagSignedInt = 1;
constexpr uint8_t kTagUnsignedInt = 2;
constexpr uint8_t kTagDate = 3;
constexpr uint8_t kTagDouble = 4;
constexpr uint8_t kTagVarChar = 5;

inline uint64_t EncodeDoubleOrderPreserving(double d) noexcept {
  // Canonicalize -0.0 -> +0.0 and all NaNs to a single canonical quiet NaN
  // sorting greater than +inf (matching SortKeyOrder::Compare).
  if (std::isnan(d)) {
    return 0xFFFFFFFFFFFFFFFFULL;
  }
  if (d == 0.0) {
    d = 0.0;
  }
  uint64_t bits = 0;
  std::memcpy(&bits, &d, sizeof(bits));
  if ((bits & (uint64_t{1} << 63)) != 0) {
    return ~bits;
  }
  return bits ^ (uint64_t{1} << 63);
}

inline size_t OptimalHuffmanGroupSize(size_t n, size_t fan_in) noexcept {
  if (fan_in < 2 || n <= fan_in) {
    return n;
  }
  const size_t rem = (n - 1) % (fan_in - 1);
  return (rem == 0) ? fan_in : (rem + 1);
}

}  // namespace

bool CrocSortMergeEnabled() noexcept {
  const char* env = std::getenv("TINYLAMB_DISABLE_CROCSORT_MERGE");
  if (env == nullptr || env[0] == '\0') {
    return true;
  }
  return !(env[0] == '1' || env[0] == 't' || env[0] == 'T');
}

uint64_t CrocSortHuffmanSteps() noexcept {
  return g_crocsort_huffman_steps.load(std::memory_order_relaxed);
}

uint64_t CrocSortPrefixDecisions() noexcept {
  return g_crocsort_prefix_decisions.load(std::memory_order_relaxed);
}

void RecordCrocSortHuffmanStep() noexcept {
  g_crocsort_huffman_steps.fetch_add(1, std::memory_order_relaxed);
}

void RecordCrocSortPrefixDecision() noexcept {
  g_crocsort_prefix_decisions.fetch_add(1, std::memory_order_relaxed);
}

void ResetCrocSortStats() noexcept {
  g_crocsort_huffman_steps.store(0, std::memory_order_relaxed);
  g_crocsort_prefix_decisions.store(0, std::memory_order_relaxed);
}

std::vector<size_t> SelectHuffmanMergeGroup(
    std::span<const uint64_t> run_bytes, size_t fan_in) {
  const size_t n = run_bytes.size();
  if (n == 0 || fan_in < 2 || n <= fan_in) {
    return {};
  }
  const size_t k = OptimalHuffmanGroupSize(n, fan_in);
  // Order-preserving CrocSort Huffman selection: choose the contiguous window
  // [best_start .. best_start + k - 1] with minimum total byte weight so
  // replacing the window in-place preserves cross-run tie-breaking stability.
  uint64_t window_sum = 0;
  for (size_t i = 0; i < k; ++i) {
    window_sum += run_bytes[i];
  }
  size_t best_start = 0;
  uint64_t best_sum = window_sum;
  for (size_t i = k; i < n; ++i) {
    window_sum += run_bytes[i] - run_bytes[i - k];
    if (window_sum < best_sum) {
      best_sum = window_sum;
      best_start = i - k + 1;
    }
  }
  std::vector<size_t> selected;
  selected.reserve(k);
  for (size_t i = 0; i < k; ++i) {
    selected.push_back(best_start + i);
  }
  return selected;
}

uint64_t SimulateHuffmanIntermediateMergeBytes(
    std::span<const uint64_t> run_bytes, size_t fan_in) {
  if (fan_in < 2 || run_bytes.size() <= fan_in) {
    return 0;
  }
  std::priority_queue<uint64_t, std::vector<uint64_t>, std::greater<uint64_t>>
      pq(run_bytes.begin(), run_bytes.end());
  uint64_t total_intermediate = 0;
  while (pq.size() > fan_in) {
    const size_t k = OptimalHuffmanGroupSize(pq.size(), fan_in);
    uint64_t merged = 0;
    for (size_t i = 0; i < k; ++i) {
      merged += pq.top();
      pq.pop();
    }
    total_intermediate += merged;
    pq.push(merged);
  }
  return total_intermediate;
}

uint64_t SimulateFifoIntermediateMergeBytes(
    std::span<const uint64_t> run_bytes, size_t fan_in) {
  if (fan_in < 2 || run_bytes.size() <= fan_in) {
    return 0;
  }
  std::vector<uint64_t> cur(run_bytes.begin(), run_bytes.end());
  uint64_t total_intermediate = 0;
  while (cur.size() > fan_in) {
    std::vector<uint64_t> next;
    for (size_t i = 0; i < cur.size(); i += fan_in) {
      const size_t end = std::min(cur.size(), i + fan_in);
      uint64_t merged = 0;
      for (size_t j = i; j < end; ++j) {
        merged += cur[j];
      }
      if (end - i > 1) {
        total_intermediate += merged;
      }
      next.push_back(merged);
    }
    cur = std::move(next);
  }
  return total_intermediate;
}

CrocSortKeyPrefix EncodeCrocSortKeyPrefix(
    const Value& v, bool ascending, bool nulls_first,
    bool allow_varchar_prefix) noexcept {
  CrocSortKeyPrefix p;
  if (v.IsNull()) {
    p.null_rank = nulls_first ? 0 : 2;
    p.type_tag = 0;
    p.valid = true;
    return p;
  }
  p.null_rank = 1;
  uint64_t u = 0;
  switch (v.type) {
    case ValueType::kInt64:
      if (v.IsUnsigned()) {
        p.type_tag = kTagUnsignedInt;
        u = static_cast<uint64_t>(v.value.int_value);
      } else {
        p.type_tag = kTagSignedInt;
        u = static_cast<uint64_t>(v.value.int_value) ^ (uint64_t{1} << 63);
      }
      break;
    case ValueType::kDate:
      p.type_tag = kTagDate;
      u = static_cast<uint64_t>(v.value.int_value) ^ (uint64_t{1} << 63);
      break;
    case ValueType::kDouble:
      p.type_tag = kTagDouble;
      u = EncodeDoubleOrderPreserving(v.value.double_value);
      break;
    case ValueType::kVarChar: {
      if (!allow_varchar_prefix || v.IsInterval()) {
        p.valid = false;
        return p;
      }
      p.type_tag = kTagVarChar;
      const std::string_view sv = v.value.varchar_value;
      const size_t n = std::min<size_t>(sv.size(), 8);
      for (size_t i = 0; i < n; ++i) {
        u |= static_cast<uint64_t>(static_cast<unsigned char>(sv[i]))
             << ((7 - i) * 8);
      }
      break;
    }
    default:
      p.valid = false;
      return p;
  }
  p.key = ascending ? u : ~u;
  p.valid = true;
  return p;
}

}  // namespace tinylamb
