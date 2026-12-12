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

#include "executor/detail/ooc/join_memory_planner.hpp"

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <new>
#include <numeric>
#include <span>
#include <stdexcept>
#include <vector>

#include "common/constants.hpp"
#include "common/spill/spill_store.hpp"

namespace tinylamb {

namespace {

inline uint64_t Mix64(uint64_t x) noexcept {
  x ^= 0x9e3779b97f4a7c15ULL;
  x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
  x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
  return x ^ (x >> 31);
}

size_t NextPow2(size_t v) noexcept {
  size_t p = 16;
  while (p < v) {
    p <<= 1;
  }
  return p;
}

class PartitionBatchHashTable {
 public:
  static constexpr uint32_t kInvalid = std::numeric_limits<uint32_t>::max();

  void Build(const std::vector<AdaptiveExternalHashJoin::PairRow>& rows) {
    payloads_.resize(rows.size());
    next_.assign(rows.size(), kInvalid);
    if (rows.empty()) {
      buckets_.clear();
      mask_ = 0;
      return;
    }
    const size_t cap = NextPow2(rows.size() * 2);
    buckets_.assign(cap, Bucket{});
    mask_ = cap - 1;
    for (size_t i = 0; i < rows.size(); ++i) {
      const uint64_t k = rows[i].key;
      payloads_[i] = rows[i].payload;
      size_t slot = static_cast<size_t>(Mix64(k)) & mask_;
      while (true) {
        Bucket& b = buckets_[slot];
        if (b.head == kInvalid) {
          b.key = k;
          b.head = static_cast<uint32_t>(i);
          break;
        }
        if (b.key == k) {
          next_[i] = b.head;
          b.head = static_cast<uint32_t>(i);
          break;
        }
        slot = (slot + 1) & mask_;
      }
    }
  }

  void Probe(uint64_t key, int64_t probe_payload, uint64_t* matched_pairs,
             int64_t* payload_sum) const noexcept {
    if (buckets_.empty()) {
      return;
    }
    size_t slot = static_cast<size_t>(Mix64(key)) & mask_;
    while (true) {
      const Bucket& b = buckets_[slot];
      if (b.head == kInvalid) {
        return;
      }
      if (b.key == key) {
        uint32_t cur = b.head;
        while (cur != kInvalid) {
          *matched_pairs += 1;
          *payload_sum += payloads_[cur] + probe_payload;
          cur = next_[cur];
        }
        return;
      }
      slot = (slot + 1) & mask_;
    }
  }

 private:
  struct Bucket {
    uint64_t key{0};
    uint32_t head{kInvalid};
  };

  size_t mask_{0};
  std::vector<Bucket> buckets_;
  std::vector<int64_t> payloads_;
  std::vector<uint32_t> next_;
};

struct SpillSlice {
  uint64_t offset{0};
  size_t count{0};
};

constexpr size_t kBytesPerBuildRowInMemory = 48;

}  // namespace

JoinMemoryAllocation AssignConcurrentJoinMemory(
    const std::vector<JoinMemoryDemand>& demands, size_t total_budget_bytes) {
  JoinMemoryAllocation result;
  const size_t n = demands.size();
  result.assigned_bytes.assign(n, 0);
  if (n == 0) {
    return result;
  }

  size_t used = 0;
  for (size_t i = 0; i < n; ++i) {
    const size_t floor_b = std::min(demands[i].min_bytes, demands[i].build_bytes);
    result.assigned_bytes[i] = floor_b;
    used += floor_b;
  }

  size_t remaining = (total_budget_bytes > used) ? (total_budget_bytes - used) : 0;

  std::vector<size_t> order(n);
  std::iota(order.begin(), order.end(), 0);
  std::sort(order.begin(), order.end(), [&](size_t a, size_t b) {
    const double ra =
        demands[a].build_bytes == 0
            ? 0.0
            : static_cast<double>(std::max<size_t>(demands[a].probe_weight, 1)) /
                  static_cast<double>(demands[a].build_bytes);
    const double rb =
        demands[b].build_bytes == 0
            ? 0.0
            : static_cast<double>(std::max<size_t>(demands[b].probe_weight, 1)) /
                  static_cast<double>(demands[b].build_bytes);
    if (ra != rb) {
      return ra > rb;
    }
    return demands[a].build_bytes < demands[b].build_bytes;
  });

  for (size_t idx : order) {
    if (remaining == 0) {
      break;
    }
    const size_t need = demands[idx].build_bytes - result.assigned_bytes[idx];
    const size_t give = std::min(need, remaining);
    result.assigned_bytes[idx] += give;
    remaining -= give;
  }

  double log_sum = 0.0;
  double spill_total = 0.0;
  for (size_t i = 0; i < n; ++i) {
    const double frac =
        demands[i].build_bytes == 0
            ? 1.0
            : std::clamp(static_cast<double>(result.assigned_bytes[i]) /
                             static_cast<double>(demands[i].build_bytes),
                         1e-6, 1.0);
    log_sum += std::log(frac);
    spill_total +=
        static_cast<double>(demands[i].probe_weight) * (1.0 - frac);
  }
  result.pipeline_throughput_score =
      std::exp(log_sum / static_cast<double>(n));
  result.expected_probe_spill = spill_total;
  return result;
}

StatusOr<AdaptiveExternalHashJoin::Stats> AdaptiveExternalHashJoin::Execute(
    const std::vector<PairRow>& build_rows,
    const std::vector<PairRow>& probe_rows, size_t memory_budget_bytes,
    size_t num_partitions, bool adaptive_packing) try {
  Stats stats;
  const size_t p_count = NextPow2(std::max<size_t>(num_partitions, 2));
  const size_t p_mask = p_count - 1;
  stats.num_partitions = p_count;

  const size_t max_in_mem_rows =
      std::max<size_t>(memory_budget_bytes / kBytesPerBuildRowInMemory, 1);

  // Saving Private Hash Join fast path: if the entire build side fits inside
  // `memory_budget_bytes`, skip radix partitioning and spill I/O completely!
  if (adaptive_packing && build_rows.size() <= max_in_mem_rows) {
    stats.initial_in_mem_partitions = p_count;
    PartitionBatchHashTable ht;
    ht.Build(build_rows);
    for (const PairRow& pr : probe_rows) {
      ht.Probe(pr.key, pr.payload, &stats.matched_pairs, &stats.payload_sum);
    }
    return stats;
  }

  // Phase 1: Radix-partition build side.
  std::vector<std::vector<PairRow>> build_parts(p_count);
  for (const PairRow& r : build_rows) {
    const size_t pid = static_cast<size_t>(Mix64(r.key) >> 48) & p_mask;
    build_parts[pid].push_back(r);
  }

  SpillStore spill_store;
  ASSIGN_OR_RETURN(SpillSegmentId, spill_segment,
                   spill_store.AllocateSegment());
  uint64_t write_offset = 0;
  const auto write_partition =
      [&](std::span<const PairRow> rows) -> StatusOr<SpillSlice> {
    const SpillSlice slice{.offset = write_offset, .count = rows.size()};
    if (!rows.empty()) {
      const auto bytes = std::as_bytes(rows);
      RETURN_IF_FAIL(
          spill_store.Append(spill_segment, bytes.data(), bytes.size()));
      write_offset += bytes.size();
    }
    return slice;
  };
  const auto read_partition = [&](SpillSlice slice,
                                  std::vector<PairRow>& rows) -> Status {
    rows.resize(slice.count);
    if (rows.empty()) {
      return Status::kSuccess;
    }
    const auto bytes = std::as_writable_bytes(std::span(rows));
    return spill_store.Read(spill_segment, slice.offset, bytes.data(),
                            bytes.size());
  };

  if (!adaptive_packing) {
    // Baseline: classic GRACE external hash join — spills all build and probe
    // partitions to disk, then reads back one partition at a time.
    std::vector<SpillSlice> spilled_build(p_count);
    for (size_t pid = 0; pid < p_count; ++pid) {
      ASSIGN_OR_RETURN(SpillSlice, slice, write_partition(build_parts[pid]));
      spilled_build[pid] = slice;
      stats.build_rows_spilled += build_parts[pid].size();
      build_parts[pid].clear();
      build_parts[pid].shrink_to_fit();
    }

    std::vector<std::vector<PairRow>> probe_parts(p_count);
    for (const PairRow& r : probe_rows) {
      const size_t pid = static_cast<size_t>(Mix64(r.key) >> 48) & p_mask;
      probe_parts[pid].push_back(r);
    }
    std::vector<SpillSlice> spilled_probe(p_count);
    for (size_t pid = 0; pid < p_count; ++pid) {
      ASSIGN_OR_RETURN(SpillSlice, slice, write_partition(probe_parts[pid]));
      spilled_probe[pid] = slice;
      stats.probe_rows_spilled += probe_parts[pid].size();
      probe_parts[pid].clear();
      probe_parts[pid].shrink_to_fit();
    }

    stats.reprobe_batches = p_count;
    PartitionBatchHashTable ht;
    std::vector<PairRow> b_buf;
    std::vector<PairRow> p_buf;
    for (size_t pid = 0; pid < p_count; ++pid) {
      if (spilled_build[pid].count == 0 || spilled_probe[pid].count == 0) {
        continue;
      }
      RETURN_IF_FAIL(read_partition(spilled_build[pid], b_buf));
      RETURN_IF_FAIL(read_partition(spilled_probe[pid], p_buf));
      ht.Build(b_buf);
      for (const PairRow& pr : p_buf) {
        ht.Probe(pr.key, pr.payload, &stats.matched_pairs, &stats.payload_sum);
      }
    }
    return stats;
  }

  // Phase 2 (Saving Private Hash Join): Pack as many complete build partitions
  // as fit into `memory_budget_bytes` for uninterrupted Initial Probe; spill
  // only the remaining build partitions to disk.
  std::vector<uint8_t> in_initial(p_count, 0);
  std::vector<SpillSlice> spilled_build(p_count);
  size_t loaded_rows = 0;
  for (size_t pid = 0; pid < p_count; ++pid) {
    if (loaded_rows == 0 ||
        loaded_rows + build_parts[pid].size() <= max_in_mem_rows) {
      in_initial[pid] = 1;
      loaded_rows += build_parts[pid].size();
      ++stats.initial_in_mem_partitions;
    } else {
      ASSIGN_OR_RETURN(SpillSlice, slice, write_partition(build_parts[pid]));
      spilled_build[pid] = slice;
      stats.build_rows_spilled += build_parts[pid].size();
      build_parts[pid].clear();
      build_parts[pid].shrink_to_fit();
    }
  }

  std::vector<PairRow> initial_build;
  initial_build.reserve(loaded_rows);
  for (size_t pid = 0; pid < p_count; ++pid) {
    if (in_initial[pid] != 0) {
      initial_build.insert(initial_build.end(), build_parts[pid].begin(),
                           build_parts[pid].end());
      build_parts[pid].clear();
    }
  }

  PartitionBatchHashTable ht;
  ht.Build(initial_build);

  // Phase 3: Initial Probe — in-memory partitions join immediately with ZERO
  // probe spilling; only spilled partitions buffer and flush probe rows.
  std::vector<std::vector<PairRow>> probe_spill_bufs(p_count);
  for (const PairRow& pr : probe_rows) {
    const size_t pid = static_cast<size_t>(Mix64(pr.key) >> 48) & p_mask;
    if (in_initial[pid] != 0) {
      ht.Probe(pr.key, pr.payload, &stats.matched_pairs, &stats.payload_sum);
    } else {
      probe_spill_bufs[pid].push_back(pr);
      ++stats.probe_rows_spilled;
    }
  }

  std::vector<SpillSlice> spilled_probe(p_count);
  for (size_t pid = 0; pid < p_count; ++pid) {
    if (in_initial[pid] == 0 && !probe_spill_bufs[pid].empty()) {
      ASSIGN_OR_RETURN(SpillSlice, slice,
                       write_partition(probe_spill_bufs[pid]));
      spilled_probe[pid] = slice;
      probe_spill_bufs[pid].clear();
      probe_spill_bufs[pid].shrink_to_fit();
    }
  }

  // Phase 4: Batched Partitioned Re-Probe — read spilled build partitions in
  // multi-partition batches fitting in `memory_budget_bytes`.
  size_t next_pid = 0;
  std::vector<PairRow> batch_build;
  std::vector<PairRow> tmp_part;
  std::vector<size_t> batch_pids;
  while (next_pid < p_count) {
    while (next_pid < p_count && in_initial[next_pid] != 0) {
      ++next_pid;
    }
    if (next_pid >= p_count) {
      break;
    }
    batch_build.clear();
    batch_pids.clear();
    size_t batch_rows = 0;
    while (next_pid < p_count) {
      if (in_initial[next_pid] != 0) {
        ++next_pid;
        continue;
      }
      if (!batch_pids.empty() &&
          batch_rows + spilled_build[next_pid].count > max_in_mem_rows) {
        break;
      }
      batch_pids.push_back(next_pid);
      batch_rows += spilled_build[next_pid].count;
      ++next_pid;
    }
    batch_build.reserve(batch_rows);
    for (size_t pid : batch_pids) {
      RETURN_IF_FAIL(read_partition(spilled_build[pid], tmp_part));
      batch_build.insert(batch_build.end(), tmp_part.begin(), tmp_part.end());
    }
    ht.Build(batch_build);
    ++stats.reprobe_batches;
    for (size_t pid : batch_pids) {
      if (spilled_probe[pid].count == 0) {
        continue;
      }
      RETURN_IF_FAIL(read_partition(spilled_probe[pid], tmp_part));
      for (const PairRow& pr : tmp_part) {
        ht.Probe(pr.key, pr.payload, &stats.matched_pairs, &stats.payload_sum);
      }
    }
  }

  return stats;
} catch (const std::bad_alloc&) {
  return StatusError(StatusCode::kMemoryLimitExceeded,
                     "External hash join ran out of memory");
} catch (const std::length_error&) {
  return StatusError(StatusCode::kMemoryLimitExceeded,
                     "External hash join partition exceeds supported size");
}

}  // namespace tinylamb
