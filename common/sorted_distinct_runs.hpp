/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_SORTED_DISTINCT_RUNS_HPP
#define TINYLAMB_SORTED_DISTINCT_RUNS_HPP

#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <functional>
#include <memory>
#include <numeric>
#include <optional>
#include <span>
#include <vector>

#include "common/status_or.hpp"

namespace tinylamb {

// Exact external union of sorted uint64 runs via binary carries (<= log2(runs)
// open files; merges open at most 3 files with fixed-size I/O buffers).
class SortedDistinctRuns {
 public:
  Status Add(std::span<const uint64_t> sorted);
  Status Absorb(SortedDistinctRuns&& other);
  Status ForEach(const std::function<void(uint64_t)>& consume);
  [[nodiscard]] bool Empty() const { return levels_.empty(); }

  [[nodiscard]] size_t RunCountForTest() const {
    size_t count = 0;
    for (const auto& run : levels_) {
      count += run.has_value() ? 1 : 0;
    }
    return count;
  }
  [[nodiscard]] uint64_t RetainedCountForTest() const {
    uint64_t count = 0;
    for (const auto& run : levels_) {
      count += run.has_value() ? run->count : 0;
    }
    return count;
  }

  void SetFailNextMergeForTest(bool fail) { fail_next_merge_for_test_ = fail; }
  Status MergeSelfForTest();

 private:
  struct CloseFile {
    void operator()(std::FILE* file) const {
      if (file != nullptr) {
        // NOLINTNEXTLINE(cppcoreguidelines-owning-memory)
        static_cast<void>(std::fclose(file));
      }
    }
  };
  using File = std::unique_ptr<std::FILE, CloseFile>;
  struct Run {
    File file;
    uint64_t count{0};
  };

  StatusOr<Run> Merge(const Run& left, const Run& right);
  Status Insert(Run run, size_t level);

  bool fail_next_merge_for_test_{false};
  std::vector<std::optional<Run>> levels_;
};

}  // namespace tinylamb
#endif  // TINYLAMB_SORTED_DISTINCT_RUNS_HPP
