/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_PLAN_NORMALIZE_PASS_MANAGER_HPP
#define TINYLAMB_PLAN_NORMALIZE_PASS_MANAGER_HPP

#include <chrono>
#include <cstddef>
#include <functional>
#include <string>
#include <utility>
#include <vector>

#include "common/status_or.hpp"

namespace tinylamb::normalize {

struct PassStats {
  std::string name;
  size_t iterations{0};
  size_t rewrites{0};
  int64_t elapsed_us{0};
};

// Deterministic logical normalization PassManager (Stage 1).
// Each pass runs in-place on a plan IR object and returns the number of
// rewrites applied (0 == fixed point). An optional verifier runs after every
// pass that mutates the IR.
template <typename PlanIR>
class PassManager {
 public:
  using PassFn = std::function<StatusOr<size_t>(PlanIR&)>;
  using VerifyFn = std::function<Status(const PlanIR&)>;

  struct PassEntry {
    std::string name;
    PassFn fn;
  };

  void AddPass(std::string name, PassFn fn) {
    passes_.push_back(PassEntry{std::move(name), std::move(fn)});
  }

  void SetVerifier(VerifyFn verify) { verifier_ = std::move(verify); }

  StatusOr<std::vector<PassStats>> Run(PlanIR& ir,
                                       size_t max_rounds = 8) const {
    std::vector<PassStats> stats;
    stats.reserve(passes_.size());
    for (const auto& p : passes_) {
      stats.push_back(PassStats{.name = p.name});
    }
    if (verifier_) {
      RETURN_IF_FAIL(verifier_(ir));
    }
    for (size_t round = 0; round < max_rounds; ++round) {
      size_t round_rewrites = 0;
      for (size_t i = 0; i < passes_.size(); ++i) {
        const auto t0 = std::chrono::steady_clock::now();
        ASSIGN_OR_RETURN(size_t, rewrites, passes_[i].fn(ir));
        const auto t1 = std::chrono::steady_clock::now();
        stats[i].iterations += 1;
        stats[i].rewrites += rewrites;
        stats[i].elapsed_us +=
            std::chrono::duration_cast<std::chrono::microseconds>(t1 - t0)
                .count();
        round_rewrites += rewrites;
        if (rewrites > 0 && verifier_) {
          RETURN_IF_FAIL(verifier_(ir));
        }
      }
      if (round_rewrites == 0) {
        break;
      }
    }
    return stats;
  }

 private:
  std::vector<PassEntry> passes_;
  VerifyFn verifier_;
};

}  // namespace tinylamb::normalize

#endif  // TINYLAMB_PLAN_NORMALIZE_PASS_MANAGER_HPP
