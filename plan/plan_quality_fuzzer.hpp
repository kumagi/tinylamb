/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_PLAN_QUALITY_FUZZER_HPP
#define TINYLAMB_PLAN_QUALITY_FUZZER_HPP

#include <array>
#include <cstddef>
#include <cstdint>
#include <string>

namespace tinylamb::quality {
using Input = std::array<uint8_t, 8>;

struct Report {
  std::string failure;
  // Largest relative change under an equivalent rewrite. Record it even
  // below the optional CLI failure threshold.
  double drift{1};
  std::string variant;
  double intermediate{};
  double best_intermediate{};
  [[nodiscard]] double IntermediateRatio() const {
    return best_intermediate > 0 ? intermediate / best_intermediate : 1;
  }
  double estimated{};
  double actual{};
  double score{};
  double q_error{};
  size_t candidates{};
  std::string trace;
};

std::string Hex(const Input& input);
Report Check(const Input& input, bool include_trace = false);
}  // namespace tinylamb::quality
#endif
