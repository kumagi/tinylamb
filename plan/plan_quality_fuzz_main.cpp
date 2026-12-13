/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <limits>
#include <optional>
#include <random>
#include <string_view>

#include "common/json_string.hpp"
#include "plan/plan_quality_fuzzer.hpp"

namespace {
using namespace tinylamb::quality;
template <typename T>
bool Parse(std::string_view text, T& value, int base = 10) {
  const auto end = text.data() + text.size();
  const auto result = std::from_chars(text.data(), end, value, base);
  return result.ec == std::errc{} && result.ptr == end;
}

int Usage() {
  std::cerr << "usage: plan_quality_fuzz [--jsonl] [--seed N] [--iterations N] "
               "[--case "
               "16_HEX_DIGITS] [--max-q-error N] [--max-drift N] "
               "[--max-intermediate-ratio N]\n";
  return 2;
}
}  // namespace

int main(int argc, char** argv) {
  using namespace tinylamb::quality;
  bool jsonl = false;
  uint64_t seed = 1, iterations = 100;
  uint64_t limit = std::numeric_limits<uint64_t>::max();
  uint64_t drift_limit = limit, intermediate_limit = limit;
  std::optional<Input> replay;
  for (int i = 1; i < argc; ++i) {
    const std::string_view key = argv[i];
    if (key == "--jsonl") {
      jsonl = true;
      continue;
    }
    if (++i == argc) return Usage();
    const std::string_view value = argv[i];
    if (key == "--seed") {
      if (!Parse(value, seed)) return Usage();
    } else if (key == "--iterations") {
      if (!Parse(value, iterations) || !iterations) return Usage();
    } else if (key == "--max-q-error") {
      if (!Parse(value, limit) || !limit) return Usage();
    } else if (key == "--max-drift") {
      if (!Parse(value, drift_limit) || !drift_limit) return Usage();
    } else if (key == "--max-intermediate-ratio") {
      if (!Parse(value, intermediate_limit) || !intermediate_limit)
        return Usage();
    } else if (key == "--case") {
      Input& bytes = replay.emplace();
      if (value.size() != 2 * bytes.size()) return Usage();
      for (size_t j = 0; j < bytes.size(); ++j)
        if (!Parse(value.substr(j * 2, 2), bytes[j], 16)) return Usage();
    } else
      return Usage();
  }
  std::mt19937_64 rng(seed);
  if (replay) iterations = 1;
  double worst = 0;
  double max_drift = 1;
  uint64_t changes = 0;
  double max_intermediate = 1;
  Input worst_input{}, changed_input{}, intermediate_input{};
  for (uint64_t i = 0; i < iterations; ++i) {
    Input input{};
    if (replay)
      input = *replay;
    else
      for (auto& b : input) b = static_cast<uint8_t>(rng());
    auto r = Check(input, replay.has_value());
    if (r.q_error > worst) {
      worst = r.q_error;
      worst_input = input;
    }
    if (r.drift > 1) ++changes;
    if (r.drift > max_drift) {
      max_drift = r.drift;
      changed_input = input;
    }
    if (r.IntermediateRatio() > max_intermediate) {
      max_intermediate = r.IntermediateRatio();
      intermediate_input = input;
    }
    if (r.failure.empty()) {
      std::string_view problem;
      if (r.drift > static_cast<double>(drift_limit))
        problem = "equivalent plan drift limit exceeded";
      else if (r.q_error > static_cast<double>(limit))
        problem = "q-error limit exceeded";
      else if (r.IntermediateRatio() > static_cast<double>(intermediate_limit))
        problem = "intermediate size ratio limit exceeded";
      if (!problem.empty()) {
        if (r.trace.empty()) r = Check(input, true);
        r.failure = problem;
      }
    }
    if (jsonl) {
      using tinylamb::json_text::EncodeJsonString;
      std::cout << std::setprecision(std::numeric_limits<double>::max_digits10)
                << R"({"case":")" << Hex(input) << R"(","score":)" << r.score
                << R"(,"estimated":)" << r.estimated << R"(,"actual":)"
                << r.actual << R"(,"q_error":)" << r.q_error << R"(,"drift":)"
                << r.drift << R"(,"variant":)" << EncodeJsonString(r.variant)
                << R"(,"intermediate":)" << r.intermediate
                << R"(,"best_connected":)" << r.best_intermediate
                << R"(,"failure":)" << EncodeJsonString(r.failure) << "}\n";
    }
    if (replay || !r.failure.empty()) {
      std::cerr << "case=" << Hex(input) << " score=" << r.score
                << " estimated=" << r.estimated << " actual=" << r.actual
                << " q_error=" << r.q_error << " candidates=" << r.candidates
                << " intermediate=" << r.intermediate
                << " best_connected=" << r.best_intermediate
                << " drift=" << r.drift << " " << r.variant << " " << r.failure
                << "\n"
                << r.trace << "\n";
      if (!r.failure.empty()) return 1;
    }
  }
  auto& summary = jsonl ? std::cerr : std::cout;
  summary << "cases=" << iterations << " seed=" << seed
          << " worst_q_error=" << worst << " replay=--case " << Hex(worst_input)
          << "\n";
  summary << "changed_cases=" << changes << " worst_drift=" << max_drift;
  if (changes) summary << " replay=--case " << Hex(changed_input);
  summary << "\nworst_intermediate_ratio=" << max_intermediate;
  if (max_intermediate > 1)
    summary << " replay=--case " << Hex(intermediate_input);
  summary << "\n";
}
