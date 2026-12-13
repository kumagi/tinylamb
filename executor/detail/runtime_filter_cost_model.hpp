/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_RUNTIME_FILTER_COST_MODEL_HPP
#define TINYLAMB_EXECUTOR_DETAIL_RUNTIME_FILTER_COST_MODEL_HPP

#include <cstddef>
#include <limits>

namespace tinylamb::relational_detail {

// Audited unit-cost weights for runtime join filter construction and probing
// (overfit.md §5.1, §5.2, §8.4#6). Keep all coefficients in this single struct
// and guard `kParameterCount` so ad-hoc per-query magic numbers cannot creep
// in.
struct RuntimeFilterCostParams {
  static constexpr size_t kParameterCount = 8;

  double key_extract_per_driver_row{0.45};
  double filter_build_per_driver_row{1.15};
  double filter_distribute_fixed{64.0};
  double filter_check_per_probe_row{0.35};
  double block_read_per_probe_row{0.40};
  double value_decode_per_projected_cell{0.55};
  double downstream_probe_per_surviving_row{1.50};
  double bloom_false_positive_rate{0.033};
};

struct RuntimeFilterCostInput {
  size_t driver_rows{0};
  size_t driver_distinct_keys{0};
  size_t target_rows{std::numeric_limits<size_t>::max()};
  size_t target_distinct_keys{0};
  size_t target_projected_cols{1};
  double domain_coverage{-1.0};  // < 0 when pre-build (estimated from stats)
  double prior_pass_rate{1.0};   // fraction surviving earlier filters in (0, 1]
  double range_prune_fraction{
      0.0};  // fraction pruned by MinMax [lo, hi] blocks
  bool filter_already_built{false};
  bool check_before_decode{true};
  bool driver_is_selective{false};
  bool target_key_is_unique{false};
  bool proven_empty{false};
  bool sample_empty_only{false};
  bool uses_bloom{false};
  size_t effective_dop{1};
};

struct RuntimeFilterCostBreakdown {
  double key_extract_cost{0.0};
  double build_cost{0.0};
  double distribute_cost{0.0};
  double probe_check_cost{0.0};
  double added_cost{0.0};

  double block_read_saving{0.0};
  double decode_saving{0.0};
  double downstream_saving{0.0};
  double saved_cost{0.0};

  double net_benefit{0.0};
  double expected_pass_rate{1.0};
  bool profitable{false};
  const char* reason{"unprofitable"};
};

[[nodiscard]] const RuntimeFilterCostParams&
DefaultRuntimeFilterCostParams() noexcept;

// Pure cost-benefit evaluation of a candidate runtime filter (direct neighbor
// or transitive equivalence-class driver). Never reads or mutates relations.
[[nodiscard]] RuntimeFilterCostBreakdown EvaluateRuntimeFilterBenefit(
    const RuntimeFilterCostInput& input,
    const RuntimeFilterCostParams& params =
        DefaultRuntimeFilterCostParams()) noexcept;

}  // namespace tinylamb::relational_detail

#endif  // TINYLAMB_EXECUTOR_DETAIL_RUNTIME_FILTER_COST_MODEL_HPP
