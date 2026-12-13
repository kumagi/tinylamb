/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/runtime_filter_cost_model.hpp"

#include <algorithm>
#include <cmath>
#include <limits>

namespace tinylamb::relational_detail {

static_assert(sizeof(RuntimeFilterCostParams) ==
                  RuntimeFilterCostParams::kParameterCount * sizeof(double),
              "RuntimeFilterCostParams degree-of-freedom ratchet violated: "
              "every parameter must be accounted for and calibrated");

const RuntimeFilterCostParams& DefaultRuntimeFilterCostParams() noexcept {
  static constexpr RuntimeFilterCostParams kDefault{};
  return kDefault;
}

RuntimeFilterCostBreakdown EvaluateRuntimeFilterBenefit(
    const RuntimeFilterCostInput& input,
    const RuntimeFilterCostParams& params) noexcept {
  RuntimeFilterCostBreakdown out;
  const double dop =
      static_cast<double>(std::max<size_t>(1, input.effective_dop));
  const double prior_pass = std::clamp(input.prior_pass_rate, 0.0, 1.0);
  const double range_prune = std::clamp(input.range_prune_fraction, 0.0, 1.0);

  const bool target_known =
      input.target_rows != std::numeric_limits<size_t>::max();
  // When target cardinality is unmeasured, an unfiltered driver cannot assume a
  // larger probe side; a selective driver conservatively assumes at least the
  // driver size (or 2x on small selective dims).
  const double effective_target_rows =
      target_known
          ? static_cast<double>(input.target_rows)
          : (input.driver_is_selective
                 ? std::max(static_cast<double>(input.driver_rows) * 2.0, 256.0)
                 : static_cast<double>(input.driver_rows));

  const double candidate_probe_rows = effective_target_rows * prior_pass;
  const double rows_after_range = candidate_probe_rows * (1.0 - range_prune);

  // Estimate key-domain overlap / true match fraction on remaining probe rows.
  double true_overlap = 1.0;
  if (input.proven_empty && !input.sample_empty_only) {
    true_overlap = 0.0;
  } else if (input.domain_coverage >= 0.0) {
    true_overlap = std::clamp(input.domain_coverage, 0.0, 1.0);
  } else {
    const double est_driver_keys =
        input.driver_distinct_keys > 0
            ? static_cast<double>(input.driver_distinct_keys)
            : static_cast<double>(input.driver_rows);
    if (input.target_distinct_keys > 0) {
      true_overlap = std::clamp(
          est_driver_keys / static_cast<double>(input.target_distinct_keys),
          0.0, 1.0);
    } else if (input.target_key_is_unique && target_known &&
               effective_target_rows > 0.0) {
      true_overlap =
          std::clamp(est_driver_keys / effective_target_rows, 0.0, 1.0);
    } else if (effective_target_rows > 0.0) {
      const double ratio =
          static_cast<double>(input.driver_rows) / effective_target_rows;
      true_overlap = input.driver_is_selective
                         ? std::clamp(std::min(0.5, ratio), 0.0, 1.0)
                         : std::clamp(ratio * 1.5, 0.0, 1.0);
    }
    if (!input.driver_is_selective && input.domain_coverage < 0.0 &&
        input.target_distinct_keys == 0 && !input.target_key_is_unique) {
      // Unfiltered foreign/primary key domains typically cover most of the
      // probe key domain unless the build table is tiny relative to probe.
      true_overlap = std::max(true_overlap, 0.85);
    }
  }

  const double fpr =
      (input.proven_empty && !input.sample_empty_only)
          ? 0.0
          : (input.uses_bloom
                 ? std::clamp(params.bloom_false_positive_rate, 0.0, 1.0)
                 : 0.0);
  const double membership_pass = true_overlap + ((1.0 - true_overlap) * fpr);
  const double total_pass_rate =
      (input.proven_empty && !input.sample_empty_only)
          ? 0.0
          : std::clamp((1.0 - range_prune) * membership_pass, 0.0, 1.0);
  const double incremental_reject_rate = 1.0 - total_pass_rate;
  out.expected_pass_rate = total_pass_rate;

  // Added cost: serial build (charged once; zero when reusing an already-built
  // driver filter) + distribution + parallel per-row probe check on rows not
  // skipped by block/ZoneMap range pruning.
  if (!input.filter_already_built) {
    const auto d_rows = static_cast<double>(input.driver_rows);
    out.key_extract_cost = d_rows * params.key_extract_per_driver_row;
    out.build_cost = d_rows * params.filter_build_per_driver_row;
  }
  out.distribute_cost =
      (input.driver_rows == 0 && input.proven_empty)
          ? 0.0
          : (params.filter_distribute_fixed * (dop > 1.0 ? 1.0 : 0.25));
  out.probe_check_cost =
      (input.proven_empty && !input.sample_empty_only)
          ? 0.0
          : ((rows_after_range * params.filter_check_per_probe_row) / dop);
  out.added_cost = out.key_extract_cost + out.build_cost + out.distribute_cost +
                   out.probe_check_cost;

  // Saved cost: block reads avoided via range pruning + projected cell decodes
  // avoided (0 if filter runs after row decode!) + downstream hash probe &
  // tuple materialization avoided, scaled by effective DOP for elapsed cost.
  const double range_pruned_rows = candidate_probe_rows * range_prune;
  const double total_rejected_rows =
      candidate_probe_rows * incremental_reject_rate;
  const double projected_cols =
      static_cast<double>(std::max<size_t>(1, input.target_projected_cols));

  out.block_read_saving =
      (range_pruned_rows * params.block_read_per_probe_row) / dop;
  out.decode_saving = input.check_before_decode
                          ? ((total_rejected_rows * projected_cols *
                              params.value_decode_per_projected_cell) /
                             dop)
                          : 0.0;
  out.downstream_saving =
      (total_rejected_rows * params.downstream_probe_per_surviving_row) / dop;
  out.saved_cost =
      out.block_read_saving + out.decode_saving + out.downstream_saving;

  out.net_benefit = out.saved_cost - out.added_cost;
  out.profitable = out.net_benefit > 0.0;

  if (input.proven_empty && !input.sample_empty_only) {
    out.reason = out.profitable ? "proven_empty_build" : "empty_probe_target";
  } else if (out.profitable) {
    out.reason = input.filter_already_built ? "reused_positive_net_benefit"
                                            : "positive_net_benefit";
  } else if (total_pass_rate >= 0.95) {
    out.reason = "near_full_domain_overlap";
  } else {
    out.reason = "build_and_check_exceed_saving";
  }
  return out;
}

}  // namespace tinylamb::relational_detail
