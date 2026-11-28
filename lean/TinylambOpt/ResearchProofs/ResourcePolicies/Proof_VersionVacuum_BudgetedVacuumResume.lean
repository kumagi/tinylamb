import TinylambOpt.ResearchProofs.SharedPairs.Pair_258e9c2c58
import TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum

open TinylambOpt.ResearchProofs.SharedPairs.Pair_258e9c2c58.V1 (find_none_all find_some_prefix not_le_of_bool_false sparse_winner sweep_inj sweep_inj_le sweep_nodup winner_dense_eq winner_filter_eq_none_of_all_late winner_filter_of_prefix winner_of_prefix)
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

/-!
Proof contribution for ResourcePolicies_VersionVacuum_BudgetedVacuumResume. The theorem below
records a planning or execution decision that preserves the modeled
SQL result, or an explicit counterexample when the proposed rewrite is
unsound.
-/


namespace TinylambOpt.ResearchProofs.ResourcePolicies.VersionVacuum.Goal_BudgetedVacuumResume

open TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum

set_option maxHeartbeats 0
set_option maxRecDepth 10000
open TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum

namespace VacuumHelpers
end VacuumHelpers
open VacuumHelpers







theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum.BudgetedVacuumResume.Goal := by
  intro n stride start a b hn
  unfold visits
  rw [List.range_add]
  simp only [List.map_append]
  congr 1
  rw [List.map_map]
  apply List.map_congr_left
  intro i hi
  have hi_lt : i < b := List.mem_range.mp hi
  have halg : ((start + a * stride) % n + i * stride) % n =
      (start + (a + i) * stride) % n := by
    rw [Nat.add_mul, ← Nat.add_assoc, Nat.add_mod]
    rw [Nat.add_mod]
    simp [Nat.mod_mod]
  exact halg
end TinylambOpt.ResearchProofs.ResourcePolicies.VersionVacuum.Goal_BudgetedVacuumResume
