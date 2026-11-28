import TinylambOpt.ResearchProofs.SharedPairs.Pair_258e9c2c58
import TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum

open TinylambOpt.ResearchProofs.SharedPairs.Pair_258e9c2c58.V1 (find_none_all find_some_prefix not_le_of_bool_false sparse_winner sweep_inj sweep_inj_le sweep_nodup winner_dense_eq winner_filter_eq_none_of_all_late winner_filter_of_prefix winner_of_prefix)
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

/-!
Proof contribution for ResourcePolicies_VersionVacuum_CoprimeVacuumSweep. The theorem below
records a planning or execution decision that preserves the modeled
SQL result, or an explicit counterexample when the proposed rewrite is
unsound.
-/


namespace TinylambOpt.ResearchProofs.ResourcePolicies.VersionVacuum.Goal_CoprimeVacuumSweep

open TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum

set_option maxHeartbeats 0
set_option maxRecDepth 10000
open TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum

namespace VacuumHelpers
end VacuumHelpers
open VacuumHelpers







theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum.CoprimeVacuumSweep.Goal := by
  intro n stride start hn hcop
  have hnd : (visits n stride start n).Nodup := sweep_nodup hn hcop
  apply (List.perm_ext_iff_of_nodup hnd (List.nodup_range : (List.range n).Nodup)).2
  intro a
  constructor
  · intro ha
    unfold visits at ha
    rw [List.mem_map] at ha
    rcases ha with ⟨i, hi, rfl⟩
    exact List.mem_range.mpr (Nat.mod_lt _ hn)
  · intro ha
    have han : a < n := List.mem_range.mp ha
    by_cases hmem : a ∈ visits n stride start n
    · exact hmem
    have hsub : visits n stride start n ⊆ (List.range n).erase a := by
      intro b hb
      rw [List.mem_erase_of_ne]
      · exact List.mem_range.mpr (by
          unfold visits at hb
          rw [List.mem_map] at hb
          rcases hb with ⟨i, hi, rfl⟩
          exact Nat.mod_lt _ hn)
      · intro hba
        apply hmem
        simpa [hba] using hb

    have hle := List.Nodup.length_le_of_subset hnd hsub
    have hlen : (visits n stride start n).length = n := by
      unfold visits
      simp
    rw [hlen] at hle
    have herase : ((List.range n).erase a).length = n - 1 := by
      rw [List.length_erase_of_mem ha, List.length_range]
    rw [herase] at hle
    omega
end TinylambOpt.ResearchProofs.ResourcePolicies.VersionVacuum.Goal_CoprimeVacuumSweep
