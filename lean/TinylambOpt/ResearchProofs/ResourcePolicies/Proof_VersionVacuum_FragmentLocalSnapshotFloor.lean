import TinylambOpt.ResearchProofs.SharedPairs.Pair_258e9c2c58
import TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum

open TinylambOpt.ResearchProofs.SharedPairs.Pair_258e9c2c58.V1 (find_none_all find_some_prefix not_le_of_bool_false sparse_winner sweep_inj sweep_inj_le sweep_nodup winner_dense_eq winner_filter_eq_none_of_all_late winner_filter_of_prefix winner_of_prefix)
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

/-!
Proof contribution for ResourcePolicies_VersionVacuum_FragmentLocalSnapshotFloor. The theorem below
records a planning or execution decision that preserves the modeled
SQL result, or an explicit counterexample when the proposed rewrite is
unsound.
-/


namespace TinylambOpt.ResearchProofs.ResourcePolicies.VersionVacuum.Goal_FragmentLocalSnapshotFloor

open TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum

set_option maxHeartbeats 0
set_option maxRecDepth 10000
open TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum

namespace VacuumHelpers
end VacuumHelpers
open VacuumHelpers







theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum.FragmentLocalSnapshotFloor.Goal := by
  intro a b f s habord hfs
  have horda : ordered a := by
    unfold ordered at habord ⊢
    exact List.Pairwise.sublist (List.sublist_append_left a b) habord
  have hordb : ordered b := by
    unfold ordered at habord ⊢
    exact List.Pairwise.sublist (List.sublist_append_right a b) habord
  cases hwa : winner a s with
  | some v =>
      have hwda : winner (dense a f) s = some v := by
        rw [winner_dense_eq horda hfs, hwa]
      have hwab : winner (a ++ b) s = some v := by
        unfold winner
        rw [List.find?_append]
        rw [show (a.find? (fun v : Version => decide (v.stamp ≤ s))) = some v by simpa [winner] using hwa]
        simp
      have hwcomb : winner (dense a f ++ dense b f) s = some v := by
        unfold winner
        rw [List.find?_append]
        rw [show (dense a f).find? (fun v : Version => decide (v.stamp ≤ s)) = some v by
          simpa [winner] using hwda]
        simp
      unfold readAt
      simp [hwcomb, hwab]
  | none =>
      have halt := find_none_all hwa
      have hfa : a.filter (fun u : Version => f < u.stamp) = a := by
        apply List.filter_eq_self.mpr
        intro u hu
        have hgt := halt u hu
        simp [show f < u.stamp by omega]
      have hwa_f : (winner a f).toList = [] := by
        cases hwf : winner a f with
        | none => simp [hwf]
        | some w =>
            have hwmem : w ∈ a := List.mem_of_find?_eq_some (by simpa [winner] using hwf)
            have hwle_bool : decide (w.stamp ≤ f) = true := by
              simpa [winner] using (List.find?_some (p := fun v : Version => decide (v.stamp ≤ f)) hwf)
            have hwle : w.stamp ≤ f := by simpa using hwle_bool
            have hgt := halt w hwmem
            omega
      have hda : dense a f = a := by
        unfold dense
        simp [hfa, hwa_f]
      have hwab : winner (a ++ b) s = winner b s := by
        unfold winner
        rw [List.find?_append]
        rw [show a.find? (fun v : Version => decide (v.stamp ≤ s)) = none by simpa [winner] using hwa]
        simp
      have hwcomb : winner (dense a f ++ dense b f) s = winner b s := by
        rw [hda]
        unfold winner
        rw [List.find?_append]
        rw [show a.find? (fun v : Version => decide (v.stamp ≤ s)) = none by simpa [winner] using hwa]
        simpa [winner] using (winner_dense_eq hordb hfs)
      unfold readAt
      simp [hwcomb, hwab]
end TinylambOpt.ResearchProofs.ResourcePolicies.VersionVacuum.Goal_FragmentLocalSnapshotFloor
