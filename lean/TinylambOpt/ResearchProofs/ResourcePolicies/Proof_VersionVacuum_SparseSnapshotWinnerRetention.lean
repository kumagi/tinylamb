import TinylambOpt.ResearchProofs.SharedPairs.Pair_258e9c2c58
import TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum

open TinylambOpt.ResearchProofs.SharedPairs.Pair_258e9c2c58.V1 (find_none_all find_some_prefix not_le_of_bool_false sparse_winner sweep_inj sweep_inj_le sweep_nodup winner_dense_eq winner_filter_eq_none_of_all_late winner_filter_of_prefix winner_of_prefix)
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

/-!
Proof contribution for ResourcePolicies_VersionVacuum_SparseSnapshotWinnerRetention. The theorem below
records a planning or execution decision that preserves the modeled
SQL result, or an explicit counterexample when the proposed rewrite is
unsound.
-/


namespace TinylambOpt.ResearchProofs.ResourcePolicies.VersionVacuum.Goal_SparseSnapshotWinnerRetention

open TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum

set_option maxHeartbeats 0
set_option maxRecDepth 10000
open TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum

namespace VacuumHelpers
end VacuumHelpers
open VacuumHelpers







theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum.SparseSnapshotWinnerRetention.Goal := by
  intro vs pins s hs
  unfold sparse
  cases hopt : winner vs s with
  | none =>
      have halt := find_none_all hopt
      have hn' : winner (vs.filter (fun v => pins.any (fun s => winner vs s == some v))) s = none :=
        winner_filter_eq_none_of_all_late _ (fun u hu => halt u hu)
      simp [hopt, hn']
  | some v =>
      rcases find_some_prefix hopt with ⟨as, bs, hvs, hlate⟩
      have hvle_bool : decide (v.stamp ≤ s) = true := by
        simpa [winner] using (List.find?_some (p := fun v : Version => decide (v.stamp ≤ s)) hopt)
      have hvle : v.stamp ≤ s := by simpa using hvle_bool
      have hpv : pins.any (fun t => winner vs t == some v) = true := by
        simp only [List.any_eq_true]
        exact ⟨s, hs, by simp [hopt]⟩
      have hw : winner (vs.filter (fun v => pins.any (fun s => winner vs s == some v))) s = some v :=
        winner_filter_of_prefix _ hvle hpv ⟨as, bs, hvs, hlate⟩
      simp [hw, hopt]
end TinylambOpt.ResearchProofs.ResourcePolicies.VersionVacuum.Goal_SparseSnapshotWinnerRetention
