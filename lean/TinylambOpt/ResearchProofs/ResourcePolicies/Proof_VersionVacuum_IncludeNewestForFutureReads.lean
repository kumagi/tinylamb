import TinylambOpt.ResearchProofs.SharedPairs.Pair_258e9c2c58
import TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum

open TinylambOpt.ResearchProofs.SharedPairs.Pair_258e9c2c58.V1 (find_none_all find_some_prefix not_le_of_bool_false sparse_winner sweep_inj sweep_inj_le sweep_nodup winner_dense_eq winner_filter_eq_none_of_all_late winner_filter_of_prefix winner_of_prefix)
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

/-!
Proof contribution for ResourcePolicies_VersionVacuum_IncludeNewestForFutureReads. The theorem below
records a planning or execution decision that preserves the modeled
SQL result, or an explicit counterexample when the proposed rewrite is
unsound.
-/


namespace TinylambOpt.ResearchProofs.ResourcePolicies.VersionVacuum.Goal_IncludeNewestForFutureReads

open TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum

set_option maxHeartbeats 0
set_option maxRecDepth 10000
open TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum

namespace VacuumHelpers
end VacuumHelpers
open VacuumHelpers







theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum.IncludeNewestForFutureReads.Goal := by
  intro vs pins tip s hord hle hts
  cases vs with
  | nil => simp [readAt, sparse, winner]
  | cons h t =>
      have hhle : h.stamp ≤ tip := hle h (by simp)
      have hhs : h.stamp ≤ s := Nat.le_trans hhle hts
      have hw_tip : winner (h :: t) tip = some h := by
        unfold winner
        simp [hhle]
      have hw_s : winner (h :: t) s = some h := by
        unfold winner
        simp [hhs]
      let P : Version → Bool := fun v => (tip :: pins).any (fun u => winner (h :: t) u == some v)
      have hPh : P h = true := by
        simp [P, hw_tip]
      have hsp : sparse (h :: t) (tip :: pins) = h :: t.filter P := by
        unfold sparse
        simp [P, hw_tip]
      have hwsp : winner (sparse (h :: t) (tip :: pins)) s = some h := by
        rw [hsp]
        unfold winner
        simp [hhs]
      unfold readAt
      simp [hwsp, hw_s]
end TinylambOpt.ResearchProofs.ResourcePolicies.VersionVacuum.Goal_IncludeNewestForFutureReads
