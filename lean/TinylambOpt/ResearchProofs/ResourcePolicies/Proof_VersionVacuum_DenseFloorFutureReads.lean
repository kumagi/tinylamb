import TinylambOpt.ResearchProofs.SharedPairs.Pair_258e9c2c58
import TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum

open TinylambOpt.ResearchProofs.SharedPairs.Pair_258e9c2c58.V1 (find_none_all find_some_prefix not_le_of_bool_false sparse_winner sweep_inj sweep_inj_le sweep_nodup winner_dense_eq winner_filter_eq_none_of_all_late winner_filter_of_prefix winner_of_prefix)
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

/-!
Proof contribution for ResourcePolicies_VersionVacuum_DenseFloorFutureReads. The theorem below
records a planning or execution decision that preserves the modeled
SQL result, or an explicit counterexample when the proposed rewrite is
unsound.
-/


namespace TinylambOpt.ResearchProofs.ResourcePolicies.VersionVacuum.Goal_DenseFloorFutureReads

open TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum

set_option maxHeartbeats 0
set_option maxRecDepth 10000
open TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum

namespace VacuumHelpers
end VacuumHelpers
open VacuumHelpers







theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum.DenseFloorFutureReads.Goal := by
  intro vs f s hord hfs
  cases hopt : winner vs s with
  | none =>
      have halt := find_none_all hopt
      have hfilter : vs.filter (fun v => f < v.stamp) = vs := by
        apply List.filter_eq_self.mpr
        intro u hu
        have hgt := halt u hu
        simp [show f < u.stamp by omega]
      have hwf : (winner vs f).toList = [] := by
        cases hwf : winner vs f with
        | none => simp [hwf]
        | some w =>
            have hwmem : w ∈ vs := by
              exact List.mem_of_find?_eq_some (by simpa [winner] using hwf)
            have hwle_bool : decide (w.stamp ≤ f) = true := by
              simpa [winner] using (List.find?_some (p := fun v : Version => decide (v.stamp ≤ f)) hwf)
            have hwle : w.stamp ≤ f := by simpa using hwle_bool
            have hgt := halt w hwmem
            omega
      unfold dense
      simp [hfilter, hwf, hopt]
  | some v =>
      rcases find_some_prefix hopt with ⟨as, bs, hvs, hlate⟩
      have hvle_bool : decide (v.stamp ≤ s) = true := by
        simpa [winner] using (List.find?_some (p := fun v : Version => decide (v.stamp ≤ s)) hopt)
      have hvle : v.stamp ≤ s := by simpa using hvle_bool
      have htailord : ordered (v :: bs) := by
        unfold ordered at hord ⊢
        exact List.Pairwise.sublist (List.sublist_append_right as (v :: bs)) (by simpa [hvs] using hord)
      have hfilt_as : as.filter (fun u : Version => f < u.stamp) = as := by
        apply List.filter_eq_self.mpr
        intro u hu
        have hgt := hlate u hu
        simp [show f < u.stamp by omega]
      by_cases hfv : f < v.stamp
      · have hfilt : vs.filter (fun u : Version => f < u.stamp) =
            as ++ v :: bs.filter (fun u : Version => f < u.stamp) := by
          rw [hvs, List.filter_append, List.filter_cons, hfilt_as]
          simp [hfv]
        have hdense : dense vs f =
            as ++ v :: (bs.filter (fun u : Version => f < u.stamp) ++ (winner vs f).toList) := by
          unfold dense
          simp [hfilt]
        have hw : winner (dense vs f) s = some v := by
          rw [hdense]
          exact winner_of_prefix rfl hvle hlate
        unfold readAt
        simp [hw, hopt]
      · have hvle_f : v.stamp ≤ f := by omega
        have htail_late : ∀ u ∈ bs, u.stamp < v.stamp := by
          unfold ordered at htailord
          intro u hu
          exact List.rel_of_pairwise_cons htailord hu
        have hfilt_bs : bs.filter (fun u : Version => f < u.stamp) = [] := by
          apply List.filter_eq_nil_iff.mpr
          intro u hu
          have hlt := htail_late u hu
          simp [show ¬ f < u.stamp by omega]
        have hfilt : vs.filter (fun u : Version => f < u.stamp) = as := by
          rw [hvs, List.filter_append, List.filter_cons, hfilt_as, hfilt_bs]
          simp [show ¬ f < v.stamp by omega]
        have hwf : winner vs f = some v := by
          exact winner_of_prefix hvs hvle_f (fun u hu => by
            have hgt := hlate u hu
            omega)
        have hdense : dense vs f = as ++ [v] := by
          unfold dense
          rw [hfilt, hwf]
          simp
        have hw : winner (dense vs f) s = some v := by
          rw [hdense]
          exact winner_of_prefix rfl hvle hlate
        unfold readAt
        simp [hw, hopt]
end TinylambOpt.ResearchProofs.ResourcePolicies.VersionVacuum.Goal_DenseFloorFutureReads
