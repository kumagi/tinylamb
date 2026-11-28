import TinylambOpt.ResearchProofs.SharedPairs.Pair_258e9c2c58
import TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum

open TinylambOpt.ResearchProofs.SharedPairs.Pair_258e9c2c58.V1 (find_none_all find_some_prefix not_le_of_bool_false sparse_winner sweep_inj sweep_inj_le sweep_nodup winner_dense_eq winner_filter_eq_none_of_all_late winner_filter_of_prefix winner_of_prefix)
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

/-!
Proof contribution for ResourcePolicies_VersionVacuum_AdvancingFloorComposition. The theorem below
records a planning or execution decision that preserves the modeled
SQL result, or an explicit counterexample when the proposed rewrite is
unsound.
-/


namespace TinylambOpt.ResearchProofs.ResourcePolicies.VersionVacuum.Goal_AdvancingFloorComposition

open TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum

set_option maxHeartbeats 0
set_option maxRecDepth 10000
open TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum

namespace VacuumHelpers
end VacuumHelpers
open VacuumHelpers







theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.VersionVacuum.AdvancingFloorComposition.Goal := by
  intro vs a b hord hab
  have hfilts : (vs.filter (fun u : Version => a < u.stamp)).filter
        (fun u : Version => b < u.stamp) = vs.filter (fun u : Version => b < u.stamp) := by
    rw [List.filter_filter]
    apply List.filter_congr
    intro u hu
    by_cases hbu : b < u.stamp
    · have : a < u.stamp := by omega
      simp [hbu, this]
    · simp [hbu]
  have hwin_a_filt : ((winner vs a).toList.filter
        (fun u : Version => b < u.stamp)) = [] := by
    cases hwa : winner vs a with
    | none => simp [hwa]
    | some w =>
        have hwle_bool : decide (w.stamp ≤ a) = true := by
          simpa [winner] using (List.find?_some (p := fun v : Version => decide (v.stamp ≤ a)) hwa)
        have hwle : w.stamp ≤ a := by simpa using hwle_bool
        simp [hwa, show ¬ b < w.stamp by omega]
  have hwin_dense : winner (dense vs a) b = winner vs b := by
    cases hopt : winner vs b with
    | none =>
        have halt := find_none_all hopt
        have hfa : vs.filter (fun u : Version => a < u.stamp) = vs := by
          apply List.filter_eq_self.mpr
          intro u hu
          have hgt : b < u.stamp := halt u hu
          simp [Nat.lt_of_le_of_lt hab hgt]
        have hwa : (winner vs a).toList = [] := by
          cases hwa : winner vs a with
          | none => simp [hwa]
          | some w =>
              have hwmem : w ∈ vs := List.mem_of_find?_eq_some (by simpa [winner] using hwa)
              have hwle_bool : decide (w.stamp ≤ a) = true := by
                simpa [winner] using (List.find?_some (p := fun v : Version => decide (v.stamp ≤ a)) hwa)
              have hwle : w.stamp ≤ a := by simpa using hwle_bool
              have hgt := halt w hwmem
              omega
        unfold dense
        simp [hfa, hwa, hopt]
    | some v =>
        rcases find_some_prefix hopt with ⟨as, bs, hvs, hlate⟩
        have hvle_bool : decide (v.stamp ≤ b) = true := by
          simpa [winner] using (List.find?_some (p := fun v : Version => decide (v.stamp ≤ b)) hopt)
        have hvle_b : v.stamp ≤ b := by simpa using hvle_bool
        have hfas : as.filter (fun u : Version => a < u.stamp) = as := by
          apply List.filter_eq_self.mpr
          intro u hu
          have hgt : b < u.stamp := hlate u hu
          simp [Nat.lt_of_le_of_lt hab hgt]
        have htailord : ordered (v :: bs) := by
          unfold ordered at hord ⊢
          exact List.Pairwise.sublist (List.sublist_append_right as (v :: bs)) (by simpa [hvs] using hord)
        by_cases hav : a < v.stamp
        · have hfa : vs.filter (fun u : Version => a < u.stamp) =
              as ++ v :: bs.filter (fun u : Version => a < u.stamp) := by
            rw [hvs, List.filter_append, List.filter_cons, hfas]
            simp [hav]
          unfold dense
          rw [hfa]
          unfold winner
          rw [List.find?_eq_some_iff_append]
          refine ⟨?_, as, bs.filter (fun u : Version => a < u.stamp) ++ (winner vs a).toList, ?_, ?_⟩
          · simp [hvle_b]
          · simp [winner]
          · intro u hu
            have hgt := hlate u hu
            simp [show ¬ u.stamp ≤ b by omega]
        · have hva : v.stamp ≤ a := by omega
          have hbs : bs.filter (fun u : Version => a < u.stamp) = [] := by
            apply List.filter_eq_nil_iff.mpr
            intro u hu
            unfold ordered at htailord
            have hlt := List.rel_of_pairwise_cons htailord hu
            simp [show ¬ a < u.stamp by omega]
          have hfa : vs.filter (fun u : Version => a < u.stamp) = as := by
            rw [hvs, List.filter_append, List.filter_cons, hfas, hbs]
            simp [hav]
          have hwa : winner vs a = some v := by
            exact winner_of_prefix hvs hva (fun u hu => by
              have hgt := hlate u hu
              omega)
          unfold dense
          rw [hfa, hwa]
          simp
          unfold winner
          rw [List.find?_eq_some_iff_append]
          refine ⟨?_, as, [], by simp, ?_⟩
          · simp [hvle_b]
          · intro u hu
            have hgt := hlate u hu
            simp [show ¬ u.stamp ≤ b by omega]
  change (dense vs a).filter (fun u : Version => b < u.stamp) ++
      (winner (dense vs a) b).toList =
    (vs.filter (fun u : Version => b < u.stamp)) ++ (winner vs b).toList
  rw [hwin_dense]
  congr 1
  unfold dense
  rw [List.filter_append, hfilts, hwin_a_filt]
  simp
end TinylambOpt.ResearchProofs.ResourcePolicies.VersionVacuum.Goal_AdvancingFloorComposition
