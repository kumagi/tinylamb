import TinylambOpt.ResearchProofs.SharedPairs.Pair_dbc8a3faa6
import TinylambOpt.ResearchProofs.SharedPairs.Pair_74e16c2f76
import TinylambOpt.ResearchGoals.Atlas.PlanSearch

/-!
The SQL optimizer can prune or reorganize its plan search only under the relevant
ordering and cost assumptions.

Proved

- `AlphabeticMerge.MonotoneCut` — `∀ ws v, 2 ≤ ws.length → cut ws ≤ cut (ws++[v])`
- `AlphabeticMerge.Quadrangle` — `∀ a b c, b ≠ [] → best (a++b) + best (b++c) ≤ best
  (a++b++c) + best b`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.PlanSearch.MonotoneCutAndQuadrangle
open TinylambOpt.ResearchProofs.SharedPairs.Pair_dbc8a3faa6.V1 (best_le_split best_opt_split best_small cst cst_le_split cst_opt_split cst_small dp_fuel_eq dp_fuel_mono dp_step minGetD_eq_of_mem minGetD_le_of_mem minGetD_map_mono qi_measure seg seg_append seg_length seg_ne_nil seg_sum_append weight_mono_left weight_mono_right weight_qi)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_74e16c2f76.V1 (best_formula best_le_cand best_qi best_qi_aux best_qi_singleton best_qi_singleton_aux best_superadd best_superadd_aux cand cand_append_mono cutCands cutCands_nodup cutRel cut_eq cut_least cut_mem cut_min cut_strict dp_eq_best dp_stable exists_best_split sublist_pair_range_succ)

open TinylambOpt.ResearchGoals.Atlas.PlanSearch
open TinylambOpt.ResearchGoals.Atlas.PlanSearch.AlphabeticMerge

/-!
 The two remaining Atlas/PlanSearch goals: monotone optimal split position and
 the quadrangle (Monge) inequality for the alphabetic-merge DP optimum.

 The helper development below is a local copy of the already verified proofs in
 TinylambOpt/ResearchProofs/Atlas/PlanSearch_MonotoneCut.lean and
 TinylambOpt/ResearchProofs/Atlas/PlanSearch_Quadrangle.lean, adapted to this namespace.
-/


-- `dp` stabilizes once the fuel exceeds the list length.





















theorem sound_MonotoneCut :
    TinylambOpt.ResearchGoals.Atlas.PlanSearch.AlphabeticMerge.MonotoneCut.Goal := by
  intro ws v h2
  let L := ws ++ [v]
  have hL2 : 2 ≤ L.length := by dsimp [L]; simp; omega
  have hkws := cut_mem ws h2
  have hkL : cut ws ∈ cutCands L := by
    unfold cutCands at hkws ⊢
    dsimp [L]
    simp at hkws ⊢
    rcases hkws with ⟨j, hj, hji⟩
    refine ⟨j, ?_, ?_⟩
    · omega
    · simpa [L] using hji
  have hlmem := cut_mem L hL2
  have hkltws : cut ws < ws.length := by
    unfold cutCands at hkws
    rcases List.mem_map.mp hkws with ⟨j, hj, hji⟩
    simp at hj
    omega
  by_cases hln : cut L = ws.length
  · dsimp [L] at hln
    rw [hln]
    exact Nat.le_of_lt hkltws
  · have hllt : cut L < ws.length := by
      unfold cutCands at hlmem
      dsimp [L] at hlmem
      simp at hlmem
      rcases hlmem with ⟨j, hj, hji⟩
      have hji' : j + 1 = cut L := by simpa [L] using hji
      have hleL : cut L ≤ ws.length := by omega
      exact Nat.lt_of_le_of_ne hleL hln
    by_cases hle : cut ws ≤ cut L
    · exact hle
    · have hpq : cut L < cut ws := by omega
      have hl1 : 1 ≤ cut L := by
        unfold cutCands at hlmem
        rcases List.mem_map.mp hlmem with ⟨j, hj, hji⟩
        omega
      have hcost : cand L (cut L) ≤ cand L (cut ws) := cut_min L hL2 (cut ws) hkL
      have hcw : cand ws (cut L) ≤ cand ws (cut ws) :=
        cand_append_mono ws v (cut L) (cut ws) hl1 hllt hpq hkltws hcost
      have hlmemws : cut L ∈ cutCands ws := by
        unfold cutCands at hlmem ⊢
        dsimp [L] at hlmem
        simp at hlmem ⊢
        rcases hlmem with ⟨j, hj, hji⟩
        have hji' : j + 1 = cut L := by simpa [L] using hji
        have hjlt : j + 1 < ws.length := by rw [hji']; exact hllt
        refine ⟨j, ?_, ?_⟩
        · omega
        · simpa [L] using hji
      exact cut_least ws h2 (cut L) hlmemws hcw




/-! The fuel in `dp` never binds once it is at least the list length: each split
reduces both the fuel and the length of every recursive list by the same amount.
Hence `best` is the unconstrained optimum. -/



















theorem sound_Quadrangle :
    TinylambOpt.ResearchGoals.Atlas.PlanSearch.AlphabeticMerge.Quadrangle.Goal := by
  intro a b c hb
  by_cases ha : a = []
  · subst a
    simp
    omega
  by_cases hc : c = []
  · subst c
    simp
  let xs := a ++ b ++ c
  let lo := 0
  let lo' := a.length
  let hi := a.length + b.length
  let hi' := xs.length
  have hll : lo ≤ lo' := by simp [lo, lo']
  have hlt : lo' < hi := by
    have hbpos : 0 < b.length := List.length_pos_iff.mpr hb
    simp [lo', hi]
    omega
  have hhh : hi ≤ hi' := by
    simp [hi, hi', xs]
  have hle : hi' ≤ xs.length := by omega
  have hq := qi_measure xs (hi' - lo) lo lo' hi hi' hll hlt hhh hle (by omega)
  have hs1 : seg xs 0 hi = a ++ b := by
    unfold seg
    simp only [List.drop_zero, Nat.sub_zero]
    dsimp [xs, hi]
    change List.take (a.length + b.length) (a ++ b ++ c) = a ++ b
    rw [List.take_add]
    have hdrop : List.drop a.length (a ++ b ++ c) = b ++ c := by
      simp
    rw [hdrop]
    have htakea : List.take a.length (a ++ b ++ c) = a := by simp
    have htakeb : List.take b.length (b ++ c) = b := by simp
    rw [htakea, htakeb]
  have hs2 : seg xs lo' hi = b := by
    unfold seg
    have hsub : hi - lo' = b.length := by simp [hi, lo']
    rw [hsub]
    have hdrop : List.drop lo' xs = b ++ c := by simp [xs, lo']
    rw [hdrop]
    simp
  have hs3 : seg xs lo' hi' = b ++ c := by
    unfold seg
    have hsub : hi' - lo' = (b ++ c).length := by
      simp [hi', lo', xs]
      omega
    rw [hsub]
    have hdrop : List.drop lo' xs = b ++ c := by simp [xs, lo']
    rw [hdrop]
    exact List.take_length
  have hs4 : seg xs 0 hi' = a ++ b ++ c := by
    unfold seg
    simp only [List.drop_zero, Nat.sub_zero]
    change List.take xs.length xs = xs
    exact List.take_length
  unfold cst at hq
  rw [hs1, hs2, hs3, hs4] at hq
  omega

end TinylambOpt.ResearchProofs.Atlas.PlanSearch.MonotoneCutAndQuadrangle
