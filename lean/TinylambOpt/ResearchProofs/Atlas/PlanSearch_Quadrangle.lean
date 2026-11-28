import TinylambOpt.ResearchProofs.SharedPairs.Pair_dbc8a3faa6
import TinylambOpt.ResearchGoals.Atlas.PlanSearch

/-!
The SQL optimizer can prune or reorganize its plan search only under the relevant
ordering and cost assumptions.

Proved

- `AlphabeticMerge.Quadrangle` — `∀ a b c, b ≠ [] → best (a++b) + best (b++c) ≤ best
  (a++b++c) + best b`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.PlanSearch_Quadrangle
open TinylambOpt.ResearchProofs.SharedPairs.Pair_dbc8a3faa6.V1 (best_le_split best_opt_split best_small cst cst_le_split cst_opt_split cst_small dp_fuel_eq dp_fuel_mono dp_step minGetD_eq_of_mem minGetD_le_of_mem minGetD_map_mono qi_measure seg seg_append seg_length seg_ne_nil seg_sum_append weight_mono_left weight_mono_right weight_qi)

open TinylambOpt.ResearchGoals.Atlas.PlanSearch
open TinylambOpt.ResearchGoals.Atlas.PlanSearch.AlphabeticMerge




/-! The fuel in `dp` never binds once it is at least the list length: each split
reduces both the fuel and the length of every recursive list by the same amount.
Hence `best` is the unconstrained optimum. -/



















theorem sound_Quadrangle : AlphabeticMerge.Quadrangle.Goal := by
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

end TinylambOpt.ResearchProofs.Atlas.PlanSearch_Quadrangle
