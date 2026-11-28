import TinylambOpt.ResearchProofs.SharedPairs.Pair_c17c36e139
import TinylambOpt.ResearchGoals.Atlas.ExecutorResources

/-!
SQL operators may batch or defer work under the modeled memory and resource ownership
conditions.

Proved

- `Gather.ExtentCount` — `∀ cap ids, 0 < cap → let ps := pages cap ids extents cap ids
  + ps.countP (fun p => ps.contains (p+1)) = ps.length`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_Gather_ExtentCount
open TinylambOpt.ResearchProofs.SharedPairs.Pair_c17c36e139.V1 (bridge cntFrom cntFrom_eq_startsAux extentsFilter_eq_cntFrom startsAux startsAux_aux)

open TinylambOpt.ResearchGoals.Atlas.ExecutorResources.Gather

private theorem nodup_eraseDups [BEq α] [LawfulBEq α] : ∀ xs : List α, xs.eraseDups.Nodup
  | [] => by simp
  | a :: as => by
      rw [List.eraseDups_cons, List.nodup_cons]
      constructor
      · intro h
        have hf : a ∈ List.filter (fun b => ! b == a) as := (List.mem_eraseDups.mp h)
        have hp := (List.mem_filter.mp hf).2
        simp at hp
      · exact nodup_eraseDups (List.filter (fun b => ! b == a) as)
termination_by xs => xs.length
decreasing_by
  exact Nat.lt_succ_of_le (List.length_filter_le _ _)








theorem sound_ExtentCount : ExtentCount.Goal := by
  intro cap ids hcap
  let ps := pages cap ids
  let sorted := ps.mergeSort
  have hperm : sorted.Perm ps := by
    dsimp [sorted]
    exact List.mergeSort_perm _ _
  have hnodup : sorted.Nodup := hperm.symm.nodup (nodup_eraseDups _)
  have hsorted : sorted.Pairwise (fun a b => a ≤ b) := by
    have htotal : ∀ a b : Nat, (decide (a ≤ b) || decide (b ≤ a)) = true := by
      intro a b
      by_cases h : a ≤ b
      · simp [h]
      · have hba : b ≤ a := by omega
        simp [h, hba]
    have hpw := List.pairwise_mergeSort
      (le := fun a b : Nat => decide (a ≤ b))
      (by intro a b c hab hbc; simp at hab hbc ⊢; omega) htotal ps
    simpa [sorted] using hpw
  have hstart : startsAux none sorted + sorted.countP (fun p => sorted.contains (p+1)) = sorted.length := by
    have h := startsAux_aux none sorted (by intro x hx p hp; cases hp) hsorted hnodup
    simpa [bridge] using h
  have hpred_eq : (fun p : Nat => sorted.contains (p+1)) = (fun p : Nat => ps.contains (p+1)) := by
    funext p
    exact hperm.contains_eq
  rw [hpred_eq] at hstart
  have hcnt : sorted.countP (fun p => ps.contains (p+1)) = ps.countP (fun p => ps.contains (p+1)) := by
    rw [List.countP_eq_length_filter, List.countP_eq_length_filter]
    exact (hperm.filter (fun p => ps.contains (p+1))).length_eq
  dsimp [extents]
  change (sorted.zipIdx.filter (fun (v,i) => i == 0 || (sorted[i-1]?.getD v)+1 != v)).length +
      ps.countP (fun p => ps.contains (p+1)) = ps.length
  rw [extentsFilter_eq_cntFrom sorted, cntFrom_eq_startsAux none 0 sorted]
  rw [← hcnt]
  rw [hstart, hperm.length_eq]


end TinylambOpt.ResearchProofs.Atlas.Goal_Gather_ExtentCount
