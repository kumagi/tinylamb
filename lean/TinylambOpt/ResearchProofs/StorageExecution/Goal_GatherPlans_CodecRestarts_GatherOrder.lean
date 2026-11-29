import TinylambOpt.ResearchProofs.SharedPairs.Pair_f55d89c0c5
import TinylambOpt.ResearchProofs.SharedPairs.Pair_080fc973ba
import TinylambOpt.ResearchGoals.StorageExecution.GatherPlans
import TinylambOpt.ResearchProofs.SharedPairs.Sig_d7be70fb94

/-!
Late materialization can gather payloads at selected row positions while preserving the
selection's order and multiplicities.

Proved

- `CodecRestarts.GatherOrder` — `∀ (restart seekFee : Nat), gatherOrder (price restart
  seekFee)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_GatherPlans_CodecRestarts_GatherOrder
open TinylambOpt.ResearchProofs.SharedPairs.Sig_d7be70fb94.V1 (covers_parts parts_cover)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_f55d89c0c5.V1 (Parts parts_first_split)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_080fc973ba.V1 (choose_mem_covers covers_mem_nil covers_nonempty lookup_of_mem_of_value mem_drop_after pairwise_lt_of_le_nodup tagged_lookup tagged_mem tagged_value)

open TinylambOpt.ResearchGoals.StorageExecution.GatherPlans
open TinylambOpt.ResearchGoals.StorageExecution.GatherPlans.CodecRestarts

private theorem eraseDups_nodup {α : Type} [BEq α] [LawfulBEq α] (xs : List α) :
    xs.eraseDups.Nodup := by
  cases xs with
  | nil => simp
  | cons x xs =>
    rw [List.eraseDups_cons, List.nodup_cons]
    constructor
    · intro hx
      have hxf : x ∈ List.filter (fun b => !b == x) xs := List.mem_eraseDups.mp hx
      have hx' := List.mem_filter.mp hxf
      have hxx : x ∈ xs.eraseDups := List.mem_eraseDups.mpr hx'.1
      simp at hx'
    · exact eraseDups_nodup (List.filter (fun b => !b == x) xs)
termination_by xs.length
decreasing_by
  exact Nat.lt_succ_of_le (List.length_filter_le (fun b => !b == x) xs)


private theorem points_sorted (xs : List Nat) :
    (points xs).Pairwise (fun a b => a < b) := by
  unfold points
  refine pairwise_lt_of_le_nodup ?_ ?_
  · have hs := List.pairwise_mergeSort
      (le := fun a b : Nat => decide (a ≤ b))
      (trans := fun a b c hab hbc => by
        simpa only [decide_eq_true_eq] using Nat.le_trans
          (of_decide_eq_true hab) (of_decide_eq_true hbc))
      (total := fun a b => by
        rcases Nat.le_total a b with h | h
        · simp [h]
        · simp [h])
      xs.eraseDups
    simpa only [decide_eq_true_eq] using hs
  · exact (List.mergeSort_perm xs.eraseDups (fun a b : Nat => a ≤ b)).nodup_iff.mpr
      (eraseDups_nodup xs)













theorem sound_GatherOrder : CodecRestarts.GatherOrder.Goal := by
  intro restart seekFee xs src
  apply List.map_congr_left
  intro i hi
  let ps := choose (price restart seekFee) xs
  have hps : ps ∈ covers (points xs) := by
    simpa [ps] using choose_mem_covers (price restart seekFee) xs
  have hparts : Parts (points xs) ps := covers_parts hps
  have hcov : ∃ e ∈ ps, e.1 ≤ i ∧ i ≤ e.2 :=
    parts_cover hparts (points_sorted xs) i (by simpa [points] using hi)
  exact tagged_lookup ps src i hcov

end TinylambOpt.ResearchProofs.StorageExecution.Goal_GatherPlans_CodecRestarts_GatherOrder
