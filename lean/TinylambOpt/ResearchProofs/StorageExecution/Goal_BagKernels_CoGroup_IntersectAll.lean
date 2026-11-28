import TinylambOpt.ResearchProofs.SharedPairs.Pair_e8f79eca25
import TinylambOpt.ResearchProofs.SharedPairs.Pair_8e5ff4baeb
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels
import TinylambOpt.ResearchProofs.SharedPairs.Sig_79738c8fd1
import TinylambOpt.ResearchProofs.SharedPairs.Sig_5ae5fe4a25
import TinylambOpt.ResearchProofs.SharedPairs.GlobalPure_1

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `CoGroup.IntersectAll` — Intersect two bags by the minimum multiplicity at each key.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_CoGroup_IntersectAll
open TinylambOpt.ResearchProofs.SharedPairs.GlobalPure_1.V1 (eraseDups_nodup)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_5ae5fe4a25.V1 (mem_keys_of_mass_pos)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_79738c8fd1.V1 (count_expand_eq_mass count_filter_beq)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_e8f79eca25.V1 (beq_comm_nat)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8e5ff4baeb.V1 (count_flatMap_replicate)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.CoGroup

/-! ## Generic list lemmas -/



private theorem sum_eq_single_of_nodup (xs : List Nat) (hn : xs.Nodup) (k : Nat)
    (f : Nat → Nat) :
    (xs.map (fun x => if x = k then f x else 0)).sum = if k ∈ xs then f k else 0 := by
  induction xs with
  | nil => simp
  | cons x xs ih =>
      rw [List.nodup_cons] at hn
      simp only [List.map_cons, List.sum_cons]
      by_cases hxk : x = k
      · subst x
        have hnot : k ∉ xs := hn.1
        simpa [hnot] using (ih hn.2)
      · have hi := ih hn.2
        have hkx : k ≠ x := fun h => hxk h.symm
        by_cases hk : k ∈ xs
        · simp [hxk, hkx, hk, hi]
        · simp [hxk, hkx, hk, hi]



/-! ## CoGroup bag facts -/



private theorem nodup_live (p : List Nat × List Nat) : (live bag p).Nodup := by
  unfold live
  exact List.Sublist.nodup List.filter_sublist (eraseDups_nodup (bag.keys p))

private theorem mem_live_of_mass_pos (p : List Nat × List Nat) (k : Nat)
    (h : 0 < bag.mass p k) : k ∈ live bag p := by
  obtain ⟨xs, ys⟩ := p
  have hkeys : k ∈ bag.keys (xs, ys) := mem_keys_of_mass_pos xs ys k h
  unfold live
  rw [List.mem_filter]
  constructor
  · rw [List.mem_eraseDups]
    exact hkeys
  · simp [h]

/-! ## Goal -/

theorem sound_IntersectAll : IntersectAll.Goal := by
  intro a c k
  obtain ⟨xs, ys⟩ := a
  obtain ⟨us, vs⟩ := c
  rw [count_flatMap_replicate]
  rw [sum_eq_single_of_nodup (live bag (xs, ys)) (nodup_live (xs, ys))]
  rw [count_expand_eq_mass, count_expand_eq_mass]
  by_cases hk : k ∈ live bag (xs, ys)
  · simp [hk]
  · have hm0 : bag.mass (xs, ys) k = 0 := by
      by_cases hz : bag.mass (xs, ys) k = 0
      · exact hz
      · exact False.elim (hk (mem_live_of_mass_pos (xs, ys) k (Nat.pos_of_ne_zero hz)))
    simp [hk, hm0]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_CoGroup_IntersectAll
