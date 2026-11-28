import TinylambOpt.ResearchProofs.SharedPairs.Pair_bfd83bda72
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `MultiplicityRuns.SelfPairs` — Count unordered equal-key pairs without materializing
  a self-join.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_MultiplicityRuns_SelfPairs
open TinylambOpt.ResearchProofs.SharedPairs.Pair_bfd83bda72.V1 (combSum_append_singleton comb_count_identity comb_succ eraseDups_append_singleton_of_mem eraseDups_append_singleton_of_not_mem nodup_eraseDups nodup_eraseDups_filter nodup_filter not_mem_erase_of_nodup pairSum pairSum_append_singleton pairSum_eq_rhs perm_of_nodup_mem perm_sum singleton_removeAll_nil singleton_removeAll_self sum_map_congr sum_map_eq_update zipIdx_add)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.MultiplicityRuns
















-- Specialization to the run-length bag.

private theorem mass_eq_count (rs : List (Nat × Nat)) (k : Nat) :
    bag.mass rs k = (bag.expand rs).count k := by
  induction rs with
  | nil => simp [bag]
  | cons r t ih =>
      rcases r with ⟨x,n⟩
      rw [show bag.mass ((x,n)::t) k = (if x = k then n else 0) + bag.mass t k by
            by_cases h : x = k
            · subst k; simp [bag]
            · simp [bag, h]]
      rw [show (bag.expand ((x,n)::t)).count k =
            (if x = k then n else 0) + (bag.expand t).count k by
            simp [bag, List.count_replicate]]
      rw [ih]

private theorem mem_keys_of_mem_expand (rs : List (Nat × Nat)) (k : Nat)
    (hk : k ∈ bag.expand rs) : k ∈ rs.map Prod.fst := by
  induction rs with
  | nil => simp [bag] at hk
  | cons r t ih =>
      rcases r with ⟨x,n⟩
      simp only [bag, List.flatMap_cons] at hk
      rw [List.mem_append] at hk
      rcases hk with h | h
      · have hkx : k = x := List.eq_of_mem_replicate h
        subst k
        simp
      · simpa using (Or.inr (ih h) : k = x ∨ k ∈ t.map Prod.fst)

private theorem live_mem_iff (rs : List (Nat × Nat)) (k : Nat) :
    k ∈ live bag rs ↔ k ∈ (bag.expand rs).eraseDups := by
  simp only [live, List.mem_filter, List.mem_eraseDups]
  rw [mass_eq_count]
  constructor
  · rintro ⟨hkkeys, hkpos⟩
    have hkpos' : 0 < (bag.expand rs).count k := by simpa using hkpos
    by_cases hk : k ∈ bag.expand rs
    · exact hk
    · have hc0 : (bag.expand rs).count k = 0 := (List.count_eq_zero).mpr hk
      omega
  · intro hk
    constructor
    · have hkkeys := mem_keys_of_mem_expand rs k hk
      simpa [bag] using hkkeys
    · have hcpos : 0 < (bag.expand rs).count k := by
        have hcne : (bag.expand rs).count k ≠ 0 := by
          intro h
          exact (List.count_eq_zero.mp h) hk
        exact Nat.pos_of_ne_zero hcne
      simp [hcpos]


private theorem live_nodup (rs : List (Nat × Nat)) : (live bag rs).Nodup := by
  simpa [live] using
    nodup_filter (nodup_eraseDups (bag.keys rs)) (fun k => decide (0 < bag.mass rs k))




theorem sound_SelfPairs : MultiplicityRuns.SelfPairs.Goal := by
  intro rs
  simp only [mass_eq_count]
  have hperm : (live bag rs).Perm (bag.expand rs).eraseDups :=
    perm_of_nodup_mem (live_nodup rs) (nodup_eraseDups (bag.expand rs)) (live_mem_iff rs)
  rw [perm_sum hperm (fun k => comb ((bag.expand rs).count k))]
  exact comb_count_identity (bag.expand rs)

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_MultiplicityRuns_SelfPairs
