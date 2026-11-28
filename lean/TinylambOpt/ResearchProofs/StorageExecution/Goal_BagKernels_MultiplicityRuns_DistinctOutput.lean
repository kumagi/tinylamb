import TinylambOpt.ResearchProofs.SharedPairs.Pair_9df1c6c8c6
import TinylambOpt.ResearchProofs.SharedPairs.Pair_4d7b5330db
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels
import TinylambOpt.ResearchProofs.SharedPairs.Sig_1e62cb4655

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `MultiplicityRuns.DistinctOutput` — Output live grouping keys once even if physical
  codes alias.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_MultiplicityRuns_DistinctOutput
open TinylambOpt.ResearchProofs.SharedPairs.Sig_1e62cb4655.V1 (nodup_eraseDups)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_9df1c6c8c6.V1 (count_eq_one_of_mem_nodup)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4d7b5330db.V1 (mem_keys_of_mass_pos)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.MultiplicityRuns



private theorem count_flatMap_replicate_eq (rs : List (Nat × Nat)) (k : Nat) :
    (rs.flatMap (fun (x, n) => List.replicate n x)).count k =
      ((rs.filter (fun r => r.1 == k)).map Prod.snd).sum := by
  induction rs with
  | nil => simp
  | cons r rs ih =>
      obtain ⟨x, n⟩ := r
      by_cases hx : x == k
      · simp [List.count_replicate, hx, ih]
      · simp [List.count_replicate, hx, ih]

private theorem count_expand_eq_mass (rs : List (Nat × Nat)) (k : Nat) :
    (bag.expand rs).count k = bag.mass rs k := by
  exact count_flatMap_replicate_eq rs k


private theorem mem_live_iff (rs : List (Nat × Nat)) (k : Nat) :
    k ∈ live bag rs ↔ 0 < bag.mass rs k ∧ k ∈ bag.keys rs := by
  unfold live
  simp [List.mem_filter, List.mem_eraseDups, and_comm]

private theorem nodup_live (rs : List (Nat × Nat)) : (live bag rs).Nodup := by
  unfold live
  exact List.Pairwise.filter _ (nodup_eraseDups (bag.keys rs))

theorem sound_DistinctOutput : MultiplicityRuns.DistinctOutput.Goal := by
  intro rs
  rw [List.perm_iff_count]
  intro k
  by_cases h : 0 < bag.mass rs k
  · have hl : k ∈ live bag rs := (mem_live_iff rs k).2 ⟨h, mem_keys_of_mass_pos rs k h⟩
    have he : k ∈ (bag.expand rs).eraseDups := by
      rw [List.mem_eraseDups, ← List.count_pos_iff, count_expand_eq_mass]
      exact h
    rw [count_eq_one_of_mem_nodup (nodup_live rs) hl,
        count_eq_one_of_mem_nodup (nodup_eraseDups (bag.expand rs)) he]
  · have hl : k ∉ live bag rs := by
      intro hk
      exact h ((mem_live_iff rs k).1 hk).1
    have he : k ∉ (bag.expand rs).eraseDups := by
      intro hk
      rw [List.mem_eraseDups] at hk
      exact h (by simpa [count_expand_eq_mass] using (List.count_pos_iff.mpr hk))
    rw [List.count_eq_zero_of_not_mem hl, List.count_eq_zero_of_not_mem he]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_MultiplicityRuns_DistinctOutput
