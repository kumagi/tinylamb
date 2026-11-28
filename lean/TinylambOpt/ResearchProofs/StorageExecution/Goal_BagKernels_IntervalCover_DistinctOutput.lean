import TinylambOpt.ResearchProofs.SharedPairs.Pair_cdab1c73ea
import TinylambOpt.ResearchProofs.SharedPairs.Pair_9df1c6c8c6
import TinylambOpt.ResearchProofs.SharedPairs.Pair_f8f3a837fb
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels
import TinylambOpt.ResearchProofs.SharedPairs.Sig_1e62cb4655

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `IntervalCover.DistinctOutput` — Output live grouping keys once even if physical
  codes alias.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_IntervalCover_DistinctOutput
open TinylambOpt.ResearchProofs.SharedPairs.Sig_1e62cb4655.V1 (nodup_eraseDups)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cdab1c73ea.V1 (le_peak max?_some_of_ne_nil)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_9df1c6c8c6.V1 (count_eq_one_of_mem_nodup)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_f8f3a837fb.V1 (mem_expand_iff_cover)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.IntervalCover
open TinylambOpt.ResearchGoals.Compression.Wire





private theorem exists_cover_of_mass_pos (rs : List (Nat × Nat)) (k : Nat) :
    0 < bag.mass rs k ↔ ∃ r ∈ rs, r.1 ≤ k ∧ k < r.1 + r.2 := by
  induction rs with
  | nil => simp [bag]
  | cons r rs ih =>
      obtain ⟨s, n⟩ := r
      have ih' : 0 < List.countP (fun x : Nat × Nat => x.1 ≤ k && k < x.1 + x.2) rs ↔
          ∃ r ∈ rs, r.1 ≤ k ∧ k < r.1 + r.2 := by
        simpa only [bag] using ih
      simp only [bag, List.countP_cons, List.mem_cons]
      by_cases hcov : s ≤ k ∧ k < s + n
      · simp [hcov]
      · simp [hcov, ih']


private theorem mem_expand_iff_mass_pos (rs : List (Nat × Nat)) (k : Nat) :
    k ∈ bag.expand rs ↔ 0 < bag.mass rs k := by
  rw [mem_expand_iff_cover, exists_cover_of_mass_pos]

private theorem mem_keys_of_mass_pos (rs : List (Nat × Nat)) (k : Nat)
    (h : 0 < bag.mass rs k) : k ∈ bag.keys rs := by
  obtain ⟨⟨s, n⟩, hrs, hsk, hksn⟩ := (exists_cover_of_mass_pos rs k).1 h
  simp only [bag, List.mem_range]
  have hmem : s + n ∈ rs.map (fun (r : Nat × Nat) => r.1 + r.2) :=
    List.mem_map.mpr ⟨(s, n), hrs, rfl⟩
  have hle : s + n ≤ peak (rs.map (fun (r : Nat × Nat) => r.1 + r.2)) := le_peak hmem
  omega

private theorem mem_live_iff (rs : List (Nat × Nat)) (k : Nat) :
    k ∈ live bag rs ↔ 0 < bag.mass rs k ∧ k ∈ bag.keys rs := by
  unfold live
  simp [List.mem_filter, List.mem_eraseDups, and_comm]

private theorem nodup_live (rs : List (Nat × Nat)) : (live bag rs).Nodup := by
  unfold live
  exact List.Pairwise.filter _ (nodup_eraseDups (bag.keys rs))

theorem sound_DistinctOutput : IntervalCover.DistinctOutput.Goal := by
  intro rs
  rw [List.perm_iff_count]
  intro k
  by_cases h : 0 < bag.mass rs k
  · have hl : k ∈ live bag rs := (mem_live_iff rs k).2 ⟨h, mem_keys_of_mass_pos rs k h⟩
    have he : k ∈ (bag.expand rs).eraseDups := by
      rw [List.mem_eraseDups]
      exact (mem_expand_iff_mass_pos rs k).2 h
    rw [count_eq_one_of_mem_nodup (nodup_live rs) hl,
        count_eq_one_of_mem_nodup (nodup_eraseDups (bag.expand rs)) he]
  · have hl : k ∉ live bag rs := by
      intro hk
      exact h ((mem_live_iff rs k).1 hk).1
    have he : k ∉ (bag.expand rs).eraseDups := by
      intro hk
      rw [List.mem_eraseDups] at hk
      exact h ((mem_expand_iff_mass_pos rs k).1 hk)
    rw [List.count_eq_zero_of_not_mem hl, List.count_eq_zero_of_not_mem he]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_IntervalCover_DistinctOutput
