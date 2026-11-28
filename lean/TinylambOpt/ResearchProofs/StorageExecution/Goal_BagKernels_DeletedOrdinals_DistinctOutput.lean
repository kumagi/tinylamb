import TinylambOpt.ResearchProofs.SharedPairs.Pair_99a70dafeb
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `DeletedOrdinals.DistinctOutput` — Output live grouping keys once even if physical
  codes alias.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_DeletedOrdinals_DistinctOutput
open TinylambOpt.ResearchProofs.SharedPairs.Pair_99a70dafeb.V1 (contains_true_iff_mem countP_not_add count_del_eq_idxs_filter count_eq_one_of_mem_nodup count_expand_eq_idxs_filter count_expand_eq_mass count_map_fst_filter idxs idxs_length idxs_nodup mem_ds_filter_iff mem_idxs_iff_getElem? mem_keys_of_mass_pos mem_live_iff mem_zipIdx_filter_snd_iff nodup_eraseDups nodup_live perm_of_nodup_mem_iff zipIdx_filter_fst zipIdx_snd_nodup)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.DeletedOrdinals





















theorem sound_DistinctOutput : DeletedOrdinals.DistinctOutput.Goal := by
  intro p
  obtain ⟨xs, ds⟩ := p
  rw [List.perm_iff_count]
  intro k
  by_cases h : 0 < bag.mass (xs, ds) k
  · have hl : k ∈ live bag (xs, ds) :=
      (mem_live_iff (xs, ds) k).2 ⟨h, mem_keys_of_mass_pos xs ds k h⟩
    have he : k ∈ (bag.expand (xs, ds)).eraseDups := by
      rw [List.mem_eraseDups, ← List.count_pos_iff, count_expand_eq_mass]
      exact h
    rw [count_eq_one_of_mem_nodup (nodup_live (xs, ds)) hl,
        count_eq_one_of_mem_nodup (nodup_eraseDups (bag.expand (xs, ds))) he]
  · have hl : k ∉ live bag (xs, ds) := by
      intro hk
      exact h ((mem_live_iff (xs, ds) k).1 hk).1
    have he : k ∉ (bag.expand (xs, ds)).eraseDups := by
      intro hk
      rw [List.mem_eraseDups] at hk
      exact h (by simpa [count_expand_eq_mass] using (List.count_pos_iff.mpr hk))
    rw [List.count_eq_zero_of_not_mem hl, List.count_eq_zero_of_not_mem he]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_DeletedOrdinals_DistinctOutput
