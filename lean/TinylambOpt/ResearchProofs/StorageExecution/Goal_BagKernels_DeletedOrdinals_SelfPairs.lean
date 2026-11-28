import TinylambOpt.ResearchProofs.SharedPairs.Pair_99a70dafeb
import TinylambOpt.ResearchProofs.SharedPairs.Pair_dbea8a37bf
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `DeletedOrdinals.SelfPairs` — Count unordered equal-key pairs without materializing a
  self-join.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_DeletedOrdinals_SelfPairs
open TinylambOpt.ResearchProofs.SharedPairs.Pair_99a70dafeb.V1 (contains_true_iff_mem countP_not_add count_del_eq_idxs_filter count_eq_one_of_mem_nodup count_expand_eq_idxs_filter count_expand_eq_mass count_map_fst_filter idxs idxs_length idxs_nodup mem_ds_filter_iff mem_idxs_iff_getElem? mem_keys_of_mass_pos mem_live_iff mem_zipIdx_filter_snd_iff nodup_eraseDups nodup_live perm_of_nodup_mem_iff zipIdx_filter_fst zipIdx_snd_nodup)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_dbea8a37bf.V1 (comb_succ eraseDups_append_singleton_of_mem eraseDups_append_singleton_of_not_mem pairSum pairSum_append_singleton pairSum_eq_rhs perm_sum singleton_removeAll_nil singleton_removeAll_self sum_map_congr sum_map_eq_update zipIdx_add)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.DeletedOrdinals

-- Truth was first checked on small inputs by kernel reduction (empty lists,
-- repeated keys, duplicate/out-of-range delete ordinals); all checks passed.

/-! ## Generic list facts -/







/-! ## The counting identity `comb ∘ count` = suffix-pair count -/










private theorem combSum_append_singleton (l : List Nat) (a : Nat) :
    (((l ++ [a]).eraseDups.map (fun k => comb ((l ++ [a]).count k))).sum) =
    ((l.eraseDups.map (fun k => comb (l.count k))).sum) + l.count a := by
  by_cases ha : a ∈ l
  · rw [eraseDups_append_singleton_of_mem l a ha]
    have hmem : a ∈ l.eraseDups := by simpa using ha
    have hc_a : (l ++ [a]).count a = l.count a + 1 := by simp [List.count_append]
    have hfa : comb ((l ++ [a]).count a) = comb (l.count a) + l.count a := by
      rw [hc_a, comb_succ]
    have hf : ∀ k, k ∈ l.eraseDups → k ≠ a →
        comb ((l ++ [a]).count k) = comb (l.count k) := by
      intro k hk hne
      have hne' : ¬ a = k := by intro h; exact hne h.symm
      have hc_k : (l ++ [a]).count k = l.count k := by
        simp [List.count_append, hne']
      rw [hc_k]
    exact sum_map_eq_update (nodup_eraseDups l) a (l.count a)
      (fun k => comb ((l ++ [a]).count k)) (fun k => comb (l.count k)) hmem hf hfa
  · have hc0 : l.count a = 0 := (List.count_eq_zero).mpr ha
    rw [eraseDups_append_singleton_of_not_mem l a ha, List.map_append, List.sum_append]
    have hcong : ∀ k ∈ l.eraseDups,
        comb ((l ++ [a]).count k) = comb (l.count k) := by
      intro k hk
      have hkl : k ∈ l := by simpa using hk
      have hka : k ≠ a := by intro h; subst k; exact ha hkl
      have hka' : ¬ a = k := by intro h; exact hka h.symm
      have hc_k : (l ++ [a]).count k = l.count k := by
        simp [List.count_append, hka']
      rw [hc_k]
    rw [sum_map_congr hcong]
    simp [hc0, comb]

private theorem comb_count_identity (l : List Nat) :
    ((l.eraseDups.map (fun k => comb (l.count k))).sum) =
    (l.zipIdx.map (fun (x,i) => (l.drop (i+1)).count x)).sum := by
  rw [← pairSum_eq_rhs]
  have main : ∀ n : Nat, ∀ l : List Nat, l.length = n →
      ((l.eraseDups.map (fun k => comb (l.count k))).sum) = pairSum 0 l := by
    intro n
    refine Nat.strongRecOn n ?_
    intro n ih l hlen
    by_cases hnil : l = []
    · subst l
      simp [pairSum]
    · let a := l.getLast hnil
      let t := l.dropLast
      have hdecomp : t ++ [a] = l := List.dropLast_concat_getLast hnil
      have htlen : t.length < n := by
        rw [← hlen]
        have hpos : 0 < l.length := by
          rw [List.length_pos_iff_exists_cons]
          exact List.exists_cons_of_ne_nil hnil
        rw [List.length_dropLast]
        omega
      have ih' := ih t.length htlen t rfl
      rw [← hdecomp, combSum_append_singleton, ih', pairSum_append_singleton]
  exact main l.length l rfl

/-! ## The deleted-ordinal bag: mass = count of live physical rows -/


















private theorem live_perm_expand (xs ds : List Nat) :
    (live bag (xs, ds)).Perm (bag.expand (xs, ds)).eraseDups := by
  apply perm_of_nodup_mem_iff (nodup_live (xs, ds)) (nodup_eraseDups (bag.expand (xs, ds)))
  intro k
  constructor
  · intro hk
    have hm : 0 < bag.mass (xs, ds) k := ((mem_live_iff (xs, ds) k).1 hk).1
    rw [List.mem_eraseDups, ← List.count_pos_iff, count_expand_eq_mass]
    exact hm
  · intro hk
    rw [List.mem_eraseDups] at hk
    have hm : 0 < bag.mass (xs, ds) k := by
      rw [← count_expand_eq_mass]
      exact List.count_pos_iff.mpr hk
    exact (mem_live_iff (xs, ds) k).2 ⟨hm, mem_keys_of_mass_pos xs ds k hm⟩

theorem sound_SelfPairs : DeletedOrdinals.SelfPairs.Goal := by
  intro p
  obtain ⟨xs, ds⟩ := p
  rw [perm_sum (live_perm_expand xs ds) (fun k => comb (bag.mass (xs, ds) k))]
  have hcong : ∀ k ∈ (bag.expand (xs, ds)).eraseDups,
      comb (bag.mass (xs, ds) k) = comb ((bag.expand (xs, ds)).count k) := by
    intro k hk
    rw [count_expand_eq_mass]
  rw [sum_map_congr hcong]
  exact comb_count_identity (bag.expand (xs, ds))

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_DeletedOrdinals_SelfPairs
