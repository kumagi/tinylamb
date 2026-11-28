import TinylambOpt.ResearchProofs.SharedPairs.Pair_5533d9a871
import TinylambOpt.ResearchProofs.SharedPairs.Pair_29c8b6a8a6
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `DictionaryAliases.DistinctOutput` — Output live grouping keys once even if physical
  codes alias.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_DictionaryAliases_DistinctOutput
open TinylambOpt.ResearchProofs.SharedPairs.Pair_5533d9a871.V1 (mem_idxs_iff_getElem? sum_count_cons_pair sum_map_zero)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_29c8b6a8a6.V1 (count_eq_one_of_mem_nodup nodup_eraseDups zipIdx_snd_nodup)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.DictionaryAliases




private theorem idxs_nodup (d : List Nat) (k : Nat) :
    ((d.zipIdx.filter (fun e => e.1 == k)).map Prod.snd).Nodup := by
  have hsub : ((d.zipIdx.filter (fun e : Nat × Nat => e.1 == k)).map Prod.snd).Sublist
      (d.zipIdx.map Prod.snd) :=
    List.Sublist.map Prod.snd List.filter_sublist
  exact hsub.nodup (zipIdx_snd_nodup d 0)


private theorem count_idxs_eq_getElem? (d : List Nat) (k a : Nat) :
    ((d.zipIdx.filter (fun e => e.1 == k)).map Prod.snd).count a =
      (decide (d[a]? == some k)).toNat := by
  by_cases h : d[a]? = some k
  · have hb : (d[a]? == some k) = true := by simp [h]
    simp [hb]
    apply count_eq_one_of_mem_nodup (idxs_nodup d k)
    exact (mem_idxs_iff_getElem? d k a).2 h
  · have hb : (d[a]? == some k) = false := by simp [h]
    simp [hb]
    apply List.count_eq_zero_of_not_mem
    intro ha
    exact h ((mem_idxs_iff_getElem? d k a).1 ha)


private theorem mass_cons_head (d ids : List Nat) (a k : Nat) :
    bag.mass (d, a :: ids) k = bag.mass (d, ids) k + (decide (d[a]? == some k)).toNat := by
  have hsum := sum_count_cons_pair (d.zipIdx.filter (fun e : Nat × Nat => e.1 == k)) a ids
  have hcnt := count_idxs_eq_getElem? d k a
  simpa [bag, hcnt] using hsum

private theorem decide_toNat_eq_if (p : Prop) [Decidable p] :
    (decide p).toNat = if p then 1 else 0 := by
  by_cases hp : p <;> simp [hp]


private theorem count_expand_eq_mass (d ids : List Nat) (k : Nat) :
    (bag.expand (d, ids)).count k = bag.mass (d, ids) k := by
  induction ids with
  | nil =>
      change (0 : Nat) =
        ((d.zipIdx.filter (fun e : Nat × Nat => e.1 == k)).map (fun _ => 0)).sum
      exact (sum_map_zero _).symm
  | cons a ids ih =>
      change ((a :: ids).filterMap (fun i => d[i]?)).count k = bag.mass (d, a :: ids) k
      rw [List.count_filterMap, List.countP_cons]
      have hih : ids.countP (fun i => d[i]? == some k) = bag.mass (d, ids) k := by
        simpa [bag, List.count_filterMap] using ih
      rw [hih, mass_cons_head, decide_toNat_eq_if]

private theorem mem_keys_of_mass_pos (d ids : List Nat) (k : Nat)
    (h : 0 < bag.mass (d, ids) k) : k ∈ bag.keys (d, ids) := by
  induction ids with
  | nil =>
      change (0 : Nat) < ((d.zipIdx.filter (fun e : Nat × Nat => e.1 == k)).map (fun _ => 0)).sum at h
      rw [sum_map_zero] at h
      omega
  | cons a ids ih =>
      rw [mass_cons_head] at h
      by_cases hk : d[a]? == some k
      · change k ∈ d
        have hget : d[a]? = some k := by simpa using hk
        obtain ⟨ha, hval⟩ := List.getElem?_eq_some_iff.mp hget
        rw [← hval]
        exact List.getElem_mem ha
      · have hpos : 0 < bag.mass (d, ids) k := by
          simp [hk] at h
          omega
        exact ih hpos

private theorem mem_live_iff (p : List Nat × List Nat) (k : Nat) :
    k ∈ live bag p ↔ 0 < bag.mass p k ∧ k ∈ bag.keys p := by
  unfold live
  simp [List.mem_filter, List.mem_eraseDups, and_comm]

private theorem nodup_live (p : List Nat × List Nat) : (live bag p).Nodup := by
  unfold live
  exact List.Pairwise.filter _ (nodup_eraseDups (bag.keys p))

theorem sound_DistinctOutput : DictionaryAliases.DistinctOutput.Goal := by
  intro p
  obtain ⟨d, ids⟩ := p
  rw [List.perm_iff_count]
  intro k
  by_cases h : 0 < bag.mass (d, ids) k
  · have hl : k ∈ live bag (d, ids) :=
      (mem_live_iff (d, ids) k).2 ⟨h, mem_keys_of_mass_pos d ids k h⟩
    have he : k ∈ (bag.expand (d, ids)).eraseDups := by
      rw [List.mem_eraseDups, ← List.count_pos_iff, count_expand_eq_mass]
      exact h
    rw [count_eq_one_of_mem_nodup (nodup_live (d, ids)) hl,
        count_eq_one_of_mem_nodup (nodup_eraseDups (bag.expand (d, ids))) he]
  · have hl : k ∉ live bag (d, ids) := by
      intro hk
      exact h ((mem_live_iff (d, ids) k).1 hk).1
    have he : k ∉ (bag.expand (d, ids)).eraseDups := by
      intro hk
      rw [List.mem_eraseDups] at hk
      exact h (by simpa [count_expand_eq_mass] using (List.count_pos_iff.mpr hk))
    rw [List.count_eq_zero_of_not_mem hl, List.count_eq_zero_of_not_mem he]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_DictionaryAliases_DistinctOutput
