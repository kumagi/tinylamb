import TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels
import TinylambOpt.ResearchProofs.SharedPairs.Sig_0ab03f5e2f

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `DictionaryAliases.FilteredMoment` — Use a histogram for a filtered sum of squared
  values.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_DictionaryAliases_FilteredMoment
open TinylambOpt.ResearchProofs.SharedPairs.Sig_0ab03f5e2f.V1 (B mem_keys_of_mem_expand)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0.V1 (count_eq_one_of_mem_nodup count_eraseDups_le_one dedup_weight_sum eraseDups_nodup sum_eq_of_mem_or_zero sum_eq_of_nodup_mem sum_filter_eq_sum_ite sum_map_eq_count_head sum_map_filter_eq sum_nat_eq_zero_of_mem_eq_zero)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.DictionaryAliases


/-! ## Generic list lemmas -/











/-! ## DictionaryAliases bag facts -/

private theorem count_filterMap_get_eq (d ids : List Nat) (k : Nat) :
    (ids.filterMap (fun i => d[i]?)).count k = (ids.filter (fun i => d[i]? == some k)).length := by
  rw [List.count_filterMap, List.countP_eq_length_filter]

private theorem mem_indices_iff (d : List Nat) (k i : Nat) :
    i ∈ (d.zipIdx.filter (fun e => e.1 == k)).map Prod.snd ↔ d[i]? == some k := by
  constructor
  · intro h
    rw [List.mem_map] at h
    rcases h with ⟨e, hef, heq⟩
    have hezip : e ∈ d.zipIdx := (List.mem_filter.mp hef).1
    have hek : e.1 == k := (List.mem_filter.mp hef).2
    have hget : d[e.2]? = some e.1 := List.mk_mem_zipIdx_iff_getElem?.mp hezip
    have hval : e.1 = k := beq_iff_eq.mp hek
    change d[i]? == some k
    rw [← heq, hget, hval]
    simp
  · intro h
    rw [List.mem_map]
    refine ⟨(k, i), ?_, rfl⟩
    rw [List.mem_filter]
    constructor
    · exact List.mk_mem_zipIdx_iff_getElem?.mpr (beq_iff_eq.mp h)
    · simp

private theorem nodup_indices (d : List Nat) (k : Nat) :
    ((d.zipIdx.filter (fun e => e.1 == k)).map Prod.snd).Nodup := by
  have hzip : (d.zipIdx.map Prod.snd).Nodup := by
    rw [List.zipIdx_map_snd]
    exact List.nodup_range' 1 (by simp)
  have hsub : ((d.zipIdx.filter (fun e : Nat × Nat => e.1 == k)).map Prod.snd).Sublist
      (d.zipIdx.map Prod.snd) := by
    exact List.Sublist.map Prod.snd List.filter_sublist
  exact List.Sublist.nodup hsub hzip

private theorem sum_map_add_indicator (indices : List Nat) (g : Nat → Nat) (i : Nat) :
    (indices.map (fun j => g j + (if (i == j) = true then 1 else 0))).sum =
      (indices.map g).sum + (indices.filter (fun j => i == j)).length := by
  induction indices with
  | nil => simp
  | cons j js ih =>
      simp only [List.map_cons, List.sum_cons, List.filter_cons]
      rw [ih]
      by_cases hij : i == j
      · have hji : (j == i) = true := beq_iff_eq.mpr (beq_iff_eq.mp hij).symm
        simp [hij]
        omega
      · have hji : (j == i) = false := Bool.eq_false_of_ne_true (by
          intro h
          exact hij (beq_iff_eq.mpr (beq_iff_eq.mp h).symm))
        simp [hij]
        omega

private theorem filter_beq_length_eq_count (indices : List Nat) (i : Nat) :
    (indices.filter (fun j => i == j)).length = indices.count i := by
  induction indices with
  | nil => simp
  | cons j js ih =>
      simp only [List.filter_cons, List.count_cons]
      by_cases hji : j == i
      · have hij : i == j := beq_iff_eq.mpr (beq_iff_eq.mp hji).symm
        simp [hji, hij, ih]
      · have hij : (i == j) = false := Bool.eq_false_of_ne_true (by
          intro h
          exact hji (beq_iff_eq.mpr (beq_iff_eq.mp h).symm))
        simp [hji, hij, ih]

private theorem filter_mem_length_eq_sum_count (ids indices : List Nat) (hnd : indices.Nodup) :
    (ids.filter (fun i => i ∈ indices)).length = (indices.map (fun i => ids.count i)).sum := by
  induction ids with
  | nil => simp [sum_nat_eq_zero_of_mem_eq_zero]
  | cons i ids ih =>
      simp only [List.filter_cons, List.count_cons]
      rw [sum_map_add_indicator indices (fun j => ids.count j) i, ← ih,
        filter_beq_length_eq_count indices i]
      by_cases hi : i ∈ indices
      · rw [hnd.count_of_mem hi]
        simp [hi]
      · rw [List.count_eq_zero.mpr hi]
        simp [hi]

private theorem count_expand_eq_mass (d ids : List Nat) (k : Nat) :
    (B.expand (d, ids)).count k = B.mass (d, ids) k := by
  change (ids.filterMap (fun i => d[i]?)).count k =
    ((d.zipIdx.filter (fun e => e.1 == k)).map (fun e => ids.count e.2)).sum
  rw [count_filterMap_get_eq]
  let indices := (d.zipIdx.filter (fun e => e.1 == k)).map Prod.snd
  have hfl := filter_mem_length_eq_sum_count ids indices (nodup_indices d k)
  have hsum : ((d.zipIdx.filter (fun e => e.1 == k)).map (fun e => ids.count e.2)).sum =
      (indices.map (fun i => ids.count i)).sum := by
    simp [indices, List.map_map, Function.comp_def]
  rw [hsum, ← hfl]
  apply congrArg List.length
  apply List.filter_congr
  intro i hi
  apply Bool.eq_iff_iff.mpr
  simpa [indices] using (mem_indices_iff d k i).symm


private theorem mass_zero_of_not_mem_expand (d ids : List Nat) (k : Nat)
    (h : k ∉ B.expand (d, ids)) : B.mass (d, ids) k = 0 := by
  rw [← count_expand_eq_mass d ids k]
  exact List.count_eq_zero.mpr h

/-! ## Goal -/

theorem sound_FilteredMoment : FilteredMoment.Goal := by
  intro p lo hi
  rcases p with ⟨d, ids⟩
  let f : Nat → Nat := fun x => if lo ≤ x && x < hi then x * x else 0
  let hsq : Nat → Nat := fun x => x * x
  let p : Nat → Bool := fun x => lo ≤ x && x < hi
  change ((B.keys (d, ids)).eraseDups.map (fun k => B.mass (d, ids) k * f k)).sum =
    (((B.expand (d, ids)).filter p).map hsq).sum

  have hR1 : (((B.expand (d, ids)).filter p).map hsq).sum = ((B.expand (d, ids)).map f).sum := by
    simpa [f, hsq, p] using (sum_filter_eq_sum_ite (B.expand (d, ids)) p hsq)

  have hR2 : ((B.expand (d, ids)).map f).sum =
      (((B.expand (d, ids)).eraseDups.map fun k => B.mass (d, ids) k * f k).sum) := by
    rw [← dedup_weight_sum f (B.expand (d, ids))]
    apply congrArg List.sum
    apply List.map_congr_left
    intro k hk
    rw [count_expand_eq_mass]

  have hL : ((B.keys (d, ids)).eraseDups.map (fun k => B.mass (d, ids) k * f k)).sum =
      ((B.expand (d, ids)).eraseDups.map (fun k => B.mass (d, ids) k * f k)).sum := by
    apply sum_eq_of_mem_or_zero
    · exact eraseDups_nodup _
    · exact eraseDups_nodup _
    · intro a ha hanot
      have hanot' : a ∉ B.expand (d, ids) := by
        intro hae
        exact hanot (by rw [List.mem_eraseDups]; exact hae)
      have hm := mass_zero_of_not_mem_expand d ids a hanot'
      simp [hm]
    · intro a ha hanot
      have hae : a ∈ B.expand (d, ids) := by
        rw [List.mem_eraseDups] at ha
        exact ha
      exfalso
      apply hanot
      rw [List.mem_eraseDups]
      exact mem_keys_of_mem_expand d ids a hae

  calc
    ((B.keys (d, ids)).eraseDups.map (fun k => B.mass (d, ids) k * f k)).sum
        = ((B.expand (d, ids)).eraseDups.map (fun k => B.mass (d, ids) k * f k)).sum := hL
    _ = ((B.expand (d, ids)).map f).sum := hR2.symm
    _ = (((B.expand (d, ids)).filter p).map hsq).sum := hR1.symm

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_DictionaryAliases_FilteredMoment
