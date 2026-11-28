import TinylambOpt.ResearchProofs.SharedPairs.Pair_f55d89c0c5
import TinylambOpt.ResearchProofs.SharedPairs.Pair_080fc973ba
import TinylambOpt.ResearchGoals.StorageExecution.GatherPlans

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





private theorem covers_parts {xs : List Nat} {ps : List Extent}
    (h : ps ∈ covers xs) : Parts xs ps := by
  induction xs generalizing ps with
  | nil =>
    simp only [covers, List.mem_singleton] at h
    subst ps
    exact .nil
  | cons x xs ih =>
    change ps ∈ (covers xs).flatMap (fun q => match q with
      | [] => [[(x, x)]]
      | (_, b) :: rest => [(x, x) :: q, (x, b) :: rest]) at h
    rw [List.mem_flatMap] at h
    obtain ⟨q, hq, hps⟩ := h
    cases q with
    | nil =>
      simp only [List.mem_singleton] at hps
      subst ps
      have hxs : xs = [] := covers_mem_nil.mp hq
      subst xs
      exact .singleton x [] [] .nil
    | cons e rest =>
      rw [List.mem_cons] at hps
      rcases hps with hps | hps
      · subst ps
        exact .singleton x xs (e :: rest) (ih hq)
      · rw [List.mem_singleton] at hps
        subst ps
        obtain ⟨d, hd, hrest⟩ := parts_first_split (ih hq)
        exact .bridge x xs d e.2 rest hd hrest


private theorem parts_cover : ∀ {xs : List Nat} {ps : List Extent}, Parts xs ps →
    ∀ (_ : xs.Pairwise (fun a c => a < c)),
      ∀ n ∈ xs, ∃ e ∈ ps, e.1 ≤ n ∧ n ≤ e.2 := by
  intro xs ps h
  induction h with
  | nil =>
    intro _hsort m hm
    simp at hm
  | singleton x tl rest hrest ih =>
    intro hsort m hm
    have hsort_rest : tl.Pairwise (fun a c => a < c) := (List.pairwise_cons.mp hsort).2
    simp only [List.mem_cons] at hm
    rcases hm with rfl | hm
    · exact ⟨(m, m), by simp, by simp, by simp⟩
    · obtain ⟨e, he, he1, he2⟩ := ih hsort_rest m hm
      exact ⟨e, by simp [he], he1, he2⟩
  | bridge x tl d b rest hget hrest ih =>
    intro hsort m hm
    have hsort_tl : tl.Pairwise (fun a c => a < c) := (List.pairwise_cons.mp hsort).2
    have hlt : ∀ z ∈ tl, x < z := (List.pairwise_cons.mp hsort).1
    have hbmem : b ∈ tl := List.mem_iff_getElem?.mpr ⟨d, hget⟩
    have hxb : x < b := hlt b hbmem
    simp only [List.mem_cons] at hm
    rcases hm with rfl | hm
    · exact ⟨(m, b), by simp, by omega, by omega⟩
    · have hxm : x < m := hlt m hm
      by_cases hmb : m ≤ b
      · exact ⟨(x, b), by simp, by omega, hmb⟩
      · have hbm : b < m := Nat.lt_of_not_ge hmb
        have hmdrop : m ∈ tl.drop (d + 1) := mem_drop_after hsort_tl hget hm hbm
        have hsort_drop : (tl.drop (d + 1)).Pairwise (fun a c => a < c) := hsort_tl.drop
        obtain ⟨e, he, he1, he2⟩ := ih hsort_drop m hmdrop
        exact ⟨e, by simp [he], he1, he2⟩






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
