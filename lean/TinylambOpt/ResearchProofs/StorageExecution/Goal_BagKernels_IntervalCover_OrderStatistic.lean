import TinylambOpt.ResearchProofs.SharedPairs.Pair_dc459a1cb0
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `IntervalCover.OrderStatistic` — Find an order statistic with ties by cumulative
  multiplicity.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_IntervalCover_OrderStatistic
open TinylambOpt.ResearchProofs.SharedPairs.Pair_dc459a1cb0.V1 (countP_le_of_imp eraseDups_range find?_sorted leNat leNat_total leNat_trans quantile_aux rank_bounds sort_pairwise sort_perm_eq sum_map_add_nat sum_map_zero sum_range_count sum_range_eq_single)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.IntervalCover
open TinylambOpt.ResearchGoals.Compression.Wire










private theorem max?_getD_of_mem {xs : List Nat} {y : Nat} (hy : y ∈ xs) : y ≤ xs.max?.getD 0 := by
  induction xs with
  | nil => simp at hy
  | cons x tl ih =>
      cases List.mem_cons.mp hy with
      | inl h =>
          subst y
          cases hm : tl.max? with
          | none => simp [hm]
          | some m =>
              rw [List.max?_cons]
              simp [hm]
              exact Nat.le_max_left x m
      | inr h =>
          have ihy : y ≤ tl.max?.getD 0 := ih h
          cases hm : tl.max? with
          | none =>
              have hnil : tl = [] := by
                cases tl with
                | nil => rfl
                | cons b bt => simp [List.max?_cons] at hm
              subst tl
              simp at h
          | some m =>
              rw [List.max?_cons]
              simp [hm] at ihy ⊢
              omega

private theorem peak_le_cons (xs : List Nat) (a : Nat) : peak xs ≤ peak (a :: xs) := by
  unfold peak
  rw [List.max?_cons]
  simp
  cases hm : xs.max? with
  | none => simp
  | some m =>
      simp
      exact Nat.le_max_right a m

private theorem expand_mem_keys (rs : List (Nat × Nat)) {x : Nat} (hx : x ∈ bag.expand rs) :
    x ∈ bag.keys rs := by
  simp only [bag, List.mem_flatMap, List.mem_map] at hx
  rcases hx with ⟨r, hr, r', hr', hxr'⟩
  rcases r with ⟨s, n⟩
  have hrlt : r' < n := List.mem_range.mp hr'
  have hends : s + n ∈ rs.map (fun (s, n) => s + n) := List.mem_map.mpr ⟨(s, n), hr, rfl⟩
  have hpk : s + n ≤ peak (rs.map (fun (s, n) => s + n)) := max?_getD_of_mem hends
  subst x
  change s + r' ∈ List.range (peak (rs.map (fun (s, n) => s + n)))
  exact List.mem_range.mpr (by omega)

private theorem range_count (s n k : Nat) :
    ((List.range n).map (fun r => s + r)).count k = if s ≤ k && k < s + n then 1 else 0 := by
  induction n with
  | zero => simp
  | succ n ih =>
      rw [List.range_succ, List.map_append, List.count_append, ih]
      simp only [List.map_singleton, List.count_cons, List.count_nil]
      by_cases hsk : s ≤ k
      · by_cases hkn : k < s + n
        · have hne : s + n ≠ k := by omega
          have hgoal : k < s + (n + 1) := by omega
          simp [hsk, hkn, hne, hgoal]
        · by_cases heq : s + n = k
          · subst k
            have hsk' : s ≤ s + n := by omega
            have hgoal : s < s + (n + 1) := by omega
            simp [hsk']
          · have hgt : s + n + 1 ≤ k := by omega
            have hgoal : ¬ k < s + (n + 1) := by omega
            simp [hsk, hkn, heq, hgoal]
      · have hne : s + n ≠ k := by omega
        simp [hsk, hne]

private theorem mass_count (rs : List (Nat × Nat)) (k : Nat) :
    bag.mass rs k = (bag.expand rs).count k := by
  induction rs with
  | nil => simp [bag]
  | cons r tl ih =>
      rcases r with ⟨s, n⟩
      unfold bag at ih ⊢
      simp only [List.countP_cons, List.flatMap_cons]
      rw [List.count_append, ← ih, range_count]
      simp [Nat.add_comm]






private theorem below_eq_countP (rs : List (Nat × Nat)) (x : Nat) :
    below bag rs x = ((bag.expand rs).filter (fun y => y ≤ x)).length := by
  unfold below weighted
  have hkeys : (bag.keys rs).eraseDups = List.range (peak (rs.map (fun (s, n) => s + n))) := by
    change (List.range (peak (rs.map (fun (s, n) => s + n)))).eraseDups = _
    rw [eraseDups_range]
  rw [hkeys]
  simp only [mass_count]
  apply sum_range_count
  intro y hy
  have hykeys : y ∈ bag.keys rs := expand_mem_keys rs hy
  simpa [bag, List.mem_range] using hykeys

private theorem expand_subset_live (rs : List (Nat × Nat)) {x : Nat} (hx : x ∈ bag.expand rs) :
    x ∈ live bag rs := by
  unfold live
  have hkeys : x ∈ bag.keys rs := expand_mem_keys rs hx
  have hkeys2 : x ∈ (bag.keys rs).eraseDups := by
    simpa [bag, eraseDups_range] using hkeys
  simp only [List.mem_filter]
  constructor
  · exact hkeys2
  · rw [mass_count]
    simp [List.count_pos_iff.mpr hx]

theorem sound_OrderStatistic : OrderStatistic.Goal := by
  intro rs i
  unfold quantile
  simpa [below_eq_countP] using
    (quantile_aux (bag.expand rs) ((live bag rs).mergeSort) i
      (sort_pairwise (live bag rs)) (by
        intro x hx
        exact List.mem_mergeSort.mpr (expand_subset_live rs hx)))

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_IntervalCover_OrderStatistic
