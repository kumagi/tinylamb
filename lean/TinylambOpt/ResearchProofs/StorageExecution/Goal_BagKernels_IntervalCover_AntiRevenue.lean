import TinylambOpt.ResearchProofs.SharedPairs.Pair_d8185d4edc
import TinylambOpt.ResearchProofs.SharedPairs.Pair_ad51807076
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels
import TinylambOpt.ResearchProofs.SharedPairs.Sig_4fd675e18f

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `IntervalCover.AntiRevenue` — Compute revenue of all left rows whose key is absent on
  the right.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_IntervalCover_AntiRevenue
open TinylambOpt.ResearchProofs.SharedPairs.Sig_4fd675e18f.V1 (countP_eq_sum_toNat)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_d8185d4edc.V1 (peak_cons)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_ad51807076.V1 (eraseDups_eq_self_of_nodup eraseDups_range filter_sum_eq_map_ite sum_count_add sum_eq_zero_of_pointwise sum_map_add sum_map_eq_range_count sum_range_singleton)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.IntervalCover
open TinylambOpt.ResearchGoals.Compression.Wire


private theorem count_range_map_add (s n k : Nat) :
    List.count k ((List.range n).map (fun i => s + i)) =
      (decide (s ≤ k && k < s + n)).toNat := by
  induction n with
  | zero =>
      by_cases hs : s ≤ k
      · have hk : ¬ k < s := by omega
        simp [hs, hk]
      · simp [hs]
  | succ n ih =>
      rw [List.range_succ, List.map_append, List.count_append, ih]
      simp only [List.map_singleton]
      clear ih
      by_cases hs : s ≤ k
      · by_cases hk1 : k < s + n
        · have hk2 : k < s + (n + 1) := by omega
          have hne : s + n ≠ k := by omega
          simp [hs, hk1, hk2, hne]
        · by_cases hkn : s + n == k
          · have heq : s + n = k := by simpa using hkn
            have hk2 : k < s + (n + 1) := by omega
            simp [hs, heq, hk2]
          · have hne : s + n ≠ k := by simpa using hkn
            have hk2 : ¬ k < s + (n + 1) := by omega
            simp [hs, hk1, hne, hk2]
      · have hne : s + n ≠ k := by omega
        simp [hs, hne]

private theorem count_flat_eq (rs : List (Nat × Nat)) (k : Nat) :
    (rs.flatMap (fun (s, n) => (List.range n).map (fun i => s + i))).count k =
      rs.countP (fun r : Nat × Nat => decide (r.1 ≤ k) && decide (k < r.1 + r.2)) := by
  induction rs with
  | nil => simp
  | cons r rs ih =>
      simp [ih, count_range_map_add, countP_eq_sum_toNat]

private theorem count_expand_eq_mass (rs : List (Nat × Nat)) (k : Nat) :
    (bag.expand rs).count k = bag.mass rs k := by
  simpa [bag] using count_flat_eq rs k


private theorem mem_le_peak (xs : List Nat) {v : Nat} (hv : v ∈ xs) : v ≤ peak xs := by
  induction xs with
  | nil => simp at hv
  | cons x xs ih =>
      rw [peak_cons]
      simp at hv
      rcases hv with hv | hv
      · subst v
        exact Nat.le_max_left x (peak xs)
      · exact Nat.le_trans (ih hv) (Nat.le_max_right x (peak xs))

private theorem expand_mem_lt_peak (rs : List (Nat × Nat)) {k : Nat}
    (hk : k ∈ bag.expand rs) :
    k < peak (rs.map (fun r : Nat × Nat => r.1 + r.2)) := by
  simp only [bag] at hk
  rw [List.mem_flatMap] at hk
  rcases hk with ⟨⟨s, n⟩, hmem, hk⟩
  rw [List.mem_map] at hk
  rcases hk with ⟨i, hi, rfl⟩
  have hi' : i < n := by simpa using hi
  have hle : s + n ≤ peak (rs.map (fun r : Nat × Nat => r.1 + r.2)) := by
    apply mem_le_peak
    exact List.mem_map.mpr ⟨(s, n), hmem, rfl⟩
  omega








private theorem weighted_eq_expand_sum (rs : List (Nat × Nat)) (f : Nat → Nat) :
    weighted bag rs f = ((bag.expand rs).map f).sum := by
  let P := peak (rs.map (fun r : Nat × Nat => r.1 + r.2))
  have hkeys : bag.keys rs = List.range P := by rfl
  unfold weighted
  rw [hkeys, eraseDups_range]
  rw [sum_map_eq_range_count P (bag.expand rs)]
  · simp [count_expand_eq_mass]
  · intro x hx
    exact expand_mem_lt_peak rs hx


theorem sound_AntiRevenue : IntervalCover.AntiRevenue.Goal := by
  intro a c
  rw [weighted_eq_expand_sum]
  have hbool : ∀ x : Nat, (bag.mass c x == 0) = (!(bag.expand c).contains x) := by
    intro x
    rw [← count_expand_eq_mass c x]
    by_cases hmem : x ∈ bag.expand c
    · have hcnt : (bag.expand c).count x ≠ 0 := by
        intro hz
        have hpos : 0 < (bag.expand c).count x := List.count_pos_iff.mpr hmem
        omega
      simp [hcnt, hmem]
    · have hcnt : (bag.expand c).count x = 0 := List.count_eq_zero_of_not_mem hmem
      simp [hcnt, hmem]
  rw [filter_sum_eq_map_ite]
  simp [hbool]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_IntervalCover_AntiRevenue
