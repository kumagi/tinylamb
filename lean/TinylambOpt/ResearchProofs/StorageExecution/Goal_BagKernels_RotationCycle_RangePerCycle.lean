import TinylambOpt.ResearchProofs.SharedPairs.Pair_ffa55c0820
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `RotationCycle.RangePerCycle` — `∀ m k s lo hi, lo≤hi → hi≤m+1 → weighted bag
  (k*(m+1),m,s) (fun v => (decide (lo≤v ∧ v<hi)).toNat) = k*(hi-lo)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_RotationCycle_RangePerCycle
open TinylambOpt.ResearchProofs.SharedPairs.Pair_ffa55c0820.V1 (count_eq_one_of_mem_nodup count_shift_range filter_range_eq_singleton length_filter_eq_sum nodup_eraseDups perm_eraseDups_range shift_range_nodup sum_count_range sum_cover_indicator sum_indicator_eq_one sum_map_add_nat sum_map_perm sum_map_zero swap_sum)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.RotationCycle















private theorem sum_map_mul_left_nat (l : List Nat) (c : Nat) (f : Nat → Nat) :
    (l.map (fun x => c * f x)).sum = c * (l.map f).sum := by
  induction l with
  | nil => simp
  | cons a as ih =>
      simp [ih, Nat.mul_add]

theorem sound_RangePerCycle : RotationCycle.RangePerCycle.Goal := by
  intro m k s lo hi hlo hhi
  have hperm : (List.range (m + 1)).eraseDups.Perm (List.range (m + 1)) :=
    perm_eraseDups_range (m + 1)
  have hmass : ∀ v ∈ List.range (m + 1), bag.mass (k * (m + 1), m, s) v = k := by
    intro v hv
    rw [List.mem_range] at hv
    have hvle : v ≤ m := by omega
    simp [bag, hvle]
  rw [weighted]
  change ((List.range (m + 1)).eraseDups.map
      (fun v => bag.mass (k * (m + 1), m, s) v * (decide (lo ≤ v ∧ v < hi)).toNat)).sum =
    k * (hi - lo)
  rw [sum_map_perm hperm]
  have hmap : (List.range (m + 1)).map
        (fun v => bag.mass (k * (m + 1), m, s) v * (decide (lo ≤ v ∧ v < hi)).toNat) =
      (List.range (m + 1)).map (fun v => k * (decide (lo ≤ v ∧ v < hi)).toNat) := by
    apply List.map_congr_left
    intro v hv
    rw [hmass v hv]
  rw [hmap, sum_map_mul_left_nat]
  have hcover0 : ((List.range (m + 1)).map
      (fun v => (decide (lo ≤ v ∧ v < lo + (hi - lo))).toNat)).sum = hi - lo := by
    apply sum_cover_indicator
    omega
  have hcover : ((List.range (m + 1)).map
      (fun v => (decide (lo ≤ v ∧ v < hi)).toNat)).sum = hi - lo := by
    rw [← hcover0]
    apply congrArg List.sum
    apply List.map_congr_left
    intro v hv
    have hp : (lo ≤ v ∧ v < hi) = (lo ≤ v ∧ v < lo + (hi - lo)) := by
      apply propext
      constructor <;> intro h <;> constructor <;> omega
    simp [hp]
  rw [hcover]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_RotationCycle_RangePerCycle
