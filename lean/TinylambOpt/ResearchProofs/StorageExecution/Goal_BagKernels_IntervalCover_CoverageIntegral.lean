import TinylambOpt.ResearchProofs.SharedPairs.Pair_cdab1c73ea
import TinylambOpt.ResearchProofs.SharedPairs.Pair_ffa55c0820
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `IntervalCover.CoverageIntegral` — `∀ rs, weighted bag rs (fun _ => 1) = (rs.map
  Prod.snd).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_IntervalCover_CoverageIntegral
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cdab1c73ea.V1 (le_peak max?_some_of_ne_nil)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_ffa55c0820.V1 (count_eq_one_of_mem_nodup count_shift_range filter_range_eq_singleton length_filter_eq_sum nodup_eraseDups perm_eraseDups_range shift_range_nodup sum_count_range sum_cover_indicator sum_indicator_eq_one sum_map_add_nat sum_map_perm sum_map_zero swap_sum)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.IntervalCover
open TinylambOpt.ResearchGoals.Compression.Wire

















theorem sound_CoverageIntegral : IntervalCover.CoverageIntegral.Goal := by
  intro rs
  let P := peak (rs.map (fun r : Nat × Nat => r.1 + r.2))
  have hperm' : (List.range P).eraseDups.Perm (List.range P) := perm_eraseDups_range P
  have hsumkeys : ((bag.keys rs).eraseDups.map (fun k => bag.mass rs k * 1)).sum =
      ((List.range P).map (fun k => bag.mass rs k)).sum := by
    change ((List.range P).eraseDups.map (fun k => bag.mass rs k * 1)).sum = _
    calc
      ((List.range P).eraseDups.map (fun k => bag.mass rs k * 1)).sum
          = ((List.range P).map (fun k => bag.mass rs k * 1)).sum :=
              sum_map_perm hperm' (fun k => bag.mass rs k * 1)
      _ = ((List.range P).map (fun k => bag.mass rs k)).sum := by
          apply congrArg List.sum
          apply List.map_congr_left
          intro k hk
          simp
  have hmass : ∀ k : Nat,
      bag.mass rs k = (rs.map (fun r : Nat × Nat => (r.1 ≤ k && k < r.1 + r.2).toNat)).sum := by
    intro k
    change rs.countP (fun r : Nat × Nat => r.1 ≤ k && k < r.1 + r.2) = _
    rw [List.countP_eq_length_filter]
    exact length_filter_eq_sum (fun r : Nat × Nat => r.1 ≤ k && k < r.1 + r.2) rs
  rw [weighted, hsumkeys]
  have hmapmass : (List.range P).map (fun k => bag.mass rs k) =
      (List.range P).map (fun k => (rs.map (fun r : Nat × Nat =>
        (r.1 ≤ k && k < r.1 + r.2).toNat)).sum) := by
    apply List.map_congr_left
    intro k hk
    exact hmass k
  rw [hmapmass]
  rw [swap_sum (List.range P) rs (fun (k : Nat) (r : Nat × Nat) => (r.1 ≤ k && k < r.1 + r.2).toNat)]
  have hinner :
      (rs.map (fun r : Nat × Nat =>
        ((List.range P).map (fun k => (r.1 ≤ k && k < r.1 + r.2).toNat)).sum)) =
      rs.map Prod.snd := by
    apply List.map_congr_left
    intro r hr
    obtain ⟨s, n⟩ := r
    change ((List.range P).map (fun k => (decide (s ≤ k ∧ k < s + n)).toNat)).sum = n
    apply sum_cover_indicator
    apply le_peak
    exact List.mem_map.mpr ⟨(s, n), hr, rfl⟩
  rw [hinner]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_IntervalCover_CoverageIntegral
