import TinylambOpt.ResearchProofs.SharedPairs.Pair_55ccbdcb91
import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `Following.OrderedProbe` — Concatenate right slices without a duplicate-removal or
  sorting pass.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_Following_OrderedProbe
open TinylambOpt.ResearchProofs.SharedPairs.Pair_55ccbdcb91.V1 (fuel_bound lower_cut lower_eq_filter_lt_length lower_le_length lower_le_of_ge lower_lt_of_lt lower_mono searchBound_cut)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V4 (filter_lt_prefix_filter_lt)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V3 (getD_toArray)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V2 (drop_take_eq_take_drop take_filter_prefix)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut getD_eq_getElem length_filter_lt_ge length_filter_lt_le)

open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Following
open TinylambOpt.ResearchGoals.Compression.Wire

















private theorem slice_eq_filter {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (a b : Nat) :
    slice ys a b = ys.filter (fun y => decide (a ≤ y && y < b)) := by
  unfold slice
  by_cases hab : a ≤ b
  · rw [drop_take_eq_take_drop ys (lower ys a) (lower ys b) (lower_mono hs hab),
      lower_eq_filter_lt_length hs a, lower_eq_filter_lt_length hs b,
      take_filter_prefix hs b, filter_lt_prefix_filter_lt hs hab, List.drop_left]
  · have hba : b ≤ a := by omega
    have hmono := lower_mono hs hba
    have hz : lower ys b - lower ys a = 0 := by omega
    rw [hz, List.take_zero]
    symm
    apply List.filter_eq_nil_iff.mpr
    intro y hy
    simp only [decide_eq_true_eq, Bool.and_eq_true]
    omega

theorem sound_OrderedProbe : Following.OrderedProbe.Goal := by
  intro u t x ys hv
  have hs := hv.1
  have hyslt : ∀ y ∈ ys, y < u := hv.2
  unfold seek
  dsimp [TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Following.search]
  by_cases hspan : x + 1 < min u (x + t + 1)
  · simp [TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, hspan]
    rw [slice_eq_filter hs]
    apply List.filter_congr
    intro y hy
    have hyu := hyslt y hy
    by_cases hxy : x < y <;> by_cases hyt : y ≤ x + t <;>
      simp [hxy, hyt] <;> omega
  · simp [TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, hspan]
    intro y hy hxy
    have hyu := hyslt y hy
    have hmin : min u (x + t + 1) ≤ x + 1 := by omega
    by_cases hyt : y ≤ x + t
    · have hylt : y < min u (x + t + 1) := Nat.lt_min.mpr ⟨hyu, by omega⟩
      omega
    · omega

end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_Following_OrderedProbe
