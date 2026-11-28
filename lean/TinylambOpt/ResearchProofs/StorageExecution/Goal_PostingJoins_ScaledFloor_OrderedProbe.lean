import TinylambOpt.ResearchProofs.SharedPairs.Pair_55ccbdcb91
import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `ScaledFloor.OrderedProbe` — Concatenate right slices without a duplicate-removal or
  sorting pass.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_ScaledFloor_OrderedProbe
open TinylambOpt.ResearchProofs.SharedPairs.Pair_55ccbdcb91.V1 (fuel_bound lower_cut lower_eq_filter_lt_length lower_le_length lower_le_of_ge lower_lt_of_lt lower_mono searchBound_cut)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V4 (filter_lt_prefix_filter_lt)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V3 (getD_toArray)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V2 (drop_take_eq_take_drop take_filter_prefix)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut getD_eq_getElem length_filter_lt_ge length_filter_lt_le)

open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ScaledFloor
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

theorem sound_OrderedProbe : ScaledFloor.OrderedProbe.Goal := by
  intro u t x ys hv
  have hs : ys.Pairwise (· ≤ ·) := hv.1
  have hyslt : ∀ y ∈ ys, y < u := hv.2
  have hw : 0 < x + 1 := by omega
  unfold seek
  dsimp [ScaledFloor.search]
  by_cases hspan : t * (x + 1) < min u ((t + 1) * (x + 1))
  · simp [TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, hspan]
    rw [slice_eq_filter hs]
    apply List.filter_congr
    intro y hy
    have hyu := hyslt y hy
    by_cases ht : y / (x + 1) == t
    · have hdiv : y / (x + 1) = t := by simpa using ht
      have hlo : t * (x + 1) ≤ y := by
        rw [← hdiv]
        exact Nat.div_mul_le_self y (x + 1)
      have hhi : y < (t + 1) * (x + 1) := by
        apply (Nat.div_lt_iff_lt_mul hw).mp
        rw [← hdiv]
        omega
      have hmin : y < min u ((t + 1) * (x + 1)) := Nat.lt_min.mpr ⟨hyu, hhi⟩
      simp [ht, hlo, hmin]
    · have hnot : ¬ (t * (x + 1) ≤ y ∧ y < min u ((t + 1) * (x + 1))) := by
        intro hb
        have hhi : y < (t + 1) * (x + 1) :=
          Nat.lt_of_lt_of_le hb.2 (Nat.min_le_right u ((t + 1) * (x + 1)))
        have hdiv : y / (x + 1) = t := Nat.div_eq_of_lt_le hb.1 hhi
        exact ht (by simp [hdiv])
      simp [ht, hnot]
  · simp [TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, hspan]
    intro y hy
    intro hdiv
    have hyu := hyslt y hy
    have hlo : t * (x + 1) ≤ y := by
      rw [← hdiv]
      exact Nat.div_mul_le_self y (x + 1)
    have hi : y < (t + 1) * (x + 1) := by
      apply (Nat.div_lt_iff_lt_mul hw).mp
      rw [← hdiv]
      omega
    have hminle : min u ((t + 1) * (x + 1)) ≤ t * (x + 1) := by omega
    have hminlt : min u ((t + 1) * (x + 1)) < (t + 1) * (x + 1) := by omega
    have hmin_eq : min u ((t + 1) * (x + 1)) = u := by
      by_cases hle : u ≤ (t + 1) * (x + 1)
      · exact Nat.min_eq_left hle
      · have hge : (t + 1) * (x + 1) ≤ u := by omega
        have hm : min u ((t + 1) * (x + 1)) = (t + 1) * (x + 1) := Nat.min_eq_right hge
        omega
    omega

end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_ScaledFloor_OrderedProbe
