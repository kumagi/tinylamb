import TinylambOpt.ResearchProofs.SharedPairs.Pair_55ccbdcb91
import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `ReciprocalPrice.OrderedProbe` — Concatenate right slices without a duplicate-removal
  or sorting pass.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_ReciprocalPrice_OrderedProbe
open TinylambOpt.ResearchProofs.SharedPairs.Pair_55ccbdcb91.V1 (fuel_bound lower_cut lower_eq_filter_lt_length lower_le_length lower_le_of_ge lower_lt_of_lt searchBound_cut)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V3 (getD_toArray)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V2 (take_filter_prefix)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut getD_eq_getElem length_filter_lt_ge length_filter_lt_le)

open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ReciprocalPrice
open TinylambOpt.ResearchGoals.Compression.Wire














private theorem slice_zero_eq_filter {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (b : Nat) :
    slice ys 0 b = ys.filter (fun x => decide (x < b)) := by
  unfold slice
  rw [lower_eq_filter_lt_length hs 0, lower_eq_filter_lt_length hs b]
  have hz : (ys.filter (fun x => decide (x < 0))).length = 0 := by simp
  rw [hz, Nat.sub_zero, List.drop_zero]
  exact take_filter_prefix hs b

theorem sound_OrderedProbe : ReciprocalPrice.OrderedProbe.Goal := by
  intro u t x ys hv
  have hs := hv.1
  have hyslt : ∀ y ∈ ys, y < u := hv.2
  unfold seek
  dsimp [TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ReciprocalPrice.search]
  by_cases hx : x = 0
  · subst x
    by_cases hu : u = 0
    · subst u
      have hnil : ys = [] := by
        apply List.eq_nil_iff_forall_not_mem.mpr
        intro y hy
        have := hyslt y hy
        omega
      simp [TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, hnil]
    · have hupos : 0 < u := Nat.pos_of_ne_zero hu
      simp [TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, hupos]
      rw [slice_zero_eq_filter hs]
      have htrue : ys.filter (fun y => true) = ys := by simp
      rw [htrue]
      apply List.filter_eq_self.mpr
      intro y hy
      simp [hyslt y hy]
  · have hxpos : 0 < x := Nat.pos_of_ne_zero hx
    by_cases hu : u = 0
    · subst u
      have hnil : ys = [] := by
        apply List.eq_nil_iff_forall_not_mem.mpr
        intro y hy
        have := hyslt y hy
        omega
      simp [TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, hnil]
    · have hupos : 0 < u := Nat.pos_of_ne_zero hu
      have hbpos : 0 < min u (t / x + 1) := by
        exact Nat.lt_min.mpr ⟨hupos, Nat.zero_lt_succ _⟩
      simp [TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, hx, hbpos]
      rw [slice_zero_eq_filter hs]
      apply List.filter_congr
      intro y hy
      have hyu := hyslt y hy
      by_cases hylt : y < t / x + 1
      · have hyb : y < min u (t / x + 1) := Nat.lt_min.mpr ⟨hyu, hylt⟩
        have hyle : y ≤ t / x := by omega
        have hymul : y * x ≤ t := (Nat.le_div_iff_mul_le hxpos).mp hyle
        have hmul : x * y ≤ t := by simpa [Nat.mul_comm] using hymul
        simp [hyb, hmul]
      · have hnyle : ¬ y ≤ t / x := by omega
        have hynmul : ¬ y * x ≤ t := by
          intro hm
          exact hnyle ((Nat.le_div_iff_mul_le hxpos).mpr hm)
        have hnmul : ¬ x * y ≤ t := by
          simpa [Nat.mul_comm] using hynmul
        have hnyb : ¬ y < min u (t / x + 1) := by omega
        simp [hnyb, hnmul]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_ReciprocalPrice_OrderedProbe
