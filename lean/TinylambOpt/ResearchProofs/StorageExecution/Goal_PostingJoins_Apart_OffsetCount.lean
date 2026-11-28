import TinylambOpt.ResearchProofs.SharedPairs.Pair_6a968a394b
import TinylambOpt.ResearchProofs.SharedPairs.Pair_8a0ede9633
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `Apart.OffsetCount` — Two lower-bound offsets per interval compute the exact join
  multiplicity.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_Apart_OffsetCount
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6a968a394b.V1 (lower_cut lower_eq_filter_lt_length lower_le_length lower_le_of_ge lower_lt_of_lt lower_mono lower_sub_eq_filter lower_sub_eq_zero_of_ge lower_sub_filter_all opt_eq opt_none opt_some searchBound_cut width_pow_bound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8a0ede9633.V2 (opt valid_lt valid_pairwise)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8a0ede9633.V1 (Cut countP_or_disjoint filter_interval_nil_of_ge filter_lt_split getD_eq_getElem getD_toArray)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Apart

open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.AdjacentBucket







/-! ## The binary lower bound on a sorted column -/











/-! ## Equality between binary lower bounds and filtered lengths -/







/-! ## Counting a disjoint union of predicates -/


/-! ## The fan-out of `Apart.search` as two sorted slices -/

private theorem opt_map_sum (a b : Nat) {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) :
    ((opt a b).map (fun p : Nat × Nat => lower ys p.2 - lower ys p.1)).sum =
      lower ys b - lower ys a := by
  by_cases h : a < b
  · rw [opt_some h]
    simp
  · rw [opt_none h]
    have hba : b ≤ a := by omega
    rw [lower_sub_eq_zero_of_ge hs hba]
    simp

theorem sound_OffsetCount : Apart.OffsetCount.Goal := by
  intro u t x ys hv
  have hs := valid_pairwise hv
  let pt : Nat → Bool := fun y => x + t < y || y + t < x
  unfold fan
  dsimp only [TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Apart.search]
  change (((opt 0 (min u (x - t)) ++ opt (x + t + 1) u).map
      (fun p : Nat × Nat => lower ys p.2 - lower ys p.1)).sum = ys.countP pt)
  rw [List.map_append, List.sum_append]
  rw [opt_map_sum 0 (min u (x - t)) hs, opt_map_sum (x + t + 1) u hs]
  have h1 : lower ys (min u (x - t)) - lower ys 0 =
      (ys.filter (fun y => decide (y < min u (x - t)))).length := by
    simpa using (lower_sub_filter_all hs 0 (min u (x - t)))
  have h2 : lower ys u - lower ys (x + t + 1) =
      (ys.filter (fun y => decide (x + t + 1 ≤ y && y < u))).length := by
    simpa using (lower_sub_filter_all hs (x + t + 1) u)
  rw [h1, h2]
  let p1 : Nat → Bool := fun y => decide (y < min u (x - t))
  let p2 : Nat → Bool := fun y => decide (x + t + 1 ≤ y && y < u)
  change (ys.filter p1).length + (ys.filter p2).length = ys.countP pt
  rw [← List.countP_eq_length_filter (l := ys) (p := p1),
      ← List.countP_eq_length_filter (l := ys) (p := p2)]
  have hdisj : ∀ y ∈ ys, p1 y = true → p2 y = false := by
    intro y _ hp
    have hylt : y < x - t := by
      have hymin : y < min u (x - t) := by simpa [p1] using hp
      exact Nat.lt_of_lt_of_le hymin (Nat.min_le_right u (x - t))
    cases hp2v : p2 y with
    | false => rfl
    | true =>
        have hle : x + t + 1 ≤ y := by
          by_cases hle : x + t + 1 ≤ y
          · exact hle
          · simp [p2, hle] at hp2v
        omega
  have hcount := countP_or_disjoint ys p1 p2 hdisj
  have hcoal : ∀ y ∈ ys, (p1 y || p2 y) = pt y := by
    intro y hy
    have hyu : y < u := valid_lt hv hy
    have hp1 : p1 y = true ↔ y + t < x := by
      constructor
      · intro h
        have hymin : y < min u (x - t) := by simpa [p1] using h
        have hx : y < x - t := Nat.lt_of_lt_of_le hymin (Nat.min_le_right u (x - t))
        omega
      · intro h
        have hylt : y < x - t := by omega
        have hymin : y < min u (x - t) := Nat.lt_min.mpr ⟨hyu, hylt⟩
        simp [p1, hymin]
    have hp2 : p2 y = true ↔ x + t < y := by
      constructor
      · intro h
        have hle : x + t + 1 ≤ y := by
          by_cases hle : x + t + 1 ≤ y
          · exact hle
          · simp [p2, hle] at h
        omega
      · intro h
        have hle : x + t + 1 ≤ y := by omega
        simp [p2, hle, hyu]
    have hor : (p1 y || p2 y) = true ↔ pt y = true := by
      rw [Bool.or_eq_true, hp1, hp2]
      simp only [pt, Bool.or_eq_true, decide_eq_true_eq]
      constructor
      · intro h
        rcases h with h | h <;> simp [h]
      · intro h
        rcases h with h | h <;> simp [h]
    cases hL : p1 y || p2 y <;> cases hR : pt y <;> simp_all
  have hmain : ys.countP pt = ys.countP (fun y => p1 y || p2 y) := by
    apply List.countP_congr
    intro y hy
    rw [hcoal y hy]
  rw [hmain, hcount]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_Apart_OffsetCount
