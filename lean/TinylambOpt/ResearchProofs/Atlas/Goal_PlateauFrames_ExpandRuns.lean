import TinylambOpt.ResearchProofs.SharedPairs.Pair_6eb15dfd95
import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

/-!
SQL execution can use cumulative counts or ordered measures to answer range and rank
queries under the modeled bounds.

Proved

- `PlateauFrames.ExpandRuns` — `∀ x n, measure (x.flatMap (repeated n)) = size x *
  choose2 (n+1) + (n:Int)^2*(measure x-size x)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_PlateauFrames_ExpandRuns
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6eb15dfd95.V1 (countP_prefixWindows count_take_eq matchesFirst_cons measure_cons prefixWindows range_flatMap_succ range_succ_cons take_all_ne windows_cons)

open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures
open TinylambOpt.ResearchGoals.PairAggregates (choose2)










private theorem choose2_step (n : Nat) :
    choose2 (n + 2) = choose2 (n + 1) + (n + 1) := by
  unfold choose2
  simp only [show n + 2 - 1 = n + 1 by omega, show n + 1 - 1 = n by omega]
  rw [show (n + 2) * (n + 1) = (n + 1) * n + 2 * (n + 1) by grind,
    Nat.mul_comm 2 (n + 1), Nat.add_mul_div_right _ _ (by decide)]

private theorem leading_replicate_append (k : Nat) (a : Int) (Z : Series) :
    ((List.replicate k a ++ Z).takeWhile (fun c => c == a)).length =
      k + (Z.takeWhile (fun c => c == a)).length := by
  induction k with
  | zero => simp
  | succ k ih =>
      simp [List.replicate_succ]
      omega

private theorem measure_replicate_append (k : Nat) (a : Int) (Z : Series) :
    PlateauFrames.measure (List.replicate k a ++ Z) =
      (choose2 (k + 1) : Int) + (k : Int) * ((Z.takeWhile (fun c => c == a)).length : Int) +
        PlateauFrames.measure Z := by
  induction k with
  | zero => simp [choose2]
  | succ k ih =>
      rw [List.replicate_succ, List.cons_append, measure_cons]
      rw [matchesFirst_cons, ih, leading_replicate_append]
      rw [show (choose2 (k + 2) : Int) = (choose2 (k + 1) : Int) + (k + 1 : Nat) by
        exact_mod_cast choose2_step k]
      have hk1 : ((k + 1 : Nat) : Int) = (k : Int) + 1 := by omega
      rw [hk1, Int.add_mul]
      simp only [Int.one_mul]
      omega

private theorem leading_replicate_succ_append_ne (k : Nat) (b a : Int) (Z : Series) (h : b ≠ a) :
    ((List.replicate (k + 1) b ++ Z).takeWhile (fun c => c == a)).length = 0 := by
  have hbeq : (b == a) = false := by simpa [beq_iff_eq] using h
  have htw : (List.replicate (k + 1) b).takeWhile (fun c => c == a) = [] := by
    cases k with
    | zero => simp [hbeq]
    | succ k => simp [List.replicate_succ, hbeq]
  rw [List.takeWhile_append, htw]
  simp

private theorem flatMap_repeated_zero (x : Series) : x.flatMap (repeated 0) = [] := by
  induction x with
  | nil => simp
  | cons a xs ih => simp [repeated, ih]

private theorem leading_flatMap (k : Nat) (a : Int) (x : Series) :
    ((x.flatMap (repeated k)).takeWhile (fun c => c == a)).length =
      k * (x.takeWhile (fun c => c == a)).length := by
  induction x with
  | nil => simp
  | cons b bs ih =>
      by_cases hba : b == a
      · have hbaeq : b = a := by simpa using hba
        subst b
        simp [repeated, ih]
        rw [Nat.mul_add, Nat.mul_one]
        omega
      · by_cases hk : k = 0
        · subst k
          simp [repeated, flatMap_repeated_zero, hba]
        · obtain ⟨j, rfl⟩ := Nat.exists_eq_succ_of_ne_zero hk
          rw [show (b :: bs).flatMap (repeated (j + 1)) =
              List.replicate (j + 1) b ++ bs.flatMap (repeated (j + 1)) by simp [repeated]]
          rw [leading_replicate_succ_append_ne j b a _ (by simpa using hba)]
          simp [hba]

private theorem expand_alg (s L M B c : Int) :
    B + c + c * (c * L) + (s * (B + c) + c * c * (M - s)) =
      (s + 1) * (B + c) + c * c * (L + 1 + M - (s + 1)) := by
  simp only [Int.mul_add, Int.add_mul, Int.mul_sub, Int.mul_assoc, Int.add_assoc, Int.add_comm,
    Int.add_left_comm]
  omega

theorem sound_PlateauFrames_ExpandRuns : PlateauFrames.ExpandRuns.Goal := by
  intro x n
  induction x generalizing n with
  | nil =>
      simp [PlateauFrames.measure, windows, size, choose2]
  | cons a xs ih =>
      by_cases hn : n = 0
      · subst n
        rw [flatMap_repeated_zero]
        simp [PlateauFrames.measure, windows, size, choose2]
      · obtain ⟨k, rfl⟩ := Nat.exists_eq_succ_of_ne_zero hn
        change PlateauFrames.measure (List.replicate (k + 1) a ++ xs.flatMap (repeated (k + 1))) =
          size (a :: xs) * choose2 (k + 2) + ((k + 1 : Nat) : Int)^2 *
            (PlateauFrames.measure (a :: xs) - size (a :: xs))
        rw [measure_replicate_append, ih (k + 1), leading_flatMap]
        rw [measure_cons, matchesFirst_cons]
        simp only [size, List.length_cons]
        have hc : (choose2 (k + 2) : Int) = (choose2 (k + 1) : Int) + (k + 1 : Nat) := by
          exact_mod_cast choose2_step k
        rw [hc]
        push_cast
        simp only [Int.pow_succ, Int.pow_zero, Int.one_mul]
        exact expand_alg (xs.length : Int)
          ((xs.takeWhile (fun c => c == a)).length : Int) (PlateauFrames.measure xs)
          (choose2 (k + 1) : Int) ((k : Int) + 1)

end TinylambOpt.ResearchProofs.Atlas.Goal_PlateauFrames_ExpandRuns
