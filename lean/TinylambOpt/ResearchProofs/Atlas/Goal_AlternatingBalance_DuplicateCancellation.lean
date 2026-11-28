import TinylambOpt.ResearchProofs.SharedPairs.Pair_87249f2e4c
import TinylambOpt.ResearchProofs.SharedPairs.Pair_445dfd664e
import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

/-!
SQL execution can use cumulative counts or ordered measures to answer range and rank
queries under the modeled bounds.

Proved

- `AlternatingBalance.DuplicateCancellation` — `∀ x n, measure (x.flatMap (repeated n))
  = if n%2 == 0 then 0 else measure x`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_AlternatingBalance_DuplicateCancellation
open TinylambOpt.ResearchProofs.SharedPairs.Pair_87249f2e4c.V1 (alt_shift)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_445dfd664e.V1 (alt alt_append alt_cons measure_alt neg_one_pow_of_mod_one neg_one_pow_of_mod_zero neg_one_pow_succ neg_one_pow_two_mul)

open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

/-! Brute-force sanity check: all series of length <= 4 over [-2, 2], n <= 6. -/
#eval do
  let vals : List Int := [-2, -1, 0, 1, 2]
  let rec lists : Nat → List (List Int)
    | 0 => [[]]
    | n + 1 => lists n ++ vals.flatMap (fun a => (lists n).map (fun xs => a :: xs))
  pure ((lists 4).filter (fun x : Series =>
    (List.range 7).any (fun n =>
      AlternatingBalance.measure (x.flatMap (repeated n)) !=
        (if n % 2 == 0 then 0 else AlternatingBalance.measure x))) |>.length)

/-! #### Parity-weighted alternating sums -/










private theorem alt_replicate (k : Nat) (a : Int) (n : Nat) :
    alt k (List.replicate n a) = if n % 2 == 0 then 0 else (-1 : Int) ^ k * a := by
  induction n generalizing k with
  | zero => simp [alt]
  | succ n ih =>
      rw [List.replicate_succ]
      rw [alt_cons, ih (k + 1)]
      by_cases hn : n % 2 = 0
      · have hn1 : (n + 1) % 2 = 1 := by omega
        simp [hn, hn1]
      · have hn1 : n % 2 = 1 := by omega
        have hn2 : (n + 1) % 2 = 0 := by omega
        simp [hn1, hn2]
        rw [neg_one_pow_succ, Int.neg_mul]
        omega

theorem sound_AlternatingBalance_DuplicateCancellation :
    AlternatingBalance.DuplicateCancellation.Goal := by
  intro x n
  rw [measure_alt]
  induction x with
  | nil => simp [alt, AlternatingBalance.measure]
  | cons a xs ih =>
      simp only [List.flatMap_cons]
      rw [alt_append]
      simp only [Nat.zero_add]
      change alt 0 (repeated n a) + alt (repeated n a).length (xs.flatMap (repeated n)) =
        if n % 2 == 0 then 0 else AlternatingBalance.measure (a :: xs)
      rw [show repeated n a = List.replicate n a by rfl]
      simp only [List.length_replicate]
      rw [alt_replicate]
      rw [alt_shift]
      rw [ih]
      by_cases hn : n % 2 = 0
      · simp [hn, neg_one_pow_of_mod_zero n hn]
      · have hn1 : n % 2 = 1 := by omega
        simp [hn1, neg_one_pow_of_mod_one n hn1]
        change a + -alt 0 xs = alt 0 (a :: xs)
        rw [alt_cons]
        rw [alt_shift 1 xs]
        simp [neg_one_pow_of_mod_one 1 (by decide)]

end TinylambOpt.ResearchProofs.Atlas.Goal_AlternatingBalance_DuplicateCancellation
