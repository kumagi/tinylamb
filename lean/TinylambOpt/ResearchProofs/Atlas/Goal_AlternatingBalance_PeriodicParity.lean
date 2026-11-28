import TinylambOpt.ResearchProofs.SharedPairs.Pair_87249f2e4c
import TinylambOpt.ResearchProofs.SharedPairs.Pair_445dfd664e
import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

/-!
SQL execution can use cumulative counts or ordered measures to answer range and rank
queries under the modeled bounds.

Proved

- `AlternatingBalance.PeriodicParity` — `∀ x n, measure ((List.replicate n x).flatten)
  = if x.length%2 == 0 then (n:Int)*measure x else ((n%2:Nat):Int)*measure x`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_AlternatingBalance_PeriodicParity
open TinylambOpt.ResearchProofs.SharedPairs.Pair_87249f2e4c.V1 (alt_shift)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_445dfd664e.V1 (alt alt_append alt_cons measure_alt neg_one_pow_of_mod_one neg_one_pow_of_mod_zero neg_one_pow_succ neg_one_pow_two_mul)

open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures.AlternatingBalance

/-! Brute-force sanity check: all series of length <= 3 over [-2, 2], n <= 6. -/
#eval do
  let vals : List Int := [-2, -1, 0, 1, 2]
  let rec lists : Nat → List (List Int)
    | 0 => [[]]
    | n + 1 => lists n ++ vals.flatMap (fun a => (lists n).map (fun xs => a :: xs))
  pure ((lists 3).filter (fun x : Series =>
    (List.range 7).any (fun n =>
      measure ((List.replicate n x).flatten) !=
        (if x.length % 2 == 0 then (n : Int) * measure x else ((n % 2 : Nat) : Int) * measure x))) |>.length)

/-! #### Alternating (parity-weighted) sum helpers -/










theorem sound_AlternatingBalance_PeriodicParity : AlternatingBalance.PeriodicParity.Goal := by
  intro x n
  rw [measure_alt]
  have hrep : ∀ n : Nat, alt 0 ((List.replicate n x).flatten) =
      if x.length % 2 == 0 then (n : Int) * alt 0 x else ((n % 2 : Nat) : Int) * alt 0 x := by
    intro n
    induction n with
    | zero => simp [alt]
    | succ n ih =>
        have happ : (List.replicate (n + 1) x).flatten = x ++ (List.replicate n x).flatten := by
          rw [List.replicate_succ, List.flatten_cons]
        rw [happ, alt_append]
        simp only [Nat.zero_add]
        rw [alt_shift x.length ((List.replicate n x).flatten)]
        rw [ih]
        by_cases he0 : x.length % 2 = 0
        · rw [neg_one_pow_of_mod_zero x.length he0]
          simp [he0]
          grind
        · have he1 : x.length % 2 = 1 := by omega
          rw [neg_one_pow_of_mod_one x.length he1]
          have hnpar : n % 2 = 0 ∨ n % 2 = 1 := by omega
          rcases hnpar with hn0 | hn1
          · have hn1' : (n + 1) % 2 = 1 := by omega
            simp [he0, hn0, hn1']
          · have hn1' : (n + 1) % 2 = 0 := by omega
            simp [he0, hn1, hn1']
            grind
  exact hrep n

end TinylambOpt.ResearchProofs.Atlas.Goal_AlternatingBalance_PeriodicParity
