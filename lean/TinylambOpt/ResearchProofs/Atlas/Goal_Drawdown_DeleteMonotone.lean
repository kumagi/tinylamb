import TinylambOpt.ResearchProofs.SharedPairs.Pair_c63d80d07d
import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

/-!
SQL execution can use cumulative counts or ordered measures to answer range and rank
queries under the modeled bounds.

Proved

- `Drawdown.DeleteMonotone` — `∀ x (keep : Int → Bool), measure (x.filter keep) ≤
  measure x`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_Drawdown_DeleteMonotone
open TinylambOpt.ResearchProofs.SharedPairs.Pair_c63d80d07d.V1 (max0_append max0_cons measure_cons pairs_cons zipIdx_succ)

open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

/-! Brute-force sanity check on all lists of length <= 4 over a small range,
    filtering by all subsets of the value domain. -/
private def genLists : Nat → List (List Int)
  | 0 => [[]]
  | n + 1 => (genLists n).flatMap (fun l => [-3, -2, -1, 0, 1, 2, 3].map (fun v => v :: l))

private def genSubsets : List Int → List (List Int)
  | [] => [[]]
  | a :: l => (genSubsets l).flatMap (fun s => [s, a :: s])

#eval do
  let lists : List (List Int) := genLists 4
  let bad := lists.filter (fun x : List Int =>
    (genSubsets [-3, -2, -1, 0, 1, 2, 3]).any (fun s =>
      let keep : Int → Bool := fun v => decide (v ∈ s)
      Drawdown.measure (x.filter keep) > Drawdown.measure x))
  pure bad





private theorem max0_map_filter_le (f : Int → Int) (p : Int → Bool) (l : List Int) :
    max0 ((l.filter p).map f) ≤ max0 (l.map f) := by
  induction l with
  | nil => simp [max0]
  | cons a l ih =>
      by_cases hp : p a
      · rw [List.filter_cons_of_pos hp, List.map_cons, List.map_cons, max0_cons, max0_cons]
        omega
      · rw [List.filter_cons_of_neg hp, List.map_cons, max0_cons]
        unfold max0 at *
        omega


private theorem measure_le_cons (a : Int) (xs : Series) :
    Drawdown.measure xs ≤ Drawdown.measure (a :: xs) := by
  rw [measure_cons]
  unfold Drawdown.measure max0 at *
  omega

theorem sound_Drawdown_DeleteMonotone : Drawdown.DeleteMonotone.Goal := by
  intro x keep
  induction x with
  | nil => simp [Drawdown.measure, pairs, max0]
  | cons a xs ih =>
      by_cases ha : keep a
      · rw [List.filter_cons_of_pos ha]
        rw [measure_cons a xs, measure_cons a (xs.filter keep)]
        have h₁ := ih
        have h₂ := max0_map_filter_le (fun b => a - b) keep xs
        omega
      · rw [List.filter_cons_of_neg ha]
        have h := measure_le_cons a xs
        omega

end TinylambOpt.ResearchProofs.Atlas.Goal_Drawdown_DeleteMonotone
