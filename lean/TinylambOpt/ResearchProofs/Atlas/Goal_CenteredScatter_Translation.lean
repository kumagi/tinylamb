import TinylambOpt.ResearchProofs.SharedPairs.Pair_45c1508310
import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

/-!
SQL execution can use cumulative counts or ordered measures to answer range and rank
queries under the modeled bounds.

Proved

- `CenteredScatter.Translation` — `∀ b x, measure (shifted b x) = measure x`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_CenteredScatter_Translation
open TinylambOpt.ResearchProofs.SharedPairs.Pair_45c1508310.V1 (flatMap_map pairs_cons zipIdx_add)

open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

/-! Brute-force truth check: every series of length <= 4 over [-2, 2], shifted
    by every offset in [-3, 3], preserves the total squared pair distance. -/
#eval
  let rec gen : Nat → List (List Int)
    | 0 => [[]]
    | n + 1 => (gen n).flatMap (fun xs => [-2, -1, 0, 1, 2].map (fun v => xs ++ [v]))
  let bad := (gen 4).flatMap (fun x =>
    [-3, -2, -1, 0, 1, 2, 3].filterMap (fun b =>
      if CenteredScatter.measure (shifted b x) == CenteredScatter.measure x
      then none else some (x, b)))
  bad.take 5




private theorem pairs_map (f : Int → Int) (xs : Series) :
    pairs (xs.map f) = (pairs xs).map (fun t => (f t.1, f t.2)) := by
  induction xs with
  | nil => simp [pairs]
  | cons a xs ih =>
      rw [List.map_cons, pairs_cons, pairs_cons, ih]
      simp only [List.map_append, List.map_map, Function.comp_def]

theorem sound_CenteredScatter_Translation : CenteredScatter.Translation.Goal := by
  intro b x
  simp only [CenteredScatter.measure, shifted]
  rw [pairs_map]
  simp only [List.map_map, Function.comp_def]
  apply congrArg List.sum
  apply List.map_congr_left
  intro t _
  grind

end TinylambOpt.ResearchProofs.Atlas.Goal_CenteredScatter_Translation
