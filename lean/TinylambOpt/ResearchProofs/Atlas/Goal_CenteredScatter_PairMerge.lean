import TinylambOpt.ResearchProofs.SharedPairs.Pair_45c1508310
import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

/-!
SQL execution can use cumulative counts or ordered measures to answer range and rank
queries under the modeled bounds.

Proved

- `CenteredScatter.PairMerge` — `∀ x y, measure (x++y)-measure x-measure y = size
  y*(x.map (·^2)).sum + size x*(y.map (·^2)).sum-2*x.sum*y.sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_CenteredScatter_PairMerge
open TinylambOpt.ResearchProofs.SharedPairs.Pair_45c1508310.V1 (flatMap_map pairs_cons zipIdx_add)

open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures.CenteredScatter

/-! Self-contained list algebra: `pairs` enumerates every ordered pair of
physical positions; `cart` is the cross product of two series. -/




private theorem cart_cons (a : Int) (xs ys : Series) :
    cart (a :: xs) ys = ys.map (fun b => (a, b)) ++ cart xs ys := by
  simp [cart]

private theorem pairs_sum_append (f : Int × Int → Int) (xs ys : Series) :
    ((pairs (xs ++ ys)).map f).sum =
      ((pairs xs).map f).sum + ((pairs ys).map f).sum + ((cart xs ys).map f).sum := by
  induction xs with
  | nil => simp [pairs, cart]
  | cons a xs ih =>
      rw [List.cons_append, pairs_cons, pairs_cons, cart_cons]
      simp only [List.map_append, List.map_map, List.sum_append]
      rw [ih]
      simp only [Function.comp_def]
      grind

private theorem sum_map_sub_sq (a : Int) (xs : Series) :
    (xs.map fun b => (a - b) ^ 2).sum =
      (xs.length : Int) * a ^ 2 - 2 * a * xs.sum + (xs.map fun b => b ^ 2).sum := by
  induction xs with
  | nil => simp
  | cons b xs ih =>
      simp only [List.map_cons, List.sum_cons, List.length_cons, ih]
      grind

private theorem cart_sq_sum (xs ys : Series) :
    ((cart xs ys).map fun t => (t.1 - t.2) ^ 2).sum =
      (ys.length : Int) * (xs.map fun v => v ^ 2).sum +
        (xs.length : Int) * (ys.map fun v => v ^ 2).sum - 2 * xs.sum * ys.sum := by
  induction xs with
  | nil => simp [cart]
  | cons a xs ih =>
      rw [cart_cons]
      simp only [List.map_append, List.map_map, List.sum_append, List.length_cons,
        List.map_cons, List.sum_cons, Function.comp_def] at ih ⊢
      rw [sum_map_sub_sq, ih]
      grind

theorem sound_CenteredScatter_PairMerge : CenteredScatter.PairMerge.Goal := by
  intro x y
  simp only [CenteredScatter.measure]
  rw [pairs_sum_append, cart_sq_sum]
  simp only [size]
  grind

end TinylambOpt.ResearchProofs.Atlas.Goal_CenteredScatter_PairMerge
