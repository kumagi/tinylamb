import TinylambOpt.ResearchProofs.SharedPairs.Pair_7e86920f6c
import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

/-!
SQL execution can use cumulative counts or ordered measures to answer range and rank
queries under the modeled bounds.

Proved

- `GiniDistance.SeparatedBlocks` — `∀ x y, (∀ a ∈ x, ∀ b ∈ y, a ≤ b) → measure (x++y) =
  measure x + measure y + size x*y.sum-size y*x.sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_GiniDistance_SeparatedBlocks
open TinylambOpt.ResearchProofs.SharedPairs.Pair_7e86920f6c.V1 (distance_of_le measure_cons pairs_cons rowsOf smallPool sum_map_add sum_map_const sum_map_sub_const zipIdx_succ)

open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures.GiniDistance

/-! ### Exhaustive sanity check on small inputs -/



#eval (rowsOf 3 smallPool).all (fun x =>
  (rowsOf 3 smallPool).all (fun y =>
    decide ((∀ a ∈ x, ∀ b ∈ y, a ≤ b) →
      measure (x ++ y) = measure x + measure y + size x * y.sum - size y * x.sum)))

/-! ### List algebra -/







/-! ### Absolute deviation on separated blocks -/


private theorem tail_bound {a : Int} {xs y : Series}
    (h : ∀ a' ∈ a :: xs, ∀ b ∈ y, a' ≤ b) :
    ∀ a' ∈ xs, ∀ b ∈ y, a' ≤ b := by
  intro a' ha' b hb
  exact h a' (by simp [ha']) b hb

private theorem head_bound {a : Int} {xs y : Series}
    (h : ∀ a' ∈ a :: xs, ∀ b ∈ y, a' ≤ b) :
    ∀ b ∈ y, a ≤ b := by
  intro b hb
  exact h a (by simp) b hb

/-! ### Decomposition along a separated concatenation -/

private theorem separated_decomp (x y : Series)
    (h : ∀ a ∈ x, ∀ b ∈ y, a ≤ b) :
    GiniDistance.measure (x ++ y) = GiniDistance.measure x + GiniDistance.measure y +
      ((cart x y).map (fun t : Int × Int => distance t.1 t.2)).sum := by
  induction x with
  | nil =>
      simp [GiniDistance.measure, cart, pairs]
  | cons a xs ih =>
      rw [List.cons_append, measure_cons, ih (tail_bound h), measure_cons]
      simp only [cart, List.flatMap_cons, List.map_append, List.sum_append, List.map_map,
        Function.comp_def]
      omega

private theorem cross_sum (x y : Series)
    (h : ∀ a ∈ x, ∀ b ∈ y, a ≤ b) :
    ((cart x y).map (fun t : Int × Int => distance t.1 t.2)).sum =
      size x * y.sum - size y * x.sum := by
  induction x with
  | nil =>
      simp [cart, size]
  | cons a xs ih =>
      have hdist : (y.map (fun b => distance a b)).sum =
          (y.map (fun b => b - a)).sum := by
        apply congrArg List.sum
        apply List.map_congr_left
        intro b hb
        exact distance_of_le a b (head_bound h b hb)
      rw [show ((cart (a :: xs) y).map (fun t : Int × Int => distance t.1 t.2)).sum =
              (y.map (fun b => distance a b)).sum +
                ((cart xs y).map (fun t : Int × Int => distance t.1 t.2)).sum by
            simp only [cart, List.flatMap_cons, List.map_append, List.sum_append, List.map_map,
              Function.comp_def]]
      rw [hdist, ih (tail_bound h), sum_map_sub_const]
      simp [size]
      grind

/-! ### Main theorem -/

theorem sound_GiniDistance_SeparatedBlocks : GiniDistance.SeparatedBlocks.Goal := by
  intro x y h
  rw [separated_decomp x y h, cross_sum x y h]
  omega

end TinylambOpt.ResearchProofs.Atlas.Goal_GiniDistance_SeparatedBlocks
