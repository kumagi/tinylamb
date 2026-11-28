import TinylambOpt.ResearchProofs.SharedPairs.Pair_b34d5af22a
import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

/-!
SQL execution can use cumulative counts or ordered measures to answer range and rank
queries under the modeled bounds.

Proved

- `LagProduct.BoundaryProduct` — `∀ x y, measure (x++y) = measure x + measure y + seam
  x y (·*·)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_LagProduct_BoundaryProduct
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b34d5af22a.V1 (edgeBridge seam_eq_bridge_sum)

open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures


private theorem adj_cons₂ (a b : Int) (xs : Series) :
    adj (a :: b :: xs) = (a, b) :: adj (b :: xs) := by
  simp [adj]

private theorem adj_append (x y : Series) :
    adj x ++ edgeBridge x y ++ adj y = adj (x ++ y) := by
  induction x with
  | nil => simp [adj, edgeBridge]
  | cons a xs ih =>
      cases xs with
      | nil =>
          cases y with
          | nil => simp [adj, edgeBridge]
          | cons b ys =>
              simp only [List.cons_append, List.nil_append, adj_cons₂]
              simp [adj, edgeBridge, List.getLast?_cons, List.head?_cons]
      | cons b bs =>
          simp only [List.cons_append]
          have hbridge : edgeBridge (a :: b :: bs) y = edgeBridge (b :: bs) y := by
            simp [edgeBridge, List.getLast?_cons]
          have hi : adj (b :: bs) ++ edgeBridge (b :: bs) y ++ adj y =
              adj (b :: (bs ++ y)) := by
            simpa only [List.cons_append] using ih
          rw [adj_cons₂, hbridge, adj_cons₂]
          simpa only [List.append_assoc, List.cons_append] using
            congrArg (fun l => (a, b) :: l) hi


theorem sound_LagProduct_BoundaryProduct : LagProduct.BoundaryProduct.Goal := by
  intro x y
  unfold LagProduct.measure
  rw [← adj_append]
  simp only [List.map_append, List.sum_append]
  rw [seam_eq_bridge_sum]
  omega

end TinylambOpt.ResearchProofs.Atlas.Goal_LagProduct_BoundaryProduct
