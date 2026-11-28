import TinylambOpt.ResearchProofs.SharedPairs.Pair_07b9664889
import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

/-!
SQL execution can use cumulative counts or ordered measures to answer range and rank
queries under the modeled bounds.

Proved

- `RunTransitions.PageBoundary` — `∀ x y, measure (x++y) = measure x + measure y + seam
  x y (fun a b => if a == b then 0 else 1)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_RunTransitions_PageBoundary
open TinylambOpt.ResearchProofs.SharedPairs.Pair_07b9664889.V1 (bridge_countP_eq_seam edgeBridge)

open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures.RunTransitions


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


theorem sound_RunTransitions_PageBoundary : RunTransitions.PageBoundary.Goal := by
  intro x y
  unfold RunTransitions.measure
  rw [← adj_append x y]
  simp only [List.countP_append]
  push_cast
  rw [bridge_countP_eq_seam x y]
  omega

end TinylambOpt.ResearchProofs.Atlas.Goal_RunTransitions_PageBoundary
