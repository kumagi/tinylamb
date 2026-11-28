import TinylambOpt.ResearchProofs.SharedPairs.Pair_c04f6c9843
import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

/-!
A footer can guide sorted scans and key-range probes when its indexed summary is
consistent with the stored blocks.

Proved

- `MonotoneBreaks.Stitch` — Compute a page boundary correction using only the two
  serialized states.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_MonotoneBreaks_Stitch
open TinylambOpt.ResearchProofs.SharedPairs.Pair_c04f6c9843.V1 (edges_append gen getLast?_append_right)

open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.MonotoneBreaks


private def probe (n : Nat) : Bool :=
  let ls := gen n
  ls.all (fun a => ls.all (fun b =>
    agg.join (agg.reference a) (agg.reference b) == agg.reference (a ++ b)))

#eval probe 4



theorem sound_Stitch : MonotoneBreaks.Stitch.Goal := by
  intro a b
  cases a with
  | nil => simp [agg, optionalJoin]
  | cons x xs =>
      cases b with
      | nil => simp [agg, optionalJoin]
      | cons y ys =>
          simp only [agg, List.head?_cons, Option.map_some, optionalJoin]
          have hlast : (x :: xs ++ y :: ys).getLast? = (y :: ys).getLast? :=
            getLast?_append_right (x :: xs) (y :: ys) (by simp)
          have hlastB : (y :: ys).getLast? = some ((y :: ys).getLast (by simp)) :=
            List.getLast?_eq_some_getLast (by simp)
          have hget : (x :: xs).getLast (by simp) = xs.getLast?.getD x := by
            have h1 := List.getLast?_eq_some_getLast (show x :: xs ≠ [] by simp)
            rw [List.getLast?_cons] at h1
            simpa using h1.symm
          have hedges := edges_append (x :: xs) (y :: ys) (by simp) (by simp)
          simp only [hget, List.head_cons] at hedges
          simp only [hlast, hlastB, List.getLast?_cons, Option.getD_some]
          simp only [hedges, List.countP_append, List.countP_cons]
          have hdec : (decide (y < xs.getLast?.getD x)).toNat =
              (if y < xs.getLast?.getD x then 1 else 0) := by
            by_cases h : y < xs.getLast?.getD x <;> simp [h]
          rw [hdec]
          simp only [List.head?_append, List.head?_cons, Option.or_some, Option.map_some]
          by_cases hbnd : y < xs.getLast?.getD x <;> simp [hbnd, Nat.add_assoc]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_MonotoneBreaks_Stitch
