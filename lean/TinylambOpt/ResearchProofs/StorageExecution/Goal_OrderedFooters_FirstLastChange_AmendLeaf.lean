import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
import TinylambOpt.ResearchProofs.SharedPairs.GlobalPure_1
import TinylambOpt.ResearchProofs.SharedPairs.Sig_f76c76e3ba

/-!
A footer can guide sorted scans and key-range probes when its indexed summary is
consistent with the stored blocks.

Proved

- `FirstLastChange.AmendLeaf` — Update one cached block using the left and right
  partial states.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_FirstLastChange_AmendLeaf
open TinylambOpt.ResearchProofs.SharedPairs.Sig_f76c76e3ba.V1 (edges_append getLast?_append_right getLast_cons_eq_getD)
open TinylambOpt.ResearchProofs.SharedPairs.GlobalPure_1.V1 (flatten_set gen pages)

open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.FirstLastChange



private def probe (n : Nat) : Bool :=
  let psys := pages n
  let reps : List (List Nat) := [[], [0], [1, 2], [3, 4, 5]]
  psys.all (fun ps => (List.range ps.length).all (fun i =>
    reps.all (fun xs =>
      combine agg (ps.set i xs) ==
        agg.join (combine agg (ps.take i))
          (agg.join (agg.reference xs) (combine agg (ps.drop (i + 1)))))))

#eval probe 3




private theorem join_ref_ref (a b : List Nat) :
    agg.join (agg.reference a) (agg.reference b) = agg.reference (a ++ b) := by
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
          have hedges := edges_append (x :: xs) (y :: ys) (by simp) (by simp)
          simp only [List.head_cons, getLast_cons_eq_getD] at hedges
          simp only [hlast, hlastB, List.getLast?_cons, Option.getD_some]
          simp only [hedges, List.countP_append, List.countP_cons]
          by_cases h : xs.getLast?.getD x = y
          · simp [h]
            omega
          · simp [h]
            omega

private theorem foldl_ref_append (s : List Nat) (ps : List (List Nat)) :
    List.foldl agg.join (agg.reference s) (ps.map agg.reference) =
      agg.reference (s ++ ps.flatten) := by
  induction ps generalizing s with
  | nil => simp
  | cons p ps ih =>
      simp only [List.map_cons, List.foldl_cons]
      rw [join_ref_ref]
      rw [ih (s ++ p)]
      simp [List.append_assoc]

private theorem combine_eq_ref (ps : List (List Nat)) :
    combine agg ps = agg.reference ps.flatten := by
  unfold combine
  simpa using foldl_ref_append [] ps


theorem sound_AmendLeaf : FirstLastChange.AmendLeaf.Goal := by
  intro ps i xs hi
  simp only [combine_eq_ref]
  rw [flatten_set ps i xs hi]
  simp only [join_ref_ref]
  simp [List.append_assoc]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_FirstLastChange_AmendLeaf
