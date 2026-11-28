import TinylambOpt.ResearchProofs.SharedPairs.Pair_07c5bf8e09
import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

/-!
A footer can guide sorted scans and key-range probes when its indexed summary is
consistent with the stored blocks.

Proved

- `MonotoneBreaks.TreeReduce` — Merge an arbitrary spill tree without visiting the raw
  rows again.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_MonotoneBreaks_TreeReduce
open TinylambOpt.ResearchProofs.SharedPairs.Pair_07c5bf8e09.V1 (edges_append_nonempty edges_cons gen)

open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.MonotoneBreaks


private def probe (n : Nat) : Bool :=
  let ls := gen n
  ls.all (fun a => ls.all (fun b =>
    agg.join (agg.reference a) (agg.reference b) == agg.reference (a ++ b)))

private def probeTree (n : Nat) : Bool :=
  let ls := gen n
  let leaves := ls.map Tree.leaf
  (leaves ++ (leaves.flatMap (fun a => leaves.map (fun b => Tree.node a b)))).all
    (fun t => rootState agg t == agg.reference (plain t))

#eval (probe 3, probe 4)
#eval (probeTree 3, probeTree 4)



private theorem breaks_append (a b : List Nat) (ha : a ≠ []) (hb : b ≠ []) :
    (edges (a ++ b)).countP (fun p => p.2 < p.1) =
      (edges a).countP (fun p => p.2 < p.1) +
      (edges b).countP (fun p => p.2 < p.1) +
      (decide (b.head?.getD 0 < a.getLast?.getD 0)).toNat := by
  rw [edges_append_nonempty a b ha hb, List.countP_append]
  by_cases h : b.head?.getD 0 < a.getLast?.getD 0 <;> simp [h] <;> omega

private theorem stitch_agg : stitch agg := by
  intro a b
  cases a with
  | nil => simp [agg, optionalJoin]
  | cons x xs =>
      cases b with
      | nil => simp [agg, optionalJoin]
      | cons y ys =>
          have hbr := breaks_append (x :: xs) (y :: ys) (by simp) (by simp)
          simp [agg, optionalJoin, List.getLast?_append,
            List.getLast?_cons]
          have hbr' :
              List.countP (fun p : Nat × Nat => decide (p.2 < p.1)) (edges (x :: (xs ++ y :: ys))) =
                List.countP (fun p : Nat × Nat => decide (p.2 < p.1)) (edges (x :: xs)) +
                List.countP (fun p : Nat × Nat => decide (p.2 < p.1)) (edges (y :: ys)) +
                (decide (y < xs.getLast?.getD x)).toNat := by
            simpa [List.cons_append, List.getLast?_cons] using hbr
          rw [hbr']

theorem sound_TreeReduce : MonotoneBreaks.TreeReduce.Goal := by
  intro t
  induction t with
  | leaf xs => simp [rootState, plain]
  | node a b iha ihb =>
      simp only [rootState, plain, iha, ihb]
      exact stitch_agg _ _

end TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_MonotoneBreaks_TreeReduce
