import TinylambOpt.ResearchProofs.SharedPairs.Pair_3eab59a5d5
import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
import TinylambOpt.ResearchProofs.SharedPairs.Sig_3a69c05eb4

/-!
A footer can guide sorted scans and key-range probes when its indexed summary is
consistent with the stored blocks.

Proved

- `MonotoneBreaks.PrefixCheckpoint` — A saved prefix plus page states yields a scan
  checkpoint at each boundary.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_MonotoneBreaks_PrefixCheckpoint
open TinylambOpt.ResearchProofs.SharedPairs.Sig_3a69c05eb4.V1 (decideToNat_eq)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_3eab59a5d5.V1 (edges_append_cons)

open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.MonotoneBreaks



private theorem stitchMonotone : stitch agg := by
  intro a b
  cases a with
  | nil =>
      simp [agg, optionalJoin]
  | cons x xs =>
      cases b with
      | nil =>
          simp [agg, optionalJoin]
      | cons y ys =>
          simp only [agg, List.head?_cons, Option.map_some, optionalJoin]
          rw [edges_append_cons xs y ys x]
          simp [List.getLast?_append, List.getLast?_cons,
            List.countP_append, List.countP_cons, decideToNat_eq]
          omega

theorem sound_PrefixCheckpoint : MonotoneBreaks.PrefixCheckpoint.Goal := by
  intro init ps
  induction ps generalizing init with
  | nil => simp
  | cons p ps ih =>
      simp only [List.map_cons, List.scanl_cons]
      rw [stitchMonotone init p]
      rw [ih (init ++ p)]
      simp [List.range_succ_eq_map, Function.comp_def, List.append_assoc]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_MonotoneBreaks_PrefixCheckpoint
