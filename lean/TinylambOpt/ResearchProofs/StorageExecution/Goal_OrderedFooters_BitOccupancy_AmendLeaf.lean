import TinylambOpt.ResearchProofs.SharedPairs.Pair_09aa5663cc
import TinylambOpt.ResearchProofs.SharedPairs.Pair_993ad43e60
import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
import TinylambOpt.ResearchProofs.SharedPairs.Sig_eb475bf5e7

/-!
A footer can guide sorted scans and key-range probes when its indexed summary is
consistent with the stored blocks.

Proved

- `BitOccupancy.AmendLeaf` — Update one cached block using the left and right partial
  states.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_BitOccupancy_AmendLeaf
open TinylambOpt.ResearchProofs.SharedPairs.Sig_eb475bf5e7.V1 (flatten_set)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_09aa5663cc.V1 (pages)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_993ad43e60.V1 (fold_or_shift gen mask mask_append)

open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.BitOccupancy

/-! Small-input truth check: `combine` is a pure fold of the site summary, so
replacing one cached page must decompose as prefix join page join suffix. -/


private def probe (n : Nat) : Bool :=
  let psys := pages n
  let reps : List (List Nat) := [[], [0], [1, 2], [3, 4, 5]]
  psys.all (fun ps => (List.range ps.length).all (fun i =>
    reps.all (fun xs =>
      combine agg (ps.set i xs) ==
        agg.join (combine agg (ps.take i))
          (agg.join (agg.reference xs) (combine agg (ps.drop (i + 1)))))))

#eval probe 2
#eval probe 3




private theorem agg_stitch : stitch agg := by
  intro a b
  simp only [agg, List.length_append]
  exact Prod.ext rfl (mask_append a b).symm

private theorem foldl_ref_append (ps : List (List Nat)) (acc : List Nat) :
    (ps.map agg.reference).foldl agg.join (agg.reference acc) =
      agg.reference (acc ++ ps.flatten) := by
  induction ps generalizing acc with
  | nil => simp
  | cons p ps ih =>
      rw [List.map_cons, List.foldl_cons]
      rw [agg_stitch acc p]
      simpa [List.append_assoc] using ih (acc ++ p)

private theorem combine_eq_reference_flatten (ps : List (List Nat)) :
    combine agg ps = agg.reference ps.flatten := by
  simpa [combine] using foldl_ref_append ps []


theorem sound_AmendLeaf : BitOccupancy.AmendLeaf.Goal := by
  intro ps i xs hi
  rw [combine_eq_reference_flatten (ps.set i xs)]
  rw [combine_eq_reference_flatten (ps.take i)]
  rw [combine_eq_reference_flatten (ps.drop (i + 1))]
  rw [flatten_set ps i xs hi]
  rw [← agg_stitch (ps.take i).flatten (xs ++ (ps.drop (i + 1)).flatten)]
  rw [← agg_stitch xs (ps.drop (i + 1)).flatten]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_BitOccupancy_AmendLeaf
