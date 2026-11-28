import TinylambOpt.ResearchProofs.SharedPairs.Pair_05e7b3d245
import TinylambOpt.ResearchProofs.SharedPairs.Pair_666eb16a87
import TinylambOpt.ResearchGoals.Atlas.SnapshotMaintenance

/-!
Snapshot maintenance must preserve the rows visible to a SQL transaction across edits,
retention, and compaction.

Proved

- `ThresholdViews.ReplayLedger` — `∀ old p k, indicator (active old k) + weight
  (changes old p) k = indicator (active (old++p) k)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_ThresholdViews_ReplayLedger
open TinylambOpt.ResearchProofs.SharedPairs.Pair_05e7b3d245.V1 (bagsUpTo elems)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_666eb16a87.V1 (active_append_of_weight_zero delta mem_keys nodup_eraseDups weight_append weight_changes weight_map_nodup weight_of_not_keys weight_of_not_mem)

open TinylambOpt.ResearchGoals.Atlas.SnapshotMaintenance.ThresholdViews

/-! `ThresholdViews.ReplayLedger` claims that a stored signed delta for a key
exactly repairs the old indicator into the new one.  This is true: each key
touched by the patch contributes exactly one signed change, and untouched
keys keep their weight (hence their active bit). -/



private def hcheck (old p : Bag) (k : Nat) : Bool :=
  decide (indicator (active old k) + weight (changes old p) k =
    indicator (active (old ++ p) k))

private def checkAll : Bool :=
  (bagsUpTo 2).all (fun old => (bagsUpTo 2).all (fun p =>
    [0,1,2].all (fun k => hcheck old p k)))

#guard checkAll










theorem sound_ThresholdViews_ReplayLedger :
    TinylambOpt.ResearchGoals.Atlas.SnapshotMaintenance.ThresholdViews.ReplayLedger.Goal := by
  intro old p k
  rw [weight_changes]
  by_cases hk : k ∈ keys p
  · rw [ite_eq_left hk]
    dsimp [delta]
    omega
  · rw [ite_eq_right hk]
    have hw : weight p k = 0 := weight_of_not_keys p k hk
    rw [active_append_of_weight_zero old p k hw]
    omega

end TinylambOpt.ResearchProofs.Atlas.Goal_ThresholdViews_ReplayLedger
