import TinylambOpt.ResearchProofs.SharedPairs.Pair_666eb16a87
import TinylambOpt.ResearchGoals.Atlas.SnapshotMaintenance

/-!
Snapshot maintenance must preserve the rows visible to a SQL transaction across edits,
retention, and compaction.

Proved

- `ThresholdViews.Coalesce` — `∀ old a b k, weight (changes old (a++b)) k = weight
  (changes old a ++ changes (old++a) b) k`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_ThresholdViews_Coalesce
open TinylambOpt.ResearchProofs.SharedPairs.Pair_666eb16a87.V1 (active_append_of_weight_zero delta delta_of_weight_zero_left delta_of_weight_zero_right delta_telescope keys_append_mem mem_keys nodup_eraseDups weight_append weight_changes weight_map_nodup weight_of_not_keys weight_of_not_mem)

open TinylambOpt.ResearchGoals.Atlas.SnapshotMaintenance
open TinylambOpt.ResearchGoals.Atlas.SnapshotMaintenance.ThresholdViews

/-!
`ThresholdViews.Coalesce` says that publishing two correction batches in one
step emits the same signed `COUNT DISTINCT` delta as publishing them one after
another.  The statement is true: for each key the emitted delta telescopes,
and a key absent from a batch does not change its active status.
-/

private def genBag : Nat → List Bag
  | 0 => [[]]
  | n + 1 => (genBag n).flatMap (fun xs =>
      [[], [(0, 1)], [(0, -1)], [(1, 1)], [(1, -1)], [(2, 1)]].map (fun ys => ys ++ xs))

private def bruteCoalesce : Bool :=
  let bs := genBag 2
  bs.all (fun old => bs.all (fun a => bs.all (fun b =>
    (List.range 3).all (fun k =>
      weight (changes old (a ++ b)) k == weight (changes old a ++ changes (old ++ a) b) k))))

#guard bruteCoalesce














theorem sound_ThresholdViews_Coalesce : ThresholdViews.Coalesce.Goal := by
  intro old a b k
  rw [weight_changes old (a ++ b) k]
  rw [weight_append]
  rw [weight_changes old a k]
  rw [weight_changes (old ++ a) b k]
  by_cases ha : k ∈ keys a
  · have hab : k ∈ keys (a ++ b) := (keys_append_mem a b k).mpr (Or.inl ha)
    by_cases hb : k ∈ keys b
    · simp [hab, ha, hb]
      exact (delta_telescope old a b k).symm
    · simp [hab, ha, hb]
      exact delta_of_weight_zero_right old a b k (weight_of_not_keys b k hb)
  · by_cases hb : k ∈ keys b
    · have hab : k ∈ keys (a ++ b) := (keys_append_mem a b k).mpr (Or.inr hb)
      simp [hab, ha, hb]
      exact delta_of_weight_zero_left old a b k (weight_of_not_keys a k ha)
    · have hab : k ∉ keys (a ++ b) := by
        intro hc
        exact ha (((keys_append_mem a b k).mp hc).resolve_right hb)
      simp [hab, ha, hb]

end TinylambOpt.ResearchProofs.Atlas.Goal_ThresholdViews_Coalesce
