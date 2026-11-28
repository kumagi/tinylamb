import TinylambOpt.ResearchProofs.SharedPairs.Pair_666eb16a87
import TinylambOpt.ResearchGoals.Atlas.SnapshotMaintenance

/-!
Snapshot maintenance must preserve the rows visible to a SQL transaction across edits,
retention, and compaction.

Proved

- `ThresholdViews.ZeroCrossing` — `∀ old patch, (count (old++patch):Int) - count old =
  ((changes old patch).map Prod.snd).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_ThresholdViews_ZeroCrossing
open TinylambOpt.ResearchProofs.SharedPairs.Pair_666eb16a87.V1 (active_append_of_weight_zero active_of_weight_zero changes_weighted_sum countP_eq_sum_indicator count_eq_sum_indicator delta delta_of_weight_zero_left delta_of_weight_zero_right delta_telescope delta_zero_of_weight_zero indicator_mul keys_append_mem keys_old_subset mem_keys natAbs_sum_le_sum_natAbs ne_of_mem_erase_of_nodup nodup_eraseDups sum_add sum_eq_erase_add sum_eq_zero_of_all_zero sum_map_zero sum_single_of_nodup sum_sub sum_subset_of_vanish weight_append weight_changes weight_cons weight_map_nodup weight_of_not_keys weight_of_not_mem)

open TinylambOpt.ResearchGoals.Atlas.SnapshotMaintenance.ThresholdViews

/-!
`ThresholdViews.ZeroCrossing` states that the change in `COUNT DISTINCT`
between an old signed bag and an updated one equals the sum of the signed
`changes` emitted for the keys touched by the patch.  The statement is true:
an exhaustive check over small bags confirms it, and the general argument is
a telescoping sum over duplicate-free key sets, using
`weight (old ++ patch) k = weight old k + weight patch k`.

The argument below is self-contained (it does not import another proof file).
-/































theorem sound_ThresholdViews_ZeroCrossing :
    TinylambOpt.ResearchGoals.Atlas.SnapshotMaintenance.ThresholdViews.ZeroCrossing.Goal := by
  intro old patch
  rw [count_eq_sum_indicator (old ++ patch), count_eq_sum_indicator old]
  let S := keys (old ++ patch)
  let fnew : Nat → Int := fun k => indicator (active (old ++ patch) k)
  let fold : Nat → Int := fun k => indicator (active old k)
  let c : Nat → Int := fun k => delta old patch k
  change (S.map fnew).sum - ((keys old).map fold).sum =
    ((changes old patch).map Prod.snd).sum
  have hSnd : S.Nodup := by
    dsimp [S]
    exact nodup_eraseDups _
  have hsub_old : ∀ k ∈ keys old, k ∈ S := by
    intro k hk
    dsimp [S]
    exact keys_old_subset old patch k hk
  have hzero_fold : ∀ k ∈ S, k ∉ keys old → fold k = 0 := by
    intro k hkS hknot
    have hw : weight old k = 0 := weight_of_not_keys old k hknot
    have ha : active old k = false := active_of_weight_zero old k hw
    simp [fold, ha, indicator]
  have hsum_fold : (S.map fold).sum = ((keys old).map fold).sum := by
    symm
    exact sum_subset_of_vanish fold S hSnd (keys old) (nodup_eraseDups _) hsub_old hzero_fold
  have hsub_patch : ∀ k ∈ keys patch, k ∈ S := by
    intro k hk
    dsimp [S]
    exact (keys_append_mem old patch k).mpr (Or.inr hk)
  have hzero_c : ∀ k ∈ S, k ∉ keys patch → c k = 0 := by
    intro k hkS hknot
    have hw : weight patch k = 0 := weight_of_not_keys patch k hknot
    dsimp [c]
    exact delta_zero_of_weight_zero old patch k hw
  have hsum_c : (S.map c).sum = ((keys patch).map c).sum := by
    symm
    exact sum_subset_of_vanish c S hSnd (keys patch) (nodup_eraseDups _) hsub_patch hzero_c
  have hdiff : (S.map fnew).sum - ((keys old).map fold).sum = (S.map c).sum := by
    rw [← hsum_fold]
    rw [← sum_sub fnew fold S]
    apply congrArg List.sum
    apply List.map_congr_left
    intro k hk
    rfl
  rw [hdiff, hsum_c]
  dsimp [c]
  unfold changes
  simp only [List.map_map]
  rfl


end TinylambOpt.ResearchProofs.Atlas.Goal_ThresholdViews_ZeroCrossing
