import TinylambOpt.ResearchProofs.SharedPairs.Pair_666eb16a87
import TinylambOpt.ResearchGoals.Atlas.SnapshotMaintenance

/-!
Snapshot maintenance must preserve the rows visible to a SQL transaction across edits,
retention, and compaction.

Proved

- `ThresholdViews.SemijoinRepair` — `∀ left right patch, semi left (right++patch) -
  semi left right = ((changes right patch).map (fun (k,d) => d*weight left k)).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_ThresholdViews_SemijoinRepair
open TinylambOpt.ResearchProofs.SharedPairs.Pair_666eb16a87.V1 (active_append_of_weight_zero active_of_weight_zero delta delta_zero_of_weight_zero indicator_mul keys_append_mem mem_keys ne_of_mem_erase_of_nodup nodup_eraseDups sum_add sum_eq_erase_add sum_eq_zero_of_all_zero sum_map_zero sum_single_of_nodup sum_sub sum_subset_of_vanish weight_append weight_changes weight_cons weight_map_nodup weight_of_not_keys weight_of_not_mem)

open TinylambOpt.ResearchGoals.Atlas.SnapshotMaintenance.ThresholdViews

/-!
`ThresholdViews.SemijoinRepair` is true.  Both sides telescope over the
distinct keys of the patch: `semi left right` is the sum, over any
duplicate-free key set covering `left`, of `weight left k` for the keys that
are active in `right`; changing `right` to `right ++ patch` only alters the
keys occurring in `patch`, and the emitted `changes` record exactly those
activity flips.  An exhaustive check over all bags with two keys, values in
`{-2,-1,1,2}` and at most two rows confirms the statement on small inputs.
-/






















private theorem semi_eq_sum_over (left right : Bag) (S : List Nat)
    (hnd : S.Nodup) (hsub : ∀ r ∈ left, r.1 ∈ S) :
    semi left right = (S.map (fun k => if active right k then weight left k else 0)).sum := by
  induction left generalizing S with
  | nil =>
      simp [semi, weight, sum_map_zero]
  | cons r rs ih =>
      rcases r with ⟨a, v⟩
      have haS : a ∈ S := hsub (a, v) (by simp)
      have hrsSub : ∀ q ∈ rs, q.1 ∈ S := by
        intro q hq
        exact hsub q (by simp [hq])
      have hpoint : ∀ k ∈ S,
          (if active right k then weight ((a, v) :: rs) k else 0) =
            (if k = a then (if active right k then v else 0) else 0) +
              (if active right k then weight rs k else 0) := by
        intro k hk
        rw [weight_cons]
        by_cases hA : active right k
        · simp [hA]
          by_cases hka : k = a
          · subst k
            simp
          · have hack : a ≠ k := by intro he; exact hka he.symm
            simp [hka, hack]
        · simp [hA]
      have hsum_point :
          (S.map (fun k => if active right k then weight ((a, v) :: rs) k else 0)).sum =
            (S.map (fun k =>
              (if k = a then (if active right k then v else 0) else 0) +
                (if active right k then weight rs k else 0))).sum := by
        apply congrArg List.sum
        apply List.map_congr_left
        intro k hk
        exact hpoint k hk
      have hsingle :
          (S.map (fun k => if k = a then (if active right k then v else 0) else 0)).sum =
            (if active right a then v else 0) := by
        rw [sum_single_of_nodup (fun k => if active right k then v else 0) S hnd a]
        simp [haS]
      have hsplit :
          (S.map (fun k => if active right k then weight ((a, v) :: rs) k else 0)).sum =
            (if active right a then v else 0) +
              (S.map (fun k => if active right k then weight rs k else 0)).sum := by
        rw [hsum_point, sum_add, hsingle]
      have hcons :
          semi ((a, v) :: rs) right = (if active right a then v else 0) + semi rs right := by
        by_cases hA : active right a <;> simp [semi, hA]
      rw [hcons, ih S hnd hrsSub, hsplit]


theorem sound_ThresholdViews_SemijoinRepair :
    TinylambOpt.ResearchGoals.Atlas.SnapshotMaintenance.ThresholdViews.SemijoinRepair.Goal := by
  intro left right patch
  let S := keys (left ++ patch)
  have hSnd : S.Nodup := by
    dsimp [S]
    exact nodup_eraseDups _
  have hsub_left : ∀ r ∈ left, r.1 ∈ S := by
    intro r hr
    have hkmap : r.1 ∈ left.map Prod.fst := by
      exact List.mem_map.mpr ⟨r, hr, rfl⟩
    have hkleft : r.1 ∈ keys left := (mem_keys left r.1).mpr hkmap
    dsimp [S]
    exact (keys_append_mem left patch r.1).mpr (Or.inl hkleft)
  have hsemi1 := semi_eq_sum_over left right S hSnd hsub_left
  have hsemi2 := semi_eq_sum_over left (right ++ patch) S hSnd hsub_left
  rw [hsemi2, hsemi1]
  let fnew : Nat → Int := fun k => if active (right ++ patch) k then weight left k else 0
  let fold : Nat → Int := fun k => if active right k then weight left k else 0
  change (S.map fnew).sum - (S.map fold).sum =
    ((changes right patch).map (fun (k, d) => d * weight left k)).sum
  rw [← sum_sub fnew fold S]
  have hdiff :
      (S.map (fun k => fnew k - fold k)).sum =
        (S.map (fun k => delta right patch k * weight left k)).sum := by
    apply congrArg List.sum
    apply List.map_congr_left
    intro k hk
    dsimp [fnew, fold, delta]
    exact indicator_mul (active (right ++ patch) k) (active right k) (weight left k)
  rw [hdiff]
  have hsub_patch : ∀ k ∈ keys patch, k ∈ S := by
    intro k hk
    dsimp [S]
    exact (keys_append_mem left patch k).mpr (Or.inr hk)
  have hzero_c : ∀ k ∈ S, k ∉ keys patch → delta right patch k * weight left k = 0 := by
    intro k hkS hknot
    have hw : weight patch k = 0 := weight_of_not_keys patch k hknot
    have hd : delta right patch k = 0 := delta_zero_of_weight_zero right patch k hw
    simp [hd]
  have hsum_c :
      (S.map (fun k => delta right patch k * weight left k)).sum =
        ((keys patch).map (fun k => delta right patch k * weight left k)).sum := by
    symm
    exact sum_subset_of_vanish (fun k => delta right patch k * weight left k)
      S hSnd (keys patch) (nodup_eraseDups _) hsub_patch hzero_c
  rw [hsum_c]
  unfold changes
  simp only [List.map_map]
  rfl

end TinylambOpt.ResearchProofs.Atlas.Goal_ThresholdViews_SemijoinRepair
