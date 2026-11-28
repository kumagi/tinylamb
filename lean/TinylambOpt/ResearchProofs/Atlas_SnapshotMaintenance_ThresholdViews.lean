import TinylambOpt.ResearchProofs.SharedPairs.Pair_666eb16a87
import TinylambOpt.ResearchGoals.Atlas.SnapshotMaintenance

/-!
Snapshot maintenance must preserve the rows visible to a SQL transaction across edits,
retention, and compaction.

Proved

- `ThresholdViews.Coalesce` — `∀ old a b k, weight (changes old (a++b)) k = weight
  (changes old a ++ changes (old++a) b) k`
- `ThresholdViews.MarginCertificate` — `∀ old patch k, (weight old k).natAbs >
  ((patch.filter (fun r => r.1 == k)).map (fun r => r.2.natAbs)).sum → active old k =
  active (old++patch) k`
- `ThresholdViews.ReplayLedger` — `∀ old p k, indicator (active old k) + weight
  (changes old p) k = indicator (active (old++p) k)`
- `ThresholdViews.SemijoinRepair` — `∀ left right patch, semi left (right++patch) -
  semi left right = ((changes right patch).map (fun (k,d) => d*weight left k)).sum`
- `ThresholdViews.ZeroCrossing` — `∀ old patch, (count (old++patch):Int) - count old =
  ((changes old patch).map Prod.snd).sum`
-/

namespace TinylambOpt.ResearchProofs.Atlas.SnapshotMaintenance.ThresholdViews
open TinylambOpt.ResearchProofs.SharedPairs.Pair_666eb16a87.V1 (active_append_of_weight_zero active_of_weight_zero changes_weighted_sum countP_eq_sum_indicator count_eq_sum_indicator delta delta_of_weight_zero_left delta_of_weight_zero_right delta_telescope delta_zero_of_weight_zero indicator_mul keys_append_mem keys_old_subset mem_keys natAbs_sum_le_sum_natAbs ne_of_mem_erase_of_nodup nodup_eraseDups sum_add sum_eq_erase_add sum_eq_zero_of_all_zero sum_map_zero sum_single_of_nodup sum_sub sum_subset_of_vanish weight_append weight_changes weight_map_nodup weight_of_not_keys weight_of_not_mem)

open TinylambOpt.ResearchGoals.Atlas.SnapshotMaintenance.ThresholdViews

set_option maxHeartbeats 0























private theorem weight_cons (a k : Nat) (v : Int) (rs : Bag) :
    weight ((a, v) :: rs) k = (if a == k then v else 0) + weight rs k := by
  by_cases h : (a == k) = true
  · have hak : a = k := beq_iff_eq.mp h
    subst a
    simp [weight]
  · simp [weight, h]








theorem sound_ZeroCrossing :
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

theorem sound_Coalesce :
    TinylambOpt.ResearchGoals.Atlas.SnapshotMaintenance.ThresholdViews.Coalesce.Goal := by
  intro old a b k
  rw [weight_append]
  rw [weight_changes old (a ++ b) k]
  rw [weight_changes old a k]
  rw [weight_changes (old ++ a) b k]
  have hmem : k ∈ keys (a ++ b) ↔ k ∈ keys a ∨ k ∈ keys b := keys_append_mem a b k
  by_cases hpa : k ∈ keys a
  · by_cases hpb : k ∈ keys b
    · have hpab : k ∈ keys (a ++ b) := hmem.mpr (Or.inl hpa)
      simp [hpa, hpb, hpab]
      exact (delta_telescope old a b k).symm
    · have hpab : k ∈ keys (a ++ b) := hmem.mpr (Or.inl hpa)
      simp [hpa, hpb, hpab]
      have hw : weight b k = 0 := weight_of_not_keys b k hpb
      exact delta_of_weight_zero_right old a b k hw
  · by_cases hpb : k ∈ keys b
    · have hpab : k ∈ keys (a ++ b) := hmem.mpr (Or.inr hpb)
      simp [hpa, hpb, hpab]
      have hw : weight a k = 0 := weight_of_not_keys a k hpa
      exact delta_of_weight_zero_left old a b k hw
    · have hpab : k ∉ keys (a ++ b) := by
        intro hk
        rcases hmem.mp hk with h | h <;> contradiction
      simp [hpa, hpb, hpab]

theorem sound_SemijoinRepair :
    TinylambOpt.ResearchGoals.Atlas.SnapshotMaintenance.ThresholdViews.SemijoinRepair.Goal := by
  intro left right patch
  induction left with
  | nil =>
      simp [semi, weight, sum_map_zero]
  | cons r rs ih =>
      rcases r with ⟨a, v⟩
      have hR :
          ((changes right patch).map (fun (k, d) => d * weight ((a, v) :: rs) k)).sum =
            ((changes right patch).map (fun (k, d) => d * weight rs k)).sum +
              delta right patch a * v := by
        rw [changes_weighted_sum, changes_weighted_sum]
        have hsplit : ∀ k, delta right patch k * weight ((a, v) :: rs) k =
            delta right patch k * weight rs k +
              (if k = a then delta right patch k * v else 0) := by
          intro k
          rw [weight_cons]
          by_cases hk : k = a
          · subst k
            simp
            rw [Int.mul_add]
            omega
          · have hak : a ≠ k := by intro he; exact hk he.symm
            simp [hk, hak]
        rw [show (keys patch).map (fun k => delta right patch k * weight ((a, v) :: rs) k) =
              (keys patch).map (fun k =>
                delta right patch k * weight rs k +
                  (if k = a then delta right patch k * v else 0)) by
              apply List.map_congr_left
              intro k hk
              exact hsplit k]
        rw [sum_add]
        rw [sum_single_of_nodup (fun k => delta right patch k * v) (keys patch)
          (nodup_eraseDups _) a]
        by_cases ha : a ∈ keys patch
        · simp [ha]
        · have hw : weight patch a = 0 := weight_of_not_keys patch a ha
          have hd : delta right patch a = 0 := delta_zero_of_weight_zero right patch a hw
          simp [ha, hd]
      have hda : (if a ∈ keys patch then delta right patch a * v else 0) =
          delta right patch a * v := by
        by_cases ha : a ∈ keys patch
        · simp [ha]
        · have hw : weight patch a = 0 := weight_of_not_keys patch a ha
          have hd : delta right patch a = 0 := delta_zero_of_weight_zero right patch a hw
          simp [ha, hd]
      have hfirst : (if active (right ++ patch) a then v else 0) -
            (if active right a then v else 0) = delta right patch a * v := by
        dsimp [delta]
        exact indicator_mul (active (right ++ patch) a) (active right a) v
      have hsemi1 : semi ((a, v) :: rs) (right ++ patch) =
            (if active (right ++ patch) a then v else 0) + semi rs (right ++ patch) := by
        by_cases h : active (right ++ patch) a = true
        · simp [semi, h]
        · have hf : active (right ++ patch) a = false := Bool.eq_false_of_ne_true h
          simp [semi, hf]
      have hsemi2 : semi ((a, v) :: rs) right =
            (if active right a then v else 0) + semi rs right := by
        by_cases h : active right a = true
        · simp [semi, h]
        · have hf : active right a = false := Bool.eq_false_of_ne_true h
          simp [semi, hf]
      rw [hsemi1, hsemi2, hR]
      calc
        ((if active (right ++ patch) a then v else 0) + semi rs (right ++ patch)) -
            ((if active right a then v else 0) + semi rs right) =
            ((if active (right ++ patch) a then v else 0) -
              (if active right a then v else 0)) +
            (semi rs (right ++ patch) - semi rs right) := by omega
        _ = delta right patch a * v +
            ((changes right patch).map (fun (k, d) => d * weight rs k)).sum := by
              rw [hfirst, ih]
        _ = ((changes right patch).map (fun (k, d) => d * weight rs k)).sum +
            delta right patch a * v := by omega

theorem sound_MarginCertificate :
    TinylambOpt.ResearchGoals.Atlas.SnapshotMaintenance.ThresholdViews.MarginCertificate.Goal := by
  intro old patch k h
  have hsum : (weight patch k).natAbs ≤
      ((patch.filter (fun r => r.1 == k)).map (fun r => r.2.natAbs)).sum := by
    have hs := natAbs_sum_le_sum_natAbs ((patch.filter (fun r => r.1 == k)).map Prod.snd)
    have hmap : (((patch.filter (fun r => r.1 == k)).map Prod.snd).map Int.natAbs) =
        ((patch.filter (fun r => r.1 == k)).map (fun r => r.2.natAbs)) := by
      rw [List.map_map]
      rfl
    simpa [weight, hmap] using hs
  have hlt : (weight patch k).natAbs < (weight old k).natAbs := by omega
  have hltI : ((weight patch k).natAbs : Int) < ((weight old k).natAbs : Int) :=
    Int.ofNat_lt.mpr hlt
  by_cases hpos : 0 < weight old k
  · have hold : ((weight old k).natAbs : Int) = weight old k :=
      Int.natAbs_of_nonneg (by omega)
    have hp_le : weight patch k ≤ ((weight patch k).natAbs : Int) := Int.le_natAbs
    have hnew : 0 < weight (old ++ patch) k := by
      rw [weight_append]
      omega
    simp [active, hpos, hnew]
  · have hne : weight old k ≠ 0 := by
      intro hz
      rw [hz] at hlt
      have hznonneg : 0 ≤ (weight patch k).natAbs := Nat.zero_le _
      omega
    have holdneg : weight old k < 0 := by omega
    have hold : ((weight old k).natAbs : Int) = -(weight old k) := by
      rw [← Int.natAbs_neg]
      exact Int.natAbs_of_nonneg (by omega)
    have hp_ge : -(weight patch k) ≤ ((weight patch k).natAbs : Int) := by
      have ht : -weight patch k ≤ (((-weight patch k).natAbs : Int)) := Int.le_natAbs
      rwa [Int.natAbs_neg] at ht
    have hnew : ¬ 0 < weight (old ++ patch) k := by
      rw [weight_append]
      omega
    simp [active, hpos, hnew]

theorem sound_ReplayLedger :
    TinylambOpt.ResearchGoals.Atlas.SnapshotMaintenance.ThresholdViews.ReplayLedger.Goal := by
  intro old p k
  rw [weight_changes]
  by_cases hk : k ∈ keys p
  · simp [hk, delta]
    omega
  · have hw : weight p k = 0 := weight_of_not_keys p k hk
    have ha : active (old ++ p) k = active old k := active_append_of_weight_zero old p k hw
    simp [hk, ha]

end TinylambOpt.ResearchProofs.Atlas.SnapshotMaintenance.ThresholdViews
