import TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels
import TinylambOpt.ResearchProofs.SharedPairs.Sig_ebc2860c4d

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `MultiplicityRuns.FilteredMoment` — Use a histogram for a filtered sum of squared
  values.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_MultiplicityRuns_FilteredMoment
open TinylambOpt.ResearchProofs.SharedPairs.Sig_ebc2860c4d.V1 (B count_expand_eq_mass)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0.V1 (count_eq_one_of_mem_nodup count_eraseDups_le_one dedup_weight_sum eraseDups_nodup sum_eq_of_mem_or_zero sum_eq_of_nodup_mem sum_filter_eq_sum_ite sum_map_eq_count_head sum_map_filter_eq sum_nat_eq_zero_of_mem_eq_zero)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.MultiplicityRuns


/-! ## Generic list lemmas -/











/-! ## MultiplicityRuns bag facts -/


private theorem mem_expand_iff (rs : List (Nat × Nat)) (k : Nat) :
    k ∈ B.expand rs ↔ ∃ n, (k, n) ∈ rs ∧ 0 < n := by
  constructor
  · intro h
    rw [show B.expand rs = rs.flatMap (fun r => List.replicate r.2 r.1) by rfl] at h
    rw [List.mem_flatMap] at h
    rcases h with ⟨r, hr, hkr⟩
    obtain ⟨x, n⟩ := r
    rw [List.mem_replicate] at hkr
    have hxeq : x = k := hkr.2.symm
    subst x
    exact ⟨n, hr, Nat.pos_of_ne_zero hkr.1⟩
  · rintro ⟨n, hr, hn⟩
    rw [show B.expand rs = rs.flatMap (fun r => List.replicate r.2 r.1) by rfl]
    rw [List.mem_flatMap]
    exact ⟨(k, n), hr, by rw [List.mem_replicate]; exact ⟨Nat.ne_of_gt hn, rfl⟩⟩

private theorem mem_keys_of_mem_expand (rs : List (Nat × Nat)) (k : Nat) :
    k ∈ B.expand rs → k ∈ B.keys rs := by
  intro h
  rcases (mem_expand_iff rs k).mp h with ⟨n, hr, hn⟩
  rw [show B.keys rs = rs.map Prod.fst by rfl]
  exact List.mem_map.mpr ⟨(k, n), hr, rfl⟩

private theorem mass_zero_of_not_mem_expand (rs : List (Nat × Nat)) (k : Nat)
    (h : k ∉ B.expand rs) : B.mass rs k = 0 := by
  change ((rs.filter (fun r => r.1 == k)).map Prod.snd).sum = 0
  apply sum_nat_eq_zero_of_mem_eq_zero
  intro n hn
  rw [List.mem_map] at hn
  rcases hn with ⟨r, hr, rfl⟩
  have hrk : r.1 == k := (List.mem_filter.mp hr).2
  have hxeq : r.1 = k := beq_iff_eq.mp hrk
  have hn0 : r.2 = 0 := by
    by_cases hne : r.2 = 0
    · exact hne
    · exfalso
      apply h
      change k ∈ rs.flatMap (fun r => List.replicate r.2 r.1)
      rw [List.mem_flatMap]
      exact ⟨r, (List.mem_filter.mp hr).1, by
        rw [List.mem_replicate]
        exact ⟨hne, hxeq.symm⟩⟩
  simp [hn0]

/-! ## Goal -/

theorem sound_FilteredMoment : FilteredMoment.Goal := by
  intro rs lo hi
  let f : Nat → Nat := fun x => if lo ≤ x && x < hi then x * x else 0
  let hsq : Nat → Nat := fun x => x * x
  let p : Nat → Bool := fun x => lo ≤ x && x < hi
  change ((B.keys rs).eraseDups.map (fun k => B.mass rs k * f k)).sum =
    (((B.expand rs).filter p).map hsq).sum

  have hR1 : (((B.expand rs).filter p).map hsq).sum = ((B.expand rs).map f).sum := by
    simpa [f, hsq, p] using (sum_filter_eq_sum_ite (B.expand rs) p hsq)

  have hR2 : ((B.expand rs).map f).sum =
      (((B.expand rs).eraseDups.map fun k => B.mass rs k * f k).sum) := by
    rw [← dedup_weight_sum f (B.expand rs)]
    apply congrArg List.sum
    apply List.map_congr_left
    intro k hk
    rw [count_expand_eq_mass]

  have hL : ((B.keys rs).eraseDups.map (fun k => B.mass rs k * f k)).sum =
      ((B.expand rs).eraseDups.map (fun k => B.mass rs k * f k)).sum := by
    apply sum_eq_of_mem_or_zero
    · exact eraseDups_nodup _
    · exact eraseDups_nodup _
    · intro d hd hdnot
      have hdnot' : d ∉ B.expand rs := by
        intro hde
        exact hdnot (by rw [List.mem_eraseDups]; exact hde)
      have hm := mass_zero_of_not_mem_expand rs d hdnot'
      simp [hm]
    · intro d hd hdnot
      have hde : d ∈ B.expand rs := by
        rw [List.mem_eraseDups] at hd
        exact hd
      exfalso
      apply hdnot
      rw [List.mem_eraseDups]
      exact mem_keys_of_mem_expand rs d hde

  calc
    ((B.keys rs).eraseDups.map (fun k => B.mass rs k * f k)).sum
        = ((B.expand rs).eraseDups.map (fun k => B.mass rs k * f k)).sum := hL
    _ = ((B.expand rs).map f).sum := hR2.symm
    _ = (((B.expand rs).filter p).map hsq).sum := hR1.symm

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_MultiplicityRuns_FilteredMoment
