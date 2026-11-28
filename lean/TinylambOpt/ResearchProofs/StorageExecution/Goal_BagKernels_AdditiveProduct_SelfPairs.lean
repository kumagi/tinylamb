import TinylambOpt.ResearchProofs.SharedPairs.Pair_bd593aaec3
import TinylambOpt.ResearchProofs.SharedPairs.Pair_5b532094aa
import TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels
import TinylambOpt.ResearchProofs.SharedPairs.Sig_5a8043f95b

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `AdditiveProduct.SelfPairs` — Count unordered equal-key pairs without materializing a
  self-join.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_AdditiveProduct_SelfPairs
open TinylambOpt.ResearchProofs.SharedPairs.Sig_5a8043f95b.V1 (dedup_weight_sum sum_map_eq_count_head)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_bd593aaec3.V1 (left_cons pairs_generic sum_eq_of_mem_or_zero sum_map_eq_update)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_5b532094aa.V1 (B mem_keys_of_mem_expand)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0.V3 (count_eraseDups_le_one)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0.V1 (comb_succ comb_zero count_add_map count_eq_one_of_mem_nodup eraseDups_nodup pairCount pairCount_cons sum_eq_of_nodup_mem sum_map_congr sum_map_filter_eq zipIdx_offset)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.AdditiveProduct


/-! ## Generic list lemmas -/











/-! ## Basic arithmetic on `comb` -/



/-! ## The generic pair-count identity -/






/-! ## AdditiveProduct bag facts -/


private theorem count_expand_eq_mass (a b : List Nat) (k : Nat) :
    (B.expand (a, b)).count k = B.mass (a, b) k := by
  unfold B bag
  simp only
  rw [List.count_flatMap]
  change ((a.map (fun x => (b.map (fun y => x + y)).count k)).sum) = _
  rw [← dedup_weight_sum (fun x => (b.map (fun y => x + y)).count k) a]
  apply congrArg List.sum
  apply List.map_congr_left
  intro x hx
  rw [count_add_map]
  by_cases hxk : x ≤ k <;> simp [hxk]


private theorem mass_zero_of_not_mem_expand (a b : List Nat) (k : Nat)
    (h : k ∉ B.expand (a, b)) : B.mass (a, b) k = 0 := by
  rw [← count_expand_eq_mass a b k]
  exact List.count_eq_zero.mpr h

/-! ## Goal -/

theorem sound_SelfPairs : SelfPairs.Goal := by
  intro p
  rcases p with ⟨a, b⟩
  have hmass : ∀ k, B.mass (a, b) k = (B.expand (a, b)).count k := by
    intro k
    exact (count_expand_eq_mass a b k).symm
  have hgeneric := pairs_generic (B.expand (a, b))
  have hlive : (((live B (a, b)).map fun k => comb (B.mass (a, b) k)).sum) =
      (((B.keys (a, b)).eraseDups.map fun k => comb (B.mass (a, b) k)).sum) := by
    unfold live
    symm
    apply sum_map_filter_eq
    intro k hk hp
    have hnot : ¬ 0 < B.mass (a, b) k := by
      intro hpos
      have ht : decide (0 < B.mass (a, b) k) = true := by simp [hpos]
      simp [ht] at hp
    have hzero : B.mass (a, b) k = 0 := Nat.eq_zero_of_not_pos hnot
    rw [hzero, comb_zero]
  have hkeys : (((B.keys (a, b)).eraseDups.map fun k => comb (B.mass (a, b) k)).sum) =
      (((B.expand (a, b)).eraseDups.map fun k => comb ((B.expand (a, b)).count k)).sum) := by
    have hm : (((B.keys (a, b)).eraseDups.map fun k => comb (B.mass (a, b) k)).sum) =
        (((B.keys (a, b)).eraseDups.map fun k => comb ((B.expand (a, b)).count k)).sum) := by
      apply congrArg List.sum
      apply List.map_congr_left
      intro k hk
      rw [hmass]
    rw [hm]
    apply sum_eq_of_mem_or_zero
    · exact eraseDups_nodup _
    · exact eraseDups_nodup _
    · intro d hd hdnot
      have hdnot' : d ∉ B.expand (a, b) := by
        intro hde
        exact hdnot (by rw [List.mem_eraseDups]; exact hde)
      simp [List.count_eq_zero.mpr hdnot', comb_zero]
    · intro d hd hdnot
      have hde : d ∈ B.expand (a, b) := by
        rw [← List.mem_eraseDups]
        exact hd
      exfalso
      apply hdnot
      rw [List.mem_eraseDups]
      exact mem_keys_of_mem_expand a b d hde
  have hpair : (((B.expand (a, b)).zipIdx.map (fun (x, i) =>
      ((B.expand (a, b)).drop (i + 1)).count x)).sum) = pairCount (B.expand (a, b)) := by
    unfold pairCount
    apply congrArg List.sum
    apply List.map_congr_left
    intro p hp
    cases p
    rfl
  change ((live B (a, b)).map (fun k => comb (B.mass (a, b) k))).sum =
    ((B.expand (a, b)).zipIdx.map (fun (x, i) =>
      ((B.expand (a, b)).drop (i + 1)).count x)).sum
  rw [hlive, hkeys, hgeneric, hpair]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_AdditiveProduct_SelfPairs
