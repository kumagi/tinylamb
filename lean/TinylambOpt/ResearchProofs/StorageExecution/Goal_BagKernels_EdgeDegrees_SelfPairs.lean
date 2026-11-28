import TinylambOpt.ResearchProofs.SharedPairs.Pair_bd593aaec3
import TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels
import TinylambOpt.ResearchProofs.SharedPairs.Sig_f4d743eed4

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `EdgeDegrees.SelfPairs` — Count unordered equal-key pairs without materializing a
  self-join.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_EdgeDegrees_SelfPairs
open TinylambOpt.ResearchProofs.SharedPairs.Sig_f4d743eed4.V1 (B mem_keys_of_mem_expand)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_bd593aaec3.V1 (left_cons pairs_generic sum_eq_of_mem_or_zero)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0.V2 (count_eraseDups_le_one)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0.V1 (comb_succ comb_zero count_eq_one_of_mem_nodup eraseDups_nodup pairCount pairCount_cons sum_eq_of_nodup_mem sum_map_congr sum_map_eq_update sum_map_filter_eq zipIdx_offset)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.EdgeDegrees


/-! ## Generic list lemmas -/









/-! ## Basic arithmetic on `comb` -/



/-! ## The generic pair-count identity -/






/-! ## EdgeDegrees bag facts -/

private theorem mass_eq_count (es : List (Nat × Nat)) (k : Nat) :
    B.mass es k = (B.expand es).count k := by
  induction es with
  | nil => simp [B, bag]
  | cons e es ih =>
      rcases e with ⟨a,b⟩
      change (List.count k (a :: List.map Prod.fst es) + List.count k (b :: List.map Prod.snd es)) =
        List.count k (a :: b :: B.expand es)
      simp only [List.count_cons]
      have ih' : List.count k (List.map Prod.fst es) + List.count k (List.map Prod.snd es) =
          List.count k (B.expand es) := by
        simpa [B, bag] using ih
      omega


/-! ## Goal -/

theorem sound_SelfPairs : SelfPairs.Goal := by
  intro es
  have hmass : ∀ k, B.mass es k = (B.expand es).count k := by
    intro k
    exact mass_eq_count es k
  have hgeneric := pairs_generic (B.expand es)
  have hlive : (((live B es).map fun k => comb (B.mass es k)).sum) =
      (((B.keys es).eraseDups.map fun k => comb (B.mass es k)).sum) := by
    unfold live
    symm
    apply sum_map_filter_eq
    intro k hk hp
    have hzero : B.mass es k = 0 := by
      by_cases h : B.mass es k = 0
      · exact h
      · have hpos : 0 < B.mass es k := Nat.pos_of_ne_zero h
        have ht : decide (0 < B.mass es k) = true := by simp [hpos]
        simp [ht] at hp
    simpa [hzero] using comb_zero
  have hkeys : (((B.keys es).eraseDups.map fun k => comb (B.mass es k)).sum) =
      (((B.expand es).eraseDups.map fun k => comb ((B.expand es).count k)).sum) := by
    have hm : (((B.keys es).eraseDups.map fun k => comb (B.mass es k)).sum) =
        (((B.keys es).eraseDups.map fun k => comb ((B.expand es).count k)).sum) := by
      apply congrArg List.sum
      apply List.map_congr_left
      intro k hk
      rw [hmass]
    rw [hm]
    apply sum_eq_of_mem_or_zero
    · exact eraseDups_nodup _
    · exact eraseDups_nodup _
    · intro q hq hqnot
      have hqnot' : q ∉ B.expand es := by
        intro hqe
        exact hqnot (by rw [List.mem_eraseDups]; exact hqe)
      simp [List.count_eq_zero.mpr hqnot', comb_zero]
    · intro q hq hqnot
      exfalso
      apply hqnot
      rw [List.mem_eraseDups]
      exact mem_keys_of_mem_expand es q (List.mem_eraseDups.mp hq)
  rw [hlive, hkeys]
  simpa [pairCount] using hgeneric

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_EdgeDegrees_SelfPairs
