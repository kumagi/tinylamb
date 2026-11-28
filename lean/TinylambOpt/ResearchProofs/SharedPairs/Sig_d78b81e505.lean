import TinylambOpt.ResearchProofs.SharedPairs.Pair_5302bf05e6
import TinylambOpt.ResearchProofs.SharedPairs.Pair_9ae8df5c3f
import TinylambOpt.ResearchGoals.Atlas.JoinPlans
import TinylambOpt.ResearchProofs.SharedPairs.Sig_e7e58a8771
import TinylambOpt.ResearchGoals.Frontiers.Contractions

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_d78b81e505
open TinylambOpt.ResearchProofs.SharedPairs.Sig_e7e58a8771.V1 (erase_erase_filter filter_ne_eq_erase mem_of_partition_fst mem_of_partition_snd product_filter_mul put_get_other)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_5302bf05e6.V1 (rsum_zero)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_9ae8df5c3f.V1 (Respects cpExcl cpExcl_succ mem_partition_notp partition_filters partition_loop_spec product_respects_eq respects_value)
open TinylambOpt.ResearchGoals.Atlas.JoinPlans
open TinylambOpt.ResearchGoals.Frontiers.Contractions (dot total)

namespace V1
theorem mem_partition_p (p : α → Bool) {l : List α} {a : α} :
    a ∈ (List.partition p l).fst → p a = true := by
  rw [(partition_filters p l).1]
  exact fun h => (List.mem_filter.mp h).2

theorem product_partition_get (p : Factor → Bool) (l : List Factor) (b : Bind) :
    ((List.partition p l).fst.map (fun f => f.get b)).prod *
      ((List.partition p l).snd.map (fun f => f.get b)).prod = (l.map (fun f => f.get b)).prod := by
  rw [(partition_filters p l).1, (partition_filters p l).2]
  exact product_filter_mul p l (fun f => f.get b)

theorem product_put_eq {fs : List Factor} (h : ∀ f ∈ fs, Respects f)
    (hnot : ∀ f ∈ fs, f.scope.contains v = false) (b : Bind) (x : Nat) :
    product fs (put b v x) = product fs b := by
  apply product_respects_eq h
  intro f hf w hw
  by_cases hwv : w = v
  · subst w; rw [hnot f hf] at hw; simp at hw
  · simp [put, hwv]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_d78b81e505
