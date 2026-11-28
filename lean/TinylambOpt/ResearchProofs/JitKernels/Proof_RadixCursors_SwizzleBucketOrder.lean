import TinylambOpt.ResearchProofs.SharedPairs.Pair_3c8678cc79
import TinylambOpt.ResearchGoals.JitKernels.RadixCursors

/-!
Permuting input lanes before histograms leaves the set of scatter destinations
unchanged. Adjacent swaps preserve the destination multiset because only the
two swapped lanes exchange ranks; all other lanes see the same preceding
histogram. This licenses SQL lane swizzling without rechecking destinations.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false
set_option linter.unnecessarySimpa false

namespace Nov26.Proof_RadixCursors_SwizzleBucketOrder
open TinylambOpt.ResearchProofs.SharedPairs.Pair_3c8678cc79.V1 (active_swap_base_pref active_swap_rank_pref addresses_swap_pref countP_swap_heads countP_swap_pref count_swap_heads count_swap_pref dst_swap_pref_prefix dst_swap_pref_tail filterMap_eq_of_mem head_dst_none_some head_dst_some_none head_dst_some_some_1 head_dst_some_some_2 range_add_two range_append_two)

open TinylambOpt.ResearchGoals.JitKernels.RadixCursors
open TinylambOpt.ResearchGoals.JitKernels.RadixCursors.SwizzleBucketOrder














theorem sound: Goal := by
  intro a b hp
  have hgen : ∀ (pre : List (Option Nat)) (l m : List (Option Nat)), l.Perm m →
      (addresses (pre ++ l)).Perm (addresses (pre ++ m)) := by
    intro pre l m h
    induction h generalizing pre with
    | nil => exact List.Perm.refl _
    | cons x h ih =>
        simpa [List.append_assoc] using ih (pre ++ [x])
    | swap x y l =>
        exact addresses_swap_pref pre y x l
    | trans h1 h2 ih1 ih2 =>
        exact (ih1 pre).trans (ih2 pre)
  exact hgen [] a b hp

end Nov26.Proof_RadixCursors_SwizzleBucketOrder
