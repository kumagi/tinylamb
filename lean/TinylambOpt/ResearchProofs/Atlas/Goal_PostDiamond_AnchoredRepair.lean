import TinylambOpt.ResearchProofs.SharedPairs.Pair_6d930fb9c3
import TinylambOpt.ResearchGoals.Atlas.JoinPlans

/-!
Join planning can change the order or representation of matching work while preserving
the modeled result and multiplicity.

Proved

- `PostDiamond.AnchoredRepair` — `∀ n old new b, reference pattern n new b - reference
  pattern n old b = (pattern.atoms.zipIdx.map (fun (a,i) => pivotTerm pattern n old
  new b i a)).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_PostDiamond_AnchoredRepair
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6d930fb9c3.V1 (anchored_repair_generic cpExcl cpExcl_succ cpExcl_zero erase_erase_filter filter_and_ne filter_ne_eq_erase integrate_add integrate_congr integrate_fixed integrate_fixed2 integrate_list_sum integrate_mul_left integrate_perm integrate_pivot integrate_sub integrate_swap integrate_zero pivot_integral_eq pivot_point prod_diff_telescope put_comm_ne put_same sum_add sum_filter_eq sum_map_congr sum_mul_left sum_mul_right sum_sub sum_swap sum_zero sum_zipIdx_succ)

open TinylambOpt.ResearchGoals.Atlas.JoinPlans
open TinylambOpt.ResearchGoals.Atlas.JoinPlans.PostDiamond

/-! Truth check on small inputs first: the value is `false` when no
counterexample occurs. The argument below is generic in the `Pattern`, hence
covers the `PostDiamond` pattern in particular. -/

private def probeDB (seed : Nat) : DB :=
  fun r x y => (((seed * 31 + r * 17 + x * 7 + y * 3) % 5 : Nat) : Int) - 2

private def probeBind (n seed : Nat) : Bind :=
  fun v => (seed * (v + 1) + v * 3) % n

#guard
  !(List.range 4).any (fun k =>
    let n := k + 1
    (List.range 200).any (fun s =>
      let old := probeDB s
      let new := probeDB (s + 37)
      let b := probeBind n s
      reference pattern n new b - reference pattern n old b !=
        (pattern.atoms.zipIdx.map (fun (a, i) => pivotTerm pattern n old new b i a)).sum))

/-! Finite-sum and integration toolkit (self-contained, Std only). -/




















/-! Telescoping the product difference, then anchoring each changed atom. -/














theorem sound_PostDiamond_AnchoredRepair : PostDiamond.AnchoredRepair.Goal := by
  intro n old new b
  exact anchored_repair_generic pattern n old new b (by native_decide) (by native_decide)

end TinylambOpt.ResearchProofs.Atlas.Goal_PostDiamond_AnchoredRepair
