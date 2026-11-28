import TinylambOpt.ResearchProofs.SharedPairs.Pair_a716c89010
import TinylambOpt.ResearchProofs.SharedPairs.Pair_0d40500a06
import TinylambOpt.ResearchGoals.ResourcePolicies.JoinFanout
set_option linter.unusedSectionVars false

/-! Proof/counterexample for `TinylambOpt.ResearchGoals.ResourcePolicies.JoinFanout.DisjointBuildRoutingWork.Goal`. The theorem below certifies the resource-policy claim (or refutes the strong hypothesis) in the model defined by that module, preserving the modeled result. -/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.ResourcePolicies.Goal_JoinFanout_DisjointBuildRoutingWork
open TinylambOpt.ResearchProofs.SharedPairs.Pair_a716c89010.V1 (freq_sum_weighted)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_0d40500a06.V1 (bcount_some count_split key' nodup_eraseDups2 nodup_filterMap_eraseDups sidefl sum_congr2 sum_ite_count sum_ite_mul sum_map_add')
open TinylambOpt.ResearchGoals.ResourcePolicies.JoinFanout
open TinylambOpt.ResearchGoals.QueryRewrites









private theorem prod_rw : ∀ (x y : List (Option Nat)),
    product x y = ((x.filterMap id).map fun v => (y.filterMap id).count v).sum := by
  intro x y
  have h1 : product x y =
      ((frequency (x.filterMap id)).map (fun p => p.2 * List.count (some p.1) y)).sum := by
    simp [product, hist]
  have h2 : ((frequency (x.filterMap id)).map (fun p => p.2 * List.count (some p.1) y)).sum =
      ((x.filterMap id).map fun v => List.count (some v) y).sum :=
    freq_sum_weighted (g := fun v => List.count (some v) y) (x.filterMap id)
  have h3 : ((x.filterMap id).map fun v => List.count (some v) y).sum =
      ((x.filterMap id).map fun v => (y.filterMap id).count v).sum :=
    sum_congr2 (x.filterMap id) (fun v _ => bcount_some y v)
  rw [h1, h2, h3]




/--
Local work estimated by bucket products is additive after eliminating keys
routed to different buckets: the two same-bucket products sum exactly to the
global product, since a matching pair of keys always shares its route bit.
-/
theorem sound : DisjointBuildRoutingWork.Goal := by
  intro a b route
  have hflip : (fun x => route x == false) = (fun x => !(route x == true)) := by
    funext x
    cases route x <;> simp
  have hT : product (a.filter fun k => k.any fun x => route x == true)
      (b.filter fun k => k.any fun x => route x == true) =
      (((a.filterMap id).filter fun x => route x == true).map
        (fun v => ((b.filterMap id).filter fun x => route x == true).count v)).sum := by
    rw [prod_rw, sidefl, sidefl]
  have hF : product (a.filter fun k => k.any fun x => route x == false)
      (b.filter fun k => k.any fun x => route x == false) =
      (((a.filterMap id).filter fun x => route x == false).map
        (fun v => ((b.filterMap id).filter fun x => route x == false).count v)).sum := by
    rw [prod_rw, sidefl, sidefl]
  show product (a.filter fun k => k.any fun x => route x == true)
      (b.filter fun k => k.any fun x => route x == true) +
      product (a.filter fun k => k.any fun x => route x == false)
      (b.filter fun k => k.any fun x => route x == false) = product a b
  rw [hT, hF, hflip]
  rw [key' (a.filterMap id) (b.filterMap id) (fun x => route x == true)
    (fun x => !(route x == true)) (fun x => rfl)]
  rw [← prod_rw]

end TinylambOpt.ResearchProofs.ResourcePolicies.Goal_JoinFanout_DisjointBuildRoutingWork
