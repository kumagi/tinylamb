import TinylambOpt.ResearchProofs.SharedPairs.Pair_a716c89010
import TinylambOpt.ResearchProofs.SharedPairs.Pair_0d40500a06
import TinylambOpt.ResearchGoals.ResourcePolicies.JoinFanout
set_option linter.unusedSectionVars false

/-! Proof/counterexample for `TinylambOpt.ResearchGoals.ResourcePolicies.JoinFanout.PartitionSynopsisCollisionTax.Goal`. The theorem below certifies the resource-policy claim (or refutes the strong hypothesis) in the model defined by that module, preserving the modeled result. -/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.ResourcePolicies.Goal_JoinFanout_PartitionSynopsisCollisionTax
open TinylambOpt.ResearchProofs.SharedPairs.Pair_a716c89010.V1 (freq_sum_weighted)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_0d40500a06.V2 (sum_ite_filter)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_0d40500a06.V1 (bcount_some filterMap_map_route hcnt ite_split nodup_eraseDups2 nodup_filterMap_eraseDups sum_congr2 sum_ite_count sum_ite_count2 sum_ite_mul sum_map_add')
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
Bucket-level products overestimate the true pair count exactly by the number
of mismatching key pairs that collide under the routing function.
-/
theorem sound : PartitionSynopsisCollisionTax.Goal := by
  intro a b route
  have hL : product (a.map (Option.map route)) (b.map (Option.map route)) =
      ((a.filterMap id).map fun k => ((b.filterMap id).map route).count (route k)).sum := by
    rw [prod_rw, filterMap_map_route, filterMap_map_route, List.map_map]
    exact congrArg (fun m : List Nat => m.sum) (List.map_congr_left (fun k _ => rfl))
  have hper : ∀ k : Nat,
      ((b.filterMap id).map route).count (route k) =
        List.count k (b.filterMap id) +
        ((b.filterMap id).filter fun j => k != j && route k == route j).length := by
    intro k
    have h3 : (List.map (fun j => if route j == route k then 1 else 0) (b.filterMap id)).sum =
        (List.map (fun j => (if j == k then 1 else 0) +
          (if k != j && route k == route j then 1 else 0)) (b.filterMap id)).sum := by
      refine congrArg (fun m : List Nat => m.sum) ?_
      refine List.map_congr_left (fun j _ => ite_split j k route)
    calc ((b.filterMap id).map route).count (route k)
        = ((b.filterMap id).filter fun j => route j == route k).length :=
          hcnt (b.filterMap id) route k
      _ = (List.map (fun j => if route j == route k then 1 else 0) (b.filterMap id)).sum :=
          (sum_ite_filter (b.filterMap id) (fun j => route j == route k)).symm
      _ = (List.map (fun j => (if j == k then 1 else 0) +
          (if k != j && route k == route j then 1 else 0)) (b.filterMap id)).sum := h3
      _ = (List.map (fun j => if j == k then 1 else 0) (b.filterMap id)).sum +
          (List.map (fun j => if k != j && route k == route j then 1 else 0)
            (b.filterMap id)).sum :=
          (sum_map_add' (f := fun j => if j == k then 1 else 0)
            (g := fun j => if k != j && route k == route j then 1 else 0)
            (b.filterMap id))
      _ = List.count k (b.filterMap id) +
          ((b.filterMap id).filter fun j => k != j && route k == route j).length := by
          rw [sum_ite_count2, sum_ite_filter]
  rw [hL, sum_congr2 (a.filterMap id) (fun k _ => hper k)]
  rw [sum_map_add']
  rw [← prod_rw]

end TinylambOpt.ResearchProofs.ResourcePolicies.Goal_JoinFanout_PartitionSynopsisCollisionTax
