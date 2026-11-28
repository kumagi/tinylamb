import TinylambOpt.ResearchProofs.SharedPairs.Pair_6d930fb9c3
import TinylambOpt.ResearchGoals.Atlas.JoinPlans

/-!
Join planning can change the order or representation of matching work while preserving
the modeled result and multiplicity.

Proved

- `KeywordCompany.AnchoredRepair` — `∀ n old new b, reference pattern n new b -
  reference pattern n old b = (pattern.atoms.zipIdx.map (fun (a,i) => pivotTerm
  pattern n old new b i a)).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_KeywordCompany_AnchoredRepair
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6d930fb9c3.V1 (anchored_repair_generic cpExcl cpExcl_succ cpExcl_zero erase_erase_filter filter_and_ne filter_ne_eq_erase integrate_add integrate_congr integrate_fixed integrate_fixed2 integrate_list_sum integrate_mul_left integrate_perm integrate_pivot integrate_sub integrate_swap integrate_zero pivot_integral_eq pivot_point prod_diff_telescope put_comm_ne put_same sum_add sum_filter_eq sum_map_congr sum_mul_left sum_mul_right sum_sub sum_swap sum_zero sum_zipIdx_succ)

open TinylambOpt.ResearchGoals.Atlas.JoinPlans
open TinylambOpt.ResearchGoals.Atlas.JoinPlans.KeywordCompany

/-! Finite-sum and integration toolkit, used to prove the anchored repair identity
for this pattern without assuming anything about the databases. -/




















/-! Telescoping the product difference, then anchoring each changed atom. -/














theorem sound_KeywordCompany_AnchoredRepair : KeywordCompany.AnchoredRepair.Goal := by
  intro n old new b
  exact anchored_repair_generic pattern n old new b (by native_decide) (by native_decide)

end TinylambOpt.ResearchProofs.Atlas.Goal_KeywordCompany_AnchoredRepair
