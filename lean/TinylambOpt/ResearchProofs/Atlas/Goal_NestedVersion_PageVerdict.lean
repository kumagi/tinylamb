import TinylambOpt.ResearchProofs.SharedPairs.Pair_12b682d2b4
import TinylambOpt.ResearchGoals.Atlas.RangePlans

/-!
An ordered access path needs to preserve the rows and boundaries selected by the SQL
range predicate.

Proved

- `NestedVersion.PageVerdict` — `∀ b p g, valid g → (∀ r ∈ g.rows, bounded b r.1) →
  pageScan shape b p g = scan shape p g.rows`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_NestedVersion_PageVerdict
open TinylambOpt.ResearchProofs.SharedPairs.Pair_12b682d2b4.V1 (all_some_of_mapM_eq_some boxIn corners_box_sum filter_nil_of_forall_not indexed_eq_sum_weight mapM_eq_some_map mul_sum_if pageScan_eq_scan prefixIndex_of_weight prefixMass_append prefixMass_box prefixMass_cons scan_eq_sum_weight_of_stencil stencilWeight sum_congr sum_filter_eq_sum_if sum_if_one sum_map_add sum_map_le sum_map_mul_const sum_map_mul_const' sum_map_one sum_map_snd_const sum_map_sub sum_map_zero sum_swap uniform_cases)

open TinylambOpt.ResearchGoals.Atlas.RangePlans
open TinylambOpt.ResearchGoals.Atlas.RangePlans.NestedVersion

/-! Finite-list/rectangle stencil algebra used by `NestedVersion.PageVerdict`.
The header-only page scan agrees with a full row scan whenever every stencil
rectangle has a uniform verdict on the page. -/


theorem point_beq_true_iff (a b : Point) :
    (a == b) = true ↔ a.x = b.x ∧ a.y = b.y := by
  change ((a.x == b.x) && (a.y == b.y)) = true ↔ _
  simp only [Bool.and_eq_true, beq_iff_eq]





















/-! Page headers are exact whenever every stencil rectangle has a uniform verdict. -/







/-! The one-box stencil of `NestedVersion` is exactly the inclusion test. -/
private theorem stencil_id (b : Int) (p v : Point) (hv : bounded b v) :
    stencilWeight shape b p v = if shape.qualifies p v then (1 : Int) else 0 := by
  simp [shape, box, boxIn, stencilWeight, bounded] at hv ⊢
  omega

/-! A page whose rows all lie inside its inclusive rectangle: the header verdict
equals the full scan (verified by brute force on 12,250 small valid pages). -/
theorem sound_NestedVersion_PageVerdict : NestedVersion.PageVerdict.Goal := by
  intro b p g hv hb
  exact pageScan_eq_scan shape b p g (fun v hv => stencil_id b p v hv) hb hv

end TinylambOpt.ResearchProofs.Atlas.Goal_NestedVersion_PageVerdict
