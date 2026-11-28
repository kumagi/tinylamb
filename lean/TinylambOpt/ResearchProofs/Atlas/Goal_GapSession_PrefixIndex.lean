import TinylambOpt.ResearchProofs.SharedPairs.Pair_2d169245be
import TinylambOpt.ResearchProofs.SharedPairs.Pair_4fe75b8397
import TinylambOpt.ResearchProofs.SharedPairs.Pair_8d3c9c23cd
import TinylambOpt.ResearchGoals.Atlas.RangePlans

/-!
An ordered access path needs to preserve the rows and boundaries selected by the SQL
range predicate.

Proved

- `GapSession.PrefixIndex` — `∀ b p rs, (∀ r ∈ rs, bounded b r.1) → indexed shape b p
  (prefixMass rs) = scan shape p rs`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_GapSession_PrefixIndex
open TinylambOpt.ResearchProofs.SharedPairs.Pair_2d169245be.V1 (corners_box_sum indexed_eq_sum_weight prefixIndex_of_weight)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4fe75b8397.V1 (prefixMass_box)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8d3c9c23cd.V1 (boxIn filter_nil_of_forall_not mul_sum_if prefixMass_cons stencilWeight sum_congr sum_filter_eq_sum_if sum_map_add sum_map_zero sum_swap)

open TinylambOpt.ResearchGoals.Atlas.RangePlans
open TinylambOpt.ResearchGoals.Atlas.RangePlans.GapSession















/-- 単一の矩形ステンシル [p.y, p.y+8) × [p.x-1, p.x+2) は、
    整数座標では `qualifies` とちょうど同じ集合を表す。 -/
private theorem stencil_id (b : Int) (p v : Point) (_hv : bounded b v) :
    stencilWeight shape b p v = if shape.qualifies p v then (1 : Int) else 0 := by
  simp [shape, box, boxIn, stencilWeight] at ⊢
  omega

theorem sound_GapSession_PrefixIndex : PrefixIndex.Goal := by
  intro b p rs hb
  exact prefixIndex_of_weight shape b p rs (fun r hr => stencil_id b p r.1 (hb r hr))

end TinylambOpt.ResearchProofs.Atlas.Goal_GapSession_PrefixIndex
