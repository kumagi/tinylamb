import TinylambOpt.ResearchProofs.SharedPairs.Pair_2d169245be
import TinylambOpt.ResearchProofs.SharedPairs.Pair_4fe75b8397
import TinylambOpt.ResearchProofs.SharedPairs.Pair_8d3c9c23cd
import TinylambOpt.ResearchGoals.Atlas.RangePlans

/-!
An ordered access path needs to preserve the rows and boundaries selected by the SQL
range predicate.

Proved

- `EndpointContact.PrefixIndex` — `∀ b p rs, (∀ r ∈ rs, bounded b r.1) → indexed shape
  b p (prefixMass rs) = scan shape p rs`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_EndpointContact_PrefixIndex
open TinylambOpt.ResearchProofs.SharedPairs.Pair_2d169245be.V1 (corners_box_sum indexed_eq_sum_weight prefixIndex_of_weight)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4fe75b8397.V1 (prefixMass_box)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8d3c9c23cd.V1 (boxIn filter_nil_of_forall_not mul_sum_if prefixMass_cons stencilWeight sum_congr sum_filter_eq_sum_if sum_map_add sum_map_zero sum_swap)

open TinylambOpt.ResearchGoals.Atlas.RangePlans
open TinylambOpt.ResearchGoals.Atlas.RangePlans.EndpointContact















/-- 縦線・横線・その交点の重複引き。有界な行では符号付きステンシルの重みが
    `qualifies` の 0/1 と一致する。 -/
private theorem stencil_id (b : Int) (p v : Point) (hv : bounded b v) :
    stencilWeight shape b p v = if shape.qualifies p v then (1 : Int) else 0 := by
  simp [shape, box, boxIn, stencilWeight, bounded] at hv ⊢
  omega

theorem sound_EndpointContact_PrefixIndex : PrefixIndex.Goal := by
  intro b p rs hb
  exact prefixIndex_of_weight shape b p rs (fun r hr => stencil_id b p r.1 (hb r hr))

end TinylambOpt.ResearchProofs.Atlas.Goal_EndpointContact_PrefixIndex
