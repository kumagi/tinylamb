import TinylambOpt.ResearchProofs.SharedPairs.Pair_6a4a4f9a73
import TinylambOpt.ResearchGoals.Atlas.RangePlans

/-!
An ordered access path needs to preserve the rows and boundaries selected by the SQL
range predicate.

Proved

- `ParetoFront.PrefixIndex` — `∀ b p rs, (∀ r ∈ rs, bounded b r.1) → indexed shape b p
  (prefixMass rs) = scan shape p rs`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_ParetoFront_PrefixIndex
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6a4a4f9a73.V1 (cornerMass cornerMass_box corners_cons inBox indexed_cons prefixIndex_of_weight prefixMass_cons scan_cons stencilWeight sum_map_zero)

open TinylambOpt.ResearchGoals.Atlas.RangePlans
open TinylambOpt.ResearchGoals.Atlas.RangePlans.ParetoFront

/-! The stencil is the quadrant `[p.x, b+1) x [p.y, b+1)` with the single
corner cell `[p.x,p.x+1) x [p.y,p.y+1)` removed.  For a row confined to
`[-b,b]^2` the first box counts it iff `p.x ≤ v.x` and `p.y ≤ v.y`, and the
second subtracts exactly the equality case, so the signed weight is the
indicator of strict Pareto dominance.  Corner sums are additive over rows,
which turns the prefix-index expression into the scan by induction. -/











private theorem stencil_id (b : Int) (p v : Point) (hv : bounded b v) :
    stencilWeight shape b p v = if shape.qualifies p v then (1 : Int) else 0 := by
  simp [shape, box, inBox, stencilWeight, bounded] at hv ⊢
  omega

theorem sound_ParetoFront_PrefixIndex : PrefixIndex.Goal := by
  intro b p rs hb
  exact prefixIndex_of_weight shape b p rs (fun r hr => stencil_id b p r.1 (hb r hr))

end TinylambOpt.ResearchProofs.Atlas.Goal_ParetoFront_PrefixIndex
