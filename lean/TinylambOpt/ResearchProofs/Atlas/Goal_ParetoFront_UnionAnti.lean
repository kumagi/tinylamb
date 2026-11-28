import TinylambOpt.ResearchProofs.SharedPairs.Pair_53ad11da2c
import TinylambOpt.ResearchGoals.Atlas.RangePlans

/-!
An ordered access path needs to preserve the rows and boundaries selected by the SQL
range predicate.

Proved

- `ParetoFront.UnionAnti` — `∀ b (ps : List Point) (rs : Rows), (∀ r ∈ rs, bounded b
  r.1) → let es := compile shape b (ps.map (fun p => (p,1))) rs.filter (fun r =>
  !covered shape ps r.1) = rs.filter (fun r => atPoint es r.1 == 0)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_ParetoFront_UnionAnti
open TinylambOpt.ResearchProofs.SharedPairs.Pair_53ad11da2c.V1 (atPoint_append atPoint_compile atPoint_events atPoint_flatMap_events inBox inBox_iff prefixMass_append prefixMass_cons stencilWeight stencilWeight_scale sum_indicator_any_zero sum_indicator_nonneg unionAnti_sound)

open TinylambOpt.ResearchGoals.Atlas.RangePlans
open TinylambOpt.ResearchGoals.Atlas.RangePlans.ParetoFront

/-! The compiled probe events form a signed tiling.  For a bounded row,
the Pareto-front stencil's weight is exactly the indicator of dominance,
so the sum over all probes counts how many probes cover the row; this sum
is zero exactly when the row is uncovered. -/














private theorem stencil_id (b : Int) (p v : Point) (hv : bounded b v) :
    ((shape.stencil b p).map (fun q => if inBox q v then q.coeff else 0)).sum =
      if shape.qualifies p v then (1 : Int) else 0 := by
  simp [shape, stencilWeight, box, inBox, bounded] at hv ⊢
  omega

theorem sound_ParetoFront_UnionAnti : ParetoFront.UnionAnti.Goal := by
  intro b ps rs hb
  exact unionAnti_sound shape b ps rs hb (fun p v hv => stencil_id b p v hv)

end TinylambOpt.ResearchProofs.Atlas.Goal_ParetoFront_UnionAnti
