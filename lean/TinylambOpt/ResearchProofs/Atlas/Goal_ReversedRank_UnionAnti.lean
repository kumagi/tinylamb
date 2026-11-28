import TinylambOpt.ResearchProofs.SharedPairs.Pair_53ad11da2c
import TinylambOpt.ResearchGoals.Atlas.RangePlans

/-!
An ordered access path needs to preserve the rows and boundaries selected by the SQL
range predicate.

Proved

- `ReversedRank.UnionAnti` — `∀ b (ps : List Point) (rs : Rows), (∀ r ∈ rs, bounded b
  r.1) → let es := compile shape b (ps.map (fun p => (p,1))) rs.filter (fun r =>
  !covered shape ps r.1) = rs.filter (fun r => atPoint es r.1 == 0)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_ReversedRank_UnionAnti
open TinylambOpt.ResearchProofs.SharedPairs.Pair_53ad11da2c.V1 (atPoint_append atPoint_compile atPoint_events atPoint_flatMap_events inBox inBox_iff prefixMass_append prefixMass_cons stencilWeight stencilWeight_scale sum_indicator_any_zero sum_indicator_nonneg unionAnti_sound)

open TinylambOpt.ResearchGoals.Atlas.RangePlans
open TinylambOpt.ResearchGoals.Atlas.RangePlans.ReversedRank

/-! The compiled probe events form a signed tiling.  For a bounded row, each
stencil box membership reduces to one disjunct of the reversed-rank test; the
two boxes are disjoint, so their weights sum to exactly the test's indicator.
Hence the compiled sum counts the covering probes and is zero iff none cover. -/














private theorem stencil_id (b : Int) (p v : Point) (hv : bounded b v) :
    ((shape.stencil b p).map (fun q => if inBox q v then q.coeff else 0)).sum =
      if shape.qualifies p v then (1 : Int) else 0 := by
  simp [shape, inBox, box, bounded] at hv ⊢
  omega

theorem sound_ReversedRank_UnionAnti : ReversedRank.UnionAnti.Goal := by
  intro b ps rs hb
  exact unionAnti_sound shape b ps rs hb (fun p v hv => stencil_id b p v hv)

end TinylambOpt.ResearchProofs.Atlas.Goal_ReversedRank_UnionAnti
